//! Procedural macros for `supersocket`, providing `#[command]` for startup command discovery.

use std::collections::HashSet;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{quote, quote_spanned};
use syn::{Expr, ExprLit, ItemStruct, Lit, LitStr, Path, Type, meta, parse::Parser};

#[derive(Default)]
struct CommandOptions {
    package: Option<Type>,
    state: Option<Type>,
    key: Option<Expr>,
    group: Option<LitStr>,
    filter: Option<Expr>,
    websocket: bool,
    json: bool,
    crate_path: Option<Path>,
}

fn expand_command(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let item_struct: ItemStruct = syn::parse2(item)?;
    if !item_struct.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &item_struct.generics,
            "`#[command]` requires a concrete struct without generic parameters",
        ));
    }

    let mut options = CommandOptions::default();
    let mut seen = HashSet::new();
    meta::parser(|meta| {
        let name = meta.path.require_ident()?.to_string();
        if !seen.insert(name.clone()) {
            return Err(meta.error(format!("duplicate `{name}` option")));
        }

        match name.as_str() {
            "package" => options.package = Some(meta.value()?.parse()?),
            "state" => options.state = Some(meta.value()?.parse()?),
            "key" => options.key = Some(meta.value()?.parse()?),
            "group" => options.group = Some(meta.value()?.parse()?),
            "filter" => options.filter = Some(meta.value()?.parse()?),
            "crate_path" => options.crate_path = Some(meta.value()?.parse()?),
            "websocket" => options.websocket = true,
            "json" => options.json = true,
            _ => return Err(meta.error(format!("unknown `#[command]` option `{name}`"))),
        }

        Ok(())
    })
    .parse2(attr)?;

    let crate_path: Path = options
        .crate_path
        .unwrap_or_else(|| syn::parse_quote!(::supersocket));
    let package_ty: Type = options
        .package
        .unwrap_or_else(|| syn::parse_quote!(#crate_path::CommandPackage));
    let state_ty: Type = options.state.unwrap_or_else(|| syn::parse_quote!(()));

    let commands_ty = if options.websocket {
        quote!(#crate_path::websocket::WebSocketCommands<#package_ty, #state_ty>)
    } else {
        quote!(#crate_path::Commands<#package_ty, #state_ty>)
    };

    let ident = &item_struct.ident;
    let raw_command = match &item_struct.fields {
        syn::Fields::Unit => quote!(#ident),
        syn::Fields::Named(_) | syn::Fields::Unnamed(_) => {
            quote_spanned!(ident.span()=> <#ident as ::core::default::Default>::default())
        }
    };

    let command_expr = match (options.json, options.websocket) {
        (false, _) => raw_command,
        (true, false) => quote!(#crate_path::Json(#raw_command)),
        (true, true) => quote!(#crate_path::websocket::Json(#raw_command)),
    };

    let key_arg = options.key.map(|key| match key {
        Expr::Lit(ExprLit {
            lit: Lit::Str(lit), ..
        }) => quote!(::core::convert::Into::into(#lit)),
        expr => quote!(#expr),
    });

    let register_call = match (options.filter, key_arg) {
        (None, None) => quote!(__commands.add(#command_expr)),
        (Some(filter), None) => quote!(__commands.add_filtered(#command_expr, #filter)),
        (None, Some(key)) => quote!(__commands.add_with_key(#command_expr, #key)),
        (Some(filter), Some(key)) => {
            quote!(__commands.add_filtered_with_key(#command_expr, #filter, #key))
        }
    };

    let group_expr = match options.group {
        Some(group) => quote!(::core::option::Option::Some(#group)),
        None => quote!(::core::option::Option::None),
    };

    let cfg_attrs = item_struct
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("cfg"));

    // Limit the Rust 1.85 check-cfg workaround to inventory's target_os = "qnx" expansion.
    Ok(quote! {
        #item_struct

        #(#cfg_attrs)*
        #[allow(unexpected_cfgs)]
        const _: () = {
            #crate_path::__private::inventory::submit! {
                #crate_path::__private::Registration {
                    group: #group_expr,
                    register: |__target: &mut dyn ::core::any::Any| {
                        if let ::core::option::Option::Some(__commands) =
                            __target.downcast_mut::<#commands_ty>()
                        {
                            #register_call;
                        }
                    },
                }
            }
        };
    })
}

/// Registers a concrete command struct for startup discovery via `Commands::discover` or
/// `Commands::discover_group` (and their `WebSocketCommands` counterparts).
///
/// The annotated struct keeps its normal `AsyncCommand`, `JsonCommand`, `WebSocketCommand`, or
/// `JsonWebSocketCommand` implementation. Unit structs are instantiated directly. Structs with
/// named or tuple fields are constructed with `Default::default()` only when the target command
/// table matches `(P, S)` and the requested group.
///
/// # Options
///
/// - `package = MyPackage` selects the package type `P` (defaults to `::supersocket::CommandPackage`).
/// - `state = MyState` selects the session state type `S` (defaults to `()`).
/// - `key = "ALIAS"` or `key = expr` overrides the command's registered key (`.into()` is
///   applied automatically to string literals).
/// - `group = "admin"` assigns the command to a named group selected by `discover_group("admin")`.
/// - `filter = expr` wraps the command in a per-command `CommandFilter`.
/// - `websocket` registers against `::supersocket::websocket::WebSocketCommands<P, S>`.
/// - `json` wraps the command in `::supersocket::Json` (or `::supersocket::websocket::Json`
///   when combined with `websocket`).
/// - `crate_path = path` overrides the `::supersocket` facade path.
///
/// Use the `command-discovery` feature and import this macro from `supersocket::prelude`.
/// The command still implements `key()` when an override is given. Discovery only changes
/// the key used by this registration, so manual registration keeps the original key.
#[proc_macro_attribute]
pub fn command(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_command(attr.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::expand_command;

    #[test]
    fn rejects_invalid_options_and_targets() {
        let command = quote!(
            struct Cmd;
        );
        for (options, expected) in [
            (quote!(bogus), "unknown"),
            (quote!(key = "A", key = "B"), "duplicate `key`"),
            (quote!(json, json), "duplicate `json`"),
            (quote!(websocket = true), "expected `,`"),
            (quote!(group = 123), "expected string literal"),
            (quote!(state), "expected `=`"),
        ] {
            let err = expand_command(options, command.clone()).unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }

        let generic = quote!(
            struct Generic<T>(T);
        );
        let err = expand_command(quote!(), generic).unwrap_err();
        assert!(err.to_string().contains("concrete struct"));
        assert!(
            expand_command(
                quote!(),
                quote!(
                    enum Cmd {}
                )
            )
            .is_err()
        );
    }

    #[test]
    fn accepts_concrete_command_shapes_and_adapters() {
        let unit = quote!(
            struct Ping;
        );
        let named = quote!(
            struct Echo {
                prefix: String,
            }
        );
        let tuple = quote!(
            struct Count(u32);
        );
        for (options, item) in [
            (quote!(), unit.clone()),
            (quote!(websocket, key = "PONG"), unit.clone()),
            (quote!(json, group = "admin", filter = Auth), named.clone()),
            (
                quote!(json, websocket, state = Room, crate_path = ss),
                named,
            ),
            (
                quote!(package = Packet, key = Code::Count, filter = Gate::new()),
                tuple,
            ),
        ] {
            expand_command(options, item).unwrap();
        }
    }
}
