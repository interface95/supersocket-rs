//! Startup command discovery for `supersocket` with `#[command]` and `#[command_filter]`.

use std::collections::HashSet;

use proc_macro::TokenStream;
use proc_macro2::{Ident, Span, TokenStream as TokenStream2};
use quote::{quote, quote_spanned};
use syn::{Attribute, Expr, ExprLit, ItemStruct, Lit, LitStr, Path, Type, meta, parse::Parser};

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

fn is_command_filter(attr: &Attribute, crate_path: &Path) -> bool {
    let mut path = attr.path().segments.iter().map(|s| &s.ident);
    if path.next_back().is_none_or(|name| name != "command_filter") {
        return false;
    }

    path.len() == 0
        || (path.len() == 1 && attr.path().segments[0].ident == "supersocket")
        || path.eq(crate_path.segments.iter().map(|s| &s.ident))
}

fn expand_command(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let mut item_struct: ItemStruct = syn::parse2(item)?;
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

    let mut filters: Vec<_> = options.filter.into_iter().collect();
    let attrs = std::mem::take(&mut item_struct.attrs);
    for attr in attrs {
        if is_command_filter(&attr, &crate_path) {
            filters.push(attr.parse_args::<Expr>()?);
        } else {
            item_struct.attrs.push(attr);
        }
    }

    let register_call = registration(command_expr, &filters, key_arg, options.websocket);
    let group_expr = match options.group {
        Some(group) => quote!(::core::option::Option::Some(#group)),
        None => quote!(::core::option::Option::None),
    };

    let cfg_attrs = item_struct
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("cfg"));

    // Limit the Rust 1.85 check-cfg workaround to inventory's target_os = "qnx" expansion.
    Ok(quote_spanned! {Span::mixed_site()=>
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

fn registration(
    command: TokenStream2,
    filters: &[Expr],
    key: Option<TokenStream2>,
    websocket: bool,
) -> TokenStream2 {
    let span = Span::mixed_site();
    match (filters, &key) {
        ([], None) => return quote_spanned!(span=> __commands.add(#command)),
        ([], Some(key)) => return quote_spanned!(span=> __commands.add_with_key(#command, #key)),
        ([filter], None) => {
            return quote_spanned!(span=> __commands.add_filtered(#command, #filter));
        }
        ([filter], Some(key)) => {
            return quote_spanned!(span=> __commands.add_filtered_with_key(#command, #filter, #key));
        }
        _ => {}
    }

    // Construct filters in declaration order, then wrap from the innermost out.
    let bindings: Vec<_> = (0..filters.len())
        .map(|i| Ident::new(&format!("__filter_{i}"), span))
        .collect();
    let reversed = bindings.iter().rev();
    let adapt = websocket.then(|| {
        quote_spanned!(span=>
            let (__commands, __command) = __commands.adapt_command(__command);
        )
    });

    let (bind_key, key_ref, register) = match key {
        Some(key) => (
            quote_spanned!(span=> let __key = #key;),
            quote_spanned!(span=> ::core::option::Option::Some(&__key)),
            quote_spanned!(span=> __commands.add_with_key(__command, __key)),
        ),
        None => (
            quote!(),
            quote!(::core::option::Option::None),
            quote_spanned!(span=> __commands.add(__command)),
        ),
    };

    quote_spanned! {span=> {
        let __command = #command;
        #(let #bindings = #filters;)*
        #bind_key
        #adapt
        #(let __command = __commands.wrap_filter(__command, #reversed, #key_ref);)*
        #register
    }}
}

/// Applies a `CommandFilter` expression to a discovered [`command`].
///
/// Repeat `#[command_filter(expr)]` above or below `#[command]`. Filters enter in
/// declaration order and exit in reverse order. A filter that rejects a package skips
/// the remaining filters and the command. Only filters that accepted the package exit.
/// A `filter = expr` option on `#[command]` always runs outermost.
///
/// Below `#[command]`, bare `#[command_filter(...)]` attributes are consumed by
/// `#[command]` itself and need no separate import.
#[proc_macro_attribute]
pub fn command_filter(attr: TokenStream, item: TokenStream) -> TokenStream {
    forward_filter(attr.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

// If the filter comes first, let #[command] collect all filters in one expansion.
fn forward_filter(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let mut item: ItemStruct = syn::parse2(item)?;
    let Some(index) = item.attrs.iter().position(|attr| {
        attr.path()
            .segments
            .last()
            .is_some_and(|s| s.ident == "command")
    }) else {
        return Err(syn::Error::new_spanned(
            &item.ident,
            "`#[command_filter]` requires `#[command]`",
        ));
    };

    let command = item.attrs.remove(index);
    Ok(quote!(#command #[command_filter(#attr)] #item))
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
/// - `filter = expr` wraps the command in a per-command `CommandFilter`. Use repeated
///   [`command_filter`] attributes to stack filters.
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

    use super::{expand_command, forward_filter};

    #[test]
    fn rejects_invalid_options_and_targets() {
        let command = quote!(
            struct Cmd;
        );
        for (options, expected) in [
            (quote!(bogus), "unknown"),
            (quote!(key = "A", key = "B"), "duplicate `key`"),
            (quote!(json, json), "duplicate `json`"),
            (quote!(filter = A, filter = B), "duplicate `filter`"),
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
    fn rejects_malformed_filter_attributes() {
        for attr in [
            quote!(#[command_filter]),
            quote!(#[command_filter()]),
            quote!(#[command_filter(A, B)]),
            quote!(#[command_filter = "Auth"]),
        ] {
            assert!(
                expand_command(quote!(), quote!(#attr struct Cmd;)).is_err(),
                "{attr}"
            );
        }
    }

    #[test]
    fn forwards_leading_filters_in_declaration_order_and_requires_a_command() {
        let item = quote! {
            #[command_filter(B)]
            #[ss::command(crate_path = ss)]
            #[ss::command_filter(C)]
            struct Cmd;
        };
        let expected = quote! {
            #[ss::command(crate_path = ss)]
            #[command_filter(A)]
            #[command_filter(B)]
            #[ss::command_filter(C)]
            struct Cmd;
        };

        let forwarded = forward_filter(quote!(A), item).unwrap();
        let missing = forward_filter(
            quote!(A),
            quote!(
                struct Cmd;
            ),
        )
        .unwrap_err();

        assert_eq!(forwarded.to_string(), expected.to_string());
        assert!(missing.to_string().contains("requires `#[command]`"));
    }

    #[test]
    fn respects_qualified_filter_paths() {
        let item = quote! {
            #[::supersocket::command_filter(Auth)]
            #[ss::facade::command_filter(Audit)]
            #[other::command_filter(Unrelated)]
            struct Cmd;
        };

        let expanded = expand_command(quote!(crate_path = ::ss::facade), item)
            .unwrap()
            .to_string();

        assert_eq!(expanded.matches("command_filter").count(), 1);
        assert!(expanded.contains("other :: command_filter"));
    }

    #[test]
    fn consumes_only_filter_attributes() {
        let item = quote! {
            #[command_filter(Auth)]
            #[derive(Default)]
            #[supersocket::command_filter(audit::Log::new())]
            struct Cmd;
        };

        for options in [quote!(), quote!(websocket, json, key = "ALIAS")] {
            let expanded = expand_command(options, item.clone()).unwrap().to_string();

            assert!(!expanded.contains("command_filter"));
            assert!(expanded.contains("derive"));
            assert!(expanded.contains("Auth"));
            assert!(expanded.contains("audit"));
        }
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
