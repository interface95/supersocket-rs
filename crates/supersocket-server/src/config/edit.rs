use serde_json::Value;
use toml_edit::{Array, DocumentMut, Item};

use super::{ConfigError, ConfigSource, ServerConfig, parse_servers, parse_value};
use crate::{ListenOptions, ServerOptions};

pub(crate) enum ConfigChange<'a> {
    Add(&'a ServerConfig),
    Update {
        index: usize,
        before: &'a ServerConfig,
        after: &'a ServerConfig,
    },
    Remove(usize),
}

impl ConfigSource {
    /// Only edit the raw file. In particular, existing entries must not acquire the
    /// environment overrides or defaults used to build their running servers.
    pub(crate) fn render_change(
        &self,
        text: &str,
        change: ConfigChange<'_>,
    ) -> Result<String, ConfigError> {
        let rendered = match self
            .path
            .extension()
            .and_then(|extension| extension.to_str())
        {
            Some("json") => change.render_json(text),
            Some("toml") => change.render_toml(text),
            _ => Err(ConfigError::UnsupportedFormat(self.path.clone())),
        }?;

        // A name override can mask a duplicate in the file. If the input was usable
        // without the environment, keep it that way after the edit.
        if !self.overrides.is_empty() && parse_servers(parse_value(&self.path, text)?).is_ok() {
            parse_servers(parse_value(&self.path, &rendered)?)?;
        }

        Ok(rendered)
    }
}

fn invalid_array() -> ConfigError {
    ConfigError::Invalid("cannot edit the servers array".into())
}

impl ConfigChange<'_> {
    fn render_json(self, text: &str) -> Result<String, ConfigError> {
        let mut doc: Value = serde_json::from_str(text).map_err(|_| invalid_array())?;
        let servers = doc
            .get_mut("servers")
            .and_then(Value::as_array_mut)
            .ok_or_else(invalid_array)?;
        match self {
            Self::Add(server) => servers.push(entry(server)?),
            Self::Remove(index) if index < servers.len() => {
                servers.remove(index);
            }
            Self::Update {
                index,
                before,
                after,
            } => {
                let raw = servers.get_mut(index).ok_or_else(invalid_array)?;
                patch(Field::Json(raw), &entry(before)?, &entry(after)?)?;
            }
            Self::Remove(_) => return Err(invalid_array()),
        }

        let mut text = serde_json::to_string_pretty(&doc).map_err(|_| invalid_array())?;
        text.push('\n');
        Ok(text)
    }

    fn render_toml(self, text: &str) -> Result<String, ConfigError> {
        let mut doc = text.parse::<DocumentMut>().map_err(|_| invalid_array())?;
        let servers = doc.get_mut("servers").ok_or_else(invalid_array)?;
        match (servers, self) {
            (
                servers,
                Self::Update {
                    index,
                    before,
                    after,
                },
            ) => {
                let raw = servers.get_mut(index).ok_or_else(invalid_array)?;
                patch(Field::Toml(raw), &entry(before)?, &entry(after)?)?;
            }
            (Item::ArrayOfTables(tables), Self::Add(server)) => tables.push(table(server)?),
            (Item::Value(toml_edit::Value::Array(array)), Self::Add(server)) => {
                array.push(table(server)?.into_inline_table());
            }
            (Item::Value(toml_edit::Value::Array(array)), Self::Remove(index))
                if index < array.len() =>
            {
                array.remove(index);
            }
            (Item::ArrayOfTables(tables), Self::Remove(index)) if index < tables.len() => {
                let removed = tables.remove(index);
                if tables.is_empty() {
                    doc.insert("servers", toml_edit::value(Array::new()));
                }

                // The parser attaches the file header to the first [[servers]].
                if index == 0 {
                    let header = removed
                        .decor()
                        .prefix()
                        .and_then(|prefix| prefix.as_str())
                        .unwrap_or_default();
                    return Ok(format!("{header}{doc}"));
                }
            }
            _ => return Err(invalid_array()),
        }

        Ok(doc.to_string())
    }
}

enum Field<'a> {
    Json(&'a mut Value),
    Toml(&'a mut Item),
}

// Compare the two effective entries but apply differences to the original document. Copying
// an entire listener when just one setting changed would persist its environment overrides.
fn patch(mut field: Field<'_>, before: &Value, after: &Value) -> Result<(), ConfigError> {
    match (before, after) {
        (Value::Object(old), Value::Object(new)) => {
            for key in old.keys().filter(|key| !new.contains_key(*key)) {
                match &mut field {
                    Field::Json(raw) => {
                        raw.as_object_mut().ok_or_else(invalid_array)?.remove(key);
                    }
                    Field::Toml(raw) => {
                        raw.as_table_like_mut()
                            .ok_or_else(invalid_array)?
                            .remove(key);
                    }
                }
            }

            for (key, value) in new {
                let previous = old.get(key).unwrap_or(&Value::Null);
                if previous == value {
                    continue;
                }

                let child = match &mut field {
                    Field::Json(raw) => Field::Json(
                        raw.as_object_mut()
                            .ok_or_else(invalid_array)?
                            .entry(key)
                            .or_insert(Value::Null),
                    ),
                    Field::Toml(raw) => Field::Toml(
                        raw.as_table_like_mut()
                            .ok_or_else(invalid_array)?
                            .entry(key)
                            .or_insert(Item::None),
                    ),
                };
                patch(child, previous, value)?;
            }
        }
        (Value::Array(old), Value::Array(new)) => {
            // Listeners are addressed by their index, just like environment overrides.
            for (i, (previous, value)) in old.iter().zip(new).enumerate() {
                if previous == value {
                    continue;
                }

                let child = match &mut field {
                    Field::Json(raw) => Field::Json(raw.get_mut(i).ok_or_else(invalid_array)?),
                    Field::Toml(raw) => Field::Toml(raw.get_mut(i).ok_or_else(invalid_array)?),
                };
                patch(child, previous, value)?;
            }

            if old.len() != new.len() {
                resize_listeners(field, old.len(), new)?;
            }
        }
        _ => match field {
            Field::Json(raw) => *raw = after.clone(),
            Field::Toml(raw) => {
                let mut value = toml_value(after)?;
                if let Some(old) = raw.as_value() {
                    *value.decor_mut() = old.decor().clone();
                }

                *raw = Item::Value(value);
            }
        },
    }

    Ok(())
}

fn resize_listeners(
    field: Field<'_>,
    previous_len: usize,
    new: &[Value],
) -> Result<(), ConfigError> {
    let extra = new.iter().skip(previous_len);
    match field {
        Field::Json(Value::Array(raw)) => {
            raw.truncate(new.len());
            raw.extend(extra.cloned());
        }
        Field::Toml(Item::ArrayOfTables(raw)) => {
            while raw.len() > new.len() {
                raw.remove(new.len());
            }

            for item in extra {
                raw.push(
                    toml_edit::ser::to_document(item)
                        .map_err(|_| invalid_array())?
                        .into_table(),
                );
            }
        }
        Field::Toml(Item::Value(toml_edit::Value::Array(raw))) => {
            while raw.len() > new.len() {
                raw.remove(new.len());
            }

            for item in extra {
                raw.push(toml_value(item)?);
            }
        }
        _ => return Err(invalid_array()),
    }
    Ok(())
}

fn toml_value(value: &Value) -> Result<toml_edit::Value, ConfigError> {
    serde::Serialize::serialize(value, toml_edit::ser::ValueSerializer::new())
        .map_err(|_| ConfigError::Invalid("cannot encode server options as TOML".into()))
}

fn table(server: &ServerConfig) -> Result<toml_edit::Table, ConfigError> {
    toml_edit::ser::to_document(&entry(server)?)
        .map(DocumentMut::into_table)
        .map_err(|_| ConfigError::Invalid("cannot encode server options as TOML".into()))
}

fn entry(server: &ServerConfig) -> Result<Value, ConfigError> {
    let invalid = |_| ConfigError::Invalid("cannot encode server options".into());
    let Value::Object(mut fields) = serde_json::to_value(&server.options).map_err(invalid)? else {
        return Err(ConfigError::Invalid("expected a server object".into()));
    };
    let defaults = serde_json::to_value(ServerOptions::default()).map_err(invalid)?;
    fields.retain(|key, value| key == "name" || *value != defaults[key]);
    fields.insert(
        "server_type".into(),
        Value::String(server.server_type.clone()),
    );

    if let Some(Value::Array(listeners)) = fields.get_mut("listeners") {
        let defaults = serde_json::to_value(ListenOptions::new("")).map_err(invalid)?;
        for listener in listeners {
            if let Value::Object(settings) = listener {
                settings.retain(|key, value| *value != defaults[key]);

                // TOML has no null for the optional client CA.
                if let Some(Value::Object(tls)) = settings.get_mut("tls") {
                    tls.retain(|_, value| !value.is_null());
                }
            }
        }
    }

    Ok(Value::Object(fields))
}

#[cfg(test)]
mod tests {
    use std::{path::Path, time::Duration};

    use super::*;
    use crate::{ListenOptions, PackageHandling, ServerOptions, TlsOptions};

    fn added() -> ServerConfig {
        let mut listener = ListenOptions::new("127.0.0.1:0");
        listener.no_delay = false;
        listener.tls = Some(TlsOptions::new("cert.pem", "local.pem"));
        ServerConfig {
            server_type: "echo".into(),
            options: ServerOptions {
                listeners: vec![listener],
                idle_session_timeout: Some(Duration::from_secs(15)),
                package_handling: PackageHandling::Concurrent { max_in_flight: 4 },
                ..ServerOptions::default()
            },
        }
    }

    #[test]
    fn updates_only_changed_fields_even_inside_an_overridden_listener() {
        for (file, original) in [
            (
                "servers.json",
                r#"{"servers":[{"name":"old","server_type":"echo","max_connections":7,"listeners":[{"address":"127.0.0.1:1","backlog":"123","tls":{"cert":"old.pem","key":"file.pem"}}]},{"name":"other","server_type":"echo"}]}"#,
            ),
            (
                "servers.toml",
                r#"# header
[[servers]]
name = 'old' # name
server_type = "echo"
max_connections = 7
[[servers.listeners]]
address = '127.0.0.1:1' # raw address
backlog = "123"
[servers.listeners.tls]
cert = "old.pem"
key = "file.pem"
[[servers]]
name = "other" # untouched
server_type = "echo"
"#,
            ),
            (
                "inline.toml",
                r#"servers = [{name="old",server_type="echo",max_connections=7,listeners=[{address="127.0.0.1:1",backlog="123",tls={cert="old.pem",key="file.pem"}}]},{name="other",server_type="echo"}] # keep"#,
            ),
        ] {
            let vars = [
                (
                    "APP__SERVERS__0__LISTENERS__0__ADDRESS".into(),
                    "127.0.0.1:2".into(),
                ),
                (
                    "APP__SERVERS__0__LISTENERS__0__TLS__KEY".into(),
                    "env.pem".into(),
                ),
            ];
            let source = ConfigSource::new(Path::new(file), "APP", vars).unwrap();
            let servers = source.parse(original).unwrap();
            let before = &servers[0];
            let mut after = before.clone();
            after.server_type = "new_type".into();
            after.options.name = "new".into();
            after.options.max_connections = None;
            after.options.idle_session_timeout = Some(Duration::from_secs(20));
            after.options.listeners[0].no_delay = false;
            after.options.listeners[0].tls.as_mut().unwrap().cert = "new.pem".into();

            let saved = source
                .render_change(
                    original,
                    ConfigChange::Update {
                        index: 0,
                        before,
                        after: &after,
                    },
                )
                .unwrap();

            assert!(
                !saved.contains("127.0.0.1:2") && !saved.contains("env.pem"),
                "{saved}"
            );
            assert!(
                saved.contains("127.0.0.1:1") && saved.contains("file.pem"),
                "{saved}"
            );
            assert!(saved.contains("\"123\""), "{saved}");
            assert_eq!(source.parse(&saved).unwrap(), [after, servers[1].clone()]);

            if file == "servers.toml" {
                assert!(saved.starts_with("# header"), "{saved}");
                assert!(
                    saved.contains("address = '127.0.0.1:1' # raw address"),
                    "{saved}"
                );
                assert!(
                    saved.contains("# name") && saved.contains("# untouched"),
                    "{saved}"
                );
            }
        }
    }

    #[test]
    fn updates_can_resize_and_clear_listener_lists_in_both_formats() {
        for (file, original) in [
            (
                "config.json",
                r#"{"servers":[{"name":"a","server_type":"line","listeners":[{"address":"127.0.0.1:1"}]}]}"#,
            ),
            (
                "inline.toml",
                r#"servers = [{name="a", server_type="line", listeners=[{address="127.0.0.1:1"}]}]"#,
            ),
            (
                "config.toml",
                "[[servers]]\nname='a'\nserver_type='line'\n[[servers.listeners]]\naddress='127.0.0.1:1'\n",
            ),
        ] {
            let source = ConfigSource::new(Path::new(file), "APP", []).unwrap();
            let mut current = original.to_owned();

            for count in [3, 2, 0, 1] {
                let before = source.parse(&current).unwrap().remove(0);
                let mut after = before.clone();
                after.options.listeners = (0..count)
                    .map(|port| ListenOptions::new(format!("127.0.0.1:{port}")))
                    .collect();

                current = source
                    .render_change(
                        &current,
                        ConfigChange::Update {
                            index: 0,
                            before: &before,
                            after: &after,
                        },
                    )
                    .unwrap();

                assert_eq!(source.parse(&current).unwrap(), [after], "{current}");
            }
        }
    }

    #[test]
    fn an_override_cannot_hide_duplicate_names_in_the_saved_file() {
        let text = r#"{"servers":[{"name":"supersocket","server_type":"echo"}]}"#;
        let vars = [("APP__SERVERS__0__NAME".into(), "alias".into())];
        let source = ConfigSource::new(Path::new("config.json"), "APP", vars).unwrap();

        let saved = source.render_change(text, ConfigChange::Add(&added()));

        assert!(matches!(saved, Err(ConfigError::Invalid(_))));
    }

    #[test]
    fn json_preserves_existing_fields_without_writing_overrides_or_defaults() {
        let original = r#"{"servers":[{"name":"old","server_type":"echo","max_connections":"7"}]}"#;
        let vars = [("APP__SERVERS__0__NAME".into(), "runtime".into())];
        let source = ConfigSource::new(Path::new("config.json"), "APP", vars).unwrap();

        let text = source
            .render_change(original, ConfigChange::Add(&added()))
            .unwrap();
        let raw: serde_json::Value = serde_json::from_str(&text).unwrap();
        let removed = source
            .render_change(&text, ConfigChange::Remove(1))
            .unwrap();

        assert_eq!(raw["servers"][0]["name"], "old");
        assert_eq!(raw["servers"][0]["max_connections"], "7");
        assert!(!text.contains("receive_buffer_size"));
        assert_eq!(source.parse(&text).unwrap()[1], added());
        assert_eq!(
            source.parse(&removed).unwrap(),
            source.parse(original).unwrap()
        );
    }

    #[test]
    fn toml_round_trips_tables_and_inline_arrays_including_the_last_removal() {
        let source = ConfigSource::new(Path::new("config.toml"), "APP", []).unwrap();
        for original in [
            "# header\n[[servers]]\nname = 'old' # keep\nserver_type = 'echo'\n",
            "# header\nservers = [{ name = 'old', server_type = 'echo' }] # keep\n",
        ] {
            let text = source
                .render_change(original, ConfigChange::Add(&added()))
                .unwrap();
            let reverted = source
                .render_change(&text, ConfigChange::Remove(1))
                .unwrap();
            let empty = source
                .render_change(&reverted, ConfigChange::Remove(0))
                .unwrap();
            let restarted = source
                .render_change(&empty, ConfigChange::Add(&added()))
                .unwrap();

            assert!(text.contains("# keep"));
            assert!(text.contains("name = 'old'"));
            assert_eq!(source.parse(&text).unwrap()[1], added());
            assert!(reverted.contains("# header"));
            assert!(reverted.contains("# keep"));
            assert!(empty.contains("# header"), "{empty}");
            assert!(source.parse(&empty).unwrap().is_empty());
            assert_eq!(source.parse(&restarted).unwrap(), [added()]);
        }
    }

    #[test]
    fn removing_the_first_table_preserves_the_header_and_other_listeners() {
        let source = ConfigSource::new(Path::new("config.toml"), "APP", []).unwrap();
        let original = r#"# file header
[[servers]]
name = 'one'
server_type = 'echo'
[[servers.listeners]]
address = '127.0.0.1:4100'

# a separate server
[[servers]]
name = 'two'
server_type = 'echo'
[[servers.listeners]]
address = '127.0.0.1:4200'
"#;

        let text = source
            .render_change(original, ConfigChange::Remove(0))
            .unwrap();

        assert!(text.starts_with("# file header"), "{text}");
        assert!(text.contains("# a separate server"));
        assert_eq!(
            source.parse(&text).unwrap(),
            source.parse(original).unwrap()[1..]
        );
    }

    #[test]
    fn invalid_arrays_and_missing_removal_indices_are_errors() {
        for (file, invalid, empty) in [
            ("config.json", r#"{"servers":false}"#, r#"{"servers":[]}"#),
            ("config.toml", "servers = false", "servers = []"),
        ] {
            let source = ConfigSource::new(Path::new(file), "APP", []).unwrap();
            assert!(
                source
                    .render_change(invalid, ConfigChange::Add(&added()))
                    .is_err()
            );
            assert!(
                source
                    .render_change(empty, ConfigChange::Remove(0))
                    .is_err()
            );
        }
    }
}
