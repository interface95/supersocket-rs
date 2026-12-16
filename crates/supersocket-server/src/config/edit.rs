use serde_json::Value;
use toml_edit::{Array, DocumentMut, Item};

use super::{ConfigError, ConfigSource, ServerConfig, parse_servers, parse_value};
use crate::{ListenOptions, ServerOptions};

pub(crate) enum ConfigChange<'a> {
    Add(&'a ServerConfig),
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
