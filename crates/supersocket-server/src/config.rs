mod edit;
mod write;

use std::{
    cmp::Ordering,
    collections::HashSet,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
};

use serde_json::Value;

use crate::ServerOptions;

pub(crate) use edit::ConfigChange;
pub(crate) use write::PreparedWrite;

/// Why server options could not be loaded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// Saving a runtime change failed. The previous file is still in use.
    #[error("cannot save {path}: {source}")]
    Write {
        /// The configuration file.
        path: PathBuf,
        /// The underlying I/O error.
        source: io::Error,
    },

    /// An external edit needs to be reloaded before the next runtime change.
    #[error("configuration {0} has changed, reload it before saving")]
    Changed(PathBuf),

    /// The config file could not be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The config file.
        path: PathBuf,
        /// The underlying I/O error.
        source: io::Error,
    },

    /// The file extension is neither `.toml` nor `.json`.
    #[error("unsupported config file {0}: use .toml or .json")]
    UnsupportedFormat(PathBuf),

    /// The file is not valid TOML or JSON.
    #[error("cannot parse {path}: {message}")]
    Parse {
        /// The config file.
        path: PathBuf,
        /// What the parser reported.
        message: String,
    },

    /// An environment override has an invalid name.
    #[error("invalid environment override {name}: {message}")]
    Env {
        /// The variable name.
        name: String,
        /// What is wrong with it.
        message: String,
    },

    /// The values do not form valid options, such as an unknown field or a malformed duration.
    #[error("invalid server options: {0}")]
    Invalid(String),
}

impl ServerOptions {
    /// Loads options from a TOML or JSON file, chosen by extension, then applies overrides from
    /// environment variables prefixed with `SUPERSOCKET`; see [`load_with_env`](Self::load_with_env).
    ///
    /// ```toml
    /// name = "echo"
    /// package_handling_timeout = "10s"
    ///
    /// [[listeners]]
    /// address = "0.0.0.0:4040"
    /// ```
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let vars = utf8_env_vars("SUPERSOCKET", std::env::vars_os())?;
        Self::load_with_env(path, "SUPERSOCKET", vars)
    }

    /// Loads options from a TOML or JSON file, then applies the variables in `vars` whose name
    /// starts with `{prefix}__`.
    ///
    /// The rest of a variable's name is the path of the field it sets, separated by `__`, with
    /// array indexes as numbers: `SUPERSOCKET__LISTENERS__0__ADDRESS=0.0.0.0:4041`. Names are
    /// case-insensitive, and the order of the variables does not matter. Values are converted to
    /// the type of their field, so `SUPERSOCKET__NAME=8080` is a string and
    /// `SUPERSOCKET__CLOSE_TIMEOUT=5` is five seconds. The loaded options are validated.
    pub fn load_with_env(
        path: impl AsRef<Path>,
        prefix: &str,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let mut value = parse_value(path, &read_file(path)?)?;
        apply_env(&mut value, &env_overrides(prefix, vars)?)?;
        let options: Self = serde_json::from_value(value)
            .map_err(|error| ConfigError::Invalid(error.to_string()))?;
        options.validated()
    }

    /// Parses and validates options from TOML text.
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let options: Self =
            toml::from_str(text).map_err(|error| ConfigError::Invalid(error.to_string()))?;
        options.validated()
    }

    fn validated(self) -> Result<Self, ConfigError> {
        self.validate()
            .map_err(|error| ConfigError::Invalid(error.to_string()))?;
        Ok(self)
    }
}

/// The effective configuration of one named instance, editable with
/// [`ServerHost::update`](crate::ServerHost::update).
#[derive(Debug, Clone, PartialEq)]
pub struct ServerConfig {
    /// The type registered with [`Bootstrap::register`](crate::Bootstrap::register).
    pub server_type: String,
    /// The instance name, listeners and connection settings.
    pub options: ServerOptions,
}

/// A stable filename and the overrides captured when loading the host.
pub(crate) struct ConfigSource {
    path: PathBuf,
    overrides: Vec<EnvOverride>,
}

impl ConfigSource {
    pub(crate) fn new(
        path: &Path,
        prefix: &str,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ConfigError> {
        // Resolve the working directory once but follow symlinks anew on each read.
        let path = std::path::absolute(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Ok(Self {
            path,
            overrides: env_overrides(prefix, vars)?,
        })
    }

    pub(crate) fn read(&self) -> Result<String, ConfigError> {
        read_file(&self.path)
    }

    pub(crate) fn parse(&self, text: &str) -> Result<Vec<ServerConfig>, ConfigError> {
        let mut value = parse_value(&self.path, text)?;

        // Never synthesize a missing list from overrides while the file is being written.
        if value.get("servers").is_some_and(Value::is_array) {
            apply_env(&mut value, &self.overrides)?;
        }

        parse_servers(value)
    }
}

fn parse_servers(value: Value) -> Result<Vec<ServerConfig>, ConfigError> {
    let Value::Object(mut root) = value else {
        return Err(ConfigError::Invalid(
            "expected an object containing `servers`".into(),
        ));
    };
    let Some(Value::Array(entries)) = root.remove("servers") else {
        return Err(ConfigError::Invalid("expected a `servers` array".into()));
    };
    if let Some(field) = root.keys().next() {
        return Err(ConfigError::Invalid(format!("unknown field `{field}`")));
    }

    let mut names = HashSet::new();
    let mut servers = Vec::with_capacity(entries.len());
    for (index, entry) in entries.into_iter().enumerate() {
        let invalid = |reason: &str| ConfigError::Invalid(format!("servers[{index}]: {reason}"));
        let Value::Object(mut fields) = entry else {
            return Err(invalid("expected a server object"));
        };

        // Remove the type selector so ServerOptions can still reject unknown fields.
        let server_type = fields
            .remove("server_type")
            .and_then(|value| crate::lenient::string(value).ok())
            .filter(|key| !key.trim().is_empty())
            .ok_or_else(|| invalid("expected a non-empty `server_type`"))?;
        if !fields.contains_key("name") {
            return Err(invalid("missing `name`"));
        }

        let options: ServerOptions = serde_json::from_value(Value::Object(fields))
            .map_err(|error| invalid(&error.to_string()))?;
        if options.name.trim().is_empty() {
            return Err(invalid("`name` cannot be blank"));
        }

        if !names.insert(options.name.clone()) {
            return Err(invalid(&format!(
                "duplicate server name `{}`",
                options.name
            )));
        }

        options
            .validate()
            .map_err(|error| invalid(&error.to_string()))?;
        servers.push(ServerConfig {
            server_type,
            options,
        });
    }

    Ok(servers)
}

fn read_file(path: &Path) -> Result<String, ConfigError> {
    std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_owned(),
        source,
    })
}

fn parse_value(path: &Path, text: &str) -> Result<Value, ConfigError> {
    let parse_error = |message: String| ConfigError::Parse {
        path: path.to_owned(),
        message,
    };
    match path.extension().and_then(|extension| extension.to_str()) {
        Some("toml") => toml::from_str(text).map_err(|error| parse_error(error.to_string())),
        Some("json") => serde_json::from_str(text).map_err(|error| parse_error(error.to_string())),
        _ => Err(ConfigError::UnsupportedFormat(path.to_owned())),
    }
}

/// Keeps the variables whose name and value are valid UTF-8. A variable with the prefix whose
/// value is not UTF-8 is an error; other variables are none of our business.
pub(crate) fn utf8_env_vars(
    prefix: &str,
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> Result<Vec<(String, String)>, ConfigError> {
    let prefix = format!("{}__", prefix.to_ascii_uppercase());
    let mut utf8 = Vec::new();
    for (name, value) in vars {
        let Ok(name) = name.into_string() else {
            continue;
        };
        match value.into_string() {
            Ok(value) => utf8.push((name, value)),
            Err(_) if name.to_ascii_uppercase().starts_with(&prefix) => {
                return Err(ConfigError::Env {
                    name,
                    message: "the value is not valid UTF-8".into(),
                });
            }
            Err(_) => {}
        }
    }
    Ok(utf8)
}

struct EnvOverride {
    name: String,
    segments: Vec<String>,
    value: Value,
}

fn env_overrides(
    prefix: &str,
    vars: impl IntoIterator<Item = (String, String)>,
) -> Result<Vec<EnvOverride>, ConfigError> {
    let prefix = format!("{}__", prefix.to_ascii_uppercase());
    let mut overrides = Vec::new();
    for (name, raw) in vars {
        let Some(path) = name
            .to_ascii_uppercase()
            .strip_prefix(&prefix)
            .map(str::to_ascii_lowercase)
        else {
            continue;
        };
        let segments: Vec<String> = path.split("__").map(str::to_owned).collect();
        if segments.iter().any(|segment| segment.is_empty()) {
            return Err(ConfigError::Env {
                name,
                message: "empty path segment".into(),
            });
        }
        overrides.push(EnvOverride {
            name,
            segments,
            value: parse_env_value(&raw),
        });
    }

    // The environment lists variables in no particular order, but array items must be created in
    // index order, so sort by path with indexes compared as numbers.
    overrides.sort_by(|left, right| compare_paths(&left.segments, &right.segments));
    Ok(overrides)
}

fn apply_env(root: &mut Value, overrides: &[EnvOverride]) -> Result<(), ConfigError> {
    for entry in overrides {
        set_path(root, &entry.segments, entry.value.clone()).map_err(|message| {
            ConfigError::Env {
                name: entry.name.clone(),
                message,
            }
        })?;
    }

    Ok(())
}

fn compare_paths(left: &[String], right: &[String]) -> Ordering {
    for (left, right) in left.iter().zip(right) {
        let order = match (left.parse::<usize>(), right.parse::<usize>()) {
            (Ok(left), Ok(right)) => left.cmp(&right),
            _ => left.cmp(right),
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    left.len().cmp(&right.len())
}

fn parse_env_value(raw: &str) -> Value {
    #[derive(serde::Deserialize)]
    struct Wrapper {
        value: Value,
    }
    toml::from_str::<Wrapper>(&format!("value = {raw}"))
        .map(|wrapper| wrapper.value)
        .unwrap_or_else(|_| Value::String(raw.to_owned()))
}

fn set_path(node: &mut Value, segments: &[String], value: Value) -> Result<(), String> {
    let (first, rest) = segments.split_first().expect("the path is not empty");
    let child = if let Ok(index) = first.parse::<usize>() {
        let Value::Array(items) = node else {
            return Err(format!(
                "index {index} used on a value that is not an array"
            ));
        };
        if index > items.len() {
            return Err(format!(
                "index {index} skips items, the array has {}",
                items.len()
            ));
        }
        if index == items.len() {
            items.push(Value::Null);
        }
        &mut items[index]
    } else {
        if node.is_null() {
            *node = Value::Object(Default::default());
        }
        let Value::Object(map) = node else {
            return Err(format!(
                "field `{first}` set on a value that is not a table"
            ));
        };
        map.entry(first.to_owned()).or_insert(Value::Null)
    };
    if rest.is_empty() {
        *child = value;
        return Ok(());
    }
    if child.is_null() && rest[0].parse::<usize>().is_ok() {
        *child = Value::Array(Vec::new());
    }
    set_path(child, rest, value)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::PackageHandling;

    const TOML: &str = r#"
        name = "test"
        package_handling_timeout = "10s"
        idle_session_timeout = "5m"
        package_handling = { concurrent = { max_in_flight = 8 } }

        [[listeners]]
        address = "127.0.0.1:4040"
        no_delay = false
    "#;

    fn write_temp(name: &str, text: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("supersocket-{}-{name}", std::process::id()));
        std::fs::write(&path, text).unwrap();
        path
    }

    fn load_servers(
        path: &Path,
        prefix: &str,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Vec<ServerConfig>, ConfigError> {
        let source = ConfigSource::new(path, prefix, vars)?;
        source.parse(&source.read()?)
    }

    #[test]
    fn loads_named_servers_in_order_after_overrides() {
        let path = write_temp(
            "servers.toml",
            r#"
                [[servers]]
                name = "first"
                server_type = "echo"
                package_handling_timeout = "2m"

                [[servers.listeners]]
                address = "127.0.0.1:4040"

                [[servers]]
                name = "second"
                server_type = "echo"
            "#,
        );
        let vars = [
            ("APP__SERVERS__0__LISTENERS__0__ADDRESS", "127.0.0.1:0"),
            ("APP__SERVERS__1__NAME", "123"),
            ("APP__SERVERS__2__SERVER_TYPE", "456"),
            ("APP__SERVERS__2__NAME", "third"),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned()));

        let servers = load_servers(&path, "APP", vars).unwrap();
        std::fs::remove_file(path).unwrap();

        assert_eq!(servers.len(), 3);
        assert_eq!(servers[0].options.name, "first");
        assert_eq!(servers[0].options.listeners[0].address, "127.0.0.1:0");
        assert_eq!(
            servers[0].options.package_handling_timeout,
            Duration::from_secs(120)
        );
        assert_eq!(servers[1].options.name, "123");
        assert_eq!(servers[1].server_type, "echo");
        assert_eq!(servers[2].server_type, "456");
    }

    #[test]
    fn loads_named_servers_from_json() {
        let path = write_temp(
            "servers.json",
            r#"{"servers":[{"name":"one","server_type":"echo","max_connections":"7"}]}"#,
        );

        let servers = load_servers(&path, "APP", []).unwrap();
        std::fs::remove_file(path).unwrap();

        assert_eq!(servers[0].server_type, "echo");
        assert_eq!(servers[0].options.max_connections, Some(7));
    }

    #[test]
    fn named_servers_preserve_file_error_kinds() {
        let invalid = write_temp("broken-servers.toml", "[[servers]");
        let unsupported = write_temp("servers.xml", "");

        let parse_error = load_servers(&invalid, "APP", []);
        let format_error = load_servers(&unsupported, "APP", []);
        std::fs::remove_file(&invalid).unwrap();
        std::fs::remove_file(&unsupported).unwrap();
        let read_error = load_servers(&invalid, "APP", []);

        assert!(matches!(parse_error, Err(ConfigError::Parse { path, .. }) if path == invalid));
        assert!(
            matches!(format_error, Err(ConfigError::UnsupportedFormat(path)) if path == unsupported)
        );
        assert!(matches!(read_error, Err(ConfigError::Read { path, .. }) if path == invalid));
    }

    #[test]
    fn source_reloads_replaced_files_and_reapplies_matching_overrides() {
        let path = write_temp(
            "replace.json",
            r#"{"servers":[{"name":"first","server_type":"echo"}]}"#,
        );
        let vars = [
            ("aPp__Servers__0__Max_Connections".into(), "7".into()),
            ("OTHER__SERVERS__0__NAME".into(), "ignored".into()),
        ];
        let source = ConfigSource::new(&path, "app", vars).unwrap();

        let initial = source.parse(&source.read().unwrap()).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(source.read().is_err());
        std::fs::write(
            &path,
            r#"{"servers":[{"name":"next","server_type":"echo","max_connections":1}]}"#,
        )
        .unwrap();
        let updated = source.parse(&source.read().unwrap()).unwrap();
        std::fs::remove_file(path).unwrap();

        assert_eq!(source.overrides.len(), 1);
        assert_eq!(initial[0].options.name, "first");
        assert_eq!(updated[0].options.name, "next");
        assert_eq!(initial[0].options.max_connections, Some(7));
        assert_eq!(updated[0].options.max_connections, Some(7));
    }

    #[test]
    fn overrides_cannot_turn_a_truncated_file_into_a_replacement() {
        let vars = [
            ("APP__SERVERS__0__NAME".into(), "only".into()),
            ("APP__SERVERS__0__SERVER_TYPE".into(), "echo".into()),
        ];
        let source = ConfigSource::new(Path::new("servers.toml"), "APP", vars).unwrap();

        assert!(source.path.is_absolute());
        assert!(source.parse("").is_err());
        assert!(source.parse("servers = []").is_ok());
    }

    #[test]
    fn only_an_explicit_empty_array_clears_servers() {
        for (file, text) in [
            ("clear.toml", "servers = []"),
            ("clear.json", r#"{"servers":[]}"#),
        ] {
            let path = write_temp(file, text);

            let servers = load_servers(&path, "APP", []);
            std::fs::write(&path, "").unwrap();
            let truncated = load_servers(&path, "APP", []);
            std::fs::remove_file(path).unwrap();

            assert!(servers.unwrap().is_empty());
            assert!(truncated.is_err());
        }
    }

    #[test]
    fn rejects_invalid_server_lists_and_identifies_invalid_entries() {
        for (json, detail) in [
            (r#"[[{"name":"one","server_type":"echo"}]]"#, "servers"),
            (r#"{}"#, "servers"),
            (r#"{"servers":{}}"#, "servers"),
            (
                r#"{"servers":[{"name":"one","server_type":"echo"}],"typo":1}"#,
                "typo",
            ),
            (r#"{"servers":[false]}"#, "servers[0]"),
            (r#"{"servers":[{"server_type":"echo"}]}"#, "name"),
            (r#"{"servers":[{"name":" ","server_type":"echo"}]}"#, "name"),
            (r#"{"servers":[{"name":"one"}]}"#, "server_type"),
            (
                r#"{"servers":[{"name":"one","server_type":{}}]}"#,
                "server_type",
            ),
            (
                r#"{"servers":[{"name":"one","server_type":"  "}]}"#,
                "server_type",
            ),
            (
                r#"{"servers":[{"name":"one","server_type":"echo","typo":1}]}"#,
                "typo",
            ),
            (
                r#"{"servers":[{"name":"one","server_type":"echo","max_connections":0}]}"#,
                "max_connections",
            ),
            (
                r#"{"servers":[{"name":"one","server_type":"a"},{"name":"one","server_type":"b"}]}"#,
                "one",
            ),
        ] {
            let path = write_temp("invalid-servers.json", json);

            let result = load_servers(&path, "APP", []);
            std::fs::remove_file(path).unwrap();

            assert!(
                matches!(result, Err(ConfigError::Invalid(message)) if message.contains(detail)),
                "{json}: expected an error mentioning {detail}"
            );
        }
    }

    #[test]
    fn parses_toml_with_defaults_for_missing_fields() {
        let options = ServerOptions::from_toml_str(TOML).unwrap();
        assert_eq!(options.name, "test");
        assert_eq!(options.package_handling_timeout, Duration::from_secs(10));
        assert_eq!(options.idle_session_timeout, Some(Duration::from_secs(300)));
        assert_eq!(
            options.package_handling,
            PackageHandling::Concurrent { max_in_flight: 8 }
        );
        assert_eq!(options.listeners[0].address, "127.0.0.1:4040");
        assert!(!options.listeners[0].no_delay);
        assert_eq!(options.listeners[0].backlog, 1024);
        assert!(!options.listeners[0].reuse_port);
        assert_eq!(
            options.max_package_length,
            ServerOptions::default().max_package_length
        );
    }

    #[test]
    fn timeouts_must_fit_the_clock_even_when_the_duration_parses() {
        for field in [
            "handshake_timeout",
            "package_handling_timeout",
            "close_timeout",
            "send_timeout",
            "idle_session_timeout",
            "clear_idle_session_interval",
        ] {
            let text = format!(r#"{field} = "18446744073709551615s""#);

            let result = ServerOptions::from_toml_str(&text);

            assert!(
                matches!(result, Err(ConfigError::Invalid(message)) if message.contains(field)),
                "{field}"
            );
        }
    }

    #[test]
    fn text_duration_overflow_is_rejected_and_compound_units_round_trip() {
        for field in ["package_handling_timeout", "send_timeout"] {
            let text = format!(r#"{field} = "18446744073709551615s 1000000000ns""#);
            assert!(matches!(
                ServerOptions::from_toml_str(&text),
                Err(ConfigError::Invalid(_))
            ));
        }

        let options = ServerOptions::from_toml_str(
            r#"
                package_handling_timeout = "1h 2m 3.5s"
                send_timeout = "2ms 3us 4ns"
            "#,
        )
        .unwrap();
        let json = serde_json::to_value(&options).unwrap();

        assert_eq!(
            options.package_handling_timeout,
            Duration::from_millis(3_723_500)
        );
        assert_eq!(options.send_timeout, Some(Duration::from_nanos(2_003_004)));
        assert_eq!(json["package_handling_timeout"], "1h 2m 3s 500ms");
        assert_eq!(json["send_timeout"], "2ms 3us 4ns");
    }

    #[test]
    fn oversized_float_durations_are_errors_instead_of_panics() {
        for field in ["package_handling_timeout", "send_timeout"] {
            let text = format!("{field} = 1e100");
            assert!(matches!(
                ServerOptions::from_toml_str(&text),
                Err(ConfigError::Invalid(_))
            ));
        }
        let options = ServerOptions::from_toml_str("send_timeout = 0.125").unwrap();
        assert_eq!(options.send_timeout, Some(Duration::from_millis(125)));
    }

    #[cfg(unix)]
    #[test]
    fn listeners_may_name_a_unix_socket_path() {
        let options =
            ServerOptions::from_toml_str("[[listeners]]\npath = \"/tmp/app.sock\"").unwrap();
        assert_eq!(
            options.listeners[0].path.as_deref(),
            Some(Path::new("/tmp/app.sock"))
        );
        assert!(options.listeners[0].address.is_empty());
        // One or the other, and at least one.
        assert!(
            ServerOptions::from_toml_str(
                "[[listeners]]\naddress = \"0.0.0.0:1\"\npath = \"/tmp/app.sock\""
            )
            .is_err()
        );
        assert!(ServerOptions::from_toml_str("[[listeners]]\nno_delay = true").is_err());
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(ServerOptions::from_toml_str("nmae = \"typo\"").is_err());
    }

    #[test]
    fn reads_connection_settings_of_listeners() {
        let options = ServerOptions::from_toml_str(
            r#"
            [[listeners]]
            address = "0.0.0.0:4040"
            proxy_protocol = true
            keepalive = "1m"
            socket_receive_buffer_size = 262144
            socket_send_buffer_size = "131072"
            reuse_port = "true"

            [listeners.tls]
            cert = "cert.pem"
            key = "key.pem"
            client_ca = "clients.pem"
            client_auth_optional = "true"
            "#,
        )
        .unwrap();
        let listener = &options.listeners[0];
        assert!(listener.proxy_protocol);
        assert_eq!(listener.keepalive, Some(Duration::from_secs(60)));
        assert_eq!(listener.socket_receive_buffer_size, Some(262_144));
        assert_eq!(listener.socket_send_buffer_size, Some(131_072));
        assert!(listener.reuse_port);
        let tls = listener.tls.as_ref().unwrap();
        assert_eq!(tls.client_ca.as_deref(), Some(Path::new("clients.pem")));
        assert!(tls.client_auth_optional);

        let zero = "[[listeners]]\naddress = \"0.0.0.0:4040\"\nkeepalive = \"0s\"";
        assert!(matches!(
            ServerOptions::from_toml_str(zero),
            Err(ConfigError::Invalid(_))
        ));
    }

    #[test]
    fn environment_overrides_file_values() {
        let path = write_temp("env.toml", TOML);
        let vars = [
            ("SUPERSOCKET__NAME", "from-env"),
            ("SUPERSOCKET__MAX_PACKAGE_LENGTH", "2048"),
            ("SUPERSOCKET__SEND_TIMEOUT", "3s"),
            ("SUPERSOCKET__LISTENERS__0__NO_DELAY", "true"),
            ("SUPERSOCKET__LISTENERS__0__REUSE_PORT", "true"),
            ("SUPERSOCKET__LISTENERS__1__ADDRESS", "0.0.0.0:4041"),
            ("OTHER__NAME", "ignored"),
        ]
        .map(|(name, value)| (name.to_owned(), value.to_owned()));
        let options = ServerOptions::load_with_env(&path, "SUPERSOCKET", vars).unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(options.name, "from-env");
        assert_eq!(options.max_package_length, 2048);
        assert_eq!(options.send_timeout, Some(Duration::from_secs(3)));
        assert!(options.listeners[0].no_delay);
        assert!(options.listeners[0].reuse_port);
        assert!(!options.listeners[1].reuse_port);
        assert_eq!(options.listeners[1].address, "0.0.0.0:4041");
    }

    #[test]
    fn loads_json() {
        let path = write_temp(
            "options.json",
            r#"{"name": "json", "listeners": [{"address": "[::1]:0", "reuse_port": true}]}"#,
        );
        let options = ServerOptions::load_with_env(&path, "SUPERSOCKET", []).unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(options.name, "json");
        assert_eq!(options.listeners[0].address, "[::1]:0");
        assert!(options.listeners[0].reuse_port);
    }

    #[test]
    fn reports_bad_overrides() {
        let path = write_temp("bad.toml", TOML);
        let vars = [(
            "SUPERSOCKET__LISTENERS__5__ADDRESS".to_owned(),
            "x".to_owned(),
        )];
        let error = ServerOptions::load_with_env(&path, "SUPERSOCKET", vars).unwrap_err();
        std::fs::remove_file(path).unwrap();
        assert!(matches!(error, ConfigError::Env { .. }), "{error}");
    }

    fn load_with(file: &str, vars: &[(&str, &str)]) -> Result<ServerOptions, ConfigError> {
        let path = write_temp(file, "");
        let vars = vars
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()));
        let result = ServerOptions::load_with_env(&path, "SUPERSOCKET", vars);
        std::fs::remove_file(path).unwrap();
        result
    }

    #[test]
    fn array_overrides_do_not_depend_on_environment_order() {
        let names: Vec<String> = (0..=10)
            .rev()
            .map(|index| format!("SUPERSOCKET__LISTENERS__{index}__ADDRESS"))
            .collect();
        let vars: Vec<(&str, &str)> = names
            .iter()
            .map(|name| (name.as_str(), "127.0.0.1:0"))
            .collect();
        let options = load_with("order.toml", &vars).unwrap();
        assert_eq!(options.listeners.len(), 11);
    }

    #[test]
    fn override_values_take_the_type_of_their_field() {
        let options = load_with(
            "types.toml",
            &[
                ("SUPERSOCKET__NAME", "8080"),
                ("SUPERSOCKET__CLOSE_TIMEOUT", "5"),
                ("SUPERSOCKET__SEND_BUFFER_LIMIT", "\"1024\""),
                (
                    "SUPERSOCKET__PACKAGE_HANDLING__CONCURRENT__MAX_IN_FLIGHT",
                    "8",
                ),
                ("SUPERSOCKET__LISTENERS__0__ADDRESS", "127.0.0.1:0"),
                ("SUPERSOCKET__LISTENERS__0__NO_DELAY", "\"false\""),
            ],
        )
        .unwrap();
        assert_eq!(options.name, "8080");
        assert_eq!(options.close_timeout, Duration::from_secs(5));
        assert_eq!(options.send_buffer_limit, 1024);
        assert_eq!(
            options.package_handling,
            PackageHandling::Concurrent { max_in_flight: 8 }
        );
        assert!(!options.listeners[0].no_delay);
    }

    #[test]
    fn invalid_values_are_rejected_when_loading() {
        let error = load_with(
            "invalid.toml",
            &[
                ("SUPERSOCKET__IDLE_SESSION_TIMEOUT", "1m"),
                ("SUPERSOCKET__CLEAR_IDLE_SESSION_INTERVAL", "0s"),
            ],
        )
        .unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_variables_are_skipped_unless_they_are_overrides() {
        use std::os::unix::ffi::OsStringExt;

        let invalid = || OsString::from_vec(vec![0xff, 0xfe]);
        let vars = utf8_env_vars(
            "SUPERSOCKET",
            [
                (OsString::from("OTHER"), invalid()),
                (invalid(), OsString::from("value")),
                (OsString::from("SUPERSOCKET__NAME"), OsString::from("ok")),
            ],
        )
        .unwrap();
        assert_eq!(vars, [("SUPERSOCKET__NAME".to_owned(), "ok".to_owned())]);

        let error = utf8_env_vars(
            "SUPERSOCKET",
            [(OsString::from("SUPERSOCKET__NAME"), invalid())],
        );
        assert!(matches!(error, Err(ConfigError::Env { .. })));
    }
}
