// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! File-based configuration provider.

use super::error::ConfigurationError;
use super::traits::{ConfigProvider, ConfigurationType};
use figment::{
    Figment, Provider,
    providers::{Data, Format, Toml},
};
use std::{env, path::Path};
use tracing::{error, info, warn};

pub const DISPLAY_CONFIG_ENV: &str = "IGGY_DISPLAY_CONFIG";

/// What took over from a config key that no longer exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelocatedTarget {
    /// The setting is now the named per-topic option, set on `CreateTopic`.
    TopicOption(&'static str),
    /// The setting moved to the named config path.
    MovedTo(&'static str),
    /// The setting or table was removed, with no replacement.
    Removed,
    /// Removed, and another setting now decides the value. The text names it.
    Superseded(&'static str),
}

/// A config key that no longer exists, and what took over from it.
///
/// Reject obsolete keys explicitly, including environment variables that the
/// typed provider would otherwise ignore. These entries are rejection rules,
/// never accepted mappings or compatibility aliases.
#[derive(Debug, Clone, Copy)]
pub struct RelocatedKey {
    /// Dotted config path, for example `system.segment.size`. A deleted table
    /// matches everything nested under it as well.
    pub path: &'static str,
    /// The replacement location, or an explicit removal with no alias.
    pub replacement: RelocatedTarget,
}

impl RelocatedKey {
    /// Sentence telling the operator where the setting went.
    fn guidance(&self) -> String {
        match self.replacement {
            RelocatedTarget::TopicOption(option) => {
                format!("it is now the per-topic '{option}' option, set on CreateTopic")
            }
            RelocatedTarget::MovedTo(path) => format!("move this setting to '{path}'"),
            RelocatedTarget::Removed => "this setting or table was removed".to_string(),
            RelocatedTarget::Superseded(successor) => successor.to_string(),
        }
    }
}

/// File-based configuration provider that combines file, default, and environment configurations.
pub struct FileConfigProvider<P> {
    file_path: String,
    default_config: Option<Data<Toml>>,
    env_provider: P,
    display_config: bool,
    env_prefix: &'static str,
    relocated_keys: &'static [RelocatedKey],
    known_env_names: Option<Vec<&'static str>>,
    allowed_env_prefixes: &'static [&'static str],
    strict_env_prefixes: &'static [&'static str],
    file_only_keys: &'static [&'static str],
}

impl<P: Provider> FileConfigProvider<P> {
    /// Create a new file configuration provider.
    ///
    /// # Arguments
    /// * `file_path` - Path to the configuration file
    /// * `env_provider` - Environment variable provider
    /// * `display_config` - Whether to display the loaded configuration
    /// * `default_config` - Optional default configuration data
    pub const fn new(
        file_path: String,
        env_provider: P,
        display_config: bool,
        default_config: Option<Data<Toml>>,
    ) -> Self {
        Self {
            file_path,
            env_provider,
            default_config,
            display_config,
            env_prefix: "",
            relocated_keys: &[],
            known_env_names: None,
            allowed_env_prefixes: &[],
            strict_env_prefixes: &[],
            file_only_keys: &[],
        }
    }

    /// Refuse to load when any of `keys` is still set, in the config file or in
    /// the environment.
    ///
    /// `env_prefix` is the prefix this config's env provider reads, used to
    /// derive the variable name for each path. The table is per-config on
    /// purpose: a server key left over in a shared container environment must
    /// not stop the connectors runtime or the MCP server from booting.
    #[must_use]
    pub const fn with_relocated_keys(
        mut self,
        env_prefix: &'static str,
        keys: &'static [RelocatedKey],
    ) -> Self {
        self.env_prefix = env_prefix;
        self.relocated_keys = keys;
        self
    }

    /// Check every env var that starts with the prefix of
    /// [`Self::with_relocated_keys`] against `names`, the full list this
    /// config reads. A debug build refuses to load on a name outside the
    /// list. A release build prints a warning and goes on, unless
    /// [`Self::with_strict_env_prefixes`] covers the name.
    #[must_use]
    pub fn with_known_env_names(mut self, names: Vec<&'static str>) -> Self {
        self.known_env_names = Some(names);
        self
    }

    /// Exempt env vars that start with one of `prefixes` from the check of
    /// [`Self::with_known_env_names`], for names that other code reads.
    #[must_use]
    pub const fn with_allowed_env_prefixes(mut self, prefixes: &'static [&'static str]) -> Self {
        self.allowed_env_prefixes = prefixes;
        self
    }

    /// Refuse to load, in release builds too, on an env var that starts with
    /// one of `prefixes` and that [`Self::with_known_env_names`] does not list.
    /// For sections where an ignored setting would leave out an access
    /// restriction.
    #[must_use]
    pub const fn with_strict_env_prefixes(mut self, prefixes: &'static [&'static str]) -> Self {
        self.strict_env_prefixes = prefixes;
        self
    }

    /// Name the config `keys` that have no env var, so the refusal of a
    /// variable for one says where to set it. "Unset it" alone would lead an
    /// operator to boot without the setting.
    #[must_use]
    pub const fn with_file_only_keys(mut self, keys: &'static [&'static str]) -> Self {
        self.file_only_keys = keys;
        self
    }

    /// Why an unknown env var stops the load and what to do, `None` when it is
    /// only ignored.
    pub(crate) fn refusal_of_unknown_env_name(
        &self,
        name: &str,
        debug_build: bool,
    ) -> Option<String> {
        let is_strict = self
            .strict_env_prefixes
            .iter()
            .any(|prefix| name.starts_with(prefix));
        if !debug_build && !is_strict {
            return None;
        }
        let file_only_key = self
            .file_only_keys
            .iter()
            .find(|key| names_key(name, &env_name_of_path(self.env_prefix, key)));
        Some(file_only_key.map_or_else(
            || "Unset it to boot.".to_owned(),
            |key| {
                format!(
                    "'{key}' can only be set in the config file. Set it there, then unset the \
                     variable to boot."
                )
            },
        ))
    }

    /// Debug builds refuse to boot on an unknown name, so CI and local runs
    /// catch a stray or misspelled variable. Release builds warn and ignore it,
    /// unless [`Self::with_strict_env_prefixes`] covers it.
    fn check_unknown_env_names(&self) -> Result<(), ConfigurationError> {
        let Some(known) = &self.known_env_names else {
            return Ok(());
        };
        let unknown = unknown_env_names(
            env::vars_os().filter_map(|(name, _)| name.into_string().ok()),
            self.env_prefix,
            known,
            self.allowed_env_prefixes,
        );
        if unknown.is_empty() {
            return Ok(());
        }
        // Config load runs before the logger is configured, so a `warn!` record
        // can be filtered by `RUST_LOG` or lost when boot fails before `late_init`.
        let mut refused = false;
        for name in &unknown {
            let refusal = self.refusal_of_unknown_env_name(name, cfg!(debug_assertions));
            refused |= refusal.is_some();
            let remedy = refusal.as_deref().unwrap_or("It will be ignored.");
            eprintln!("Unknown configuration environment variable '{name}'. {remedy}");
        }
        if refused {
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    fn reject_relocated_keys(&self) -> Result<(), ConfigurationError> {
        if self.relocated_keys.is_empty() {
            return Ok(());
        }
        let file = file_exists(&self.file_path).then(|| Figment::from(Toml::file(&self.file_path)));
        let env_names = env::vars_os().filter_map(|(name, _)| name.into_string().ok());
        let mut found = false;

        for key in self.relocated_keys {
            if file
                .as_ref()
                .is_some_and(|file| file.find_value(key.path).is_ok())
            {
                found = true;
                eprintln!(
                    "Config key '{}' no longer exists; {}. Remove the key to boot.",
                    key.path,
                    key.guidance()
                );
            }
        }
        for (name, key) in relocated_env_vars(env_names, self.env_prefix, self.relocated_keys) {
            found = true;
            eprintln!(
                "Environment variable '{name}' sets config key '{}', which no longer exists; {}. \
                 Unset it to boot.",
                key.path,
                key.guidance()
            );
        }

        if found {
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }
}

impl<P: Provider + Clone> ConfigProvider for FileConfigProvider<P> {
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "keeps the file and env reads at the first poll instead of at the call, which callers outside this workspace may depend on"
    )]
    #[expect(
        clippy::future_not_send,
        reason = "the public impl does not bound `P` by `Sync`, and adding the bound would change a public signature"
    )]
    async fn load_config<T: ConfigurationType>(&self) -> Result<T, ConfigurationError> {
        info!("Loading config from path: '{}'...", self.file_path);

        // Both sources are checked before either is merged: the env provider
        // below is just as silent about a key no field reads, and the
        // pure-env container never touches the file branch at all.
        self.reject_relocated_keys()?;
        self.check_unknown_env_names()?;

        // Start with the default configuration if provided
        let mut config_builder = Figment::new();
        let has_default = self.default_config.is_some();
        if let Some(default) = &self.default_config {
            config_builder = config_builder.merge(default);
        } else {
            warn!("No default configuration provided.");
        }

        // If the config file exists, merge it into the configuration
        if file_exists(&self.file_path) {
            info!("Found configuration file at path: '{}'.", self.file_path);
            config_builder = config_builder.merge(Toml::file(&self.file_path));
        } else {
            warn!(
                "Configuration file not found at path: '{}'.",
                self.file_path
            );
            if has_default {
                info!(
                    "Using default configuration embedded into server, as no config file was found."
                );
            }
        }

        // Merge environment variables into the configuration
        config_builder = config_builder.merge(self.env_provider.clone());

        // Finally, attempt to extract the final configuration
        let config_result: Result<T, figment::Error> = config_builder.extract();

        match config_result {
            Ok(config) => {
                info!("Config loaded successfully.");
                let display_config = env::var(DISPLAY_CONFIG_ENV)
                    .map_or(self.display_config, |val| {
                        val == "1" || val.to_lowercase() == "true"
                    });
                if display_config {
                    info!("Using Config: {config}");
                }
                Ok(config)
            }
            Err(e) => {
                error!("Failed to load config: {e}");
                Err(ConfigurationError::CannotLoadConfiguration)
            }
        }
    }
}

/// Pair every name in `names` that addresses a relocated key with that key.
///
/// A key's variable name is its path uppercased with dots turned into
/// underscores, matching what `#[derive(ConfigEnv)]` generates. A deleted table
/// also matches its children, so `system.message_deduplication` catches
/// `IGGY_SYSTEM_MESSAGE_DEDUPLICATION_ENABLED`.
fn relocated_env_vars<'keys>(
    names: impl Iterator<Item = String>,
    prefix: &str,
    keys: &'keys [RelocatedKey],
) -> Vec<(String, &'keys RelocatedKey)> {
    let mut derived: Vec<(String, &RelocatedKey)> = keys
        .iter()
        .map(|key| (env_name_of_path(prefix, key.path), key))
        .collect();

    derived.sort_unstable_by_key(|(name, _)| std::cmp::Reverse(name.len()));
    let mut found = Vec::new();
    for name in names {
        for (env_name, key) in &derived {
            if names_key(&name, env_name) {
                found.push((name, *key));
                break;
            }
        }
    }
    found
}

/// The variable that `#[derive(ConfigEnv)]` generates for a config path.
fn env_name_of_path(prefix: &str, path: &str) -> String {
    format!("{prefix}{}", path.replace('.', "_").to_uppercase())
}

/// Whether the variable `name` addresses the key of `env_name` or its child.
fn names_key(name: &str, env_name: &str) -> bool {
    name.strip_prefix(env_name)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('_'))
}

fn unknown_env_names(
    names: impl Iterator<Item = String>,
    prefix: &str,
    known: &[&str],
    allowed_prefixes: &[&str],
) -> Vec<String> {
    names
        .filter(|name| {
            name.starts_with(prefix)
                && !known.contains(&name.as_str())
                && !allowed_prefixes
                    .iter()
                    .any(|allowed| name.starts_with(allowed))
        })
        .collect()
}

fn file_exists<P: AsRef<Path>>(path: P) -> bool {
    let path = path.as_ref();

    if path.is_absolute() {
        return path.is_file();
    }

    let Ok(cwd) = std::env::current_dir() else {
        return false;
    };

    let mut current_dir = cwd.as_path();
    loop {
        let file_path = current_dir.join(path);
        if file_path.is_file() {
            return true;
        }

        current_dir = match current_dir.parent() {
            Some(parent) => parent,
            None => return false,
        };
    }
}

#[cfg(test)]
#[expect(
    unsafe_code,
    reason = "serial_test runs the tests that change the environment alone, so no other thread reads the environment meanwhile"
)]
mod tests {
    use super::*;

    // Intentionally obsolete inputs verify rejection, not compatibility.
    const KEYS: &[RelocatedKey] = &[
        RelocatedKey {
            path: "system.partition.enforce_fsync",
            replacement: RelocatedTarget::TopicOption("durability"),
        },
        RelocatedKey {
            path: "system.message_deduplication",
            replacement: RelocatedTarget::Removed,
        },
    ];

    #[test]
    fn unknown_names_are_rejected_without_rejecting_known_process_settings() {
        let unknown = unknown_env_names(
            names(&[
                "IGGY_ENCRYPTION_UNKNOWN",
                "IGGY_TCP_ADDRESS",
                "IGGY_ROOT_PASSWORD",
                "PATH",
            ])
            .into_iter(),
            "IGGY_",
            &["IGGY_TCP_ADDRESS", "IGGY_ROOT_PASSWORD"],
            &[],
        );
        assert_eq!(unknown, vec!["IGGY_ENCRYPTION_UNKNOWN"]);
    }

    #[test]
    fn moved_settings_name_their_new_location() {
        let key = RelocatedKey {
            path: "system.encryption",
            replacement: RelocatedTarget::MovedTo("encryption"),
        };
        assert_eq!(key.guidance(), "move this setting to 'encryption'");
    }

    #[test]
    fn superseded_settings_name_what_decides_the_value_now() {
        let key = RelocatedKey {
            path: "consumer_group.session_timeout",
            replacement: RelocatedTarget::Superseded(
                "the session timeout is now 1.2 x heartbeat.interval",
            ),
        };
        assert_eq!(
            key.guidance(),
            "the session timeout is now 1.2 x heartbeat.interval"
        );
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn given_env_var_for_relocated_leaf_when_matching_then_should_report_it() {
        let found = relocated_env_vars(
            names(&["IGGY_SYSTEM_PARTITION_ENFORCE_FSYNC"]).into_iter(),
            "IGGY_",
            KEYS,
        );

        assert_eq!(found.len(), 1);
        assert_eq!(found[0].0, "IGGY_SYSTEM_PARTITION_ENFORCE_FSYNC");
        assert_eq!(
            found[0].1.replacement,
            RelocatedTarget::TopicOption("durability")
        );
    }

    #[test]
    fn given_env_var_under_removed_table_when_matching_then_should_report_it() {
        let found = relocated_env_vars(
            names(&["IGGY_SYSTEM_MESSAGE_DEDUPLICATION_ENABLED"]).into_iter(),
            "IGGY_",
            KEYS,
        );

        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.path, "system.message_deduplication");
        assert_eq!(found[0].1.replacement, RelocatedTarget::Removed);
    }

    #[test]
    fn given_live_env_vars_when_matching_then_should_report_none() {
        let found = relocated_env_vars(
            names(&[
                "IGGY_SYSTEM_PARTITION_PATH",
                "IGGY_SYSTEM_PARTITION_ENFORCE_FSYNCHRONIZATION",
                "IGGY_TCP_ADDRESS",
                "RUST_LOG",
            ])
            .into_iter(),
            "IGGY_",
            KEYS,
        );

        assert!(found.is_empty(), "unexpected matches: {found:?}");
    }

    /// The allowlist is exact names but the filter is a bare `IGGY_` prefix, and
    /// `IGGY_` prefixes every sibling binary's namespace. A shared container
    /// environment, a shared `env_file`, or the `.env` that `main.rs` loads
    /// through `dotenvy` before `load_config` runs will refuse server boot.
    #[test]
    fn given_a_sibling_binarys_env_vars_when_rejecting_then_the_server_should_still_boot() {
        let siblings = [
            "IGGY_CONNECTORS_CONFIG_PATH",
            "IGGY_CONNECTORS_STATE_PATH",
            "IGGY_MCP_CONFIG_PATH",
            "IGGY_MCP_TRANSPORT",
            "IGGY_KAFKA_BIND_ADDR",
            "IGGY_HOME",
            "IGGY_USERNAME",
            "IGGY_PASSWORD",
        ];
        let unknown = unknown_env_names(
            names(&siblings).into_iter(),
            "IGGY_",
            &crate::server_config::server::server_process_env_vars().collect::<Vec<_>>(),
            crate::server_config::server::SERVER_ALLOWED_ENV_PREFIXES,
        );
        assert!(
            unknown.is_empty(),
            "the server refuses to boot when its own sibling products' variables are present: {unknown:?}"
        );
    }

    #[test]
    fn given_cli_token_when_checking_then_only_the_exact_name_should_be_allowed() {
        let unknown = server_unknown_env_names(&["IGGY_TOKEN", "IGGY_TOKEN_TYPO"]);

        assert_eq!(unknown, vec!["IGGY_TOKEN_TYPO"]);
    }

    #[test]
    fn given_another_configs_prefix_when_matching_then_should_report_none() {
        let found = relocated_env_vars(
            names(&["IGGY_SYSTEM_PARTITION_ENFORCE_FSYNC"]).into_iter(),
            "IGGY_CONNECTORS_",
            KEYS,
        );

        assert!(found.is_empty(), "unexpected matches: {found:?}");
    }

    /// `main.rs` loads a `.env` through `dotenvy` before `load_config` runs, and
    /// `dotenvy` injects into the process environment that `check_unknown_env_names`
    /// scans with `env::vars_os()`. So the fence does not need a shared container
    /// or a shared `env_file`: a `.env` in the working directory is enough.
    #[test]
    fn given_a_dotenv_with_a_connectors_variable_when_loading_then_the_server_should_boot() {
        let unknown = server_unknown_env_names(&["IGGY_CONNECTORS_CONFIG_PATH"]);

        assert!(
            unknown.is_empty(),
            "a .env naming the connectors runtime's own config path refuses server boot, with no opt-out and a message that names no remedy"
        );
    }

    /// The server reads these variables outside its config, so the boot check
    /// must accept them. Without the `server_process_env_vars()` chain in
    /// `ServerConfig::config_provider`, a debug build refuses to boot.
    #[test]
    fn given_the_server_process_variables_when_checking_then_the_server_should_boot() {
        let process_env_vars =
            crate::server_config::server::server_process_env_vars().collect::<Vec<_>>();
        let unknown = server_unknown_env_names(&process_env_vars);

        assert!(
            unknown.is_empty(),
            "the boot check must accept every variable the server reads outside its config, got: {unknown:?}"
        );
    }

    /// The integration harness forwards every `IGGY_*` variable to the servers
    /// it starts, its own `IGGY_TEST_*` knobs included.
    #[test]
    fn given_test_harness_variables_when_checking_then_the_server_should_boot() {
        let unknown = server_unknown_env_names(&["IGGY_TEST_VERBOSE", "IGGY_TEST_CHAOS_SEED"]);

        assert!(
            unknown.is_empty(),
            "the boot check must accept the test harness knobs, got: {unknown:?}"
        );
    }

    /// Runs the boot check's filter over `candidates` with the real server
    /// wiring, and without reading the ambient environment.
    fn server_unknown_env_names(candidates: &[&str]) -> Vec<String> {
        let provider =
            crate::server_config::server::ServerConfig::config_provider("nonexistent-config.toml");
        let known = provider
            .known_env_names
            .as_ref()
            .expect("the server provider declares its known env names");

        unknown_env_names(
            names(candidates).into_iter(),
            provider.env_prefix,
            known,
            provider.allowed_env_prefixes,
        )
    }

    #[test]
    #[serial_test::serial]
    fn given_an_unknown_env_var_when_checking_then_only_debug_builds_should_refuse() {
        const PREFIX: &str = "IGGY_FILE_PROVIDER_TEST_";
        const UNKNOWN: &str = "IGGY_FILE_PROVIDER_TEST_UNKNOWN";
        // SAFETY: the race is process-wide, not per key: `set_var` is unsound
        // against any concurrent environment access. `serial_test::serial` on
        // this test is what prevents that.
        unsafe { std::env::set_var(UNKNOWN, "1") };

        let provider = FileConfigProvider::new(
            "nonexistent-config.toml".to_string(),
            Toml::string(""),
            false,
            None,
        )
        .with_relocated_keys(PREFIX, &[])
        .with_known_env_names(Vec::new());
        let checked = provider.check_unknown_env_names();

        // SAFETY: paired with the set above.
        unsafe { std::env::remove_var(UNKNOWN) };

        assert_eq!(
            checked.is_err(),
            cfg!(debug_assertions),
            "an unknown variable must refuse boot in debug builds and only warn in release builds"
        );
    }

    #[test]
    fn given_no_relocated_keys_when_rejecting_then_should_accept() {
        let provider = FileConfigProvider::new(
            "nonexistent-config.toml".to_string(),
            Toml::string(""),
            false,
            None,
        );

        assert!(provider.reject_relocated_keys().is_ok());
    }
}
