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

use super::PLUGIN_CONFIG_ENV_SEGMENT;
use super::env_mapping::ConfigEnvMappings;
use super::error::ConfigurationError;
use super::parsing::{parse_env_value, parse_text_list};
use figment::{
    Profile, Provider,
    value::{Dict, Map as FigmentMap, Tag, Value as FigmentValue},
};
use std::{collections::HashSet, env, marker::PhantomData};
use tracing::{info, warn};

const SECRET_MASK: &str = "******";

/// Controls how env var names are resolved during deserialization.
enum EnvNameResolution<'a> {
    /// Use `mapping.env_name` directly (for configs with compile-time prefix)
    Direct,
    /// Prepend runtime prefix to `mapping.env_name` (for plugin configs)
    PrependPrefix(&'a str),
}

/// Controls filtering and messaging for unknown env var warnings.
enum WarningContext<'a> {
    /// Main config: filter runtime env vars and delegated prefixes.
    MainConfig,
    /// Connector config: filter `PLUGIN_CONFIG_` prefix
    ConnectorConfig(&'a str),
}

/// Prefixes for env vars handled by separate providers with runtime prefixes.
/// The main config provider skips these; each sub-provider validates its own vars.
const DELEGATED_ENV_VAR_PREFIXES: &[&str] = &["IGGY_CONNECTORS_SINK_", "IGGY_CONNECTORS_SOURCE_"];

fn is_runtime_env_var(name: &str) -> bool {
    super::CONNECTORS_RUNTIME_ENV_VARS.contains(&name)
        || super::MCP_RUNTIME_ENV_VARS.contains(&name)
}

type ProfileMap = FigmentMap<Profile, Dict>;

/// Type-safe environment variable provider that uses compile-time generated mappings.
///
/// Unlike runtime schema inference providers, this provider uses the `ConfigEnvMappings`
/// trait to directly look up known env var names, eliminating ambiguity in path resolution.
///
/// # Example
/// ```ignore
/// let provider = TypedEnvProvider::<ServerConfig>::new("IGGY_", &["IGGY_ENCRYPTION_KEY"]);
/// ```
#[derive(Debug, Clone)]
pub struct TypedEnvProvider<T: ConfigEnvMappings> {
    prefix: String,
    secret_keys: Vec<String>,
    check_unknown_env_vars: bool,
    _phantom: PhantomData<T>,
}

impl<T: ConfigEnvMappings> TypedEnvProvider<T> {
    /// Create a new typed environment provider.
    ///
    /// # Arguments
    /// * `prefix` - Environment variable prefix to validate against (e.g., "IGGY_")
    /// * `secret_keys` - Environment variable names that should be masked in logs
    #[must_use]
    pub fn new(prefix: &str, secret_keys: &[&str]) -> Self {
        Self {
            prefix: prefix.to_string(),
            secret_keys: secret_keys.iter().map(ToString::to_string).collect(),
            check_unknown_env_vars: true,
            _phantom: PhantomData,
        }
    }

    /// Create a provider with a runtime-determined prefix.
    ///
    /// Use this when the config struct has no prefix attribute (generates relative mappings)
    /// but you need to apply a prefix at runtime.
    ///
    /// # Example
    /// ```ignore
    /// // SinkConfig has no prefix, generates: ENABLED, NAME, PATH
    /// // We prepend "IGGY_CONNECTORS_SINK_POSTGRES_" at runtime
    /// let provider = TypedEnvProvider::<SinkConfig>::with_runtime_prefix(
    ///     "IGGY_CONNECTORS_SINK_POSTGRES_",
    ///     &[]
    /// );
    /// ```
    #[must_use]
    pub fn with_runtime_prefix(prefix: &str, secret_keys: &[&str]) -> Self {
        Self::new(prefix, secret_keys)
    }

    /// Create a provider with default prefix "IGGY_" and no secret keys.
    #[must_use]
    pub fn with_default_prefix() -> Self {
        Self::new("IGGY_", &[])
    }

    /// Create a provider using auto-collected secrets from `#[config_env(secret)]` markers.
    pub fn from_config(prefix: &str) -> Self {
        let secret_keys: Vec<String> = T::secret_env_names()
            .into_iter()
            .map(String::from)
            .collect();
        Self {
            prefix: prefix.to_string(),
            secret_keys,
            check_unknown_env_vars: true,
            _phantom: PhantomData,
        }
    }

    /// Skip the unknown-variable scan in [`Self::deserialize`] and
    /// [`Self::deserialize_with_runtime_prefix`].
    ///
    /// For a loader that checks every name itself: a second check with its
    /// own list would flag names that loader accepts.
    #[must_use]
    pub const fn without_unknown_env_var_check(mut self) -> Self {
        self.check_unknown_env_vars = false;
        self
    }

    /// Deserialize with runtime prefix prepended to each mapping's `env_name`.
    ///
    /// Unlike `deserialize()`, this method prepends `self.prefix` to each mapping's
    /// `env_name`, allowing for dynamic prefix construction at runtime.
    ///
    /// # Errors
    /// None today: a `String` setting keeps its value as written, and any other
    /// value that does not parse as a number, bool or array is kept as a
    /// string. The `Result` is part of the public signature.
    pub fn deserialize_with_runtime_prefix(&self) -> Result<ProfileMap, ConfigurationError> {
        if self.check_unknown_env_vars {
            self.warn_unknown_env_vars_inner(&WarningContext::ConnectorConfig(&self.prefix));
        }
        Ok(self.deserialize_inner(&EnvNameResolution::PrependPrefix(&self.prefix)))
    }

    /// Deserialize environment variables into a configuration profile map.
    ///
    /// This method:
    /// 1. Validates that all env vars with the prefix are known (warns on unknown),
    ///    unless [`Self::without_unknown_env_var_check`] turned that off
    /// 2. Iterates over compile-time generated mappings and applies set values
    ///
    /// # Errors
    /// None today: a `String` setting keeps its value as written, and any other
    /// value that does not parse as a number, bool or array is kept as a
    /// string. The `Result` is part of the public signature.
    pub fn deserialize(&self) -> Result<ProfileMap, ConfigurationError> {
        if self.check_unknown_env_vars {
            self.warn_unknown_env_vars_inner(&WarningContext::MainConfig);
        }
        Ok(self.deserialize_inner(&EnvNameResolution::Direct))
    }

    fn deserialize_inner(&self, resolution: &EnvNameResolution) -> ProfileMap {
        let mut root_dict = Dict::new();

        for mapping in T::env_mappings() {
            let env_name = match resolution {
                EnvNameResolution::Direct => mapping.env_name.to_string(),
                EnvNameResolution::PrependPrefix(prefix) => {
                    format!("{}{}", prefix, mapping.env_name)
                }
            };

            let env_value = match env::var(&env_name) {
                Ok(val) if !val.is_empty() => val,
                _ => continue,
            };

            let is_secret = mapping.is_secret
                || match resolution {
                    EnvNameResolution::Direct => self.secret_keys.contains(&env_name),
                    EnvNameResolution::PrependPrefix(_) => {
                        self.secret_keys.iter().any(|s| env_name.ends_with(s))
                    }
                };

            let display_value = if is_secret {
                SECRET_MASK.to_string()
            } else {
                env_value.clone()
            };

            info!(
                "{} value changed to: {} from environment variable",
                env_name, display_value
            );

            let parsed_value = if mapping.raw_string {
                FigmentValue::from(env_value)
            } else if mapping.raw_elements {
                parse_text_list(&env_value)
            } else {
                parse_env_value(&env_value)
            };
            Self::insert_at_path(&mut root_dict, mapping.config_path, parsed_value);
        }

        let root_dict =
            Self::convert_numeric_dicts_to_arrays(FigmentValue::Dict(Tag::Default, root_dict));
        let root_dict = match root_dict {
            FigmentValue::Dict(_, dict) => dict,
            FigmentValue::String(..)
            | FigmentValue::Char(..)
            | FigmentValue::Bool(..)
            | FigmentValue::Num(..)
            | FigmentValue::Empty(..)
            | FigmentValue::Array(..) => Dict::new(),
        };

        ProfileMap::from([(Profile::default(), root_dict)])
    }

    /// Recursively convert dicts with all numeric string keys to arrays.
    fn convert_numeric_dicts_to_arrays(value: FigmentValue) -> FigmentValue {
        match value {
            FigmentValue::Dict(tag, dict) => {
                let processed: Dict = dict
                    .into_iter()
                    .map(|(k, v)| (k, Self::convert_numeric_dicts_to_arrays(v)))
                    .collect();

                if Self::is_array_dict(&processed) {
                    Self::dict_to_array(processed)
                } else {
                    FigmentValue::Dict(tag, processed)
                }
            }
            FigmentValue::Array(tag, arr) => {
                let processed: Vec<FigmentValue> = arr
                    .into_iter()
                    .map(Self::convert_numeric_dicts_to_arrays)
                    .collect();
                FigmentValue::Array(tag, processed)
            }
            other @ (FigmentValue::String(..)
            | FigmentValue::Char(..)
            | FigmentValue::Bool(..)
            | FigmentValue::Num(..)
            | FigmentValue::Empty(..)) => other,
        }
    }

    fn is_array_dict(dict: &Dict) -> bool {
        if dict.is_empty() {
            return false;
        }
        dict.keys().all(|k| k.parse::<usize>().is_ok())
    }

    fn dict_to_array(dict: Dict) -> FigmentValue {
        let mut indexed: Vec<(usize, FigmentValue)> = dict
            .into_iter()
            .filter_map(|(k, v)| k.parse::<usize>().ok().map(|i| (i, v)))
            .collect();

        indexed.sort_by_key(|(i, _)| *i);

        let max_index = indexed.last().map_or(0, |(i, _)| *i);
        let mut array = vec![FigmentValue::Dict(Tag::Default, Dict::new()); max_index + 1];

        for (i, v) in indexed {
            array[i] = v;
        }

        FigmentValue::Array(Tag::Default, array)
    }

    fn warn_unknown_env_vars_inner(&self, context: &WarningContext) {
        let known_vars: HashSet<String> = match context {
            WarningContext::MainConfig => T::env_mappings()
                .iter()
                .map(|m| m.env_name.to_string())
                .collect(),
            WarningContext::ConnectorConfig(prefix) => T::env_mappings()
                .iter()
                .map(|m| format!("{}{}", prefix, m.env_name))
                .collect(),
        };
        let known_refs: HashSet<&str> = known_vars.iter().map(String::as_str).collect();

        for (key, _) in env::vars() {
            if !key.starts_with(&self.prefix) {
                continue;
            }

            if known_vars.contains(&key) {
                continue;
            }

            let should_skip = match context {
                WarningContext::MainConfig => {
                    is_runtime_env_var(&key)
                        || DELEGATED_ENV_VAR_PREFIXES
                            .iter()
                            .any(|p| key.starts_with(p))
                }
                WarningContext::ConnectorConfig(prefix) => {
                    let plugin_config_prefix = format!("{prefix}{PLUGIN_CONFIG_ENV_SEGMENT}");
                    if key.starts_with(&plugin_config_prefix) {
                        true
                    } else if key == format!("{prefix}KEY") || key == format!("{prefix}VERSION") {
                        info!(
                            "Environment variable '{key}' is ignored: connector identity comes from the config file."
                        );
                        true
                    } else {
                        false
                    }
                }
            };
            if should_skip {
                continue;
            }

            let suggestions = Self::find_similar_vars(&key, &known_refs);
            let suggestion_hint = if suggestions.is_empty() {
                String::new()
            } else {
                format!(" Similar: {}", suggestions.join(", "))
            };

            let debug_msg = match context {
                WarningContext::MainConfig => format!(
                    "Unknown IGGY_ env var: '{key}'.{suggestion_hint}. Add advertised process variables to \
                     MCP_RUNTIME_ENV_VARS or CONNECTORS_RUNTIME_ENV_VARS, add a dedicated scan-only \
                     list for internal variables, or add #[derive(ConfigEnv)] to the config struct."
                ),
                WarningContext::ConnectorConfig(_) => format!(
                    "Unknown connector env var: '{key}'.{suggestion_hint} Check field name or add #[config_env(skip)]."
                ),
            };
            debug_assert!(false, "{}", debug_msg);

            Self::warn_unknown_var(&key, &suggestions);
        }
    }

    fn warn_unknown_var(unknown_var: &str, suggestions: &[String]) {
        if suggestions.is_empty() {
            warn!("Unknown environment variable '{unknown_var}' will be ignored.");
        } else {
            warn!(
                "Unknown environment variable '{}' will be ignored. Similar variables: {}?",
                unknown_var,
                suggestions.join(", ")
            );
        }
    }

    /// Find similar variable names using Levenshtein edit distance.
    /// Returns up to 3 suggestions sorted by similarity.
    #[must_use]
    pub fn find_similar_vars(
        unknown: &str,
        known: &std::collections::HashSet<&str>,
    ) -> Vec<String> {
        let unknown_lower = unknown.to_lowercase();
        let mut suggestions: Vec<(String, usize)> = known
            .iter()
            .filter_map(|&known_var| {
                let known_lower = known_var.to_lowercase();
                let distance = Self::levenshtein_distance(&unknown_lower, &known_lower);
                let threshold = (unknown.len().max(known_var.len()) * 3) / 10;
                if distance <= threshold.max(3) {
                    Some((known_var.to_string(), distance))
                } else {
                    None
                }
            })
            .collect();

        suggestions.sort_by(|(var_a, dist_a), (var_b, dist_b)| {
            dist_a.cmp(dist_b).then_with(|| var_a.cmp(var_b))
        });

        suggestions.truncate(3);
        suggestions.into_iter().map(|(s, _)| s).collect()
    }

    fn levenshtein_distance(a: &str, b: &str) -> usize {
        let a_chars: Vec<char> = a.chars().collect();
        let b_chars: Vec<char> = b.chars().collect();
        let a_len = a_chars.len();
        let b_len = b_chars.len();

        if a_len == 0 {
            return b_len;
        }
        if b_len == 0 {
            return a_len;
        }

        let mut prev_row: Vec<usize> = (0..=b_len).collect();
        let mut curr_row = vec![0; b_len + 1];

        for (i, a_char) in a_chars.iter().enumerate() {
            curr_row[0] = i + 1;

            for (j, b_char) in b_chars.iter().enumerate() {
                let cost = usize::from(a_char != b_char);
                curr_row[j + 1] = (prev_row[j + 1] + 1)
                    .min(curr_row[j] + 1)
                    .min(prev_row[j] + cost);
            }

            std::mem::swap(&mut prev_row, &mut curr_row);
        }

        prev_row[b_len]
    }

    fn insert_at_path(dict: &mut Dict, path: &str, value: FigmentValue) {
        let segments: Vec<&str> = path.split('.').collect();
        Self::insert_at_path_segments(dict, &segments, value);
    }

    fn insert_at_path_segments(dict: &mut Dict, segments: &[&str], value: FigmentValue) {
        if segments.is_empty() {
            return;
        }

        if segments.len() == 1 {
            // The last env var for a path wins.
            let _: Option<FigmentValue> = dict.insert(segments[0].to_string(), value);
            return;
        }

        let entry = dict
            .entry(segments[0].to_string())
            .or_insert_with(|| FigmentValue::Dict(Tag::Default, Dict::new()));

        if let FigmentValue::Dict(_, inner_dict) = entry {
            Self::insert_at_path_segments(inner_dict, &segments[1..], value);
        }
    }
}

impl<T: ConfigEnvMappings + Send + Sync> Provider for TypedEnvProvider<T> {
    fn metadata(&self) -> figment::Metadata {
        figment::Metadata::named("typed environment variables")
    }

    fn data(&self) -> Result<ProfileMap, figment::Error> {
        self.deserialize()
            .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}")))
    }
}

#[cfg(test)]
#[expect(
    unsafe_code,
    reason = "serial_test runs the tests that change the environment alone, so no other thread reads the environment meanwhile"
)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use crate::ConfigEnv;
    use figment::{Figment, providers::Serialized};
    use serde::{Deserialize, Serialize};
    use std::collections::HashSet;

    #[derive(Debug, Default, Clone, Serialize, Deserialize, ConfigEnv)]
    #[config_env(prefix = "TEST_", name = "test-config")]
    struct TestConfig {
        #[config_env(skip = false, secret = true)]
        enabled: bool,
        name: String,
        count: u32,
        #[config_env(leaf = false)]
        nested: NestedConfig,
        label: Option<String>,
        #[config_env(leaf, raw_string)]
        token: Token,
        tags: Vec<String>,
    }

    /// A leaf type that reads a string, as `SecretString` does.
    #[derive(Debug, Default, Clone, Serialize, Deserialize)]
    struct Token(String);

    #[derive(Debug, Default, Clone, Serialize, Deserialize, ConfigEnv)]
    struct NestedConfig {
        value: String,
        flag: bool,
    }

    #[test]
    fn levenshtein_distance_identical_strings() {
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("hello", "hello"),
            0
        );
    }

    #[test]
    fn levenshtein_distance_single_char_difference() {
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("hello", "hallo"),
            1
        );
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("cat", "car"),
            1
        );
    }

    #[test]
    fn levenshtein_distance_empty_strings() {
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("", ""),
            0
        );
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("abc", ""),
            3
        );
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("", "abc"),
            3
        );
    }

    #[test]
    fn levenshtein_distance_insertions_deletions() {
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("abc", "ab"),
            1
        );
        assert_eq!(
            TypedEnvProvider::<TestConfig>::levenshtein_distance("ab", "abc"),
            1
        );
    }

    #[test]
    fn find_similar_vars_suggests_typos() {
        let known: HashSet<&str> = ["TEST_ENABLED", "TEST_NAME", "TEST_COUNT"]
            .into_iter()
            .collect();

        let suggestions = TypedEnvProvider::<TestConfig>::find_similar_vars("TEST_ENABELD", &known);
        assert!(suggestions.contains(&"TEST_ENABLED".to_string()));

        let suggestions = TypedEnvProvider::<TestConfig>::find_similar_vars("TEST_NANE", &known);
        assert!(suggestions.contains(&"TEST_NAME".to_string()));
    }

    #[test]
    fn find_similar_vars_returns_empty_for_unrelated() {
        let known: HashSet<&str> = ["TEST_ENABLED", "TEST_NAME"].into_iter().collect();

        let suggestions =
            TypedEnvProvider::<TestConfig>::find_similar_vars("COMPLETELY_DIFFERENT_VAR", &known);
        assert_eq!(suggestions, Vec::<String>::new());
    }

    #[test]
    fn find_similar_vars_limits_to_three_suggestions() {
        let known: HashSet<&str> = ["VAR_A", "VAR_B", "VAR_C", "VAR_D", "VAR_E"]
            .into_iter()
            .collect();

        let suggestions = TypedEnvProvider::<TestConfig>::find_similar_vars("VAR_X", &known);
        assert!(suggestions.len() <= 3);
    }

    #[test]
    fn find_similar_vars_has_deterministic_order_for_same_distance() {
        let known: HashSet<&str> = ["VAR_D", "VAR_B", "VAR_A", "VAR_C"].into_iter().collect();

        let suggestions = TypedEnvProvider::<TestConfig>::find_similar_vars("VAR_Z", &known);
        assert_eq!(suggestions, vec!["VAR_A", "VAR_B", "VAR_C"]);
    }

    #[test]
    fn test_config_generates_env_mappings() {
        let mappings = TestConfig::env_mappings();
        assert!(!mappings.is_empty());

        assert!(mappings.iter().any(|m| m.env_name == "TEST_ENABLED"));
        assert!(mappings.iter().any(|m| m.env_name == "TEST_NAME"));
        assert!(mappings.iter().any(|m| m.env_name == "TEST_COUNT"));
        assert!(mappings.iter().any(|m| m.env_name == "TEST_NESTED_VALUE"));
        assert!(mappings.iter().any(|m| m.env_name == "TEST_NESTED_FLAG"));
    }

    #[test]
    fn test_config_mappings_have_correct_paths() {
        let mappings = TestConfig::env_mappings();

        let enabled = mappings
            .iter()
            .find(|m| m.env_name == "TEST_ENABLED")
            .unwrap();
        assert_eq!(enabled.config_path, "enabled");
        assert!(enabled.is_secret);

        let nested_value = mappings
            .iter()
            .find(|m| m.env_name == "TEST_NESTED_VALUE")
            .unwrap();
        assert_eq!(nested_value.config_path, "nested.value");
    }

    #[test]
    #[serial_test::serial]
    fn typed_provider_deserializes_env_vars() {
        unsafe {
            env::set_var("TEST_ENABLED", "true");
            env::set_var("TEST_NAME", "test-name");
            env::set_var("TEST_COUNT", "42");
        }

        let provider = TypedEnvProvider::<TestConfig>::new("TEST_", &[]);
        let data = provider.deserialize().expect("deserialize failed");

        unsafe {
            env::remove_var("TEST_ENABLED");
            env::remove_var("TEST_NAME");
            env::remove_var("TEST_COUNT");
        }

        let profile_data = data
            .get(&figment::Profile::default())
            .expect("no default profile");

        let enabled = profile_data.get("enabled").expect("no enabled");
        assert!(matches!(enabled, FigmentValue::Bool(_, true)));

        let name = profile_data.get("name").expect("no name");
        if let FigmentValue::String(_, s) = name {
            assert_eq!(s, "test-name");
        } else {
            panic!("name should be string");
        }

        let count = profile_data.get("count").expect("no count");
        if let FigmentValue::Num(_, figment::value::Num::U64(n)) = count {
            assert_eq!(*n, 42);
        } else {
            panic!("count should be u64");
        }
    }

    #[test]
    #[serial_test::serial]
    fn string_settings_keep_values_that_look_like_other_types() {
        for value in ["2024", "007", "-5", "1e3", "true", "FALSE", "NaN", "[a]"] {
            // SAFETY: `serial_test::serial` prevents concurrent environment access.
            unsafe {
                env::set_var("TEST_NAME", value);
                env::set_var("TEST_LABEL", value);
                env::set_var("TEST_TOKEN", value);
                env::set_var("TEST_NESTED_VALUE", value);
            }

            let config = Figment::from(Serialized::defaults(TestConfig::default()))
                .merge(TypedEnvProvider::<TestConfig>::new("TEST_", &[]))
                .extract::<TestConfig>();

            // SAFETY: paired with the set above.
            unsafe {
                env::remove_var("TEST_NAME");
                env::remove_var("TEST_LABEL");
                env::remove_var("TEST_TOKEN");
                env::remove_var("TEST_NESTED_VALUE");
            }

            let config = config.unwrap_or_else(|error| panic!("{value} was refused: {error}"));
            assert_eq!(config.name, value);
            assert_eq!(config.label.as_deref(), Some(value));
            assert_eq!(config.token.0, value);
            assert_eq!(config.nested.value, value);
        }
    }

    #[test]
    #[serial_test::serial]
    fn string_list_setting_is_still_parsed_as_a_list() {
        // SAFETY: `serial_test::serial` prevents concurrent environment access.
        unsafe { env::set_var("TEST_TAGS", "[a, \"b,c\"]") };

        let config = Figment::from(Serialized::defaults(TestConfig::default()))
            .merge(TypedEnvProvider::<TestConfig>::new("TEST_", &[]))
            .extract::<TestConfig>();

        // SAFETY: paired with the set above.
        unsafe { env::remove_var("TEST_TAGS") };

        assert_eq!(config.expect("list was refused").tags, ["a", "b,c"]);
    }

    /// Only the connectors runtime in apache/iggy-connectors calls
    /// `with_runtime_prefix` and `deserialize_with_runtime_prefix`, through a
    /// git dependency on this crate. This test is their only cover here.
    #[test]
    #[serial_test::serial]
    fn typed_provider_deserializes_env_vars_with_runtime_prefix() {
        let prefix = "IGGY_CONNECTORS_SINK_TEST_";
        let value_var = format!("{prefix}VALUE");
        // SAFETY: the race is process-wide, not per key: `set_var` is unsound
        // against any concurrent environment access. `serial_test::serial` on
        // this test is what prevents that.
        unsafe { env::set_var(&value_var, "from-env") };

        let data = TypedEnvProvider::<NestedConfig>::with_runtime_prefix(prefix, &[])
            .deserialize_with_runtime_prefix();

        // SAFETY: paired with the set above.
        unsafe { env::remove_var(&value_var) };

        let data = data.expect("deserialize failed");
        let profile_data = data
            .get(&figment::Profile::default())
            .expect("no default profile");

        assert!(
            matches!(profile_data.get("value"), Some(FigmentValue::String(_, s)) if s == "from-env"),
            "the prefixed variable did not reach `value`: {profile_data:?}"
        );
        assert!(
            !profile_data.contains_key("flag"),
            "an unset variable produced a value: {profile_data:?}"
        );
    }

    /// A sibling binary's path arrives here through a shared environment, or
    /// through one `.env` that every binary loads. Neither path is a config
    /// value, and a debug build refuses to boot on an unknown name, so the scan
    /// has to skip all four. The list check holds in both build profiles, and
    /// the scan adds the `debug_assert!` path in a debug build.
    #[test]
    #[serial_test::serial]
    fn ignored_env_vars_are_skipped_by_the_unknown_variable_scan() {
        let runtime_env_vars = [
            "IGGY_CONNECTORS_CONFIG_PATH",
            "IGGY_CONNECTORS_ENV_PATH",
            "IGGY_MCP_CONFIG_PATH",
            "IGGY_MCP_ENV_PATH",
        ];

        for name in runtime_env_vars {
            assert!(
                is_runtime_env_var(name),
                "{name} is read before config loading and must be skipped by the scan"
            );
        }

        for name in runtime_env_vars {
            // SAFETY: the race is process-wide, not per key: `set_var` is unsound
            // against any concurrent environment access. `serial_test::serial` on
            // this test is what prevents that.
            unsafe { env::set_var(name, "/etc/iggy/ignored") };
        }

        for prefix in ["IGGY_CONNECTORS_", "IGGY_MCP_"] {
            TypedEnvProvider::<TestConfig>::new(prefix, &[])
                .warn_unknown_env_vars_inner(&WarningContext::MainConfig);
        }

        for name in runtime_env_vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
    }

    /// Retired KEY/VERSION overrides must not trip the unknown-variable scan.
    #[test]
    #[serial_test::serial]
    fn retired_connector_identity_vars_are_skipped_by_the_unknown_variable_scan() {
        let prefix = "IGGY_CONNECTORS_SINK_TEST_";
        let retired = [format!("{prefix}KEY"), format!("{prefix}VERSION")];
        for name in &retired {
            // SAFETY: the race is process-wide, not per key: `set_var` is unsound
            // against any concurrent environment access. `serial_test::serial` on
            // this test is what prevents that.
            unsafe { env::set_var(name, "stale") };
        }

        TypedEnvProvider::<TestConfig>::new(prefix, &[])
            .warn_unknown_env_vars_inner(&WarningContext::ConnectorConfig(prefix));

        for name in &retired {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
    }
}
