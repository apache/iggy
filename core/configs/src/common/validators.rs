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

//! Validation of the shared sections. A failed check prints its reason to
//! stderr, because config loading runs before the logger starts.

use super::COMPONENT;
use super::http::HttpOidcConfig;
use super::server::{DataMaintenanceConfig, MessagesMaintenanceConfig, TelemetryConfig};
use super::server::{MemoryPoolConfig, PersonalAccessTokenConfig};
use super::system::{EncryptionConfig, LoggingConfig};
use crate::ConfigurationError;
use cpu_allocation::{CpuAllocation, allowed_cpus};
use err_trail::ErrContext;
use iggy_common::{ServerKeyContext, Validatable};
use server_common::log::LogFilter;
use std::thread::available_parallelism;
use url::Url;

/// 1 GiB max segment size.
pub const SEGMENT_MAX_SIZE_BYTES: u64 = 1024 * 1024 * 1024;

impl Validatable<ConfigurationError> for TelemetryConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if !self.enabled {
            return Ok(());
        }

        if self.service_name.trim().is_empty() {
            eprintln!("telemetry.service_name cannot be empty when telemetry is enabled");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.logs.endpoint.is_empty() {
            eprintln!("telemetry.logs.endpoint cannot be empty when telemetry is enabled");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.traces.endpoint.is_empty() {
            eprintln!("telemetry.traces.endpoint cannot be empty when telemetry is enabled");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        Ok(())
    }
}

impl Validatable<ConfigurationError> for HttpOidcConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if !self.enabled {
            return Ok(());
        }

        let issuer = parse_http_url("http.oidc.issuer", &self.issuer)?;
        if issuer.query().is_some() || issuer.fragment().is_some() {
            eprintln!("http.oidc.issuer cannot have a query or a fragment");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // The cookies and the redirects use fixed paths from the root, so a
        // path here would send the browser to routes that do not exist.
        let public_url = parse_http_url("http.oidc.public_url", &self.public_url)?;
        if public_url.path() != "/"
            || public_url.query().is_some()
            || public_url.fragment().is_some()
            || !public_url.username().is_empty()
            || public_url.password().is_some()
        {
            eprintln!(
                "http.oidc.public_url must be an origin such as https://iggy.example.com, \
                 without a path, a query or credentials"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.display_name.trim().is_empty() {
            eprintln!("http.oidc.display_name must name the provider on the sign-in button");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.client_id.is_empty() {
            eprintln!("http.oidc.client_id must be set when http.oidc.enabled = true");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if !self.scopes.iter().any(|scope| scope == "openid") {
            eprintln!("http.oidc.scopes must include \"openid\"");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.username_claim.is_empty() {
            eprintln!("http.oidc.username_claim must be set when http.oidc.enabled = true");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self
            .required_claims
            .iter()
            .any(|(claim, value)| claim.is_empty() || value.is_empty())
        {
            eprintln!("http.oidc.required_claims cannot have an empty claim name or value");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        Ok(())
    }
}

fn parse_http_url(key: &str, value: &str) -> Result<Url, ConfigurationError> {
    Url::parse(value)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
        .ok_or_else(|| {
            eprintln!("{key} must be an http or https URL with a host");
            ConfigurationError::InvalidConfigurationValue
        })
}

impl Validatable<ConfigurationError> for EncryptionConfig {
    /// A supplied key must be 32 bytes of base64, and `enabled` needs one.
    /// The key values are never printed.
    fn validate(&self) -> Result<(), ConfigurationError> {
        ServerKeyContext::from_config(&self.key, &self.previous_keys, self.enabled)
            .and_then(|context| {
                context.with_retired_kek_fingerprints(&self.retired_kek_fingerprints)
            })
            .map(|_| ())
            .map_err(|_| {
                eprintln!(
                    "encryption.key must be 32 bytes of standard base64, set when encryption is \
                     enabled, encryption.previous_keys may hold at most two other such keys, and \
                     encryption.retired_kek_fingerprints needs a key and holds 16 lowercase hex \
                     characters per entry, none naming a configured key"
                );
                ConfigurationError::InvalidConfigurationValue
            })
    }
}

impl Validatable<ConfigurationError> for DataMaintenanceConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        self.messages.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate messages maintenance config")
        })?;
        Ok(())
    }
}

impl Validatable<ConfigurationError> for MessagesMaintenanceConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if self.cleaner_enabled && self.interval.is_zero() {
            eprintln!("data_maintenance.messages.interval cannot be zero when cleaner is enabled");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        Ok(())
    }
}

impl Validatable<ConfigurationError> for PersonalAccessTokenConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if self.max_tokens_per_user == 0 {
            eprintln!("personal_access_token.max_tokens_per_user cannot be 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.cleaner.enabled && self.cleaner.interval.is_zero() {
            eprintln!(
                "personal_access_token.cleaner.interval cannot be zero when cleaner is enabled"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        Ok(())
    }
}

impl Validatable<ConfigurationError> for LoggingConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if let Err(error) = self.level.parse::<LogFilter>() {
            eprintln!(
                "Configured logging.level {:?} is invalid: {error}",
                self.level
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if !self.retention.is_zero() && self.retention.as_secs() < 1 {
            eprintln!(
                "Configured logging.retention {} is less than minimum 1 second, use 0 to turn off deletion by age",
                self.retention
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.rotation_check_interval.as_secs() < 1 {
            eprintln!(
                "Configured logging.rotation_check_interval {} is less than minimum 1 second",
                self.rotation_check_interval
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if !self.sysinfo_print_interval.is_zero() && self.sysinfo_print_interval.as_secs() < 1 {
            eprintln!(
                "Configured logging.sysinfo_print_interval {} is less than minimum 1 second, \
                 use \"0 s\" to disable it",
                self.sysinfo_print_interval
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        let max_total_size_unlimited = self.max_total_size.as_bytes_u64() == 0;
        if !max_total_size_unlimited
            && self.max_file_size.as_bytes_u64() > self.max_total_size.as_bytes_u64()
        {
            eprintln!(
                "Configured logging.max_total_size {} is less than logging.max_file_size {}",
                self.max_total_size, self.max_file_size
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        Ok(())
    }
}

impl Validatable<ConfigurationError> for MemoryPoolConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        const MIN_POOL_SIZE: u64 = 512 * 1024 * 1024; // 512 MiB
        const MIN_BUCKET_CAPACITY: u32 = 128;
        const DEFAULT_PAGE_SIZE: u64 = 4096;

        if self.enabled && self.size == 0 {
            eprintln!("Configured memory_pool.enabled is true and memory_pool.size is 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.enabled && self.size < MIN_POOL_SIZE {
            eprintln!(
                "Configured memory_pool.size {} B ({} MiB) is less than minimum {} B, ({} MiB)",
                self.size.as_bytes_u64(),
                self.size.as_bytes_u64() / (1024 * 1024),
                MIN_POOL_SIZE,
                MIN_POOL_SIZE / (1024 * 1024),
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.enabled && !self.size.as_bytes_u64().is_multiple_of(DEFAULT_PAGE_SIZE) {
            eprintln!(
                "Configured memory_pool.size {} B is not a multiple of default page size {} B",
                self.size.as_bytes_u64(),
                DEFAULT_PAGE_SIZE
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.enabled && self.bucket_capacity < MIN_BUCKET_CAPACITY {
            eprintln!(
                "Configured memory_pool.buffers {} is less than minimum {}",
                self.bucket_capacity, MIN_BUCKET_CAPACITY
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.enabled && !self.bucket_capacity.is_power_of_two() {
            eprintln!(
                "Configured memory_pool.buffers {} is not a power of 2",
                self.bucket_capacity
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        Ok(())
    }
}

/// Validate a [`CpuAllocation`] against the machine's available parallelism
/// and, when pinning, the process affinity mask.
pub(crate) fn validate_cpu_allocation(
    cpu_allocation: &CpuAllocation,
    pin_cores: bool,
) -> Result<(), ConfigurationError> {
    let available_cpus = available_parallelism()
        .map_err(|_| {
            eprintln!("Failed to detect available CPU cores");
            ConfigurationError::InvalidConfigurationValue
        })?
        .get();

    match cpu_allocation {
        CpuAllocation::Count(count) => {
            if *count == 0 {
                eprintln!("Invalid sharding configuration: cpu_allocation count cannot be 0");
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
            if *count > available_cpus {
                eprintln!(
                    "Invalid sharding configuration: cpu_allocation count {count} exceeds available CPU cores {available_cpus}"
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
            Ok(())
        }
        CpuAllocation::Range(start, end) => {
            if start >= end {
                eprintln!(
                    "Invalid sharding configuration: cpu_allocation range {start}..{end} is invalid (start must be less than end)"
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
            if *end - *start > available_cpus {
                eprintln!(
                    "Invalid sharding configuration: cpu_allocation range {start}..{end} yields {} shards, exceeding available CPU cores {available_cpus}",
                    *end - *start
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
            if !pin_cores {
                return Ok(());
            }
            let allowed = allowed_cpus();
            if let Some(cpu) = (*start..*end).find(|cpu| !allowed.contains(cpu)) {
                eprintln!(
                    "Invalid sharding configuration: cpu_allocation range {start}..{end} includes CPU {cpu}, which is outside the set of cores allowed for this process (affinity/cpuset mask)"
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
            Ok(())
        }
        // NUMA topology validation requires hwlocality (runtime dep).
        // Full NUMA validation happens in shard_allocator at startup.
        CpuAllocation::All | CpuAllocation::NumaAware(_) => Ok(()),
    }
}

#[cfg(test)]
mod cpu_allocation_tests {
    use super::*;

    #[test]
    fn inverted_range_is_rejected() {
        assert!(validate_cpu_allocation(&CpuAllocation::Range(2, 2), true).is_err());
    }

    #[test]
    fn pinned_range_within_allowed_set_is_accepted() {
        let first = allowed_cpus()[0];
        assert!(validate_cpu_allocation(&CpuAllocation::Range(first, first + 1), true).is_ok());
    }

    #[test]
    fn pinned_range_outside_allowed_set_is_rejected() {
        let past_last = allowed_cpus().last().copied().unwrap() + 1;
        assert!(
            validate_cpu_allocation(&CpuAllocation::Range(past_last, past_last + 1), true).is_err()
        );
    }

    #[test]
    fn pinned_range_wider_than_parallelism_is_rejected() {
        // Under a cgroup CPU quota the affinity mask stays full while
        // `available_parallelism` shrinks, so membership alone would
        // accept this; the shard-count cap must reject it.
        let first = allowed_cpus()[0];
        let available = available_parallelism().unwrap().get();
        assert!(
            validate_cpu_allocation(&CpuAllocation::Range(first, first + available + 1), true)
                .is_err()
        );
    }

    #[test]
    fn unpinned_range_is_capped_by_shard_count_not_core_ids() {
        // Core ids outside the machine are fine unpinned; only the
        // resulting shard count matters.
        let outside = 1 << 20;
        assert!(
            validate_cpu_allocation(&CpuAllocation::Range(outside, outside + 1), false).is_ok()
        );

        let available = available_parallelism().unwrap().get();
        assert!(validate_cpu_allocation(&CpuAllocation::Range(0, available + 1), false).is_err());
    }
}

#[cfg(test)]
mod logging_tests {
    use super::*;
    use iggy_common::{IggyByteSize, IggyDuration};
    use std::time::Duration;

    #[test]
    fn given_print_interval_samples_when_validating_should_accept_zero_or_at_least_one_second() {
        let one_second = Duration::from_secs(1);
        let samples = [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_micros(1),
            Duration::from_millis(1),
            Duration::from_millis(500),
            Duration::from_nanos(999_999_999),
            one_second,
            Duration::from_nanos(1_000_000_001),
            Duration::from_secs(10),
        ];
        for interval in samples {
            let accepted = with_sysinfo_print_interval(interval).validate().is_ok();
            assert_eq!(
                accepted,
                interval.is_zero() || interval >= one_second,
                "sysinfo_print_interval {interval:?}"
            );
        }
    }

    fn with_sysinfo_print_interval(interval: Duration) -> LoggingConfig {
        LoggingConfig {
            sysinfo_print_interval: IggyDuration::new(interval),
            ..LoggingConfig::default()
        }
    }

    #[test]
    fn level_that_is_not_a_level_is_rejected() {
        let config = LoggingConfig {
            level: "inof".to_owned(),
            ..LoggingConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn zero_retention_is_accepted() {
        let config = LoggingConfig {
            retention: IggyDuration::new(Duration::ZERO),
            ..LoggingConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn sub_second_retention_and_check_interval_are_rejected() {
        let half_second = IggyDuration::new(Duration::from_millis(500));
        let retention = LoggingConfig {
            retention: half_second,
            ..LoggingConfig::default()
        };
        let check_interval = LoggingConfig {
            rotation_check_interval: half_second,
            ..LoggingConfig::default()
        };
        assert!(retention.validate().is_err());
        assert!(check_interval.validate().is_err());
    }

    #[test]
    fn max_total_size_below_max_file_size_is_rejected_unless_unlimited() {
        let below = LoggingConfig {
            max_file_size: IggyByteSize::from(100),
            max_total_size: IggyByteSize::from(50),
            ..LoggingConfig::default()
        };
        let unlimited = LoggingConfig {
            max_total_size: IggyByteSize::from(0),
            ..below.clone()
        };
        assert!(below.validate().is_err());
        assert!(unlimited.validate().is_ok());
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;

    const KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";
    const OTHER_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    const THIRD_KEY: &str = "ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8=";

    #[test]
    fn given_encryption_config_when_validating_should_require_valid_key_only_when_supplied_or_enabled()
     {
        for (enabled, key, valid) in [
            (false, "", true),
            (false, KEY, true),
            (true, KEY, true),
            (true, "", false),
            (false, "c2hvcnQ=", false),
            (true, "not base64", false),
        ] {
            assert_eq!(
                config(enabled, key, &[]).validate().is_ok(),
                valid,
                "enabled={enabled}, key length {}",
                key.len()
            );
        }
    }

    #[test]
    fn given_previous_keys_when_validating_should_require_valid_current_key_and_at_most_two() {
        for (key, previous, valid) in [
            (KEY, vec![], true),
            (KEY, vec![OTHER_KEY], true),
            (KEY, vec![OTHER_KEY, THIRD_KEY], true),
            (KEY, vec![OTHER_KEY, THIRD_KEY, "AAAA"], false),
            (KEY, vec![KEY], false),
            (KEY, vec![OTHER_KEY, OTHER_KEY], false),
            (KEY, vec!["c2hvcnQ="], false),
            ("", vec![OTHER_KEY], false),
        ] {
            assert_eq!(
                config(true, key, &previous).validate().is_ok(),
                valid,
                "{} previous keys",
                previous.len()
            );
        }
    }

    #[test]
    fn given_retired_kek_fingerprints_when_validating_should_require_a_key_and_unconfigured_hex() {
        let configured = ServerKeyContext::from_config(KEY, &[], true)
            .expect("valid key")
            .kek_fingerprint()
            .expect("a fingerprint");
        let unconfigured = ServerKeyContext::from_config(THIRD_KEY, &[], true)
            .expect("valid key")
            .kek_fingerprint()
            .expect("a fingerprint");
        for (key, previous, retired, valid) in [
            (KEY, vec![], vec![unconfigured.clone()], true),
            (KEY, vec![], vec![], true),
            ("", vec![], vec![], true),
            ("", vec![], vec![unconfigured.clone()], false),
            (KEY, vec![], vec![configured], false),
            (KEY, vec![THIRD_KEY], vec![unconfigured.clone()], false),
            (KEY, vec![], vec![unconfigured.to_uppercase()], false),
            (KEY, vec![], vec![unconfigured[..15].to_owned()], false),
            (
                KEY,
                vec![],
                vec![unconfigured.clone(), unconfigured.clone()],
                false,
            ),
        ] {
            let mut config = config(!key.is_empty(), key, &previous);
            config.retired_kek_fingerprints = retired.clone();
            assert_eq!(config.validate().is_ok(), valid, "{retired:?}");
        }
    }

    fn config(enabled: bool, key: &str, previous_keys: &[&str]) -> EncryptionConfig {
        EncryptionConfig {
            enabled,
            key: key.to_owned(),
            previous_keys: previous_keys.iter().map(|key| (*key).to_owned()).collect(),
            retired_kek_fingerprints: Vec::new(),
        }
    }
}
