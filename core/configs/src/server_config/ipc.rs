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

//! Shared memory link schema.
//!
//! The link serves clients on the same host, under the same OS user, that
//! link the same iceoryx2 release. A client that cannot use it stays on TCP.
//!
//! The section is optional, so a configuration file written before it keeps
//! loading with the link off.

use super::COMPONENT;
use crate::ConfigurationError;
use configs::ConfigEnv;
use iggy_common::{IggyByteSize, MAX_IPC_NAME_LEN, Validatable};
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};

/// The `[ipc]` section: the shared memory link for clients on the same host.
// Every omitted key falls back to `Default`, so a partial `[ipc]` table or a
// single environment override loads without the other keys.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(default, deny_unknown_fields)]
pub struct IpcConfig {
    /// Whether the server opens the link. Off by default, and Linux only.
    /// It needs `tcp.enabled`, because a client joins the link through its
    /// TCP connection.
    pub enabled: bool,
    /// Replaces the TCP port in the name of the link. Empty leaves the port
    /// in the name. At most [`MAX_IPC_NAME_LEN`] bytes of ASCII letters,
    /// digits, `-` and `_`.
    pub name: String,
    /// Size of one shared memory chunk. Greater than zero, and it fits in a
    /// `u32`.
    #[config_env(leaf)]
    pub chunk_size: IggyByteSize,
}

/// `name` and `chunk_size` are checked also while the link is off, so a bad
/// value does not stay hidden until someone enables the link.
impl Validatable<ConfigurationError> for IpcConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if self.name.len() > MAX_IPC_NAME_LEN {
            eprintln!(
                "{COMPONENT} ipc.name '{}' is {} bytes long, the limit is {MAX_IPC_NAME_LEN}",
                self.name,
                self.name.len()
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if let Some(character) = self
            .name
            .chars()
            .find(|character| !is_name_character(*character))
        {
            eprintln!(
                "{COMPONENT} ipc.name '{}' holds '{character}': only ASCII letters, digits, '-' \
                 and '_' are allowed",
                self.name
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        let chunk_size = self.chunk_size.as_bytes_u64();
        if chunk_size == 0 {
            eprintln!(
                "{COMPONENT} ipc.chunk_size must be > 0 (\"0\", \"unlimited\" and \"none\" all \
                 parse to zero)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if u32::try_from(chunk_size).is_err() {
            eprintln!("{COMPONENT} ipc.chunk_size ({chunk_size} bytes) does not fit in u32");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.enabled && cfg!(not(target_os = "linux")) {
            eprintln!("{COMPONENT} ipc.enabled = true is supported on Linux only");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }
}

impl Display for IpcConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ enabled: {}, name: {}, chunk_size: {} }}",
            self.enabled, self.name, self.chunk_size
        )
    }
}

const fn is_name_character(character: char) -> bool {
    character.is_ascii_alphanumeric() || matches!(character, '-' | '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(name: &str) -> IpcConfig {
        IpcConfig {
            name: name.to_owned(),
            ..IpcConfig::default()
        }
    }

    fn with_chunk_size(bytes: u64) -> IpcConfig {
        IpcConfig {
            chunk_size: IggyByteSize::from(bytes),
            ..IpcConfig::default()
        }
    }

    #[test]
    fn given_no_keys_when_taking_the_default_should_match_the_shipped_config() {
        let config = IpcConfig::default();

        assert!(!config.enabled);
        assert_eq!(config.name, "");
        assert_eq!(config.chunk_size.as_bytes_u64(), 64 * 1024);
        config.validate().expect("the shipped section validates");
    }

    #[test]
    fn given_a_name_of_allowed_characters_when_validating_should_accept() {
        for name in [
            "",
            "a",
            "8090",
            "orders-1",
            "Orders_EU",
            "-",
            "_",
            &"a".repeat(MAX_IPC_NAME_LEN),
        ] {
            assert!(named(name).validate().is_ok(), "'{name}' is a valid name");
        }
    }

    #[test]
    fn given_a_name_with_another_character_when_validating_should_reject() {
        for name in [
            " ",
            "orders 1",
            "orders.1",
            "orders/1",
            "orders:8090",
            "orders\n",
            "zam\u{f3}wienia",
        ] {
            assert!(
                named(name).validate().is_err(),
                "'{name}' is not a valid name"
            );
        }
    }

    #[test]
    fn given_a_name_above_the_length_limit_when_validating_should_reject() {
        let name = "a".repeat(MAX_IPC_NAME_LEN + 1);

        assert!(named(&name).validate().is_err());
    }

    #[test]
    fn given_a_zero_chunk_size_when_validating_should_reject() {
        assert!(with_chunk_size(0).validate().is_err());
        assert!(with_chunk_size(1).validate().is_ok());
    }

    #[test]
    fn given_a_chunk_size_above_u32_max_when_validating_should_reject() {
        let largest = u64::from(u32::MAX);

        assert!(with_chunk_size(largest).validate().is_ok());
        assert!(with_chunk_size(largest + 1).validate().is_err());
    }

    #[test]
    fn given_an_enabled_link_when_validating_should_accept_on_linux_only() {
        let config = IpcConfig {
            enabled: true,
            ..IpcConfig::default()
        };

        assert_eq!(config.validate().is_ok(), cfg!(target_os = "linux"));
    }

    #[test]
    fn given_a_disabled_link_with_a_bad_value_when_validating_should_reject() {
        assert!(!IpcConfig::default().enabled);

        assert!(named("orders 1").validate().is_err());
        assert!(with_chunk_size(0).validate().is_err());
    }
}
