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

//! iceoryx2 configuration and service names that the server and the SDK
//! share.

use iceoryx2::node::{Node, NodeBuilder, NodeCreationFailure};
use iceoryx2::prelude::{
    Config, FileName, SemanticString, ServiceName, SignalHandlingMode, ipc, ipc_threadsafe,
};
use iceoryx2::service::Service;
use iceoryx2::service::service_name::ServiceNameError;
use iceoryx2_bb_elementary::package_version::PackageVersion;
use thiserror::Error;

/// Service variant of the server. Its ports stay on the shard thread that
/// created them.
pub type ServerService = ipc::Service;

/// Service variant of the SDK. Its ports are `Send`, because the tasks of
/// a link can move between the threads of the runtime.
pub type ClientService = ipc_threadsafe::Service;

/// Start of the prefix of every Iggy build, with any iceoryx2 release.
pub const FAMILY_PREFIX: &str = "iggy_";

/// A name that iceoryx2 refuses as a service name.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("'{name}' is not a valid service name: {source}")]
pub struct InvalidServiceName {
    /// The refused name.
    pub name: String,
    /// Why iceoryx2 refuses the name.
    pub source: ServiceNameError,
}

/// Prefix of every iceoryx2 object of Iggy: `iggy_<major>_<minor>_<patch>_`,
/// with the iceoryx2 release that this binary links.
///
/// iceoryx2 lists and opens only objects with the prefix of the process. A
/// process cannot open or clean the objects of another iceoryx2 release, so
/// the release is part of the prefix. Two Iggy builds with different
/// releases then never see the objects of each other.
#[must_use]
pub fn prefix() -> String {
    let version = PackageVersion::get();
    format!(
        "{FAMILY_PREFIX}{}_{}_{}_",
        version.major(),
        version.minor(),
        version.patch()
    )
}

/// The iceoryx2 defaults with the Iggy prefix. It reads no `iceoryx2.toml`,
/// so both sides of a link get the same values.
///
/// # Panics
///
/// Panics if iceoryx2 rejects the prefix as a file name. The prefix holds
/// only ASCII letters, digits and `_`, so this does not occur.
#[must_use]
#[expect(
    clippy::expect_used,
    reason = "the prefix holds only ASCII letters, digits and `_`, which iceoryx2 accepts in a \
              file name"
)]
pub fn config() -> Config {
    let mut config = Config::default();
    config.global.prefix =
        FileName::new(prefix().as_bytes()).expect("the Iggy prefix is a valid file name");
    config
}

/// [`config`] for the server, with no cleanup of dead nodes inside other calls.
///
/// iceoryx2 runs such a cleanup inside a node creation, a node drop and a
/// service open by default. It can wait, and a shard thread must not. The
/// server runs the cleanup itself, at boot and in its sweep, off the shard
/// threads.
#[must_use]
pub fn server_config() -> Config {
    let mut config = config();
    config.global.node.cleanup_dead_nodes_on_creation = false;
    config.global.node.cleanup_dead_nodes_on_destruction = false;
    config.global.service.cleanup_dead_nodes_on_open = false;
    config
}

/// Creates a node. iceoryx2 installs no signal handler for it, because
/// the process of the caller owns its signals.
///
/// # Errors
///
/// Returns an error if iceoryx2 cannot create the node.
pub fn node<S: Service>(config: &Config) -> Result<Node<S>, NodeCreationFailure> {
    NodeBuilder::new()
        .config(config)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<S>()
}

/// The iceoryx2 service name `name`.
pub(crate) fn service_name(name: &str) -> Result<ServiceName, InvalidServiceName> {
    ServiceName::new(name).map_err(|source| InvalidServiceName {
        name: name.to_owned(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::name::MAX_SERVICE_NAME_LENGTH;

    #[test]
    fn refused_service_name_keeps_the_name_and_the_cause() {
        let too_long = "n".repeat(MAX_SERVICE_NAME_LENGTH + 1);

        assert_eq!(service_name("iggy/wake").unwrap().as_str(), "iggy/wake");
        assert_eq!(
            service_name(""),
            Err(InvalidServiceName {
                name: String::new(),
                source: ServiceNameError::InvalidContent,
            })
        );
        assert_eq!(
            service_name(&too_long),
            Err(InvalidServiceName {
                name: too_long.clone(),
                source: ServiceNameError::ExceedsMaximumLength,
            })
        );
    }

    #[test]
    fn prefix_names_the_linked_release() {
        let prefix = prefix();
        let parts: Vec<&str> = prefix.split('_').collect();

        assert_eq!(parts.len(), 5, "{prefix}");
        assert_eq!(parts[0], "iggy");
        assert!(parts[1..4].iter().all(|part| part.parse::<u16>().is_ok()));
        assert_eq!(parts[4], "");
    }

    #[test]
    fn longest_prefix_is_a_valid_file_name() {
        assert!(FileName::new(b"iggy_65535_65535_65535_").is_ok());
    }

    #[test]
    fn config_carries_the_prefix() {
        let config = config();

        assert_eq!(config.global.prefix.to_string(), prefix());
    }
}
