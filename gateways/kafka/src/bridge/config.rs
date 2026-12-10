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

//! The configuration of the Iggy bridge, read from the `IGGY_KAFKA_*` environment.

use std::env::VarError;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Duration;

use iggy::prelude::IggyByteSize;
use iggy_common::{MAX_IPC_NAME_LEN, is_valid_ipc_name};
use secrecy::SecretString;
use tracing::warn;

use crate::bridge::error::BridgeError;
use crate::bridge::nodes::KnownNodes;
use crate::bridge::sign_ins::SignIns;
use crate::bridge::topic_map::{TopicMapping, validate_identifier_name};
use crate::bridge::topic_settings::TopicDefaults;
use crate::env::parse_bool;

/// Iggy address used when `IGGY_KAFKA_IGGY_ADDR` is unset.
///
/// `pub(crate)` because `auth` falls back to it too: both read the same variable for the same
/// purpose, and a second copy is a second thing to forget when this one moves.
pub(crate) const DEFAULT_IGGY_ADDR: &str = "127.0.0.1:8090";
/// Matches `DEFAULT_ROOT_USERNAME` (`core/server/src/boot/credentials.rs`) - the root user's
/// username is always `iggy` regardless of how its password was provisioned, so defaulting this
/// one field is safe. The password is a different story - see why there is no
/// `DEFAULT_IGGY_PASSWORD` at [`IggyBridgeConfig::from_env`].
const DEFAULT_IGGY_USERNAME: &str = "iggy";
/// Iggy's default `message_bus.max_message_size`.
pub const DEFAULT_MAX_MESSAGE_SIZE: u64 = 64 * 1024 * 1024;
/// Fetch requests that read from Iggy at once, when `IGGY_KAFKA_FETCH_SLOTS` is unset.
pub const DEFAULT_FETCH_SLOTS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
/// Most read slots. Each opens an Iggy session at startup, and Iggy holds 8192 for every client
/// of the cluster, so a typo cannot take them or the memory of their clients.
pub const MAX_FETCH_SLOTS: usize = 256;
/// Record waits that the gateway holds in Iggy at once, when `IGGY_KAFKA_RECORD_WAITS` is unset:
/// one for each of 128 topics of one partition that consumers of this gateway wait on.
pub const DEFAULT_RECORD_WAITS: usize = 128;
/// Most record waits. They spread over Iggy clients of 32 waits each, each with a session of its
/// own, so 1024 waits take 32 sessions.
pub const MAX_RECORD_WAITS: usize = 1024;

/// How the gateway reaches Iggy: the bridge's own clients and the SASL credential check alike.
///
/// Separate from the gateway's own listener security. A deployment can terminate TLS on the Kafka
/// side and still speak plain TCP to a co-located Iggy, or the reverse, and the two are configured
/// independently because they protect different hops.
#[derive(Debug, Clone, Default)]
pub struct IggyTls {
    /// Whether the clients reach Iggy over TLS. Off by default.
    pub enabled: bool,
    /// Name checked against the server certificate. Empty means derive it from the address.
    pub domain: String,
    /// PEM roots to trust. Unset uses the SDK's bundled roots, not the system trust store.
    pub ca_file: Option<String>,
}

impl IggyTls {
    /// The `IGGY_KAFKA_*` vars [`Self::from_env`] reads.
    pub const KNOWN_ENV_VARS: &'static [&'static str] = &[
        "IGGY_KAFKA_IGGY_TLS_ENABLED",
        "IGGY_KAFKA_IGGY_TLS_DOMAIN",
        "IGGY_KAFKA_IGGY_TLS_CA_FILE",
    ];

    /// Reads the transport security of the Iggy hop from the environment.
    ///
    /// # Errors
    ///
    /// Returns a message naming the offending variable when `IGGY_KAFKA_IGGY_TLS_ENABLED` is set
    /// to anything but `true` or `false`, or when material is configured with the switch off.
    /// Defaulting a mistyped security switch to off is how a deployment ends up sending
    /// passwords in the clear while believing it does not.
    pub fn from_env() -> Result<Self, String> {
        // Unset reads as off; only a value that is set and unrecognised is an error, which is
        // what `parse_bool` decides for every switch in this gateway.
        let enabled = match std::env::var("IGGY_KAFKA_IGGY_TLS_ENABLED") {
            Ok(raw) => parse_bool("IGGY_KAFKA_IGGY_TLS_ENABLED", &raw)?,
            Err(_) => false,
        };
        let domain = std::env::var("IGGY_KAFKA_IGGY_TLS_DOMAIN").unwrap_or_default();
        let ca_file = std::env::var("IGGY_KAFKA_IGGY_TLS_CA_FILE").ok();
        // Configuring TLS material and leaving the switch off is the same "believes TLS is on"
        // mistake the value check above exists to catch, reached through the unset path instead of
        // a typo. Silently ignoring it would send credentials in the clear.
        if !enabled && (!domain.is_empty() || ca_file.is_some()) {
            return Err(
                "IGGY_KAFKA_IGGY_TLS_DOMAIN or IGGY_KAFKA_IGGY_TLS_CA_FILE is set but \
                 IGGY_KAFKA_IGGY_TLS_ENABLED is not true; the connection to Iggy would be in the \
                 clear despite the TLS configuration"
                    .to_string(),
            );
        }
        Ok(Self {
            enabled,
            domain,
            ca_file,
        })
    }
}

/// How many producers get an Iggy session of their own, and how long one stays open unused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceSessionLimits {
    /// Sessions open at once, each an Iggy connection. Producers past it share one more. With 0
    /// every producer shares that one, and sends run one at a time.
    pub max: usize,
    /// A session unused this long closes.
    pub idle: Duration,
}

impl Default for ProduceSessionLimits {
    fn default() -> Self {
        Self {
            max: 256,
            idle: Duration::from_mins(10),
        }
    }
}

impl ProduceSessionLimits {
    /// The defaults, with `IGGY_KAFKA_PRODUCE_SESSIONS` and `IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS`
    /// applied.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidConfig`] if either does not parse.
    pub fn from_env() -> Result<Self, BridgeError> {
        let mut limits = Self::default();
        if let Ok(value) = std::env::var("IGGY_KAFKA_PRODUCE_SESSIONS") {
            limits.max = value.parse().map_err(|_| {
                BridgeError::InvalidConfig(format!(
                    "IGGY_KAFKA_PRODUCE_SESSIONS '{value}' is not a count, for example 256"
                ))
            })?;
        }
        if let Ok(value) = std::env::var("IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS") {
            // 0 would close a session between two requests of a busy producer.
            let seconds = value.parse().ok().filter(|seconds| *seconds > 0);
            limits.idle = seconds.map(Duration::from_secs).ok_or_else(|| {
                BridgeError::InvalidConfig(format!(
                    "IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS '{value}' is not a number of seconds \
                     above 0, for example 600"
                ))
            })?;
        }
        Ok(limits)
    }
}

/// Connection + topic-mapping config for [`IggyBridge`](crate::bridge::iggy_bridge::IggyBridge).
///
/// `Debug` is safe to derive: `password` is `SecretString`, which redacts on `Debug` by design
/// (`secrecy` crate) - never add a plain `String` credential field here without the same
/// treatment.
#[derive(Debug, Clone)]
pub struct IggyBridgeConfig {
    /// The Iggy server that each new client dials first, as `host:port`.
    pub address: String,
    /// The Iggy user that the bridge's clients sign in as.
    pub username: String,
    /// The password of [`Self::username`].
    pub password: SecretString,
    /// Which Iggy stream and topic each Kafka topic maps to.
    pub topic_mapping: TopicMapping,
    /// Iggy's `message_bus.max_message_size`, in bytes. Larger partitions answer 10.
    pub max_message_size: u64,
    /// Fetch requests that read from Iggy at once, each on an Iggy client of its own. At most
    /// [`MAX_FETCH_SLOTS`], which [`IggyBridge::connect`](crate::bridge::IggyBridge::connect)
    /// checks too.
    pub fetch_slots: NonZeroUsize,
    /// Waits in Iggy for the next record of the topics that Fetches wait on, on Iggy clients of
    /// 32 waits each. They count against Iggy's quota of deferred polls, which native long polls
    /// share. 0 turns them off. At most [`MAX_RECORD_WAITS`], which
    /// [`IggyBridge::connect`](crate::bridge::IggyBridge::connect) checks too.
    pub record_waits: usize,
    /// Transport security of every client the bridge opens.
    pub tls: IggyTls,
    /// Move each client the bridge opens to the SDK's shared memory link after its sign-in, when
    /// the server runs on the same host. `None` keeps every client on TCP. The value is the
    /// server's `ipc.name`, and empty uses the TCP port the client dials. A client that cannot use
    /// the link stays on TCP. Linux only. The link does not encrypt, even with `tls` on, and the
    /// SASL credential check stays on TCP.
    pub ipc: Option<String>,
    /// How many producers get an Iggy session of their own.
    pub produce_sessions: ProduceSessionLimits,
    /// Pass the producer of an idempotent Kafka batch to Iggy, so the partition writes the batch
    /// once. On by default. Iggy clients from before the 0.10.0 release cannot poll such batches.
    /// When off, a retry of an idempotent producer can write its records twice, or after later
    /// ones.
    pub idempotent_producers: bool,
    /// The nodes of the last roster the bridge read, which each new client dials after `address`.
    /// No variable sets it: the bridge fills it, and every clone of this config shares it.
    pub nodes: KnownNodes,
    /// The gate of the sign-ins of the bridge's clients. [`SignIns`] names the two that skip it.
    /// No variable sets it, and every clone of this config shares it.
    pub sign_ins: SignIns,
    /// Settings of the topics the gateway creates, where the request names none.
    pub topic_defaults: TopicDefaults,
}

impl IggyBridgeConfig {
    /// The complete set of `IGGY_KAFKA_*` vars this module reads. `main.rs`'s
    /// `reject_unknown_kafka_env_vars` checks this list *and* its own separate
    /// `KNOWN_KAFKA_ENV_VARS`, not one merged copy - a var added only here is already
    /// recognized there with no corresponding edit needed, and vice versa. A var this module
    /// reads still has to be listed *somewhere* the guard checks, or a typo silently no-ops
    /// instead of surfacing (`IGGY_KAFKA_` is a `SERVER_ALLOWED_ENV_PREFIXES` entry in
    /// `core/configs`, so the server's own unknown-variable check doesn't cover this namespace
    /// either).
    pub const KNOWN_ENV_VARS: &'static [&'static str] = &[
        "IGGY_KAFKA_IGGY_ADDR",
        "IGGY_KAFKA_IGGY_USERNAME",
        "IGGY_KAFKA_IGGY_PASSWORD",
        "IGGY_KAFKA_IGGY_STREAM",
        "IGGY_KAFKA_TOPIC_MAP_PATH",
        "IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE",
        "IGGY_KAFKA_IGGY_TLS_ENABLED",
        "IGGY_KAFKA_IGGY_TLS_DOMAIN",
        "IGGY_KAFKA_IGGY_TLS_CA_FILE",
        "IGGY_KAFKA_IGGY_IPC_ENABLED",
        "IGGY_KAFKA_IGGY_IPC_NAME",
        "IGGY_KAFKA_FETCH_SLOTS",
        "IGGY_KAFKA_RECORD_WAITS",
        "IGGY_KAFKA_PRODUCE_SESSIONS",
        "IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS",
        "IGGY_KAFKA_IDEMPOTENT_PRODUCERS",
        "IGGY_KAFKA_TOPIC_RETENTION_MS",
        "IGGY_KAFKA_TOPIC_RETENTION_BYTES",
        "IGGY_KAFKA_TOPIC_DURABILITY",
        "IGGY_KAFKA_TOPIC_PARTITIONS",
        "IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS",
        "IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC",
    ];

    /// Builds config from `IGGY_KAFKA_*` env vars, defaulting to the Iggy server's own
    /// out-of-the-box address and root username.
    ///
    /// `IGGY_KAFKA_IGGY_PASSWORD` has no default and must be set explicitly. `iggy-server` only
    /// provisions the well-known `iggy`/`iggy` root credentials when started with
    /// `--with-default-root-credentials` (`args.rs`, itself documented "INSECURE - FOR DEVELOPMENT
    /// ONLY!"). Otherwise the operator supplies `IGGY_ROOT_PASSWORD`, which no constant here could
    /// ever guess. Defaulting the password to `"iggy"` would make this bridge
    /// silently authenticate as root, with the credential in no config file and no log, on any
    /// server that does happen to run dev-flagged - the failure mode of getting it wrong is a
    /// loud, immediate auth rejection instead.
    ///
    /// `IGGY_KAFKA_IGGY_STREAM` and `IGGY_KAFKA_TOPIC_MAP_PATH` both influence the mapping's
    /// default stream; when both are set, the TOML file's own `default_stream` wins and
    /// `IGGY_KAFKA_IGGY_STREAM` is ignored entirely for the topics it covers (a TOML file is a
    /// complete mapping document, not an overlay) - a `warn!` fires so that isn't silently
    /// mysterious to whoever set the env var expecting it to matter.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidConfig`] if `IGGY_KAFKA_IGGY_PASSWORD` is unset or empty, if
    /// `IGGY_KAFKA_IGGY_USERNAME` is set but empty, or if `IGGY_KAFKA_TOPIC_MAP_PATH` is set but
    /// the file is missing, fails to parse, or fails validation (e.g. a malformed mapping key or
    /// an empty `default_stream`), or if `IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE`,
    /// `IGGY_KAFKA_IGGY_IPC_ENABLED`, `IGGY_KAFKA_FETCH_SLOTS`, `IGGY_KAFKA_RECORD_WAITS`,
    /// `IGGY_KAFKA_PRODUCE_SESSIONS`, `IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS`,
    /// `IGGY_KAFKA_IDEMPOTENT_PRODUCERS` or one of [`TopicDefaults::KNOWN_ENV_VARS`] does not
    /// parse.
    pub fn from_env() -> Result<Self, BridgeError> {
        let address =
            std::env::var("IGGY_KAFKA_IGGY_ADDR").unwrap_or_else(|_| DEFAULT_IGGY_ADDR.to_string());
        let username = std::env::var("IGGY_KAFKA_IGGY_USERNAME")
            .unwrap_or_else(|_| DEFAULT_IGGY_USERNAME.to_string());
        // set-but-empty (`VAR=""`) is `Ok("")` from `env::var`, not `Err` - distinct from unset,
        // and unchecked here would otherwise pass both cleanly through to a login attempt neither
        // could ever satisfy.
        if username.is_empty() {
            return Err(BridgeError::InvalidConfig(
                "IGGY_KAFKA_IGGY_USERNAME must not be empty".to_string(),
            ));
        }
        let password = std::env::var("IGGY_KAFKA_IGGY_PASSWORD").map_err(|_| {
            BridgeError::InvalidConfig(
                "IGGY_KAFKA_IGGY_PASSWORD must be set: the iggy-server root password is the \
                 operator's own unless started with --with-default-root-credentials, so there is \
                 no safe default to fall back to. To run without Iggy, in stub mode, set \
                 IGGY_KAFKA_BRIDGE_ENABLED=false"
                    .to_string(),
            )
        })?;
        if password.is_empty() {
            return Err(BridgeError::InvalidConfig(
                "IGGY_KAFKA_IGGY_PASSWORD must not be empty".to_string(),
            ));
        }
        let stream_env = std::env::var("IGGY_KAFKA_IGGY_STREAM").ok();
        let topic_map_path = std::env::var("IGGY_KAFKA_TOPIC_MAP_PATH").ok();

        let topic_mapping = if let Some(path) = topic_map_path {
            if stream_env.is_some() {
                warn!(
                    "IGGY_KAFKA_IGGY_STREAM is set but ignored: IGGY_KAFKA_TOPIC_MAP_PATH's own \
                     default_stream takes precedence"
                );
            }
            TopicMapping::from_file(Path::new(&path))?
        } else {
            // Validated here, not unconditionally above: on the file branch above,
            // IGGY_KAFKA_IGGY_STREAM is ignored entirely (the warn! there already says so), so a
            // padded or empty value must not hard-fail startup when a topic-map file is also set.
            // TopicMapping::new below validates default_stream on this branch too, but its own
            // message says "topic mapping's default_stream", not IGGY_KAFKA_IGGY_STREAM, leaving
            // whoever reads the error to work out which env var that phrase actually refers to.
            // Checked here first so the message names the var an operator can actually go fix.
            if let Some(ref stream) = stream_env {
                validate_identifier_name("IGGY_KAFKA_IGGY_STREAM", stream)?;
            }
            TopicMapping::new(
                stream_env.unwrap_or_else(|| "kafka".to_string()),
                std::collections::HashMap::new(),
            )?
        };

        // Off by default: each commit then costs one more write to Iggy.
        let topic_mapping = match std::env::var("IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC") {
            Ok(raw)
                if parse_bool("IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC", &raw)
                    .map_err(BridgeError::InvalidConfig)? =>
            {
                topic_mapping.with_consumer_offsets()?
            }
            _ => topic_mapping,
        };

        let max_message_size = match std::env::var("IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE") {
            Err(_) => DEFAULT_MAX_MESSAGE_SIZE,
            Ok(value) => value
                .parse::<IggyByteSize>()
                .ok()
                .map(|size| size.as_bytes_u64())
                .filter(|bytes| *bytes > 0)
                .ok_or_else(|| {
                    BridgeError::InvalidConfig(format!(
                        "IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE '{value}' is not a size, for example 64MiB"
                    ))
                })?,
        };

        let fetch_slots = match std::env::var("IGGY_KAFKA_FETCH_SLOTS") {
            Err(_) => DEFAULT_FETCH_SLOTS,
            // With 0, no Fetch could read.
            Ok(value) => value
                .parse::<NonZeroUsize>()
                .ok()
                .filter(|slots| slots.get() <= MAX_FETCH_SLOTS)
                .ok_or_else(|| {
                    BridgeError::InvalidConfig(format!(
                        "IGGY_KAFKA_FETCH_SLOTS '{value}' is not a count from 1 to \
                         {MAX_FETCH_SLOTS}, for example 4"
                    ))
                })?,
        };

        let tls = IggyTls::from_env().map_err(BridgeError::InvalidConfig)?;
        let produce_sessions = ProduceSessionLimits::from_env()?;

        let idempotent_producers = match std::env::var("IGGY_KAFKA_IDEMPOTENT_PRODUCERS") {
            Ok(raw) => parse_bool("IGGY_KAFKA_IDEMPOTENT_PRODUCERS", &raw)
                .map_err(BridgeError::InvalidConfig)?,
            Err(_) => true,
        };
        let topic_defaults = TopicDefaults::from_env().map_err(BridgeError::InvalidConfig)?;

        Ok(Self {
            address,
            username,
            password: SecretString::from(password),
            topic_mapping,
            max_message_size,
            fetch_slots,
            record_waits: record_waits_from_env()?,
            ipc: ipc_enabled(&tls)?.then_some(ipc_name()?),
            tls,
            produce_sessions,
            idempotent_producers,
            nodes: KnownNodes::default(),
            sign_ins: SignIns::default(),
            topic_defaults,
        })
    }
}

/// `IGGY_KAFKA_RECORD_WAITS`, or [`DEFAULT_RECORD_WAITS`] when it is unset.
fn record_waits_from_env() -> Result<usize, BridgeError> {
    // With 0, every waiting Fetch keeps to its probe rounds.
    std::env::var("IGGY_KAFKA_RECORD_WAITS").map_or_else(
        |_| Ok(DEFAULT_RECORD_WAITS),
        |value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|waits| *waits <= MAX_RECORD_WAITS)
                .ok_or_else(|| {
                    BridgeError::InvalidConfig(format!(
                        "IGGY_KAFKA_RECORD_WAITS '{value}' is not a count from 0 to \
                         {MAX_RECORD_WAITS}, for example 128"
                    ))
                })
        },
    )
}

/// `IGGY_KAFKA_IGGY_IPC_ENABLED`. When unset, on only on Linux and with `tls` off. The SDK has
/// the link nowhere else and warns for each client that asks for it. The link does not encrypt,
/// so only the operator can move clients off TLS.
fn ipc_enabled(tls: &IggyTls) -> Result<bool, BridgeError> {
    read_env_var("IGGY_KAFKA_IGGY_IPC_ENABLED")?
        .map_or(Ok(cfg!(target_os = "linux") && !tls.enabled), |raw| {
            parse_bool("IGGY_KAFKA_IGGY_IPC_ENABLED", &raw).map_err(BridgeError::InvalidConfig)
        })
}

/// `IGGY_KAFKA_IGGY_IPC_NAME`, empty when unset. The SDK refuses a bad name only when the
/// bridge connects, with an error that names no variable.
fn ipc_name() -> Result<String, BridgeError> {
    let name = read_env_var("IGGY_KAFKA_IGGY_IPC_NAME")?.unwrap_or_default();
    if is_valid_ipc_name(&name) {
        return Ok(name);
    }
    Err(BridgeError::InvalidConfig(format!(
        "IGGY_KAFKA_IGGY_IPC_NAME '{name}' is not the ipc.name of an Iggy server: at most \
         {MAX_IPC_NAME_LEN} ASCII letters, digits, '-' or '_'"
    )))
}

/// The value of `name`, `None` when it is unset. A value that is not UTF-8 is an error, so that
/// a garbled setting never falls back to the default.
fn read_env_var(name: &str) -> Result<Option<String>, BridgeError> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(value)) => Err(BridgeError::InvalidConfig(format!(
            "{name} '{}' is not valid UTF-8",
            value.to_string_lossy()
        ))),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::ffi::OsStr;
    #[cfg(unix)]
    use std::os::unix::ffi::OsStrExt;

    use serial_test::serial;

    use super::*;
    use crate::auth::IggyAuthenticator;

    #[test]
    fn given_the_iggy_tls_variables_should_be_listed_by_every_reader() {
        for var in IggyTls::KNOWN_ENV_VARS {
            assert!(
                IggyBridgeConfig::KNOWN_ENV_VARS.contains(var),
                "{var} is read by the bridge and must be in its list"
            );
            assert!(
                IggyAuthenticator::KNOWN_ENV_VARS.contains(var),
                "{var} is read by the SASL credential check and must be in its list"
            );
        }
    }

    #[test]
    fn given_the_topic_default_variables_should_be_listed_by_the_bridge() {
        for var in TopicDefaults::KNOWN_ENV_VARS {
            assert!(
                IggyBridgeConfig::KNOWN_ENV_VARS.contains(var),
                "{var} is read by the bridge and must be in its list"
            );
        }
    }

    fn test_config() -> IggyBridgeConfig {
        IggyBridgeConfig {
            address: "127.0.0.1:8090".to_string(),
            username: "iggy".to_string(),
            password: SecretString::from("iggy"),
            topic_mapping: TopicMapping::new("kafka".to_string(), std::collections::HashMap::new())
                .expect("valid mapping for this test's fixture data"),
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            fetch_slots: DEFAULT_FETCH_SLOTS,
            record_waits: DEFAULT_RECORD_WAITS,
            tls: IggyTls::default(),
            ipc: Some(String::new()),
            produce_sessions: ProduceSessionLimits::default(),
            idempotent_producers: false,
            nodes: KnownNodes::default(),
            sign_ins: SignIns::default(),
            topic_defaults: TopicDefaults::default(),
        }
    }

    #[test]
    fn debug_output_does_not_expose_password() {
        // A distinctive value, not the shared fixture's "iggy" - that string also appears as the
        // username and inside the struct's own name, which would make a substring check here
        // pass trivially regardless of whether the password field itself is actually redacted.
        let mut config = test_config();
        config.password = SecretString::from("correct-horse-battery-staple");
        let debug_output = format!("{config:?}");
        assert!(
            !debug_output.contains("correct-horse-battery-staple"),
            "Debug output must not expose the plaintext password: {debug_output}"
        );
    }

    /// Regression test for coverage: every other `from_env` test sets `IGGY_KAFKA_IGGY_ADDR`/
    /// `_USERNAME`/`_STREAM` explicitly (or goes through the topic-map-file branch), so the four
    /// documented defaults - address, username, no-file branch, and `default_stream` - never
    /// actually ran.
    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_uses_documented_defaults_when_only_password_is_set() {
        // Safety: process-wide, not per-variable - env::set_var/remove_var race any concurrent
        // env read or write on another thread, not just ones touching these same vars.
        // #[serial] (this test's own attribute) is what prevents that.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::remove_var("IGGY_KAFKA_IGGY_ADDR");
            std::env::remove_var("IGGY_KAFKA_IGGY_USERNAME");
            std::env::remove_var("IGGY_KAFKA_IGGY_STREAM");
            std::env::remove_var("IGGY_KAFKA_TOPIC_MAP_PATH");
            std::env::remove_var("IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE");
            std::env::remove_var("IGGY_KAFKA_IGGY_TLS_ENABLED");
            std::env::remove_var("IGGY_KAFKA_IGGY_TLS_DOMAIN");
            std::env::remove_var("IGGY_KAFKA_IGGY_TLS_CA_FILE");
            std::env::remove_var("IGGY_KAFKA_FETCH_SLOTS");
            std::env::remove_var("IGGY_KAFKA_RECORD_WAITS");
            std::env::remove_var("IGGY_KAFKA_PRODUCE_SESSIONS");
            std::env::remove_var("IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS");
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
        }

        let config = result.expect("valid config from documented defaults alone");
        assert_eq!(config.max_message_size, DEFAULT_MAX_MESSAGE_SIZE);
        assert_eq!(config.fetch_slots, DEFAULT_FETCH_SLOTS);
        assert_eq!(config.record_waits, DEFAULT_RECORD_WAITS);
        assert!(
            !config.tls.enabled,
            "the Iggy hop is in the clear unless switched on"
        );
        assert_eq!(config.produce_sessions, ProduceSessionLimits::default());
        assert_eq!(config.address, "127.0.0.1:8090");
        assert_eq!(config.username, "iggy");
        assert_eq!(config.topic_mapping.default_stream(), "kafka");
        // No overrides in the no-file default: an arbitrary topic must resolve via the plain
        // default-stream rule, not fall through to some file-loaded override.
        assert_eq!(
            config.topic_mapping.resolve("anything"),
            ("kafka", "anything")
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_reads_the_iggy_message_size_cap() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE", "1MiB");
        }
        let one_mebibyte = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE", "lots");
        }
        let garbage = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE");
        }

        assert_eq!(one_mebibyte.unwrap().max_message_size, 1024 * 1024);
        assert!(matches!(garbage, Err(BridgeError::InvalidConfig(_))));
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_reads_the_fetch_slot_count() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_FETCH_SLOTS", "16");
        }
        let sixteen = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_FETCH_SLOTS", MAX_FETCH_SLOTS.to_string());
        }
        let most = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_FETCH_SLOTS", (MAX_FETCH_SLOTS + 1).to_string());
        }
        let too_many = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_FETCH_SLOTS", "0");
        }
        let none = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_FETCH_SLOTS", "some");
        }
        let garbage = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_FETCH_SLOTS");
        }

        assert_eq!(sixteen.unwrap().fetch_slots.get(), 16);
        assert_eq!(most.unwrap().fetch_slots.get(), MAX_FETCH_SLOTS);
        for refused in [too_many, none, garbage] {
            assert!(
                matches!(
                    &refused,
                    Err(BridgeError::InvalidConfig(message)) if message.contains("IGGY_KAFKA_FETCH_SLOTS")
                ),
                "{refused:?}"
            );
        }
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_reads_the_record_wait_count() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_RECORD_WAITS", "0");
        }
        let off = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_RECORD_WAITS", MAX_RECORD_WAITS.to_string());
        }
        let most = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var(
                "IGGY_KAFKA_RECORD_WAITS",
                (MAX_RECORD_WAITS + 1).to_string(),
            );
        }
        let too_many = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_RECORD_WAITS", "some");
        }
        let garbage = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_RECORD_WAITS");
        }

        assert_eq!(off.unwrap().record_waits, 0, "0 turns record waits off");
        assert_eq!(most.unwrap().record_waits, MAX_RECORD_WAITS);
        for refused in [too_many, garbage] {
            assert!(
                matches!(
                    &refused,
                    Err(BridgeError::InvalidConfig(message)) if message.contains("IGGY_KAFKA_RECORD_WAITS")
                ),
                "{refused:?}"
            );
        }
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_reads_the_produce_session_limits() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_PRODUCE_SESSIONS", "0");
            std::env::set_var("IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS", "30");
        }
        let set = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_PRODUCE_SESSIONS", "many");
        }
        let bad_count = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_PRODUCE_SESSIONS", "8");
            std::env::set_var("IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS", "0");
        }
        let no_idle = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_PRODUCE_SESSIONS");
            std::env::remove_var("IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS");
        }

        assert_eq!(
            set.unwrap().produce_sessions,
            ProduceSessionLimits {
                max: 0,
                idle: Duration::from_secs(30),
            },
            "0 sessions is a choice: every producer on one client"
        );
        assert!(matches!(bad_count, Err(BridgeError::InvalidConfig(_))));
        assert!(matches!(no_idle, Err(BridgeError::InvalidConfig(_))));
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_reads_the_idempotent_producers_switch() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
        }
        let unset = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IDEMPOTENT_PRODUCERS", "false");
        }
        let off = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IDEMPOTENT_PRODUCERS", "yes");
        }
        let garbage = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IDEMPOTENT_PRODUCERS");
        }

        assert!(unset.unwrap().idempotent_producers, "on by default");
        assert!(!off.unwrap().idempotent_producers);
        assert!(matches!(garbage, Err(BridgeError::InvalidConfig(_))));
    }

    #[test]
    #[serial]
    fn from_env_reads_the_shared_memory_link_settings() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_ENABLED");
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_NAME");
            std::env::remove_var("IGGY_KAFKA_IGGY_TLS_ENABLED");
        }
        let unset = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_TLS_ENABLED", "true");
        }
        let unset_with_tls = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_ENABLED", "true");
        }
        let set_with_tls = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_TLS_ENABLED");
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_ENABLED", "false");
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_NAME", "replica_1-A");
        }
        let off = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_ENABLED", "true");
        }
        let named = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_ENABLED", "yes");
        }
        let garbage = IggyBridgeConfig::from_env();
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_ENABLED", "true");
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_NAME", "replica/1");
        }
        let bad_name = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_ENABLED");
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_NAME");
        }

        assert_eq!(
            unset.unwrap().ipc.as_deref(),
            cfg!(target_os = "linux").then_some(""),
            "on by default where the SDK has the link, which it names by the dialed port"
        );
        assert_eq!(
            unset_with_tls.unwrap().ipc,
            None,
            "the link does not encrypt, so TLS clients stay on TLS by default"
        );
        assert!(
            set_with_tls.unwrap().ipc.is_some(),
            "the operator can move TLS clients to the link"
        );
        assert_eq!(off.unwrap().ipc, None);
        assert_eq!(named.unwrap().ipc.as_deref(), Some("replica_1-A"));
        assert!(
            matches!(
                &garbage,
                Err(BridgeError::InvalidConfig(message))
                    if message.contains("IGGY_KAFKA_IGGY_IPC_ENABLED")
            ),
            "{garbage:?}"
        );
        assert!(
            matches!(
                &bad_name,
                Err(BridgeError::InvalidConfig(message))
                    if message.contains("IGGY_KAFKA_IGGY_IPC_NAME")
            ),
            "{bad_name:?}"
        );
    }

    /// A garbled value must stop the bridge, never act as an unset variable whose default turns
    /// the link on.
    #[cfg(unix)]
    #[test]
    #[serial]
    fn from_env_refuses_shared_memory_link_settings_that_are_not_utf8() {
        let not_utf8 = OsStr::from_bytes(b"replica\xff");
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_NAME");
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_ENABLED", not_utf8);
        }
        let enabled = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_ENABLED");
            std::env::set_var("IGGY_KAFKA_IGGY_IPC_NAME", not_utf8);
        }
        let name = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_IPC_NAME");
        }

        for (variable, result) in [
            ("IGGY_KAFKA_IGGY_IPC_ENABLED", enabled),
            ("IGGY_KAFKA_IGGY_IPC_NAME", name),
        ] {
            assert!(
                matches!(
                    &result,
                    Err(BridgeError::InvalidConfig(message))
                        if message.contains(variable) && message.contains("not valid UTF-8")
                ),
                "{result:?}"
            );
        }
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_rejects_missing_password() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
        }
        let result = IggyBridgeConfig::from_env();
        assert!(
            matches!(result, Err(BridgeError::InvalidConfig(_))),
            "no default password must mean no default: {result:?}"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_rejects_empty_password() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "");
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
        }
        assert!(
            matches!(result, Err(BridgeError::InvalidConfig(_))),
            "set-but-empty (VAR=\"\") must not be treated as a usable password: {result:?}"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_rejects_empty_username() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_IGGY_USERNAME", "");
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_USERNAME");
        }
        assert!(
            matches!(result, Err(BridgeError::InvalidConfig(_))),
            "set-but-empty (VAR=\"\") must not skip the DEFAULT_IGGY_USERNAME fallback silently: \
             {result:?}"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_rejects_missing_topic_map_file() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_TOPIC_MAP_PATH", "/nonexistent/topic_map.toml");
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_TOPIC_MAP_PATH");
        }
        assert!(matches!(result, Err(BridgeError::InvalidConfig(_))));
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_prefers_topic_map_files_default_stream_over_env_var() {
        let file = tempfile::NamedTempFile::new().expect("create temp file");
        std::fs::write(file.path(), "default_stream = \"from-toml\"\n").expect("write temp file");

        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_IGGY_STREAM", "from-env");
            std::env::set_var("IGGY_KAFKA_TOPIC_MAP_PATH", file.path());
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_STREAM");
            std::env::remove_var("IGGY_KAFKA_TOPIC_MAP_PATH");
        }

        assert_eq!(
            result.expect("valid config").topic_mapping.default_stream(),
            "from-toml"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_ignores_invalid_stream_env_var_when_topic_map_file_is_set() {
        // Regression test: IGGY_KAFKA_IGGY_STREAM is documented (README.md) and warn!()-logged as
        // fully ignored once IGGY_KAFKA_TOPIC_MAP_PATH is set - a padded/empty value there must
        // not hard-fail startup on a var the map-file branch never reads.
        let file = tempfile::NamedTempFile::new().expect("create temp file");
        std::fs::write(file.path(), "default_stream = \"from-toml\"\n").expect("write temp file");

        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_IGGY_STREAM", " padded and invalid ");
            std::env::set_var("IGGY_KAFKA_TOPIC_MAP_PATH", file.path());
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_STREAM");
            std::env::remove_var("IGGY_KAFKA_TOPIC_MAP_PATH");
        }

        assert_eq!(
            result
                .expect("an ignored var's own invalidity must not fail startup")
                .topic_mapping
                .default_stream(),
            "from-toml"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_rejects_empty_stream_env_var() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_IGGY_STREAM", "");
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_STREAM");
        }
        assert!(matches!(result, Err(BridgeError::InvalidConfig(_))));
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn from_env_rejects_stream_env_var_with_whitespace_instead_of_trimming_it() {
        // Safety: process-wide, not per-variable - see the note on
        // from_env_uses_documented_defaults_when_only_password_is_set above.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_PASSWORD", "iggy");
            std::env::set_var("IGGY_KAFKA_IGGY_STREAM", " kafka ");
        }
        let result = IggyBridgeConfig::from_env();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_PASSWORD");
            std::env::remove_var("IGGY_KAFKA_IGGY_STREAM");
        }
        assert!(
            matches!(result, Err(BridgeError::InvalidConfig(_))),
            "must reject, not silently trim, and store a stream named ' kafka '"
        );
    }
}
