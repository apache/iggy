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

//! The `iggy-gateway-kafka` binary. It reads its configuration from the `IGGY_KAFKA_*` environment,
//! connects to Iggy, and serves Kafka clients until a shutdown signal. With `--check-ready` or
//! `--check-live` it asks that endpoint of a running gateway instead.

use std::fmt::Display;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use tokio::signal;
use tokio::sync::{Semaphore, broadcast};
use tokio::time::Instant;
use tracing::{info, warn};

use iggy_gateway_kafka::auth::{
    CachedAuthenticator, DEFAULT_CREDENTIAL_CACHE_LIFETIME, IggyAuthenticator, SaslAuthenticator,
};
use iggy_gateway_kafka::bridge::{BridgeError, IggyBridge, IggyBridgeConfig, IggyTls};
use iggy_gateway_kafka::env::parse_bool;
use iggy_gateway_kafka::listener::{
    BROKERS_BY_CLIENT_CIDR, ListenerConfig, SecurityProtocol, apply_advertised_listeners,
    check_brokers, check_brokers_by_client_cidr, parse_brokers, parse_brokers_by_client_cidr,
    parse_listeners,
};
use iggy_gateway_kafka::observability::{HealthCheck, HttpEndpoint, Observability, check};
use iggy_gateway_kafka::protocol::auto_topic_creation::AutoTopicCreationConfig;
use iggy_gateway_kafka::protocol::bounds_guard::MAX_REQUEST_ELEMENTS;
use iggy_gateway_kafka::server::{bind_listeners, init_tracing};
use iggy_gateway_kafka::tls::{ClientAuth, TlsConfig};
use iggy_gateway_kafka::{CoordinatorLog, GatewayConfig, KafkaGateway};

/// `--check-ready` or `--check-live` asks that path of a running gateway and exits 0 when it
/// answers 200, for a container health check in an image without an HTTP client.
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let Some(arg) = args.next() else {
        return serve().await;
    };
    let health: HealthCheck = arg.parse()?;
    if let Some(extra) = args.next() {
        return Err(format!("unexpected argument `{extra}` after {arg}").into());
    }
    let addr = load_http_addr()?
        .ok_or("IGGY_KAFKA_HTTP_ADDR is not set, so the gateway serves no endpoint to ask")?;
    Ok(check(addr, health).await?)
}

async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    // Held for the lifetime of main: dropping it stops the non-blocking log writer's worker
    // thread, and any buffered-but-unflushed log lines are lost. Binding to `_` instead of a
    // named variable would drop it immediately.
    let _tracing_guard = init_tracing();

    let config = load_config()?;
    let observability = Arc::new(Observability::new());
    // Before Iggy is reached, so a probe sees the gateway live, and not ready, while it waits.
    let http = match load_http_addr()? {
        Some(addr) => Some(
            HttpEndpoint::start(addr, Arc::clone(&observability))
                .await
                .map_err(|e| format!("failed to bind IGGY_KAFKA_HTTP_ADDR {addr}: {e}"))?,
        ),
        None => None,
    };
    let sasl_enabled = config.sasl_enabled();
    let credential_cache = load_credential_cache(sasl_enabled, bridge_enabled()?)?;
    let plaintext_sasl = config
        .listeners
        .iter()
        .any(|listener| listener.protocol == SecurityProtocol::SaslPlaintext);
    let give_up = Instant::now() + IGGY_STARTUP_LIMIT;
    let bridge = connect_bridge(sasl_enabled, give_up).await?;
    log_auto_topic_creation(&config, bridge.as_deref());
    // Loaded before the listeners bind, so no client waits in the backlog behind Iggy.
    let cluster_id = match &bridge {
        Some(bridge) => {
            let cluster_id = retry_until("load the Kafka cluster id", give_up, || {
                bridge.load_cluster_id()
            })
            .await
            .map_err(|e| e.to_string())?;
            retry_until("prepare __consumer_offsets", give_up, || {
                bridge.prepare_consumer_offsets()
            })
            .await
            .map_err(|e| e.to_string())?;
            Some(cluster_id)
        }
        None => None,
    };

    let listeners = bind_listeners(&config).map_err(|e| e.to_string())?;
    let credential_checks = config.max_concurrent_authentications;
    let mut server = KafkaGateway::new(config)
        .with_bridge(bridge.clone())
        .with_observability(observability);
    if let Some(cluster_id) = cluster_id {
        server = server.with_cluster_id(cluster_id);
    }
    if sasl_enabled {
        let mut authenticator = IggyAuthenticator::from_env()?;
        if let Some(bridge) = &bridge {
            authenticator = authenticator
                .with_nodes(bridge.known_nodes())
                .with_sign_ins(bridge.sign_ins());
        }
        if plaintext_sasl {
            // This is the hop the Kafka client's password actually crosses. The warning is tied
            // to the listener that exposes it, not to the Iggy hop, so encrypting the Iggy side
            // does not silence the only notice about this one.
            warn!(
                "SASL/PLAIN on the SASL_PLAINTEXT listener sends the password in the clear; use \
                 a SASL_SSL listener outside a trusted network"
            );
        }
        if !authenticator.is_tls_enabled() {
            warn!(
                "the credential check's link to Iggy is unencrypted; set \
                 IGGY_KAFKA_IGGY_TLS_ENABLED=true to encrypt it"
            );
        }
        info!("SASL/PLAIN enabled; credentials verified against {authenticator}");
        let mut checker: Arc<dyn SaslAuthenticator> = Arc::new(authenticator);
        if let (Some(bridge), Some(lifetime)) = (&bridge, credential_cache) {
            info!(
                lifetime_secs = lifetime.as_secs(),
                "a SASL login that succeeded answers its repeats while Iggy's metadata change log \
                 shows no change of the user"
            );
            checker = Arc::new(CachedAuthenticator::new(
                checker,
                Arc::clone(bridge.permission_board()),
                lifetime,
                credential_checks,
            ));
        }
        server = server.with_authenticator(checker);
    }

    let (tx, rx) = broadcast::channel(1);
    let mut server_task = tokio::spawn(async move { server.run(listeners, rx).await });

    let stopped_alone = tokio::select! {
        result = &mut server_task => Some(result),
        () = shutdown_signal() => None,
    };
    let outcome = if let Some(outcome) = stopped_alone {
        outcome
    } else {
        // Fails only once the server dropped its receiver, so it no longer waits for this signal.
        let _: Option<usize> = tx.send(()).ok();
        server_task.await
    };
    close_bridge(bridge.as_deref()).await;
    // Last, so an orchestrator reads not ready through the whole drain.
    if let Some(http) = http {
        http.stop().await;
    }
    Ok(outcome??)
}

/// How long startup waits for Iggy. A gateway can start before its Iggy node, and one connect of
/// the bridge gives up within 15 s.
const IGGY_STARTUP_LIMIT: Duration = Duration::from_secs(60);

/// The pause between two startup attempts to reach Iggy.
const IGGY_STARTUP_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Runs `attempt` until it succeeds. An error that a retry can fix starts a new attempt, until
/// `give_up`.
async fn retry_until<T, Attempt>(
    what: &str,
    give_up: Instant,
    mut attempt: impl FnMut() -> Attempt,
) -> Result<T, BridgeError>
where
    Attempt: Future<Output = Result<T, BridgeError>>,
{
    loop {
        match attempt().await {
            Err(error)
                if error.is_retriable()
                    && Instant::now() + IGGY_STARTUP_RETRY_INTERVAL < give_up =>
            {
                warn!("cannot {what} yet, retrying in {IGGY_STARTUP_RETRY_INTERVAL:?}: {error}");
                tokio::time::sleep(IGGY_STARTUP_RETRY_INTERVAL).await;
            }
            outcome => return outcome,
        }
    }
}

/// How long shutdown waits for the Iggy clients to sign out. The connection drain before it can
/// take 25 s of a 30 s grace period.
const BRIDGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Signs the bridge's Iggy clients out and shuts them down. Without it Iggy keeps each client's
/// session until its lease runs out.
async fn close_bridge(bridge: Option<&IggyBridge>) {
    let Some(bridge) = bridge else {
        return;
    };
    match tokio::time::timeout(BRIDGE_CLOSE_TIMEOUT, bridge.close()).await {
        Ok(Ok(())) => info!("Iggy bridge closed"),
        Ok(Err(error)) => warn!("the Iggy bridge did not close cleanly: {error}"),
        Err(_elapsed) => warn!(
            "the Iggy bridge did not close within {BRIDGE_CLOSE_TIMEOUT:?}: Iggy ends the \
             remaining sessions when their leases run out"
        ),
    }
}

/// The `IGGY_KAFKA_*` vars `load_config` itself reads. `IGGY_KAFKA_` is a
/// `SERVER_ALLOWED_ENV_PREFIXES` entry in `core/configs`, which trades away the server's
/// unknown-variable check for this whole namespace - a misspelled key here would otherwise
/// silently no-op instead of surfacing anywhere. `reject_unknown_kafka_env_vars` is this crate's
/// own replacement for that lost check.
///
/// Deliberately excludes `IggyBridgeConfig::KNOWN_ENV_VARS`: `reject_unknown_kafka_env_vars`
/// checks both lists rather than one merged copy, so a bridge var rename can't silently desync
/// this array from the one `bridge::config` actually reads.
const KNOWN_KAFKA_ENV_VARS: &[&str] = &[
    "IGGY_KAFKA_BIND_ADDR",
    "IGGY_KAFKA_ADVERTISED_HOST",
    "IGGY_KAFKA_ADVERTISED_PORT",
    "IGGY_KAFKA_LISTENERS",
    "IGGY_KAFKA_ADVERTISED_LISTENERS",
    "IGGY_KAFKA_TLS_CERT_FILE",
    "IGGY_KAFKA_TLS_KEY_FILE",
    "IGGY_KAFKA_TLS_CLIENT_AUTH",
    "IGGY_KAFKA_TLS_CLIENT_CA_FILE",
    "IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES",
    "IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS",
    "IGGY_KAFKA_MAX_CONNECTIONS",
    "IGGY_KAFKA_MAX_FRAME_SIZE",
    "IGGY_KAFKA_IDLE_TIMEOUT_SECS",
    "IGGY_KAFKA_READ_TIMEOUT_SECS",
    "IGGY_KAFKA_WRITE_TIMEOUT_SECS",
    "IGGY_KAFKA_SHUTDOWN_DRAIN_TIMEOUT_SECS",
    "IGGY_KAFKA_BRIDGE_ENABLED",
    "IGGY_KAFKA_INSTANCE_ID",
    "IGGY_KAFKA_NODE_ID",
    "IGGY_KAFKA_BROKERS",
    BROKERS_BY_CLIENT_CIDR,
    "IGGY_KAFKA_COORDINATOR_LOG",
    "IGGY_KAFKA_OFFSETS_RETENTION_MINUTES",
    "IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS",
    "IGGY_KAFKA_SASL_ENABLED",
    "IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS",
    "IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS",
    "IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS",
    "IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED",
    "IGGY_KAFKA_HTTP_ADDR",
    "IGGY_KAFKA_MAX_GROUPS",
    "IGGY_KAFKA_MAX_MEMBERS_PER_GROUP",
    "IGGY_KAFKA_MAX_TOTAL_MEMBERS",
    "IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES",
    "IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES",
    "IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST",
];

/// The variables of the single-listener form, which `IGGY_KAFKA_LISTENERS` replaces as a whole.
const SINGLE_LISTENER_ENV_VARS: &[&str] = &[
    "IGGY_KAFKA_BIND_ADDR",
    "IGGY_KAFKA_ADVERTISED_HOST",
    "IGGY_KAFKA_ADVERTISED_PORT",
    "IGGY_KAFKA_SASL_ENABLED",
];

/// The variables only a TLS listener reads.
const TLS_ENV_VARS: &[&str] = &[
    "IGGY_KAFKA_TLS_CERT_FILE",
    "IGGY_KAFKA_TLS_KEY_FILE",
    "IGGY_KAFKA_TLS_CLIENT_AUTH",
    "IGGY_KAFKA_TLS_CLIENT_CA_FILE",
    "IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES",
    "IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS",
];

/// Rejects any `IGGY_KAFKA_*` env var not in [`KNOWN_KAFKA_ENV_VARS`] or
/// [`IggyBridgeConfig::KNOWN_ENV_VARS`] - a typo (e.g. `IGGY_KAFKA_BIN_ADDR`) would otherwise be
/// silently ignored: the server's check in `core/configs` skips the whole `IGGY_KAFKA_` prefix, and
/// this crate's own `env_var()` only ever looks up exact known names, so nothing reads the
/// misspelled var and nothing warns either. Checking both lists is deliberate: a user who
/// exports a bridge var while `IGGY_KAFKA_BRIDGE_ENABLED` is off must not see a spurious
/// "unknown env var" rejection for a name this crate already recognizes.
fn reject_unknown_kafka_env_vars() -> Result<(), String> {
    for (key, _) in std::env::vars() {
        if key.starts_with("IGGY_KAFKA_")
            && !KNOWN_KAFKA_ENV_VARS.contains(&key.as_str())
            && !IggyBridgeConfig::KNOWN_ENV_VARS.contains(&key.as_str())
            && !IggyAuthenticator::KNOWN_ENV_VARS.contains(&key.as_str())
        {
            return Err(format!(
                "unknown Kafka gateway env var '{key}' (not in the recognized IGGY_KAFKA_* set - \
                 check for a typo; it would otherwise be silently ignored)"
            ));
        }
    }
    Ok(())
}

/// Connects the Iggy bridge unless `IGGY_KAFKA_BRIDGE_ENABLED` is false, otherwise returns `None`
/// and every handler keeps answering with its stub.
///
/// On by default: a gateway in stub mode accepts every Produce and stores nothing, and its clients
/// retry without end. A connect that still fails at `give_up` is fatal: an operator must learn
/// that Iggy is unreachable at startup, not from `NOT_LEADER_OR_FOLLOWER` on every produce.
async fn connect_bridge(
    sasl_enabled: bool,
    give_up: Instant,
) -> Result<Option<Arc<IggyBridge>>, String> {
    if !bridge_enabled()? {
        warn!(
            "IGGY_KAFKA_BRIDGE_ENABLED is false: the gateway runs in stub mode and stores nothing. \
             Produce, Fetch and ListOffsets answer the retriable NOT_LEADER_OR_FOLLOWER (6), so \
             clients retry without end"
        );
        let set: Vec<&str> = IggyBridgeConfig::KNOWN_ENV_VARS
            .iter()
            .copied()
            // With SASL on, the address and the TLS switches are the bridge variables that are
            // genuinely read, since they name and secure the server credentials are verified
            // against. Warning that nothing reads them would be false, and suppressing the whole
            // list instead would hide a set credential that really does go nowhere.
            .filter(|var| {
                !(sasl_enabled
                    && (*var == "IGGY_KAFKA_IGGY_ADDR" || IggyTls::KNOWN_ENV_VARS.contains(var)))
            })
            .filter(|var| std::env::var(var).is_ok())
            .collect();
        if !set.is_empty() {
            warn!(
                "{} set but IGGY_KAFKA_BRIDGE_ENABLED is false: the gateway is answering with \
                 stub responses and reads none of them",
                set.join(", ")
            );
        }
        return Ok(None);
    }
    let config = IggyBridgeConfig::from_env().map_err(|e| format!("invalid bridge config: {e}"))?;
    if env_var("IGGY_KAFKA_TOPIC_RETENTION_MS").is_none() {
        warn!(
            "IGGY_KAFKA_TOPIC_RETENTION_MS is unset, so each topic that the gateway creates \
             without retention.ms keeps its records forever. Set Kafka's 7 days, 604800000, or \
             set -1 to keep them forever without this warning"
        );
    }
    if !config.tls.enabled {
        warn!(
            "the bridge's connection to Iggy is unencrypted and carries IGGY_KAFKA_IGGY_PASSWORD \
             in the clear; set IGGY_KAFKA_IGGY_TLS_ENABLED=true to encrypt it"
        );
    }
    let bridge = retry_until("connect the Iggy bridge", give_up, || {
        IggyBridge::connect(config.clone())
    })
    .await
    .map_err(|e| format!("failed to connect the Iggy bridge: {e}"))?;
    info!("Iggy bridge connected");
    Ok(Some(Arc::new(bridge)))
}

/// Says that `Metadata` creates missing topics, and with how many partitions. The bridge's topic
/// defaults hold the count, so this waits for the bridge.
fn log_auto_topic_creation(config: &GatewayConfig, bridge: Option<&IggyBridge>) {
    if let Some(bridge) = bridge.filter(|_| config.auto_topic_creation.enabled) {
        info!(
            partitions = bridge.topic_defaults().partition_count(),
            "auto topic creation is on: a Metadata lookup of a missing topic creates it"
        );
    }
}

/// `IGGY_KAFKA_BRIDGE_ENABLED`, `true` when unset, rejecting anything that is neither `true` nor
/// `false`.
///
/// A typo otherwise reads as one of the two, and the operator learns which only from the log.
fn bridge_enabled() -> Result<bool, String> {
    env_var("IGGY_KAFKA_BRIDGE_ENABLED").map_or(Ok(true), |raw| {
        raw.parse()
            .map_err(|e| format!("invalid IGGY_KAFKA_BRIDGE_ENABLED `{raw}`: {e}"))
    })
}

/// Build [`GatewayConfig`] from `IGGY_KAFKA_*` env vars, rejecting values that would silently
/// break the listener (a zero connection cap serves nothing, a zero timeout drops every
/// connection, a semaphore cap above `Semaphore::MAX_PERMITS` panics at startup).
fn load_config() -> Result<GatewayConfig, String> {
    reject_unknown_kafka_env_vars()?;
    let mut config = GatewayConfig::default();

    config.listeners = load_listeners()?;
    config.tls = load_tls(&config.listeners)?;
    if let Some(raw) = env_var("IGGY_KAFKA_MAX_CONNECTIONS") {
        let max_connections: usize = parse_positive("IGGY_KAFKA_MAX_CONNECTIONS", &raw)?;
        if max_connections > Semaphore::MAX_PERMITS {
            return Err(format!(
                "IGGY_KAFKA_MAX_CONNECTIONS {max_connections} exceeds maximum {}",
                Semaphore::MAX_PERMITS
            ));
        }
        config.max_connections = max_connections;
    }
    if let Some(raw) = env_var("IGGY_KAFKA_MAX_FRAME_SIZE") {
        config.max_frame_size = parse_positive("IGGY_KAFKA_MAX_FRAME_SIZE", &raw)?;
    }
    if let Some(raw) = env_var("IGGY_KAFKA_IDLE_TIMEOUT_SECS") {
        config.idle_timeout =
            Duration::from_secs(parse_positive("IGGY_KAFKA_IDLE_TIMEOUT_SECS", &raw)?);
    }
    if let Some(raw) = env_var("IGGY_KAFKA_READ_TIMEOUT_SECS") {
        config.read_timeout =
            Duration::from_secs(parse_positive("IGGY_KAFKA_READ_TIMEOUT_SECS", &raw)?);
    }
    if let Some(raw) = env_var("IGGY_KAFKA_WRITE_TIMEOUT_SECS") {
        config.write_timeout =
            Duration::from_secs(parse_positive("IGGY_KAFKA_WRITE_TIMEOUT_SECS", &raw)?);
    }
    if let Some(raw) = env_var("IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS") {
        config.pre_auth_timeout =
            Duration::from_secs(parse_positive("IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS", &raw)?);
    }
    if let Some(raw) = env_var("IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS") {
        // Rejecting zero matters more here than elsewhere: a zero-permit semaphore never yields,
        // so every authentication would wait out its budget and no client could ever log in.
        let max_concurrent_authentications: usize =
            parse_positive("IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS", &raw)?;
        // Both caps build a `Semaphore`, so both need the same ceiling: above `MAX_PERMITS`,
        // `Semaphore::new` panics and the gateway dies on a startup value instead of rejecting it.
        if max_concurrent_authentications > Semaphore::MAX_PERMITS {
            return Err(format!(
                "IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS {max_concurrent_authentications} \
                 exceeds maximum {}",
                Semaphore::MAX_PERMITS
            ));
        }
        config.max_concurrent_authentications = max_concurrent_authentications;
    }
    // Drain of 0 is valid: abandon in-flight connections immediately on shutdown.
    if let Some(raw) = env_var("IGGY_KAFKA_SHUTDOWN_DRAIN_TIMEOUT_SECS") {
        let secs: u64 = raw
            .parse()
            .map_err(|e| format!("invalid IGGY_KAFKA_SHUTDOWN_DRAIN_TIMEOUT_SECS `{raw}`: {e}"))?;
        config.shutdown_drain_timeout = Duration::from_secs(secs);
    }
    load_limits(&mut config)?;
    load_brokers(&mut config)?;
    // Not `parse_positive`: 0 is the default, and the right value for a single gateway.
    if let Some(raw) = env_var("IGGY_KAFKA_INSTANCE_ID") {
        config.instance_id = raw
            .parse()
            .map_err(|e| format!("invalid IGGY_KAFKA_INSTANCE_ID `{raw}`: {e}"))?;
    } else if env_var("IGGY_KAFKA_NODE_ID").is_some() {
        // The node id is already unique among the gateways, so it keeps their producer ids apart.
        config.instance_id = config.node_id;
    } else {
        // A second gateway left on the default hands out the same producer ids as the first,
        // and nothing in the cluster can detect it, so an unset value is surfaced at startup.
        warn!(
            "IGGY_KAFKA_INSTANCE_ID is not set, defaulting to 0: every gateway fronting the same \
             Iggy cluster needs its own value, or they hand out colliding producer ids"
        );
    }
    config.coordinator_log = load_coordinator_log(&config, bridge_enabled()?)?;
    if let Some(raw) = env_var("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES") {
        config.coordination.offsets_retention =
            Some(load_offsets_retention(&raw, config.coordinator_log)?);
    }
    // Not `parse_positive`: 0 is valid, as in Kafka, and completes the first join at once.
    if let Some(raw) = env_var("IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS") {
        let millis: u64 = raw.parse().map_err(|e| {
            format!("invalid IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS `{raw}`: {e}")
        })?;
        config.group.initial_rebalance_delay = Duration::from_millis(millis);
    }
    config.auto_topic_creation = load_auto_topic_creation(bridge_enabled()?)?;
    reject_unread_topic_partitions(bridge_enabled()?)?;
    reject_unread_iggy_tls(
        config.sasl_enabled(),
        bridge_enabled()?,
        env_var("IGGY_KAFKA_LISTENERS").is_some(),
    )?;

    Ok(config)
}

/// Whether the gateways share their groups through the coordinator log. On by default when
/// `IGGY_KAFKA_BROKERS` lists the gateways and the bridge is on, unless the bridge user cannot
/// read Iggy's metadata change log. Set on, the log needs that.
fn load_coordinator_log(
    config: &GatewayConfig,
    bridge_enabled: bool,
) -> Result<CoordinatorLog, String> {
    let Some(raw) = env_var("IGGY_KAFKA_COORDINATOR_LOG") else {
        let preferred = bridge_enabled && !config.brokers.is_empty();
        return Ok(if preferred {
            CoordinatorLog::Preferred
        } else {
            CoordinatorLog::Off
        });
    };
    let enabled = parse_bool("IGGY_KAFKA_COORDINATOR_LOG", &raw)?;
    if enabled && !bridge_enabled {
        return Err("IGGY_KAFKA_COORDINATOR_LOG needs IGGY_KAFKA_BRIDGE_ENABLED=true".to_string());
    }
    if !enabled && config.brokers.len() > 1 {
        warn!(
            "IGGY_KAFKA_COORDINATOR_LOG is false while IGGY_KAFKA_BROKERS lists several \
             gateways: the gateway with the lowest node id coordinates every group, and its \
             groups do not move when it stops"
        );
    }
    Ok(if enabled {
        CoordinatorLog::Required
    } else {
        CoordinatorLog::Off
    })
}

/// `IGGY_KAFKA_OFFSETS_RETENTION_MINUTES`, Kafka's `offsets.retention.minutes`. Only the
/// coordinator log knows when a group last committed, so without it no offset expires, and the
/// variable is refused rather than ignored: here, and by a gateway that falls back to running
/// without the log.
fn load_offsets_retention(raw: &str, log: CoordinatorLog) -> Result<Duration, String> {
    if log == CoordinatorLog::Off {
        return Err(
            "IGGY_KAFKA_OFFSETS_RETENTION_MINUTES needs the coordinator log, since without it no \
             offset expires: set IGGY_KAFKA_COORDINATOR_LOG=true, or leave the variable unset"
                .to_string(),
        );
    }
    let minutes: u64 = parse_positive("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES", raw)?;
    minutes
        .checked_mul(60)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES {minutes} is too large"))
}

/// The consumer group caps and the topics one admin request can name, from the `IGGY_KAFKA_MAX_*`
/// variables. A cap of 0 refuses every group or every admin request, so it is refused here.
fn load_limits(config: &mut GatewayConfig) -> Result<(), String> {
    for (key, cap) in [
        ("IGGY_KAFKA_MAX_GROUPS", &mut config.group.max_groups),
        (
            "IGGY_KAFKA_MAX_MEMBERS_PER_GROUP",
            &mut config.group.max_members_per_group,
        ),
        (
            "IGGY_KAFKA_MAX_TOTAL_MEMBERS",
            &mut config.group.max_total_members,
        ),
        (
            "IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES",
            &mut config.group.max_member_blob_bytes,
        ),
        (
            "IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES",
            &mut config.group.max_group_roster_bytes,
        ),
        (
            "IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST",
            &mut config.max_topics_per_admin_request,
        ),
    ] {
        if let Some(raw) = env_var(key) {
            *cap = parse_positive(key, &raw)?;
        }
    }
    // The bounds guard refuses a request with more array elements before it decodes it, so no
    // request reaches a higher cap.
    if config.max_topics_per_admin_request > MAX_REQUEST_ELEMENTS {
        return Err(format!(
            "IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST {} exceeds {MAX_REQUEST_ELEMENTS}, the most \
             array elements that one request can carry",
            config.max_topics_per_admin_request
        ));
    }
    Ok(())
}

/// This gateway's node id, the list of every gateway, and the endpoints named client networks are
/// told, from `IGGY_KAFKA_NODE_ID`, `IGGY_KAFKA_BROKERS` and `IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR`.
/// The list needs the node id, since it names this gateway too.
fn load_brokers(config: &mut GatewayConfig) -> Result<(), String> {
    let node_id = env_var("IGGY_KAFKA_NODE_ID");
    if let Some(raw) = &node_id {
        config.node_id = raw
            .parse()
            .map_err(|e| format!("invalid IGGY_KAFKA_NODE_ID `{raw}`: {e}"))?;
    }
    if let Some(raw) = env_var("IGGY_KAFKA_BROKERS") {
        if node_id.is_none() {
            return Err(
                "IGGY_KAFKA_BROKERS lists every gateway, so IGGY_KAFKA_NODE_ID must name this one"
                    .to_string(),
            );
        }
        config.brokers = parse_brokers(&raw).map_err(|e| e.to_string())?;
        check_brokers(&config.brokers, &config.listeners, config.node_id)
            .map_err(|e| e.to_string())?;
    }
    if let Some(raw) = env_var(BROKERS_BY_CLIENT_CIDR) {
        config.brokers_by_client_cidr =
            parse_brokers_by_client_cidr(&raw).map_err(|e| e.to_string())?;
        check_brokers_by_client_cidr(
            &config.brokers_by_client_cidr,
            &config.brokers,
            &config.listeners,
            config.node_id,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// The listeners, from `IGGY_KAFKA_LISTENERS` or from the single-listener variables.
///
/// With a listener list, `IGGY_KAFKA_BIND_ADDR` is ignored with a warning rather than refused:
/// the gateway's own image bakes `IGGY_KAFKA_BIND_ADDR=0.0.0.0:9093` in, and refusing it would
/// make `IGGY_KAFKA_LISTENERS` unusable there. Every other single-listener variable is refused
/// beside a list, since ignoring it would advertise or authenticate differently from what its
/// operator set.
fn load_listeners() -> Result<Vec<ListenerConfig>, String> {
    let advertised = env_var("IGGY_KAFKA_ADVERTISED_LISTENERS");
    if let Some(raw) = env_var("IGGY_KAFKA_LISTENERS") {
        let refused: Vec<&str> = SINGLE_LISTENER_ENV_VARS
            .iter()
            .copied()
            .filter(|var| *var != "IGGY_KAFKA_BIND_ADDR" && env_var(var).is_some())
            .collect();
        if !refused.is_empty() {
            return Err(format!(
                "IGGY_KAFKA_LISTENERS is set together with {}, which belong to the \
                 single-listener form; advertise through IGGY_KAFKA_ADVERTISED_LISTENERS, and \
                 turn SASL on with a SASL_PLAINTEXT or SASL_SSL listener",
                refused.join(", ")
            ));
        }
        if env_var("IGGY_KAFKA_BIND_ADDR").is_some() {
            warn!(
                "IGGY_KAFKA_BIND_ADDR set but IGGY_KAFKA_LISTENERS takes precedence; it is \
                 ignored (bind through IGGY_KAFKA_LISTENERS)"
            );
        }
        let mut listeners = parse_listeners(&raw).map_err(|e| e.to_string())?;
        if let Some(advertised) = advertised {
            apply_advertised_listeners(&mut listeners, &advertised).map_err(|e| e.to_string())?;
        }
        return Ok(listeners);
    }
    if advertised.is_some() {
        return Err(
            "IGGY_KAFKA_ADVERTISED_LISTENERS is set but IGGY_KAFKA_LISTENERS is not; the \
             single-listener form advertises through IGGY_KAFKA_ADVERTISED_HOST and \
             IGGY_KAFKA_ADVERTISED_PORT"
                .to_string(),
        );
    }
    let sasl_enabled = match env_var("IGGY_KAFKA_SASL_ENABLED") {
        Some(raw) => parse_bool("IGGY_KAFKA_SASL_ENABLED", &raw)?,
        None => false,
    };
    let protocol = if sasl_enabled {
        SecurityProtocol::SaslPlaintext
    } else {
        SecurityProtocol::Plaintext
    };
    let bind_addr = env_var("IGGY_KAFKA_BIND_ADDR")
        .unwrap_or_else(|| GatewayConfig::default().listeners[0].bind_addr.clone());
    let mut listener = ListenerConfig::new(protocol, bind_addr);
    listener.advertised_host = env_var("IGGY_KAFKA_ADVERTISED_HOST");
    if let Some(raw) = env_var("IGGY_KAFKA_ADVERTISED_PORT") {
        listener.advertised_port = Some(parse_positive("IGGY_KAFKA_ADVERTISED_PORT", &raw)?);
    }
    Ok(vec![listener])
}

/// The TLS material, required exactly when a listener speaks TLS.
///
/// Every combination in which something set would go unread is refused, the way the SASL and
/// Iggy-hop switches are: material without a TLS listener, a client CA without client
/// authentication, mapping rules without an `SSL` listener to apply them on. Each reads to whoever
/// set it as a protection that is on.
fn load_tls(listeners: &[ListenerConfig]) -> Result<Option<TlsConfig>, String> {
    let set: Vec<&str> = TLS_ENV_VARS
        .iter()
        .copied()
        .filter(|var| env_var(var).is_some())
        .collect();
    if !listeners
        .iter()
        .any(|listener| listener.protocol.uses_tls())
    {
        if set.is_empty() {
            return Ok(None);
        }
        return Err(format!(
            "{} set but no listener uses TLS; add an SSL or SASL_SSL listener to \
             IGGY_KAFKA_LISTENERS, or unset them",
            set.join(", ")
        ));
    }
    let cert_file = env_var("IGGY_KAFKA_TLS_CERT_FILE").ok_or(
        "IGGY_KAFKA_TLS_CERT_FILE must name a PEM certificate for an SSL or SASL_SSL listener",
    )?;
    let key_file = env_var("IGGY_KAFKA_TLS_KEY_FILE").ok_or(
        "IGGY_KAFKA_TLS_KEY_FILE must name a PEM private key for an SSL or SASL_SSL listener",
    )?;
    let mut tls = TlsConfig::new(cert_file, key_file);

    let client_auth = match env_var("IGGY_KAFKA_TLS_CLIENT_AUTH") {
        Some(raw) => raw
            .parse::<ClientAuth>()
            .map_err(|e| format!("invalid IGGY_KAFKA_TLS_CLIENT_AUTH `{raw}`: {e}"))?,
        None => ClientAuth::None,
    };
    let has_ssl_listener = listeners
        .iter()
        .any(|listener| listener.protocol.authenticates_by_certificate());
    if client_auth.is_enabled() && !has_ssl_listener {
        return Err(format!(
            "IGGY_KAFKA_TLS_CLIENT_AUTH is {client_auth} but no SSL listener is configured; it \
             applies to SSL listeners only, and a SASL_SSL listener asks for no client \
             certificate"
        ));
    }
    match (
        client_auth.is_enabled(),
        env_var("IGGY_KAFKA_TLS_CLIENT_CA_FILE"),
    ) {
        (true, Some(ca_file)) => tls = tls.with_client_auth(client_auth, ca_file),
        (true, None) => {
            return Err(format!(
                "IGGY_KAFKA_TLS_CLIENT_AUTH is {client_auth} but IGGY_KAFKA_TLS_CLIENT_CA_FILE is \
                 not set; nothing could verify a client certificate"
            ));
        }
        (false, Some(_)) => {
            return Err(
                "IGGY_KAFKA_TLS_CLIENT_CA_FILE is set but IGGY_KAFKA_TLS_CLIENT_AUTH is not \
                 requested or required; no client would be asked for a certificate"
                    .to_string(),
            );
        }
        (false, None) => {}
    }
    if let Some(raw) = env_var("IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES") {
        if !client_auth.is_enabled() {
            return Err(
                "IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES is set but no SSL listener verifies \
                 client certificates; the rules apply to an SSL listener with \
                 IGGY_KAFKA_TLS_CLIENT_AUTH requested or required, and on SASL_SSL the \
                 principal comes from SASL"
                    .to_string(),
            );
        }
        let rules = raw
            .parse()
            .map_err(|e| format!("invalid IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES: {e}"))?;
        tls = tls.with_principal_mapping(rules);
    }
    // Zero is valid: never re-read the files.
    if let Some(raw) = env_var("IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS") {
        let secs: u64 = raw
            .parse()
            .map_err(|e| format!("invalid IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS `{raw}`: {e}"))?;
        tls = tls.with_reload_interval(Duration::from_secs(secs));
    }
    Ok(Some(tls))
}

/// Refuses `IGGY_KAFKA_IGGY_TLS_*` while nothing would read them.
///
/// The bridge and the SASL credential check are the two things that dial Iggy. With both off,
/// accepting the switches lets an operator believe the link to Iggy is encrypted when there is no
/// link, the same mistake `IggyTls::from_env` refuses to start for.
fn reject_unread_iggy_tls(
    sasl_enabled: bool,
    bridge_enabled: bool,
    listener_list: bool,
) -> Result<(), String> {
    if sasl_enabled || bridge_enabled {
        return Ok(());
    }
    let set: Vec<&str> = IggyTls::KNOWN_ENV_VARS
        .iter()
        .copied()
        .filter(|var| std::env::var(var).is_ok())
        .collect();
    if set.is_empty() {
        return Ok(());
    }
    let sasl_switch = if listener_list {
        "no listener in IGGY_KAFKA_LISTENERS runs SASL"
    } else {
        "IGGY_KAFKA_SASL_ENABLED is not true"
    };
    Err(format!(
        "{} set but {sasl_switch} and IGGY_KAFKA_BRIDGE_ENABLED is false; only the SASL \
         credential check and the bridge dial Iggy, so nothing would be encrypted",
        set.join(", ")
    ))
}

/// `IGGY_KAFKA_HTTP_ADDR`, the address of the endpoint of metrics, readiness and liveness. Unset
/// means no endpoint. An IP and a port, not a host name: the endpoint binds it.
fn load_http_addr() -> Result<Option<SocketAddr>, String> {
    env_var("IGGY_KAFKA_HTTP_ADDR")
        .map(|raw| {
            raw.parse().map_err(|e| {
                format!("invalid IGGY_KAFKA_HTTP_ADDR `{raw}`: {e}; expected an IP and a port")
            })
        })
        .transpose()
}

fn env_var(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

/// `IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS`: how long a SASL login that succeeded answers its
/// repeats. `None` turns the cache off: with `0`, or without SASL or the bridge, whose change log
/// the cache follows. Set while nothing would read it, the variable is refused rather than ignored.
fn load_credential_cache(
    sasl_enabled: bool,
    bridge_enabled: bool,
) -> Result<Option<Duration>, String> {
    let Some(raw) = env_var("IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS") else {
        return Ok((sasl_enabled && bridge_enabled).then_some(DEFAULT_CREDENTIAL_CACHE_LIFETIME));
    };
    if !sasl_enabled || !bridge_enabled {
        return Err(
            "IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS is set but nothing reads it: the credential \
             cache needs a SASL listener and IGGY_KAFKA_BRIDGE_ENABLED=true"
                .to_string(),
        );
    }
    let secs: u64 = raw
        .parse()
        .map_err(|e| format!("invalid IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS `{raw}`: {e}"))?;
    Ok((secs > 0).then_some(Duration::from_secs(secs)))
}

/// Parse a strictly-positive value, rejecting `0` (which for connection caps and timeouts would
/// silently disable the listener) and unparsable input.
fn parse_positive<T>(key: &str, raw: &str) -> Result<T, String>
where
    T: FromStr + Default + PartialEq,
    T::Err: Display,
{
    let value: T = raw
        .parse()
        .map_err(|e| format!("invalid {key} `{raw}`: {e}"))?;
    if value == T::default() {
        return Err(format!("{key} must be greater than 0"));
    }
    Ok(value)
}

/// `IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED`. Creation without a bridge to create through is
/// refused rather than silently ignored.
fn load_auto_topic_creation(bridge_enabled: bool) -> Result<AutoTopicCreationConfig, String> {
    let enabled = match env_var("IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED") {
        Some(raw) => parse_bool("IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED", &raw)?,
        None => false,
    };
    if enabled && !bridge_enabled {
        return Err(
            "IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED needs IGGY_KAFKA_BRIDGE_ENABLED=true"
                .to_string(),
        );
    }
    Ok(AutoTopicCreationConfig { enabled })
}

/// `IGGY_KAFKA_TOPIC_PARTITIONS`, Kafka's `num.partitions`, and its former name from when only
/// auto topic creation read the count. The bridge parses them with its other topic defaults.
const TOPIC_PARTITIONS_VARS: [&str; 2] = [
    "IGGY_KAFKA_TOPIC_PARTITIONS",
    "IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS",
];

/// Refuses a partition count without a bridge to create topics through, rather than silently
/// ignoring it.
fn reject_unread_topic_partitions(bridge_enabled: bool) -> Result<(), String> {
    if bridge_enabled {
        return Ok(());
    }
    TOPIC_PARTITIONS_VARS
        .into_iter()
        .find(|name| env_var(name).is_some())
        .map_or(Ok(()), |name| {
            Err(format!("{name} needs IGGY_KAFKA_BRIDGE_ENABLED=true"))
        })
}

/// Wait for Ctrl-C (SIGINT) or, on Unix, SIGTERM (`docker stop`).
#[expect(
    clippy::expect_used,
    reason = "the handlers install when the `select!` in `serve` first polls this future, after \
              the server task started, and that `select!` has no arm that stops the task on an \
              error"
)]
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        let _: Option<()> = signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serial_test::serial;

    use iggy_gateway_kafka::CoordinatorLog;
    use iggy_gateway_kafka::auth::DEFAULT_CREDENTIAL_CACHE_LIFETIME;
    use iggy_gateway_kafka::listener::{SecurityProtocol, parse_brokers_by_client_cidr};
    use iggy_gateway_kafka::tls::ClientAuth;

    use super::{
        KNOWN_KAFKA_ENV_VARS, TOPIC_PARTITIONS_VARS, bridge_enabled, load_config,
        load_credential_cache, load_http_addr, parse_positive, reject_unknown_kafka_env_vars,
        reject_unread_iggy_tls,
    };

    /// Leaves every variable `load_config` reads unset, so one test's value cannot decide
    /// another's result.
    ///
    /// # Safety
    /// Only sound under `#[serial]`, see the note on the first test below.
    #[expect(
        unsafe_code,
        reason = "every caller is a `#[serial]` test, which holds off every other test of this \
                  binary that writes the environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` \
                  variable, and this crate's code reads it only through `std::env`, which \
                  `set_var` allows"
    )]
    fn clear_gateway_env() {
        for key in KNOWN_KAFKA_ENV_VARS.iter().chain(&TOPIC_PARTITIONS_VARS) {
            unsafe {
                std::env::remove_var(key);
            }
        }
    }

    /// Runs `load_config` with exactly `vars` set, then clears them again.
    #[expect(
        unsafe_code,
        reason = "every caller is a `#[serial]` test, which holds off every other test of this \
                  binary that writes the environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` \
                  variable, and this crate's code reads it only through `std::env`, which \
                  `set_var` allows"
    )]
    fn load_with(vars: &[(&str, &str)]) -> Result<super::GatewayConfig, String> {
        clear_gateway_env();
        for (key, value) in vars {
            unsafe {
                std::env::set_var(key, value);
            }
        }
        let loaded = load_config();
        clear_gateway_env();
        loaded
    }

    /// On by default beside SASL and the bridge, off with `0`, and refused where nothing reads it.
    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_the_credential_cache_variable_should_set_turn_off_or_refuse_the_cache() {
        clear_gateway_env();
        let unset = load_credential_cache(true, true);
        let unset_without_sasl = load_credential_cache(false, true);
        let unset_without_bridge = load_credential_cache(true, false);
        let read = |value: &str, sasl: bool, bridge: bool| {
            unsafe {
                std::env::set_var("IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS", value);
            }
            load_credential_cache(sasl, bridge)
        };
        let off = read("0", true, true);
        let set = read("90", true, true);
        let without_sasl = read("90", false, true);
        let without_bridge = read("90", true, false);
        let invalid = read("soon", true, true);
        clear_gateway_env();

        assert_eq!(unset, Ok(Some(DEFAULT_CREDENTIAL_CACHE_LIFETIME)));
        assert_eq!(unset_without_sasl, Ok(None));
        assert_eq!(unset_without_bridge, Ok(None));
        assert_eq!(off, Ok(None));
        assert_eq!(set, Ok(Some(Duration::from_secs(90))));
        assert!(without_sasl.is_err(), "{without_sasl:?}");
        assert!(without_bridge.is_err(), "{without_bridge:?}");
        assert!(invalid.is_err(), "{invalid:?}");
    }

    /// Sequential (not two separate `#[test]` fns), and `#[serial]` (unkeyed - this binary's
    /// default group), shared with the instance-id and TLS tests below since all of them touch the
    /// process environment. The `#[serial]` tests in this module are the only ones compiled into
    /// *this* binary (`main.rs` -> the `iggy-gateway-kafka` bin's own test harness) - `auth`'s,
    /// `bridge::config`'s and `server`'s env-touching tests compile into the separate lib test
    /// binary, and `serial_test`'s mutex is process-local, so it does not (and does not need to)
    /// coordinate with any of those; `server.rs`'s own `#[serial]` test makes the mirror-image
    /// note.
    ///
    /// # Safety
    /// Edition 2024's `env::set_var`/`remove_var` are unsound against *any* concurrent env read
    /// or write on another thread in this process, not merely one touching this same key - env
    /// vars are process-wide C `environ` state, and the race is at that level. `#[serial]` is what
    /// makes this sound, by excluding every other `#[serial]`-tagged test in this binary while
    /// this one runs; being single-threaded within this function is necessary but not sufficient
    /// on its own.
    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn reject_unknown_kafka_env_vars_flags_typo_but_accepts_known_keys() {
        unsafe {
            std::env::set_var("IGGY_KAFKA_BIN_ADDR", "127.0.0.1:9093"); // typo: missing D
        }
        let typo_result = reject_unknown_kafka_env_vars();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_BIN_ADDR");
        }
        assert!(
            typo_result.is_err(),
            "typo'd IGGY_KAFKA_ var must be rejected, not silently ignored"
        );

        unsafe {
            std::env::set_var("IGGY_KAFKA_BIND_ADDR", "127.0.0.1:9093");
        }
        let known_result = reject_unknown_kafka_env_vars();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_BIND_ADDR");
        }
        assert!(
            known_result.is_ok(),
            "known IGGY_KAFKA_ var must be accepted"
        );

        // A bridge-specific var (not in this module's own KNOWN_KAFKA_ENV_VARS) must also be
        // accepted - the two lists are checked separately, not merged into one.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_ADDR", "127.0.0.1:8090");
        }
        let bridge_var_result = reject_unknown_kafka_env_vars();
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_ADDR");
        }
        assert!(
            bridge_var_result.is_ok(),
            "known bridge IGGY_KAFKA_ var must be accepted"
        );
    }

    /// `#[serial]` and `# Safety` as on
    /// `reject_unknown_kafka_env_vars_flags_typo_but_accepts_known_keys` above.
    ///
    /// Covers both halves of adding this var: it has to be in `KNOWN_KAFKA_ENV_VARS` (or setting
    /// it refuses to start the gateway) and it has to keep `0`, which `parse_positive` rejects.
    #[test]
    #[serial]
    fn given_an_instance_id_env_var_when_loading_config_should_accept_and_parse_it() {
        let seven = load_with(&[("IGGY_KAFKA_INSTANCE_ID", "7")]);
        let zero = load_with(&[("IGGY_KAFKA_INSTANCE_ID", "0")]);
        let overflow = load_with(&[("IGGY_KAFKA_INSTANCE_ID", "65536")]);

        assert_eq!(seven.expect("instance id 7 must load").instance_id, 7);
        assert_eq!(zero.expect("instance id 0 must load").instance_id, 0);
        assert!(
            overflow.is_err(),
            "an instance id above u16::MAX must be rejected, not truncated"
        );
    }

    #[test]
    #[serial]
    fn given_a_node_id_and_every_gateway_when_loading_config_should_list_them_and_reuse_the_id() {
        let config = load_with(&[
            ("IGGY_KAFKA_NODE_ID", "2"),
            ("IGGY_KAFKA_BROKERS", "1@gw-1:9093,2@gw-2:9093,3@gw-3:9093"),
        ])
        .expect("a node id listed among the gateways must load");

        assert_eq!(config.node_id, 2);
        assert_eq!(config.brokers.len(), 3);
        assert_eq!(
            config.instance_id, 2,
            "the producer id instance follows the node id when no instance id is set"
        );
    }

    #[test]
    #[serial]
    fn given_an_instance_id_beside_a_node_id_when_loading_config_should_keep_both() {
        let config = load_with(&[("IGGY_KAFKA_NODE_ID", "2"), ("IGGY_KAFKA_INSTANCE_ID", "9")])
            .expect("both ids must load");

        assert_eq!((config.node_id, config.instance_id), (2, 9));
    }

    #[test]
    #[serial]
    fn given_brokers_that_do_not_name_this_gateway_when_loading_config_should_refuse_them() {
        let without_node_id = load_with(&[("IGGY_KAFKA_BROKERS", "1@gw-1:9093")])
            .expect_err("the list needs this gateway's node id");
        let not_listed = load_with(&[
            ("IGGY_KAFKA_NODE_ID", "4"),
            ("IGGY_KAFKA_BROKERS", "1@gw-1:9093,2@gw-2:9093"),
        ])
        .expect_err("node 4 is not in the list");

        assert!(
            without_node_id.contains("IGGY_KAFKA_NODE_ID"),
            "{without_node_id}"
        );
        assert!(not_listed.contains("node 4"), "{not_listed}");
    }

    #[test]
    #[serial]
    fn given_brokers_by_client_cidr_when_loading_config_should_accept_a_complete_set_and_refuse_a_partial_one()
     {
        let brokers = (
            "IGGY_KAFKA_BROKERS",
            "0@gw-0.example.com:9092,1@gw-1.example.com:9092",
        );
        let complete = load_with(&[
            ("IGGY_KAFKA_NODE_ID", "1"),
            brokers,
            (
                "IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR",
                "10.0.0.0/8@0@10.0.1.10:9092,10.0.0.0/8@1@10.0.1.11:9092",
            ),
        ])
        .expect("a complete set must load");
        let partial = load_with(&[
            ("IGGY_KAFKA_NODE_ID", "1"),
            brokers,
            (
                "IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR",
                "10.0.0.0/8@0@10.0.1.10:9092",
            ),
        ])
        .expect_err("a set without node 1 must not load");

        assert_eq!(
            complete.brokers_by_client_cidr,
            parse_brokers_by_client_cidr("10.0.0.0/8@0@10.0.1.10:9092,10.0.0.0/8@1@10.0.1.11:9092")
                .expect("expected endpoints")
        );
        assert!(
            partial.contains("IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR") && partial.contains("node 1"),
            "{partial}"
        );
    }

    /// A bad instance id must fail startup loudly. Silently defaulting to 0 would let two
    /// gateways mint colliding producer ids, which Kafka requires to be unique cluster-wide,
    /// and the message has to name the variable and the offending value or an operator cannot
    /// act on it.
    #[test]
    #[serial]
    fn given_an_unparsable_instance_id_when_loading_config_should_reject_and_name_it() {
        for raw in ["abc", "-1", "", " 7", "7.0"] {
            let loaded = load_with(&[("IGGY_KAFKA_INSTANCE_ID", raw)]);
            let error = loaded.err().unwrap_or_else(|| {
                panic!("instance id `{raw}` must be rejected, not silently defaulted to 0")
            });
            assert!(
                error.contains("IGGY_KAFKA_INSTANCE_ID"),
                "`{raw}` rejection must name the variable, got: {error}"
            );
            assert!(
                error.contains(raw),
                "`{raw}` rejection must quote the offending value, got: {error}"
            );
        }
    }

    /// A gateway with nothing set talks to Iggy. It shares its groups through the coordinator log
    /// only when `IGGY_KAFKA_BROKERS` lists the gateways. Stub mode and a gateway without the log
    /// are asked for.
    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_no_bridge_or_log_vars_when_loading_config_should_bridge_and_log_only_with_brokers() {
        let alone = load_with(&[]).expect("defaults load");
        assert_eq!(
            alone.coordinator_log,
            CoordinatorLog::Off,
            "a gateway alone runs without the log"
        );
        let listed = load_with(&[
            ("IGGY_KAFKA_NODE_ID", "1"),
            ("IGGY_KAFKA_BROKERS", "1@gw-1:9093,2@gw-2:9093"),
        ])
        .expect("a listed gateway loads");
        assert_eq!(listed.coordinator_log, CoordinatorLog::Preferred);

        let stub = load_with(&[("IGGY_KAFKA_BRIDGE_ENABLED", "false")]).expect("stub mode loads");
        assert_eq!(stub.coordinator_log, CoordinatorLog::Off);
        let unlogged = load_with(&[("IGGY_KAFKA_COORDINATOR_LOG", "false")]).expect("no log loads");
        assert_eq!(unlogged.coordinator_log, CoordinatorLog::Off);

        clear_gateway_env();
        let unset = bridge_enabled();
        unsafe {
            std::env::set_var("IGGY_KAFKA_BRIDGE_ENABLED", "no");
        }
        let garbage = bridge_enabled();
        clear_gateway_env();
        assert_eq!(unset, Ok(true), "the bridge is on by default");
        assert!(garbage.is_err_and(|error| error.contains("IGGY_KAFKA_BRIDGE_ENABLED")));
    }

    #[test]
    #[serial]
    fn given_no_auto_create_vars_when_loading_config_should_leave_auto_creation_off() {
        let config = load_with(&[]).expect("defaults load");
        assert!(!config.auto_topic_creation.enabled);
    }

    #[test]
    #[serial]
    fn given_auto_creation_with_a_bridge_when_loading_config_should_turn_it_on() {
        let config = load_with(&[
            ("IGGY_KAFKA_BRIDGE_ENABLED", "true"),
            ("IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED", "true"),
        ])
        .expect("a valid auto-creation config loads");
        assert!(config.auto_topic_creation.enabled);
    }

    /// The bridge parses the count with its other topic defaults. Without a bridge nothing would
    /// read it, so it is refused, under either name and with auto topic creation off.
    #[test]
    #[serial]
    fn given_topic_partitions_when_loading_config_should_need_the_bridge_under_either_name() {
        for name in TOPIC_PARTITIONS_VARS {
            let config = load_with(&[(name, "48")])
                .unwrap_or_else(|error| panic!("{name} loads with the bridge: {error}"));
            assert!(!config.auto_topic_creation.enabled, "{name}");

            let error = load_with(&[("IGGY_KAFKA_BRIDGE_ENABLED", "false"), (name, "48")])
                .err()
                .unwrap_or_else(|| panic!("{name} must be refused without the bridge"));
            assert!(
                error.contains(&format!("{name} needs IGGY_KAFKA_BRIDGE_ENABLED")),
                "{error}"
            );
        }
    }

    #[test]
    #[serial]
    fn given_an_invalid_auto_create_setting_when_loading_config_should_refuse_and_name_it() {
        let cases: [(&[(&str, &str)], &str); 2] = [
            (
                &[
                    ("IGGY_KAFKA_BRIDGE_ENABLED", "false"),
                    ("IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED", "true"),
                ],
                "IGGY_KAFKA_BRIDGE_ENABLED",
            ),
            (
                &[("IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED", "yes")],
                "IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED",
            ),
        ];
        for (vars, named) in cases {
            let error = load_with(vars)
                .err()
                .unwrap_or_else(|| panic!("{vars:?} must be refused"));
            assert!(error.contains(named), "{vars:?}: {error}");
        }
    }

    #[test]
    #[serial]
    fn given_an_offsets_retention_with_the_coordinator_log_should_read_it_in_minutes() {
        let config = load_with(&[
            ("IGGY_KAFKA_BRIDGE_ENABLED", "true"),
            ("IGGY_KAFKA_COORDINATOR_LOG", "true"),
            ("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES", "90"),
        ])
        .expect("a retention with the log loads");
        assert_eq!(
            config.coordination.offsets_retention,
            Some(Duration::from_mins(90))
        );

        let unset = load_with(&[
            ("IGGY_KAFKA_BRIDGE_ENABLED", "true"),
            ("IGGY_KAFKA_COORDINATOR_LOG", "true"),
        ])
        .expect("the log loads without a retention");
        assert_eq!(unset.coordination.offsets_retention, None);
        assert_eq!(
            unset.coordination.retention(),
            Duration::from_hours(24 * 7),
            "Kafka's offsets.retention.minutes default"
        );
    }

    /// The caps `load_limits` sets, in the order of its variables.
    fn caps(config: &super::GatewayConfig) -> [usize; 6] {
        [
            config.group.max_groups,
            config.group.max_members_per_group,
            config.group.max_total_members,
            config.group.max_member_blob_bytes,
            config.group.max_group_roster_bytes,
            config.max_topics_per_admin_request,
        ]
    }

    const LIMIT_VARS: [&str; 6] = [
        "IGGY_KAFKA_MAX_GROUPS",
        "IGGY_KAFKA_MAX_MEMBERS_PER_GROUP",
        "IGGY_KAFKA_MAX_TOTAL_MEMBERS",
        "IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES",
        "IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES",
        "IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST",
    ];

    /// The README documents these defaults, so a change to one fails here first.
    #[test]
    #[serial]
    fn given_limit_vars_when_loading_config_should_set_each_cap() {
        let defaults = load_with(&[]).expect("defaults load");
        let raised = load_with(&[
            ("IGGY_KAFKA_MAX_GROUPS", "5000"),
            ("IGGY_KAFKA_MAX_MEMBERS_PER_GROUP", "2000"),
            ("IGGY_KAFKA_MAX_TOTAL_MEMBERS", "50000"),
            ("IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES", "1048576"),
            ("IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES", "16777216"),
            ("IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST", "4096"),
        ])
        .expect("raised caps load");

        assert_eq!(
            caps(&defaults),
            [1000, 1000, 10_000, 64 * 1024, 4 * 1024 * 1024, 100]
        );
        assert_eq!(
            caps(&raised),
            [5000, 2000, 50_000, 1024 * 1024, 16 * 1024 * 1024, 4096]
        );
    }

    #[test]
    #[serial]
    fn given_an_invalid_offsets_retention_when_loading_config_should_refuse_and_name_it() {
        fn with_log(minutes: &str) -> [(&'static str, &str); 3] {
            [
                ("IGGY_KAFKA_BRIDGE_ENABLED", "true"),
                ("IGGY_KAFKA_COORDINATOR_LOG", "true"),
                ("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES", minutes),
            ]
        }
        let overflow = u64::MAX.to_string();
        let cases: [(&[(&str, &str)], &str); 4] = [
            (
                &[("IGGY_KAFKA_OFFSETS_RETENTION_MINUTES", "60")],
                "IGGY_KAFKA_COORDINATOR_LOG=true",
            ),
            (&with_log("0"), "greater than 0"),
            (&with_log("a week"), "IGGY_KAFKA_OFFSETS_RETENTION_MINUTES"),
            (&with_log(&overflow), "too large"),
        ];
        for (vars, named) in cases {
            let error = load_with(vars)
                .err()
                .unwrap_or_else(|| panic!("{vars:?} must be refused"));
            assert!(error.contains(named), "{vars:?}: {error}");
        }
    }

    /// `0` must load: Kafka allows `group.initial.rebalance.delay.ms=0`, and the shared
    /// `parse_positive` would refuse it.
    #[test]
    #[serial]
    fn given_an_initial_rebalance_delay_when_loading_config_should_accept_zero_and_millis() {
        let zero = load_with(&[("IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")])
            .expect("delay 0 must load");
        let short = load_with(&[("IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "300")])
            .expect("delay 300 must load");
        let unset = load_with(&[]).expect("no delay var must load");

        assert_eq!(zero.group.initial_rebalance_delay, Duration::ZERO);
        assert_eq!(
            short.group.initial_rebalance_delay,
            Duration::from_millis(300)
        );
        assert_eq!(
            unset.group.initial_rebalance_delay,
            Duration::from_secs(3),
            "the default stays Kafka's 3 s"
        );
    }

    /// The variable is in milliseconds, so a unit suffix, a fraction or a negative delay must
    /// fail startup naming the variable and the value, like the other `IGGY_KAFKA_*` variables.
    #[test]
    #[serial]
    fn given_an_invalid_initial_rebalance_delay_when_loading_config_should_refuse_and_name_it() {
        for raw in ["soon", "3s", "0.5", "-1", ""] {
            let error = load_with(&[("IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", raw)])
                .err()
                .unwrap_or_else(|| panic!("delay `{raw}` must be refused"));
            assert!(
                error.contains("IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS"),
                "`{raw}` rejection must name the variable, got: {error}"
            );
            assert!(
                error.contains(raw),
                "`{raw}` rejection must quote the offending value, got: {error}"
            );
        }
    }

    #[test]
    #[serial]
    fn given_an_invalid_limit_when_loading_config_should_refuse_and_name_it() {
        for var in LIMIT_VARS {
            for raw in ["0", "-1", "64KiB", ""] {
                let error = load_with(&[(var, raw)])
                    .err()
                    .unwrap_or_else(|| panic!("{var}=`{raw}` must be refused"));
                assert!(error.contains(var), "{var}=`{raw}`: {error}");
            }
        }

        let error = load_with(&[("IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST", "4097")])
            .expect_err("the bounds guard refuses a request with more array elements");
        assert!(
            error.contains("IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST") && error.contains("4096"),
            "{error}"
        );
    }

    /// `#[serial]` for the same reason as the test above: it mutates process-wide env state.
    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_iggy_tls_with_nothing_dialing_iggy_should_refuse_to_start() {
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_TLS_ENABLED", "true");
        }
        let nothing_reads_it = reject_unread_iggy_tls(false, false, false);
        let nothing_reads_it_in_a_list = reject_unread_iggy_tls(false, false, true);
        let sasl_reads_it = reject_unread_iggy_tls(true, false, false);
        let bridge_reads_it = reject_unread_iggy_tls(false, true, false);
        unsafe {
            std::env::remove_var("IGGY_KAFKA_IGGY_TLS_ENABLED");
        }
        assert!(
            nothing_reads_it
                .expect_err(
                    "nothing reads the TLS switch with SASL and the bridge off, so accepting it \
                     hides that"
                )
                .contains("IGGY_KAFKA_SASL_ENABLED")
        );
        let in_a_list = nothing_reads_it_in_a_list.expect_err("refused with a listener list too");
        assert!(
            !in_a_list.contains("IGGY_KAFKA_SASL_ENABLED"),
            "a listener list refuses that switch, so naming it misleads, got: {in_a_list}"
        );
        assert!(sasl_reads_it.is_ok());
        assert!(bridge_reads_it.is_ok());
    }

    #[test]
    #[serial]
    fn given_the_single_listener_form_should_build_one_listener_from_its_variables() {
        let plain = load_with(&[("IGGY_KAFKA_BIND_ADDR", "0.0.0.0:19093")])
            .expect("a bind address alone is valid");
        assert_eq!(plain.listeners.len(), 1);
        assert_eq!(plain.listeners[0].protocol, SecurityProtocol::Plaintext);
        assert_eq!(plain.listeners[0].bind_addr, "0.0.0.0:19093");
        assert!(plain.tls.is_none());

        let sasl = load_with(&[
            ("IGGY_KAFKA_SASL_ENABLED", "true"),
            ("IGGY_KAFKA_ADVERTISED_HOST", "kafka.example.com"),
            ("IGGY_KAFKA_ADVERTISED_PORT", "9093"),
        ])
        .expect("the SASL switch selects the listener's protocol");
        assert_eq!(sasl.listeners[0].protocol, SecurityProtocol::SaslPlaintext);
        assert_eq!(
            sasl.listeners[0].advertised_host.as_deref(),
            Some("kafka.example.com")
        );
        assert_eq!(sasl.listeners[0].advertised_port, Some(9093));
        assert!(sasl.sasl_enabled());

        let unset = load_with(&[]).expect("an empty environment is valid");
        assert_eq!(unset.listeners[0].bind_addr, "127.0.0.1:9093");
    }

    #[test]
    #[serial]
    fn given_both_listener_forms_should_refuse_all_but_the_bind_address() {
        for var in [
            "IGGY_KAFKA_SASL_ENABLED",
            "IGGY_KAFKA_ADVERTISED_HOST",
            "IGGY_KAFKA_ADVERTISED_PORT",
        ] {
            let value = if var == "IGGY_KAFKA_SASL_ENABLED" {
                "true"
            } else {
                "9093"
            };
            let error = load_with(&[
                ("IGGY_KAFKA_LISTENERS", "PLAINTEXT://127.0.0.1:9093"),
                (var, value),
            ])
            .unwrap_err();
            assert!(error.contains("IGGY_KAFKA_LISTENERS"), "got: {error}");
            assert!(error.contains(var), "got: {error}");
            if var != "IGGY_KAFKA_SASL_ENABLED" {
                assert!(
                    error.contains("IGGY_KAFKA_ADVERTISED_LISTENERS"),
                    "got: {error}"
                );
            }
        }

        // The image bakes a bind address in, so a listener list has to win over it.
        let config = load_with(&[
            ("IGGY_KAFKA_LISTENERS", "SSL://127.0.0.1:9094"),
            ("IGGY_KAFKA_BIND_ADDR", "0.0.0.0:9093"),
            ("IGGY_KAFKA_TLS_CERT_FILE", "/etc/iggy/kafka.pem"),
            ("IGGY_KAFKA_TLS_KEY_FILE", "/etc/iggy/kafka.key"),
        ])
        .expect("the list takes precedence over the baked bind address");
        assert_eq!(config.listeners.len(), 1);
        assert_eq!(config.listeners[0].bind_addr, "127.0.0.1:9094");

        let error = load_with(&[(
            "IGGY_KAFKA_ADVERTISED_LISTENERS",
            "PLAINTEXT://kafka.example.com:9093",
        )])
        .unwrap_err();
        assert!(
            error.contains("IGGY_KAFKA_ADVERTISED_LISTENERS"),
            "got: {error}"
        );
    }

    #[test]
    #[serial]
    fn given_kafka_style_listeners_with_tls_should_require_and_carry_the_material() {
        let missing = load_with(&[("IGGY_KAFKA_LISTENERS", "SSL://0.0.0.0:9094")]).unwrap_err();
        assert!(
            missing.contains("IGGY_KAFKA_TLS_CERT_FILE"),
            "got: {missing}"
        );

        let config = load_with(&[
            (
                "IGGY_KAFKA_LISTENERS",
                "PLAINTEXT://127.0.0.1:9093,SASL_SSL://0.0.0.0:9095",
            ),
            (
                "IGGY_KAFKA_ADVERTISED_LISTENERS",
                "SASL_SSL://kafka.example.com:9095",
            ),
            ("IGGY_KAFKA_TLS_CERT_FILE", "/etc/iggy/kafka.pem"),
            ("IGGY_KAFKA_TLS_KEY_FILE", "/etc/iggy/kafka.key"),
            ("IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS", "0"),
        ])
        .expect("a TLS listener with its material is valid");
        assert_eq!(config.listeners.len(), 2);
        assert_eq!(config.listeners[1].protocol, SecurityProtocol::SaslSsl);
        assert_eq!(
            config.listeners[1].advertised_host.as_deref(),
            Some("kafka.example.com")
        );
        let tls = config.tls.as_ref().expect("material carried through");
        assert_eq!(tls.cert_file.to_str(), Some("/etc/iggy/kafka.pem"));
        assert_eq!(tls.client_auth, ClientAuth::None);
        assert!(tls.reload_interval.is_zero());
        assert!(config.sasl_enabled());
        assert!(config.tls_enabled());
        assert!(!config.maps_certificate_identities());
    }

    #[test]
    #[serial]
    fn given_tls_variables_without_a_tls_listener_should_refuse() {
        let error = load_with(&[
            ("IGGY_KAFKA_LISTENERS", "PLAINTEXT://127.0.0.1:9093"),
            ("IGGY_KAFKA_TLS_CERT_FILE", "/etc/iggy/kafka.pem"),
        ])
        .unwrap_err();
        assert!(error.contains("IGGY_KAFKA_TLS_CERT_FILE"), "got: {error}");
        assert!(error.contains("no listener uses TLS"), "got: {error}");
    }

    #[test]
    #[serial]
    fn given_client_auth_settings_should_refuse_the_half_configured_combinations() {
        let base = [
            ("IGGY_KAFKA_LISTENERS", "SSL://0.0.0.0:9094"),
            ("IGGY_KAFKA_TLS_CERT_FILE", "/etc/iggy/kafka.pem"),
            ("IGGY_KAFKA_TLS_KEY_FILE", "/etc/iggy/kafka.key"),
        ];
        let with = |extra: &[(&str, &str)]| {
            let mut vars = base.to_vec();
            vars.extend_from_slice(extra);
            load_with(&vars)
        };

        let no_ca = with(&[("IGGY_KAFKA_TLS_CLIENT_AUTH", "required")]).unwrap_err();
        assert!(
            no_ca.contains("IGGY_KAFKA_TLS_CLIENT_CA_FILE"),
            "got: {no_ca}"
        );

        let no_auth = with(&[("IGGY_KAFKA_TLS_CLIENT_CA_FILE", "/etc/iggy/ca.pem")]).unwrap_err();
        assert!(
            no_auth.contains("IGGY_KAFKA_TLS_CLIENT_AUTH"),
            "got: {no_auth}"
        );

        let auth_without_ssl = load_with(&[
            ("IGGY_KAFKA_LISTENERS", "SASL_SSL://0.0.0.0:9095"),
            ("IGGY_KAFKA_TLS_CERT_FILE", "/etc/iggy/kafka.pem"),
            ("IGGY_KAFKA_TLS_KEY_FILE", "/etc/iggy/kafka.key"),
            ("IGGY_KAFKA_TLS_CLIENT_AUTH", "required"),
            ("IGGY_KAFKA_TLS_CLIENT_CA_FILE", "/etc/iggy/ca.pem"),
        ])
        .unwrap_err();
        assert!(
            auth_without_ssl.contains("no SSL listener"),
            "client authentication applies to SSL listeners only, got: {auth_without_ssl}"
        );

        let rules_without_auth =
            with(&[("IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES", "DEFAULT")]).unwrap_err();
        assert!(
            rules_without_auth.contains("IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES"),
            "got: {rules_without_auth}"
        );

        let bad_mode = with(&[
            ("IGGY_KAFKA_TLS_CLIENT_AUTH", "Required"),
            ("IGGY_KAFKA_TLS_CLIENT_CA_FILE", "/etc/iggy/ca.pem"),
        ])
        .unwrap_err();
        assert!(
            bad_mode.contains("IGGY_KAFKA_TLS_CLIENT_AUTH"),
            "got: {bad_mode}"
        );

        let bad_rules = with(&[
            ("IGGY_KAFKA_TLS_CLIENT_AUTH", "required"),
            ("IGGY_KAFKA_TLS_CLIENT_CA_FILE", "/etc/iggy/ca.pem"),
            ("IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES", "RULE:broken"),
        ])
        .unwrap_err();
        assert!(
            bad_rules.contains("IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES"),
            "got: {bad_rules}"
        );

        let complete = with(&[
            ("IGGY_KAFKA_TLS_CLIENT_AUTH", "required"),
            ("IGGY_KAFKA_TLS_CLIENT_CA_FILE", "/etc/iggy/ca.pem"),
            (
                "IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES",
                "RULE:^CN=([^,]+).*$/$1/L",
            ),
        ])
        .expect("a complete mTLS configuration is valid");
        let tls = complete.tls.as_ref().expect("material carried through");
        assert_eq!(tls.client_auth, ClientAuth::Required);
        assert_eq!(
            tls.principal_mapping.map("CN=Alice,O=Example").as_deref(),
            Some("alice")
        );
        assert!(complete.maps_certificate_identities());
    }

    /// `#[serial]` and `# Safety` as on
    /// `reject_unknown_kafka_env_vars_flags_typo_but_accepts_known_keys` above.
    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_an_http_address_should_parse_it_and_refuse_a_host_name() {
        clear_gateway_env();
        let unset = load_http_addr();
        unsafe {
            std::env::set_var("IGGY_KAFKA_HTTP_ADDR", "0.0.0.0:9096");
        }
        let wildcard = load_http_addr();
        let accepted = load_config().map(|_| ());
        unsafe {
            std::env::set_var("IGGY_KAFKA_HTTP_ADDR", "localhost:9096");
        }
        let host_name = load_http_addr();
        clear_gateway_env();

        assert_eq!(unset, Ok(None), "no variable, no endpoint");
        assert_eq!(wildcard, Ok(Some("0.0.0.0:9096".parse().unwrap())));
        assert_eq!(accepted, Ok(()), "a known variable");
        assert!(
            host_name.unwrap_err().contains("IGGY_KAFKA_HTTP_ADDR"),
            "the endpoint binds the address, so a host name is refused"
        );
    }

    #[test]
    fn parse_positive_rejects_zero() {
        assert!(parse_positive::<usize>("KEY", "0").is_err());
        assert!(parse_positive::<u16>("KEY", "0").is_err());
    }

    #[test]
    fn parse_positive_rejects_non_numeric() {
        assert!(parse_positive::<usize>("KEY", "abc").is_err());
    }

    #[test]
    fn parse_positive_accepts_positive_value() {
        assert_eq!(parse_positive::<u64>("KEY", "42").unwrap(), 42);
        assert_eq!(parse_positive::<u16>("KEY", "9093").unwrap(), 9093);
    }
}
