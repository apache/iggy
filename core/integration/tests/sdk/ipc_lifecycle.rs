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

//! The shared memory link of a client while its server dies, stops and
//! boots again, while the client signs in as another user, with a server
//! that names its link, and with another server that has the same key.
//! Also the files of the link that a stopped or killed server leaves on
//! the host.
//!
//! A move to the link sets the umask of the whole test process for a
//! moment, so each test is serial.

use super::ipc_link::{
    MOVE_TIMEOUT, PARTITION_ID, connected_client, holds_within, link_client, moves_to_the_link,
    send_and_poll, tcp_client, uses_ipc_within,
};
use iggy::prelude::*;
use integration::harness::handle::common::SIGTERM_TIMEOUT;
use integration::harness::{
    ClientConfig, ServerHandle, TestBinary, TestHarness, TestServerConfig, create_user, login_user,
    resolve_config_paths,
};
use integration::iggy_harness;
use serial_test::serial;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process;
use std::time::Duration;
use tokio::time::{Instant, timeout, timeout_at};

/// The client reads the state of the server node of each link every
/// second. Without that read, only a failed keepalive ping closes the link
/// of a killed server, up to 35 s after the kill.
const LINK_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest pause of a client between two dials, as the SDK caps it.
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(10);
/// One dial within the backoff, then one whole move to the link.
const RETURN_TIMEOUT: Duration = RECONNECT_BACKOFF_MAX.saturating_add(MOVE_TIMEOUT);
/// Longer than the kill and the close of the link take together.
const PARKED_POLL_WAIT: Duration = Duration::from_secs(20);
/// Enough for a poll to reach the server and park there.
const PARK_TIME: Duration = Duration::from_millis(500);
/// A request of a client with no link and no reconnection ends within this.
const DISCONNECTED_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const PARKED_STREAM_NAME: &str = "ipc-lifecycle";
const PARKED_TOPIC_NAME: &str = "ipc-lifecycle";
const USERNAME: &str = "link-user";
/// The log of this test. The clients of the test run in this process and
/// log there.
const CLIENT_LOG_FILE: &str = "test_stdout.log";
const LINK_READY: &str = "The shared memory link to replica 0 is ready.";
const NO_SERVER_WITH_THE_KEY: &str =
    "Replica 0 stays on TCP: no server with this key has a shared memory link on this host";
const REFUSED_AS_WRONG_SERVER: &str =
    "Replica 0 stays on TCP: the server refused the connection: WrongServer";
const IPC_ENABLED_KEY: &str = "ipc.enabled";
const IPC_NAME_KEY: &str = "ipc.name";
const DEAD_PROCESSES_CLEANED: &str = "removed the shared memory objects of dead processes";
/// The server writes its log on another thread, so a line can reach the
/// file a moment after the boot.
const SERVER_LOG_TIMEOUT: Duration = Duration::from_secs(5);
/// Where iceoryx2 keeps its files, as the Iggy configuration leaves it.
const ICEORYX2_ROOT: &str = "/tmp/iceoryx2";
const SHM_DIR: &str = "/dev/shm";
const NODES_DIR: &str = "nodes";
const SERVICES_DIR: &str = "services";
/// The details of a node name the process that owns it. The file name is
/// the prefix of all iceoryx2 files of Iggy, then this.
const NODE_DETAILS_FILE: &str = "node.details";
const PROCESS_KEY: &str = "process";
const PORT_TAG_SUFFIX: &str = ".port_tag";
const SERVICE_TAG_SUFFIX: &str = ".service_tag";
const SERVICE_SUFFIX: &str = ".service";
/// iceoryx2 names the shared state of a service by the unique id in its
/// static configuration: the high half shifted over the low half.
const SERVICE_ID_KEY: &str = "unique_service_id";
const SERVICE_ID_HIGH_KEY: &str = "unique_value";
const SERVICE_ID_LOW_KEY: &str = "payload_value";
const SERVICE_ID_HIGH_SHIFT: u32 = u64::BITS;

#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = true))]
async fn given_a_client_on_the_link_when_the_server_is_killed_should_leave_the_link_and_return_after_a_boot(
    harness: &mut TestHarness,
) {
    let client = link_client(harness).await;
    let tcp = tcp_client(&client);
    assert!(
        moves_to_the_link(tcp).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );
    // A poll of the next offset cannot go again on another link, so it
    // fails when its link closes. On an empty topic it parks at the server.
    let (stream, topic) = empty_topic(&client).await;
    let consumer = Consumer::default();
    let next = PollingStrategy::next();
    let mut parked = client.poll_messages(
        &stream,
        &topic,
        PARTITION_ID,
        &consumer,
        &next,
        PollOptions {
            count: 1,
            max_wait: PARKED_POLL_WAIT.into(),
            ..PollOptions::default()
        },
    );
    assert!(
        timeout(PARK_TIME, &mut parked).await.is_err(),
        "the poll on an empty topic got a reply before the kill"
    );

    // The client of the harness sends no keepalive ping, so only the read
    // of the server node can close the link.
    let killed_at = Instant::now();
    harness.server_mut().kill().expect("the server dies");

    assert!(
        uses_ipc_within(tcp, false, LINK_CLOSE_TIMEOUT).await,
        "the client kept the link of the killed server for {LINK_CLOSE_TIMEOUT:?}"
    );
    let polled = timeout_at(killed_at + LINK_CLOSE_TIMEOUT, parked)
        .await
        .unwrap_or_else(|_| {
            panic!("the parked poll still waited {LINK_CLOSE_TIMEOUT:?} after the kill")
        });
    assert!(
        polled.is_err(),
        "the parked poll got a reply from the killed server"
    );

    harness
        .server_mut()
        .start()
        .expect("the server boots on its data");
    assert!(
        uses_ipc_within(tcp, true, RETURN_TIMEOUT).await,
        "the client did not return to the link within {RETURN_TIMEOUT:?} of the boot"
    );
    send_and_poll(&client).await;

    assert!(tcp.uses_ipc(), "a request moved the client back to TCP");
    client.shutdown().await.unwrap();
}

#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = true))]
async fn given_a_client_on_the_link_when_the_server_restarts_should_return_to_the_link(
    harness: &mut TestHarness,
) {
    let client = link_client(harness).await;
    let tcp = tcp_client(&client);
    assert!(
        moves_to_the_link(tcp).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );

    stop_gracefully(harness.server_mut()).await;
    assert!(
        uses_ipc_within(tcp, false, LINK_CLOSE_TIMEOUT).await,
        "the client kept the link of the stopped server for {LINK_CLOSE_TIMEOUT:?}"
    );
    harness
        .server_mut()
        .start()
        .expect("the server boots on its data");

    assert!(
        uses_ipc_within(tcp, true, RETURN_TIMEOUT).await,
        "the client did not return to the link within {RETURN_TIMEOUT:?} of the boot"
    );
    send_and_poll(&client).await;

    assert!(tcp.uses_ipc(), "a request moved the client back to TCP");
    client.shutdown().await.unwrap();
}

#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = true))]
async fn given_reconnection_off_when_the_server_stops_should_fail_the_next_request(
    harness: &mut TestHarness,
) {
    let client = connected_client(
        harness,
        ClientConfig::root_tcp()
            .with_ipc()
            .with_reconnection_disabled(),
    )
    .await;
    let tcp = tcp_client(&client);
    assert!(
        moves_to_the_link(tcp).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );

    stop_gracefully(harness.server_mut()).await;
    assert!(
        uses_ipc_within(tcp, false, LINK_CLOSE_TIMEOUT).await,
        "the client kept the link of the stopped server for {LINK_CLOSE_TIMEOUT:?}"
    );

    // The one TCP dial after the close finds no server, and no other dial
    // follows. So the request has no link to wait for.
    let reply = timeout(DISCONNECTED_REQUEST_TIMEOUT, client.get_me())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "a request still waited {DISCONNECTED_REQUEST_TIMEOUT:?} with no link and no reconnection"
            )
        });
    assert!(
        reply.is_err(),
        "a request got a reply from the stopped server"
    );
    client.shutdown().await.unwrap();
}

#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = true))]
async fn given_a_client_on_the_link_when_it_signs_in_as_another_user_should_keep_the_link(
    harness: &TestHarness,
) {
    let client = link_client(harness).await;
    let tcp = tcp_client(&client);
    assert!(
        moves_to_the_link(tcp).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );
    assert_eq!(
        client_log_count(harness, LINK_READY),
        1,
        "the client did not log exactly one link before the sign-in"
    );

    create_user(&*client, USERNAME).await;
    let identity = login_user(&*client, USERNAME).await;
    let me = client.get_me().await.unwrap();

    assert_eq!(
        me.user_id,
        Some(identity.user_id),
        "the client is not signed in as {USERNAME}"
    );
    assert!(tcp.uses_ipc(), "the sign-in moved the client back to TCP");
    // A new link could come up before the check above, so count the links.
    assert_eq!(
        client_log_count(harness, LINK_READY),
        1,
        "the sign-in replaced the link"
    );
    client.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn given_a_named_link_when_two_clients_ask_should_move_only_the_one_with_the_name() {
    // The name is part of a key that the whole host shares.
    let name = format!("named-{}", process::id());
    let mut harness = named_link_harness(&name);
    harness.start().await.expect("the server boots");

    let named = connected_client(
        &harness,
        ClientConfig::root_tcp().with_ipc().with_ipc_name(name),
    )
    .await;
    assert!(
        moves_to_the_link(tcp_client(&named)).await,
        "the client with the name of the server did not move to the link within {MOVE_TIMEOUT:?}"
    );

    let unnamed = link_client(&harness).await;
    assert!(
        holds_within(MOVE_TIMEOUT, || {
            client_log_count(&harness, NO_SERVER_WITH_THE_KEY) > 0
        })
        .await,
        "the client without the name logged no reason to stay on TCP within {MOVE_TIMEOUT:?}"
    );
    assert!(
        !tcp_client(&unnamed).uses_ipc(),
        "the client without the name of the server moved to the link"
    );

    named.shutdown().await.unwrap();
    unnamed.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn given_another_server_with_the_key_when_the_client_asks_should_refuse_the_move() {
    // Both servers keep the default cluster name and replica id 0. So the
    // key of the client names the link of the other server, which holds no
    // TCP connection of the client.
    let name = format!("other-{}", process::id());
    let mut dialed = TestHarness::builder()
        .cluster_nodes(1)
        .default_server()
        .build()
        .unwrap();
    dialed.start().await.expect("the dialed server boots");
    let mut other = named_link_harness(&name);
    other.start().await.expect("the other server boots");

    let client = connected_client(
        &dialed,
        ClientConfig::root_tcp().with_ipc().with_ipc_name(name),
    )
    .await;
    // The log of the test goes to the directory of one of the two harnesses.
    let refusals = || {
        client_log_count(&dialed, REFUSED_AS_WRONG_SERVER)
            + client_log_count(&other, REFUSED_AS_WRONG_SERVER)
    };
    assert!(
        holds_within(MOVE_TIMEOUT, || refusals() > 0).await,
        "the other server did not refuse the client as a wrong server within {MOVE_TIMEOUT:?}"
    );
    assert!(
        !tcp_client(&client).uses_ipc(),
        "the client moved to the link of a server that it did not dial"
    );

    client.shutdown().await.unwrap();
}

#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = true))]
async fn given_a_client_on_the_link_when_both_stop_should_leave_no_file_of_the_server(
    harness: &mut TestHarness,
) {
    let client = link_client(harness).await;
    assert!(
        moves_to_the_link(tcp_client(&client)).await,
        "the client did not move to the link within {MOVE_TIMEOUT:?}"
    );
    // The node of this process outlives its clients on purpose, so only
    // the ids of the server count.
    let ids = ipc_ids_of(harness.server().pid().expect("the server runs"));
    assert_in_both_places(&files_named_by(&ids));

    client.shutdown().await.unwrap();
    stop_gracefully(harness.server_mut()).await;

    let left = files_named_by(&ids);
    assert!(left.is_empty(), "the stopped server left {left:#?}");
}

/// Each process with the link removes the files of dead processes too.
/// So this test has no client, and nextest runs it alone.
#[iggy_harness(serial, cluster_nodes = 1, server(ipc.enabled = true))]
async fn given_a_killed_server_when_it_boots_again_should_remove_the_files_it_left(
    harness: &mut TestHarness,
) {
    let ids = ipc_ids_of(harness.server().pid().expect("the server runs"));
    let files = files_named_by(&ids);
    assert_in_both_places(&files);

    harness.server_mut().kill().expect("the server dies");
    let gone: Vec<&PathBuf> = files.iter().filter(|file| !file.exists()).collect();
    assert!(
        gone.is_empty(),
        "files of the killed server went away before the boot: {gone:#?}"
    );

    // Under another name the services of the new boot get files of their
    // own, so none of them can stand in for a file of the killed server.
    let rename = HashMap::from([(
        IPC_NAME_KEY.to_owned(),
        format!("renamed-{}", process::id()),
    )]);
    let envs = resolve_config_paths(&rename).expect("the [ipc] keys exist");
    for (key, value) in envs {
        harness.server_mut().add_env(key, value);
    }
    harness
        .server_mut()
        .start()
        .expect("the server boots on its data");

    let left = files_named_by(&ids);
    assert!(
        left.is_empty(),
        "the boot left files of the killed server: {left:#?}"
    );
    assert!(
        holds_within(SERVER_LOG_TIMEOUT, || {
            harness.server().stdout_contains(DEAD_PROCESSES_CLEANED)
        })
        .await,
        "the boot did not log that it removed the files of dead processes"
    );
}

/// A single node with the link on, under `name`.
fn named_link_harness(name: &str) -> TestHarness {
    let overrides = HashMap::from([
        (IPC_ENABLED_KEY.to_owned(), true.to_string()),
        (IPC_NAME_KEY.to_owned(), name.to_owned()),
    ]);
    let envs = resolve_config_paths(&overrides).expect("the [ipc] keys exist");
    TestHarness::builder()
        .cluster_nodes(1)
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .build()
        .unwrap()
}

/// Stops `server` with SIGTERM. The client of the test runs on this
/// thread, and a blocking wait would stop it for the whole shutdown, which
/// a client in another process never does.
async fn stop_gracefully(server: &mut ServerHandle) {
    server.signal_stop();
    assert!(
        holds_within(SIGTERM_TIMEOUT, || !server.is_running()).await,
        "the server still ran {SIGTERM_TIMEOUT:?} after SIGTERM"
    );
    server.stop().expect("the server stops");
    let stop = server.last_stop().expect("the server ran before the stop");
    assert!(
        !stop.killed_after_timeout && stop.exit_status.is_some_and(|status| status.success()),
        "the server did not exit cleanly within {SIGTERM_TIMEOUT:?} of SIGTERM: {stop:?}"
    );
}

async fn empty_topic(client: &ClientWrapper) -> (Identifier, Identifier) {
    client
        .create_stream(PARKED_STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(PARKED_STREAM_NAME).unwrap();
    client
        .create_topic(
            &stream,
            PARKED_TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    (stream, Identifier::named(PARKED_TOPIC_NAME).unwrap())
}

fn client_log_count(harness: &TestHarness, line: &str) -> usize {
    fs::read_to_string(harness.test_dir().join(CLIENT_LOG_FILE))
        .unwrap_or_default()
        .matches(line)
        .count()
}

/// The ids in the names of the iceoryx2 files of process `pid`: of its
/// nodes, of their ports, and of each service that a node uses, with the
/// id of the shared state of that service. The file names hold no key of
/// a server, so these ids are the only way to tell its files.
fn ipc_ids_of(pid: u32) -> BTreeSet<String> {
    let root = Path::new(ICEORYX2_ROOT);
    let mut ids = BTreeSet::new();
    for node in dir_entries(&root.join(NODES_DIR)) {
        if !node.is_dir() {
            continue;
        }
        let Some((prefix, owner)) = node_owner(&node) else {
            continue;
        };
        if owner != pid {
            continue;
        }
        ids.insert(file_name(&node));
        for tag in dir_entries(&node) {
            let name = file_name(&tag);
            let Some(tagged) = name.strip_prefix(&prefix) else {
                continue;
            };
            if let Some(port) = tagged.strip_suffix(PORT_TAG_SUFFIX) {
                ids.insert(port.to_owned());
            } else if let Some(service) = tagged.strip_suffix(SERVICE_TAG_SUFFIX) {
                let config = format!("{prefix}{service}{SERVICE_SUFFIX}");
                ids.extend(shared_state_id(&root.join(SERVICES_DIR).join(config)));
                ids.insert(service.to_owned());
            }
        }
    }
    ids
}

/// The prefix of the file names of `node` and the process that owns it.
fn node_owner(node: &Path) -> Option<(String, u32)> {
    let details = dir_entries(node)
        .into_iter()
        .find(|file| file_name(file).ends_with(NODE_DETAILS_FILE))?;
    let prefix = file_name(&details)
        .strip_suffix(NODE_DETAILS_FILE)?
        .to_owned();
    let owner = read_toml(&details)?.get(PROCESS_KEY)?.as_integer()?;
    Some((prefix, u32::try_from(owner).ok()?))
}

fn shared_state_id(service_config: &Path) -> Option<String> {
    let config = read_toml(service_config)?;
    let id = config.get(SERVICE_ID_KEY)?;
    let half = |key: &str| u64::try_from(id.get(key)?.as_integer()?).ok();
    let high = u128::from(half(SERVICE_ID_HIGH_KEY)?);
    let low = u128::from(half(SERVICE_ID_LOW_KEY)?);
    Some(((high << SERVICE_ID_HIGH_SHIFT) | low).to_string())
}

/// The files in the places of iceoryx2 on this host whose names hold one
/// of `ids`.
fn files_named_by(ids: &BTreeSet<String>) -> BTreeSet<PathBuf> {
    let root = Path::new(ICEORYX2_ROOT);
    [
        PathBuf::from(SHM_DIR),
        root.to_path_buf(),
        root.join(NODES_DIR),
        root.join(SERVICES_DIR),
    ]
    .iter()
    .flat_map(|dir| dir_entries(dir))
    .filter(|file| {
        file_name(file)
            .split(['_', '.'])
            .any(|part| ids.contains(part))
    })
    .collect()
}

/// An empty set of files later means that the files went away, not that
/// the search missed them.
fn assert_in_both_places(files: &BTreeSet<PathBuf>) {
    assert!(
        files.iter().any(|file| file.starts_with(SHM_DIR))
            && files.iter().any(|file| file.starts_with(ICEORYX2_ROOT)),
        "found no files of the server in both {SHM_DIR} and {ICEORYX2_ROOT}: {files:#?}"
    );
}

/// iceoryx2 creates its directories with the first node on the host, so
/// a directory that does not exist has no entries.
fn dir_entries(dir: &Path) -> Vec<PathBuf> {
    match fs::read_dir(dir) {
        Ok(entries) => entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect(),
        Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("cannot read {}: {error}", dir.display()),
    }
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned())
}

fn read_toml(path: &Path) -> Option<toml::Table> {
    toml::from_str(&fs::read_to_string(path).ok()?).ok()
}
