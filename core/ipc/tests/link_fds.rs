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

//! Measures the file descriptors that the server side of one link holds.
//!
//! This file has one test, so nothing else in its process opens a descriptor
//! during the count. The client side of each link runs in a child process,
//! so this process holds only the descriptors of the server side.

#![cfg(target_os = "linux")]
#![expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code stops at the first broken assumption and discards the results that it \
              does not assert on"
)]

use iceoryx2::node::Node;
use iceoryx2::prelude::{FileName, SemanticString};
use iceoryx2::service::Service;
use iggy_ipc::config::{ClientService, ServerService, config, node, server_config};
use iggy_ipc::link::{
    self, IPC_BORROW_CHUNKS, IPC_SERVER_FDS_PER_LINK, IPC_WINDOW_CHUNKS, LinkReceiver, LinkSender,
    Taken,
};
use iggy_ipc::name::ConnectionNames;
use iggy_ipc::nodes::remove_prefix_files;
use iggy_ipc::stream::StreamLimits;
use iggy_ipc::wake::{WakeLimits, WakeListener};
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};

const TEST_NAME: &str =
    "given_an_attached_client_when_counting_descriptors_should_match_ipc_server_fds_per_link";
const CHILD_PREFIX_ENV: &str = "IGGY_IPC_LINK_FDS_CHILD_PREFIX";
const CHILD_LINK_ENV: &str = "IGGY_IPC_LINK_FDS_CHILD_LINK";
const FD_DIR: &str = "/proc/self/fd";
const SHARD_WAKE_NAME: &str = "link-fds/shard-wake";
const CHUNK_BYTES: usize = 4096;

/// Each link has a number. It is the nonce of its names and its slot.
const WARM_UP_LINK: u8 = 0;
const MEASURED_LINK: u8 = 1;

const REQUEST: &[u8] = b"request";
const REPLY: &[u8] = b"reply";

/// Lines of the child: its wake listener exists, it joined and sent the
/// request, it took the reply.
const LISTENING: &str = "listening";
const JOINED: &str = "joined";
const TAKEN: &str = "taken";
/// Lines of the parent: the link is served, the reply is sent.
const SERVED: &str = "served";
const REPLIED: &str = "replied";

#[test]
fn given_an_attached_client_when_counting_descriptors_should_match_ipc_server_fds_per_link() {
    let Ok(prefix) = std::env::var(CHILD_PREFIX_ENV) else {
        server();
        return;
    };
    client(&prefix);
}

fn server() {
    let prefix = format!("iggyt_{}_fds_", std::process::id());
    let _cleanup = PrefixCleanup(prefix.clone());
    let mut config = server_config();
    config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
    let node = node::<ServerService>(&config).unwrap();
    let shard_wake = WakeLimits::SHARD.create(&node, SHARD_WAKE_NAME).unwrap();
    let _shard_listener = WakeListener::new(&shard_wake).unwrap();
    // Before the baseline: each child costs this process its two pipes.
    let mut warm_up_client = Client::spawn(&prefix, WARM_UP_LINK);
    let mut measured_client = Client::spawn(&prefix, MEASURED_LINK);

    // The first link also pays what the process and the node open only once.
    let _warm_up = serve(&node, &mut warm_up_client, WARM_UP_LINK);
    let baseline = open_descriptors();
    let _measured = serve(&node, &mut measured_client, MEASURED_LINK);
    let open = open_descriptors();

    let held = new_descriptors(&baseline, &open);
    assert_eq!(
        open.len() - baseline.len(),
        IPC_SERVER_FDS_PER_LINK.get(),
        "IPC_SERVER_FDS_PER_LINK is not the number of descriptors of one link: {held:#?}"
    );
    assert!(measured_client.stop().unwrap().success());
    assert!(warm_up_client.stop().unwrap().success());
}

/// Serves one link as a shard does, and brings it to the state of a link in
/// use: the client is attached, and one chunk went each way. iceoryx2 opens
/// some mappings and sockets only then.
fn serve(
    node: &Node<ServerService>,
    client: &mut Client,
    link: u8,
) -> (LinkSender<ServerService>, LinkReceiver<ServerService>) {
    client.wait_for(LISTENING);
    let (sender, mut receiver, pool) = link::serve(node, &names(link), down()).unwrap();
    pool.reserve().unwrap();
    client.tell(SERVED);
    client.wait_for(JOINED);
    assert_eq!(take_chunk(&mut receiver), REQUEST);
    sender.send(REPLY.len(), [REPLY]).unwrap();
    sender.notify().unwrap();
    client.tell(REPLIED);
    client.wait_for(TAKEN);
    (sender, receiver)
}

/// The client side of one link, in a child process. It holds the link until
/// the parent closes its input.
fn client(prefix: &str) {
    let link: u8 = std::env::var(CHILD_LINK_ENV).unwrap().parse().unwrap();
    let names = names(link);
    let mut config = config();
    config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
    let node = node::<ClientService>(&config).unwrap();
    let wake = WakeLimits::CLIENT.create(&node, &names.wake()).unwrap();
    let _listener = WakeListener::new(&wake).unwrap();
    let mut input = io::stdin().lock();

    println!("{LISTENING}");
    wait_for_line(&mut input, SERVED);
    let (sender, mut receiver) =
        link::join(&node, &names, down(), SHARD_WAKE_NAME, usize::from(link)).unwrap();
    sender.send(REQUEST.len(), [REQUEST]).unwrap();
    sender.notify().unwrap();
    println!("{JOINED}");
    wait_for_line(&mut input, REPLIED);
    assert_eq!(take_chunk(&mut receiver), REPLY);
    println!("{TAKEN}");
    io::copy(&mut input, &mut io::sink()).unwrap();
}

fn names(link: u8) -> ConnectionNames {
    ConnectionNames::new(u128::from(link))
}

fn down() -> StreamLimits {
    StreamLimits::new(CHUNK_BYTES, IPC_WINDOW_CHUNKS, IPC_BORROW_CHUNKS).unwrap()
}

/// Copies the chunk and drops its sample, as the readers of both sides do.
fn take_chunk<S: Service>(receiver: &mut LinkReceiver<S>) -> Vec<u8> {
    match receiver.take().unwrap() {
        Taken::Chunk(sample) => sample.payload().to_vec(),
        other @ (Taken::Empty | Taken::Closed) => panic!("expected a chunk, found {other:?}"),
    }
}

fn wait_for_line(lines: &mut impl BufRead, expected: &str) {
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(lines.read_line(&mut line).unwrap(), 0, "the peer ended");
        if line.trim_end().ends_with(expected) {
            return;
        }
    }
}

/// The target of each open descriptor of this process. The listing holds
/// one descriptor itself, in each call.
fn open_descriptors() -> Vec<PathBuf> {
    fs::read_dir(FD_DIR)
        .unwrap()
        .map(|entry| fs::read_link(entry.unwrap().path()).unwrap())
        .collect()
}

/// The targets in `open` that `baseline` does not have. It compares targets
/// and not numbers, because the link reuses the number of the first listing.
fn new_descriptors(baseline: &[PathBuf], open: &[PathBuf]) -> Vec<PathBuf> {
    let mut new = open.to_vec();
    for target in baseline {
        if let Some(index) = new.iter().position(|candidate| candidate == target) {
            new.swap_remove(index);
        }
    }
    new.sort();
    new
}

/// The child process of one link and its two pipes.
struct Client {
    child: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
}

impl Client {
    fn spawn(prefix: &str, link: u8) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([TEST_NAME, "--exact", "--nocapture"])
            .env(CHILD_PREFIX_ENV, prefix)
            .env(CHILD_LINK_ENV, link.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        Self {
            input: child.stdin.take(),
            output: BufReader::new(child.stdout.take().unwrap()),
            child,
        }
    }

    fn wait_for(&mut self, expected: &str) {
        wait_for_line(&mut self.output, expected);
    }

    fn tell(&mut self, line: &str) {
        writeln!(self.input.as_mut().unwrap(), "{line}").unwrap();
    }

    /// Closes the input of the child, which ends it, and waits for its exit.
    fn stop(&mut self) -> io::Result<ExitStatus> {
        drop(self.input.take());
        self.child.wait()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

/// iceoryx2 keeps one small file for each prefix after the last node left.
struct PrefixCleanup(String);

impl Drop for PrefixCleanup {
    fn drop(&mut self) {
        let _ = remove_prefix_files(&self.0);
    }
}
