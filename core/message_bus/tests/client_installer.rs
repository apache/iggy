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

//! The shard router reaches the client side of the bus only through
//! [`ConnectionInstaller`], so this test drives a client through the trait
//! the way the router does.

#![expect(
    clippy::future_not_send,
    reason = "compio runs each test on one thread, and the buses it drives hold `Rc` and `RefCell` state"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]

mod common;

use common::{header_only, loopback, test_client_meta, test_permit, wait_for_client_count};
use compio::net::{TcpListener, TcpStream};
use iggy_binary_protocol::Command;
use message_bus::client_listener::RequestHandler;
use message_bus::framing::{MAX_MESSAGE_SIZE, read_message};
use message_bus::{ClientTransportKind, ConnectionInstaller, IggyMessageBus, fd_transfer};
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

const CLIENT: u128 = 1;
const UNKNOWN_CLIENT: u128 = 2;
const CLUSTER: u128 = 42;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(10);

#[compio::test]
async fn given_client_installed_through_the_installer_when_replying_should_reach_it_and_report_its_loss()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let lost = Rc::new(Cell::new(None));
    let lost_hook = Rc::clone(&lost);
    bus.set_client_connection_lost_fn(Rc::new(move |client_id| lost_hook.set(Some(client_id))));

    let listener = TcpListener::bind(loopback()).await.expect("bind");
    let (accepted, connected) = futures::join!(
        listener.accept(),
        TcpStream::connect(listener.local_addr().expect("local addr"))
    );
    let (server, _) = accepted.expect("accept");
    let mut client = connected.expect("connect");
    let fd = fd_transfer::dup_fd(&server).expect("dup fd");
    drop(server);
    let on_request: RequestHandler = Rc::new(|_, _| {});
    bus.install_client_fd(
        fd,
        test_client_meta(CLIENT, ClientTransportKind::Tcp),
        test_permit(),
        on_request,
    );
    wait_for_client_count(&bus, 1).await;

    let instance = bus.client_instance(CLIENT);
    assert!(instance.is_some(), "an installed client has an instance");
    assert_eq!(bus.client_instance(UNKNOWN_CLIENT), None);

    for (command, waiting) in [(Command::Reply, false), (Command::Commit, true)] {
        let frame = header_only(command, CLUSTER, 0).into_frozen().into();
        let sent = if waiting {
            bus.send_to_client_instance_waiting(CLIENT, instance, frame)
                .await
        } else {
            bus.send_to_client_instance(CLIENT, instance, frame).await
        };
        assert!(sent.is_ok(), "{command:?}: {sent:?}");
        let read = compio::time::timeout(READ_TIMEOUT, read_message(&mut client, MAX_MESSAGE_SIZE))
            .await
            .expect("the client gets the frame in time")
            .expect("client read");
        assert_eq!(read.header().command, command);

        let frame = header_only(command, CLUSTER, 0).into_frozen().into();
        let unknown = if waiting {
            bus.send_to_client_instance_waiting(UNKNOWN_CLIENT, None, frame)
                .await
        } else {
            bus.send_to_client_instance(UNKNOWN_CLIENT, None, frame)
                .await
        };
        assert!(unknown.is_err(), "{command:?} to an unknown client");
    }

    drop(client);
    compio::time::timeout(READ_TIMEOUT, async {
        while lost.get().is_none() {
            compio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the loss of the client is reported");
    assert_eq!(lost.get(), Some(CLIENT));

    bus.shutdown(READ_TIMEOUT).await;
}
