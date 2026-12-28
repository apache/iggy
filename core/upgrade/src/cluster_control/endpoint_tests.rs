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

use super::*;
use crate::deployment::Deployment;
use iggy_common::{ClusterObservation, IggyTimestamp, Page, TokenInfo};
use std::fmt::Write as _;
use std::io;
use std::net::Ipv4Addr;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SLOT: NodeSlot = NodeSlot(1);
const PROCESS: u32 = 4242;
const APPLIED: u64 = 9;
const FLOOR: MetadataPosition = MetadataPosition(7);
const CLUSTER_UID: u128 = 0x5eed_0000_0000_0000_0000_0000_0000_0001;
const TIMEOUT: Duration = Duration::from_secs(5);
const IDENTITY_PATH: &str = "/cluster/identity";
const METRICS_PATH: &str = "/metrics";
const SERVER_NAME: &str = "node-1.iggy.test";
const SETTLED: [[Option<i64>; 3]; 3] = [[Some(0); 3]; 3];
const SETTLED_EVIDENCE: NodeEvidence = NodeEvidence {
    process_id: PROCESS,
    applied: MetadataPosition(APPLIED),
    awaiting_load: 0,
    storage_recovering: 0,
    untrusted_log: 0,
};

#[tokio::test]
async fn given_one_lagging_shard_when_sampling_rejoin_evidence_should_report_the_node_unsettled() {
    for (lagging, awaiting_load) in [(Some(1), 1), (Some(-1), -1)] {
        let mut shards = SETTLED;
        shards[1][0] = lagging;
        let server = EvidenceServer::start(metrics(&shards)).await;

        let evidence = server
            .control()
            .rejoin_evidence(SLOT, FLOOR, PROCESS)
            .await
            .expect("evidence");

        assert_eq!(
            evidence,
            NodeEvidence {
                awaiting_load,
                ..SETTLED_EVIDENCE
            }
        );
        assert!(!evidence.partitions_settled());
    }
}

#[tokio::test]
async fn given_another_process_behind_the_endpoint_when_sampling_rejoin_evidence_should_refuse_the_stale_pid()
 {
    let server = EvidenceServer::start(metrics(&SETTLED)).await;
    let control = server.control();

    let stale = control.rejoin_evidence(SLOT, FLOOR, PROCESS + 1).await;

    assert_eq!(
        stale,
        Err(ControlError::Evidence(ControlFailure::WrongProcess(
            SLOT,
            PROCESS,
            PROCESS + 1
        )))
    );
    assert_eq!(server.count(&format!("GET {METRICS_PATH}")).await, 0);
    assert_eq!(
        control.rejoin_evidence(SLOT, FLOOR, PROCESS).await,
        Ok(SETTLED_EVIDENCE)
    );
}

#[tokio::test]
async fn given_a_settled_sample_when_the_node_regresses_should_report_it_on_the_next_sample() {
    let server = EvidenceServer::start(metrics(&SETTLED)).await;
    let control = server.control();
    let mut untrusted = SETTLED;
    untrusted[2][2] = Some(1);
    let mut missing = SETTLED;
    missing[1][1] = None;

    let settled = control.rejoin_evidence(SLOT, FLOOR, PROCESS).await;
    server.answers.lock().await.metrics = metrics(&untrusted);
    let untrusted_log = control.rejoin_evidence(SLOT, FLOOR, PROCESS).await;
    server.answers.lock().await.metrics = metrics(&missing);
    let missing_series = control.rejoin_evidence(SLOT, FLOOR, PROCESS).await;
    server.answers.lock().await.process_id = PROCESS + 1;
    let restarted = control.rejoin_evidence(SLOT, FLOOR, PROCESS).await;

    assert_eq!(settled, Ok(SETTLED_EVIDENCE));
    assert_eq!(
        untrusted_log,
        Ok(NodeEvidence {
            untrusted_log: 1,
            ..SETTLED_EVIDENCE
        })
    );
    assert_eq!(
        missing_series,
        Err(ControlError::Evidence(ControlFailure::MissingGauge(
            SLOT,
            STORAGE_RECOVERING_GAUGE
        )))
    );
    assert_eq!(
        restarted,
        Err(ControlError::Evidence(ControlFailure::WrongProcess(
            SLOT,
            PROCESS + 1,
            PROCESS
        )))
    );
    assert_eq!(server.count(&format!("GET {STATS_PATH}")).await, 4);
    assert_eq!(server.count(&format!("GET {METRICS_PATH}")).await, 3);
}

#[tokio::test]
async fn given_an_evidence_endpoint_that_redirects_when_sampling_should_fail_without_following() {
    for (method, path) in [
        ("POST", LOGIN_PATH),
        ("GET", IDENTITY_PATH),
        ("GET", LOCAL_READ_PATH),
        ("GET", STATS_PATH),
        ("GET", METRICS_PATH),
    ] {
        let server = EvidenceServer::start(metrics(&SETTLED)).await;
        server.answers.lock().await.redirect = Some(path);

        let sampled = server.control().rejoin_evidence(SLOT, FLOOR, PROCESS).await;

        assert!(
            matches!(
                sampled,
                Err(ControlError::Evidence(ControlFailure::Http(Some(302), _)))
            ),
            "{path}: {sampled:?}"
        );
        let requests = server.requests.lock().await.clone();
        assert_eq!(
            requests.last(),
            Some(&format!("{method} {path}")),
            "{requests:?}"
        );
        assert!(
            requests.iter().all(|request| !request.contains("/moved")),
            "{requests:?}"
        );
    }
}

#[tokio::test]
async fn given_https_trust_when_the_base_or_a_request_is_plaintext_should_refuse_it() {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    listener.set_nonblocking(true).expect("nonblocking");
    let address = listener.local_addr().expect("address");
    let trust = Some(TlsSettings {
        server_name: SERVER_NAME.to_owned(),
        ca_file: None,
    });
    let plaintext = ClusterEndpoint {
        slot: SLOT,
        tcp: "127.0.0.1:1".to_owned(),
        http: Some(format!("http://{address}")),
        metrics_path: METRICS_PATH.to_owned(),
        tcp_tls: None,
        http_tls: trust.clone(),
    };
    let secure = ClusterEndpoint {
        http: Some(format!("https://{address}")),
        ..plaintext.clone()
    };

    let refused = SdkClusterControl::new(
        vec![plaintext],
        Credentials::new("iggy".to_owned(), "secret".to_owned()),
        TIMEOUT,
    )
    .err();
    let control = SdkClusterControl::new(
        vec![secure],
        Credentials::new("iggy".to_owned(), "secret".to_owned()),
        TIMEOUT,
    )
    .expect("control");
    let downgraded = control
        .http
        .get(&SLOT)
        .expect("client")
        .get(format!("http://{address}{STATS_PATH}"))
        .send()
        .await;

    assert_eq!(
        refused,
        Some(ControlError::Refused(ControlFailure::Supervisor(
            SLOT,
            "TLS requires HTTPS and a server name".to_owned()
        )))
    );
    assert!(
        downgraded.as_ref().is_err_and(reqwest::Error::is_builder),
        "{downgraded:?}"
    );
    assert_eq!(
        listener.accept().map_err(|error| error.kind()).err(),
        Some(io::ErrorKind::WouldBlock)
    );
}

#[tokio::test]
async fn given_tcp_tls_when_surveying_a_plaintext_listener_should_send_a_client_hello_and_fail() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let deployment = deployment(&slot_table(
        1,
        &address.to_string(),
        "http://127.0.0.1:1",
        &format!("tcp_tls = {{ server_name = \"{SERVER_NAME}\" }}"),
    ));
    let control = SdkClusterControl::new(
        deployment.endpoints(),
        Credentials::new("iggy".to_owned(), "secret".to_owned()),
        TIMEOUT,
    )
    .expect("control");

    let (surveyed, sent) = tokio::join!(control.members(), first_bytes(listener));

    assert!(surveyed.is_err(), "{surveyed:?}");
    assert!(is_client_hello(&sent, SERVER_NAME), "{sent:02x?}");
}

#[tokio::test]
async fn given_tcp_tls_when_the_migration_dials_a_plaintext_listener_should_send_a_client_hello_and_fail()
 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let deployment = deployment(&slot_table(
        1,
        &address.to_string(),
        "http://127.0.0.1:1",
        &format!("tcp_tls = {{ server_name = \"{SERVER_NAME}\" }}"),
    ));
    let client = deployment.slots[0].client().expect("client");

    let (dialed, sent) = tokio::join!(
        tokio::time::timeout(TIMEOUT, client.connect()),
        first_bytes(listener)
    );

    assert!(matches!(dialed, Ok(Err(_))), "{dialed:?}");
    assert!(is_client_hello(&sent, SERVER_NAME), "{sent:02x?}");
}

#[tokio::test]
async fn given_an_https_base_at_a_new_address_when_sampling_should_keep_the_configured_server_name()
{
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let moved = ClusterEndpoint {
        slot: SLOT,
        tcp: "127.0.0.1:1".to_owned(),
        http: Some(format!("https://{address}")),
        metrics_path: METRICS_PATH.to_owned(),
        tcp_tls: None,
        http_tls: Some(TlsSettings {
            server_name: SERVER_NAME.to_owned(),
            ca_file: None,
        }),
    };
    let renamed = ClusterEndpoint {
        http: Some("https://node-2.iggy.test:3443".to_owned()),
        ..moved.clone()
    };

    let control = SdkClusterControl::new(
        vec![moved],
        Credentials::new("iggy".to_owned(), "secret".to_owned()),
        TIMEOUT,
    )
    .expect("control");
    let (sampled, sent) = tokio::join!(control.node_evidence(SLOT), first_bytes(listener));
    let refused = SdkClusterControl::new(
        vec![renamed],
        Credentials::new("iggy".to_owned(), "secret".to_owned()),
        TIMEOUT,
    )
    .err();

    assert_eq!(
        control.endpoints[0].http,
        Some(format!("https://{SERVER_NAME}:{}", address.port()))
    );
    assert!(sampled.is_err(), "{sampled:?}");
    assert!(is_client_hello(&sent, SERVER_NAME), "{sent:02x?}");
    assert_eq!(
        refused,
        Some(ControlError::Refused(ControlFailure::Supervisor(
            SLOT,
            "an HTTPS name override requires an IP address and port".to_owned()
        )))
    );
}

#[tokio::test]
async fn given_mixed_listeners_when_sampling_should_keep_the_policy_of_each_transport() {
    let server = EvidenceServer::start(metrics(&SETTLED)).await;
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("listener"),
        );
    }
    let addresses: Vec<String> = listeners
        .iter()
        .map(|listener| listener.local_addr().expect("address").to_string())
        .collect();
    let deployment = deployment(&format!(
        "{}{}",
        slot_table(
            1,
            &addresses[0],
            &server.base,
            &format!("tcp_tls = {{ server_name = \"{SERVER_NAME}\" }}"),
        ),
        slot_table(
            2,
            &addresses[1],
            &format!("https://{}", addresses[2]),
            "http_tls = { server_name = \"node-2.iggy.test\" }",
        )
    ));
    let control = SdkClusterControl::new(
        deployment.endpoints(),
        Credentials::new("iggy".to_owned(), "secret".to_owned()),
        TIMEOUT,
    )
    .expect("control");
    let [tls_tcp, plain_tcp, tls_http] =
        <[TcpListener; 3]>::try_from(listeners).expect("three listeners");

    let plain_http = control.node_evidence(SLOT).await;
    let (surveyed, tls_hello, plain_frame, (sampled, https_hello)) = tokio::join!(
        control.members(),
        first_bytes(tls_tcp),
        first_bytes(plain_tcp),
        async { tokio::join!(control.node_evidence(NodeSlot(2)), first_bytes(tls_http)) }
    );

    assert_eq!(plain_http, Ok(SETTLED_EVIDENCE));
    assert_eq!(server.count(&format!("POST {LOGIN_PATH}")).await, 1);
    assert!(surveyed.is_err(), "{surveyed:?}");
    assert!(is_client_hello(&tls_hello, SERVER_NAME), "{tls_hello:02x?}");
    assert!(
        !plain_frame.is_empty() && plain_frame.first() != Some(&0x16),
        "{plain_frame:02x?}"
    );
    assert!(sampled.is_err(), "{sampled:?}");
    assert!(
        is_client_hello(&https_hello, "node-2.iggy.test"),
        "{https_hello:02x?}"
    );
}

/// One node's HTTP API with canned typed answers, recording each request line.
struct EvidenceServer {
    base: String,
    answers: Arc<Mutex<Answers>>,
    requests: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone)]
struct Answers {
    applied: u64,
    process_id: u32,
    metrics: String,
    redirect: Option<&'static str>,
}

impl EvidenceServer {
    async fn start(metrics: String) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("listener");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let answers = Arc::new(Mutex::new(Answers {
            applied: APPLIED,
            process_id: PROCESS,
            metrics,
            redirect: None,
        }));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let (served, recorded) = (Arc::clone(&answers), Arc::clone(&requests));
        let _server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let snapshot = served.lock().await.clone();
                let _connection = tokio::spawn(answer(stream, snapshot, Arc::clone(&recorded)));
            }
        });
        Self {
            base,
            answers,
            requests,
        }
    }

    fn control(&self) -> SdkClusterControl {
        SdkClusterControl::new(
            vec![ClusterEndpoint {
                slot: SLOT,
                tcp: "127.0.0.1:1".to_owned(),
                http: Some(self.base.clone()),
                metrics_path: METRICS_PATH.to_owned(),
                tcp_tls: None,
                http_tls: None,
            }],
            Credentials::new("iggy".to_owned(), "secret".to_owned()),
            TIMEOUT,
        )
        .expect("control")
    }

    async fn count(&self, request: &str) -> usize {
        self.requests
            .lock()
            .await
            .iter()
            .filter(|line| *line == request)
            .count()
    }
}

async fn answer(mut stream: TcpStream, answers: Answers, requests: Arc<Mutex<Vec<String>>>) {
    let Some((method, path)) = read_request(&mut stream).await else {
        return;
    };
    requests.lock().await.push(format!("{method} {path}"));
    let mut status = "200 OK";
    let mut headers = vec![("Content-Type", "application/json".to_owned())];
    let body = match (method.as_str(), path.as_str()) {
        ("POST", LOGIN_PATH) => serde_json::to_vec(&IdentityInfo {
            user_id: 1,
            access_token: Some(TokenInfo {
                token: "token".to_owned(),
                expiry: u64::MAX,
            }),
        }),
        ("GET", IDENTITY_PATH) => serde_json::to_vec(&ClusterIdentity {
            name: "cluster".to_owned(),
            geo_origin: None,
            cluster_uid: Some(CLUSTER_UID.into()),
        }),
        ("GET", LOCAL_READ_PATH) => {
            headers.push((APPLIED_OP_HEADER, answers.applied.to_string()));
            serde_json::to_vec(&ClusterMembers {
                cluster_id: CLUSTER_UID,
                revision: 1,
                observation: ClusterObservation {
                    observer: ClusterNodeId::try_from(SLOT.0).expect("node id"),
                    observer_role: ClusterObserverRole::Primary,
                    metadata_view: 1,
                    configuration_epoch: 1,
                    served_at: IggyTimestamp::zero(),
                },
                active_operation: None,
                members: Page {
                    items: Vec::new(),
                    next: None,
                },
            })
        }
        ("GET", STATS_PATH) => serde_json::to_vec(&Stats {
            process_id: answers.process_id,
            ..Stats::default()
        }),
        ("GET", METRICS_PATH) => {
            headers[0].1 = "text/plain".to_owned();
            Ok(answers.metrics.into_bytes())
        }
        _ => {
            status = "404 Not Found";
            Ok(Vec::new())
        }
    }
    .expect("typed body");
    if answers.redirect == Some(path.as_str()) {
        status = "302 Found";
        headers.push(("Location", format!("/moved{path}")));
    }
    let mut head = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        write!(head, "{name}: {value}\r\n").expect("header");
    }
    head.push_str("\r\n");
    if stream.write_all(head.as_bytes()).await.is_ok() && stream.write_all(&body).await.is_ok() {
        let _closed = stream.shutdown().await;
    }
}

/// The method and target of one request, after reading its whole body.
async fn read_request(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut received = Vec::new();
    let mut chunk = [0_u8; 4096];
    let head_end = loop {
        if let Some(end) = received.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
        let read = stream
            .read(&mut chunk)
            .await
            .ok()
            .filter(|read| *read > 0)?;
        received.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&received[..head_end]).into_owned();
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while received.len() < head_end + length {
        let read = stream
            .read(&mut chunk)
            .await
            .ok()
            .filter(|read| *read > 0)?;
        received.extend_from_slice(&chunk[..read]);
    }
    let mut words = head.split_whitespace();
    Some((words.next()?.to_owned(), words.next()?.to_owned()))
}

/// The bytes a client sends first on the one connection `listener` accepts.
async fn first_bytes(listener: TcpListener) -> Vec<u8> {
    let (mut stream, _) = listener.accept().await.expect("connection");
    let mut sent = Vec::new();
    let mut chunk = [0_u8; 4096];
    while !first_message_complete(&sent) {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => sent.extend_from_slice(&chunk[..read]),
        }
    }
    sent
}

fn first_message_complete(sent: &[u8]) -> bool {
    match sent {
        [] | [0x16] | [0x16, _] | [0x16, _, _] | [0x16, _, _, _] => false,
        [0x16, _, _, high, low, record @ ..] => {
            record.len() >= usize::from(u16::from_be_bytes([*high, *low]))
        }
        _ => true,
    }
}

/// Whether `sent` opens with a TLS handshake record holding a `ClientHello` for `server_name`.
fn is_client_hello(sent: &[u8], server_name: &str) -> bool {
    sent.starts_with(&[0x16, 0x03])
        && sent.get(5) == Some(&0x01)
        && sent
            .windows(server_name.len())
            .any(|window| window == server_name.as_bytes())
}

/// Prometheus text with one series per gauge and shard, `None` leaving the series out.
fn metrics(shards: &[[Option<i64>; 3]]) -> String {
    let mut text = String::new();
    for (shard, samples) in shards.iter().enumerate() {
        for (gauge, sample) in [
            AWAITING_LOAD_GAUGE,
            STORAGE_RECOVERING_GAUGE,
            UNTRUSTED_LOG_GAUGE,
        ]
        .into_iter()
        .zip(samples)
        {
            if let Some(value) = sample {
                writeln!(text, "{gauge}{{shard=\"{shard}\"}} {value}").expect("metrics");
            }
        }
    }
    text
}

fn slot_table(slot: u8, tcp: &str, http: &str, tls: &str) -> String {
    format!(
        "[[slots]]\nslot = {slot}\nexecutable = \"/opt/iggy/iggy-server\"\ndata_directory = \"/var/lib/iggy/node-{slot}\"\nlog_file = \"/var/log/iggy/node-{slot}.log\"\ntcp = \"{tcp}\"\nhttp = \"{http}\"\n{tls}\n"
    )
}

fn deployment(slots: &str) -> Deployment {
    let directory = TempDir::new().expect("directory");
    let path = directory.path().join("deployment.toml");
    std::fs::write(
        &path,
        format!(
            "journal = \"/var/lib/iggy-upgrade/journal\"\nrestart_policies_disabled = true\n\n[cluster]\nusername = \"iggy\"\npassword = {{ source = \"environment\", variable = \"IGGY_UPGRADE_PASSWORD\" }}\nactivation_level = 1\n\n{slots}"
        ),
    )
    .expect("deployment file");
    Deployment::load(&path).expect("deployment")
}
