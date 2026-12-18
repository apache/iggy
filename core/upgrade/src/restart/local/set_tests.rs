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

use super::{DATA_PATH_VARIABLE, LocalRestartExecutor, Observation, Observations};
use crate::cluster_control::fake::FakeWorld;
use crate::ids::NodeSlot;
use crate::supervisor::{ProcessIdentity, SlotLaunch, Supervisor, digest_file};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;

const SLEEP: &str = "/bin/sleep";

#[tokio::test]
async fn given_a_slot_that_regresses_after_a_good_pass_when_observing_the_set_should_keep_it_pending()
 {
    let root = TempDir::new().expect("root");
    let launches: Vec<SlotLaunch> = (1..=3)
        .map(|slot| {
            let data_directory = root.path().join(format!("node-{slot}"));
            fs::create_dir_all(&data_directory).expect("data directory");
            SlotLaunch {
                slot: NodeSlot(slot),
                executable: PathBuf::from(SLEEP),
                data_directory: data_directory.clone(),
                configuration: None,
                arguments: vec!["600".to_owned()],
                environment: BTreeMap::from([(
                    DATA_PATH_VARIABLE.to_owned(),
                    data_directory.display().to_string(),
                )]),
                working_directory: data_directory,
                log_file: root.path().join(format!("node-{slot}.log")),
            }
        })
        .collect();
    let mut supervisor = Supervisor::new(launches.clone()).expect("supervisor");
    let executable = digest_file(Path::new(SLEEP)).expect("digest");
    let processes: BTreeMap<NodeSlot, ProcessIdentity> = launches
        .iter()
        .map(|launch| {
            let process = supervisor
                .start(launch.slot, Path::new(SLEEP), executable)
                .expect("start");
            (launch.slot, process)
        })
        .collect();
    let mut observed = Observations::default();
    observed.existing.extend(processes.keys().copied());
    let world = FakeWorld::new(3, executable, BTreeMap::new());
    let mut passes = Vec::new();

    for untrusted_log in [0, 1, 0] {
        world
            .state()
            .nodes
            .get_mut(&NodeSlot(3))
            .expect("slot 3")
            .untrusted_log = untrusted_log;
        let observation = LocalRestartExecutor::observe_set(
            &world,
            &mut supervisor,
            &launches,
            0,
            &processes,
            &observed,
        )
        .await;
        passes.push(match observation {
            Ok(()) => "ready".to_owned(),
            Err(Observation::Pending(detail)) => format!("pending: {detail}"),
            Err(Observation::Fatal(detail)) => format!("fatal: {detail}"),
        });
    }
    for process in processes.values() {
        let _report = supervisor
            .stop(process, Duration::from_secs(10))
            .expect("stop");
    }

    assert_eq!(passes[0], "ready", "{passes:?}");
    assert!(
        passes[1].starts_with("pending: node 3 has unsettled partition copies"),
        "{passes:?}"
    );
    assert_eq!(passes[2], "ready", "{passes:?}");
}
