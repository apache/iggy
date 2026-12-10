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

use crate::headers::HeaderId;
use consensus::ConfigurationEpoch;
use std::collections::{HashMap, VecDeque};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
enum Middle {
    Serving,
    Down,
    Restarted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
enum Target {
    Staging,
    Entered,
    Confirmed,
    Restarted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
struct Transfer {
    source_body: Option<HeaderId>,
    lease: bool,
    middle: Middle,
    second_cut: Option<HeaderId>,
    target_cut: Option<HeaderId>,
    target_body: Option<HeaderId>,
    target: Target,
    repaired_while_middle_down: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum Action {
    SealMiddle,
    CopyCut,
    CopyFromSource,
    CopyFromMiddle,
    CrashMiddle,
    RestartMiddle,
    EnterTarget,
    ConfirmTarget,
    ReleaseLease,
    RetireSource,
    RestartTarget,
}

impl Transfer {
    fn step(
        mut self,
        action: Action,
        body: HeaderId,
        parent: HeaderId,
        guard: bool,
    ) -> Option<Self> {
        match action {
            Action::SealMiddle if self.middle != Middle::Down => self.second_cut = Some(parent),
            Action::CopyCut if self.middle != Middle::Down => {
                self.target_cut = Some(self.second_cut?);
            }
            Action::CopyFromSource if self.lease && self.target_body.is_none() => {
                self.target_body = Some(self.source_body?);
                self.repaired_while_middle_down =
                    self.middle == Middle::Down && self.target_cut.is_some();
            }
            Action::CopyFromMiddle if self.middle != Middle::Down => self.target_body = Some(body),
            Action::CrashMiddle if self.middle == Middle::Serving && self.second_cut.is_some() => {
                self.middle = Middle::Down;
            }
            Action::RestartMiddle if self.middle == Middle::Down => self.middle = Middle::Restarted,
            Action::EnterTarget
                if self.target == Target::Staging
                    && self.target_body == Some(body)
                    && self.target_cut == Some(parent) =>
            {
                self.target = Target::Entered;
            }
            Action::ConfirmTarget if self.target == Target::Entered => {
                self.target = Target::Confirmed;
            }
            Action::ReleaseLease
                if matches!(self.target, Target::Confirmed | Target::Restarted) =>
            {
                self.lease = false;
            }
            Action::RetireSource if !guard || !self.lease => self.source_body = None,
            Action::RestartTarget
                if self.target == Target::Confirmed
                    && self.target_body == Some(body)
                    && self.target_cut == Some(parent) =>
            {
                self.target = Target::Restarted;
            }
            Action::SealMiddle
            | Action::CopyCut
            | Action::CopyFromSource
            | Action::CopyFromMiddle
            | Action::CrashMiddle
            | Action::RestartMiddle
            | Action::EnterTarget
            | Action::ConfirmTarget
            | Action::ReleaseLease
            | Action::RetireSource
            | Action::RestartTarget => return None,
        }
        Some(self)
    }
}

#[derive(Debug)]
pub struct Report {
    pub states: usize,
    pub transitions: usize,
    pub finished_while_middle_down: bool,
    pub failure: Option<Vec<Action>>,
}

pub fn explore(body: HeaderId, confirmation: HeaderId, guard: bool) -> Report {
    let initial = Transfer {
        source_body: Some(body),
        lease: true,
        middle: Middle::Serving,
        second_cut: None,
        target_cut: None,
        target_body: None,
        target: Target::Staging,
        repaired_while_middle_down: false,
    };
    let mut queue = VecDeque::from([initial]);
    let mut parents = HashMap::from([(initial, None)]);
    let mut report = Report {
        states: 1,
        transitions: 0,
        finished_while_middle_down: false,
        failure: None,
    };
    while let Some(state) = queue.pop_front() {
        if state.middle == Middle::Down && state.target_cut.is_some() {
            if state.target_body.is_none() && state.source_body.is_none() {
                let mut trace = Vec::new();
                let mut current = state;
                while let Some((previous, action)) = parents[&current] {
                    trace.push(action);
                    current = previous;
                }
                trace.reverse();
                report.failure = Some(trace);
                break;
            }
            if state.repaired_while_middle_down
                && state.target == Target::Restarted
                && state.source_body.is_none()
            {
                report.finished_while_middle_down = true;
            }
        }
        for action in [
            Action::SealMiddle,
            Action::CopyCut,
            Action::CopyFromSource,
            Action::CopyFromMiddle,
            Action::CrashMiddle,
            Action::RestartMiddle,
            Action::EnterTarget,
            Action::ConfirmTarget,
            Action::ReleaseLease,
            Action::RetireSource,
            Action::RestartTarget,
        ] {
            let Some(next) = state.step(action, body, confirmation, guard) else {
                continue;
            };
            if next == state {
                continue;
            }
            report.transitions += 1;
            if let std::collections::hash_map::Entry::Vacant(slot) = parents.entry(next) {
                slot.insert(Some((state, action)));
                queue.push_back(next);
                report.states += 1;
            }
        }
    }
    report
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Record {
    Cut { source: u8, target: u8 },
    Restart { target: u8 },
    Confirm { target: u8 },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Service {
    Serving {
        node: u8,
        epoch: ConfigurationEpoch,
    },
    Moving {
        target: u8,
        epoch: ConfigurationEpoch,
        restarts_left: usize,
    },
}

#[derive(Debug, Eq, PartialEq)]
struct History {
    capacity: usize,
    records: Vec<Record>,
    copies: [Option<ConfigurationEpoch>; 3],
    service: Service,
}

impl History {
    fn reserve_cut(
        &mut self,
        target: u8,
        restart_records: usize,
    ) -> Option<(u8, ConfigurationEpoch)> {
        let Service::Serving {
            node: source,
            epoch,
        } = self.service
        else {
            return None;
        };
        let reserved = self
            .records
            .len()
            .checked_add(2)?
            .checked_add(restart_records)?;
        let next = next_epoch(epoch)?;
        if reserved > self.capacity || source == target || usize::from(target) >= self.copies.len()
        {
            return None;
        }
        self.records.push(Record::Cut { source, target });
        self.service = Service::Moving {
            target,
            epoch: next,
            restarts_left: restart_records,
        };
        Some((source, epoch))
    }

    fn restart(&mut self) -> Option<()> {
        let Service::Moving {
            target,
            restarts_left,
            ..
        } = &mut self.service
        else {
            return None;
        };
        *restarts_left = restarts_left.checked_sub(1)?;
        self.records.push(Record::Restart { target: *target });
        Some(())
    }

    fn confirm(&mut self) -> Option<()> {
        let Service::Moving { target, epoch, .. } = self.service else {
            return None;
        };
        self.records.push(Record::Confirm { target });
        self.copies[usize::from(target)] = Some(epoch);
        self.service = Service::Serving {
            node: target,
            epoch,
        };
        Some(())
    }

    fn retire(&mut self, (source, epoch): (u8, ConfigurationEpoch)) {
        let incarnation = &mut self.copies[usize::from(source)];
        if *incarnation == Some(epoch) {
            *incarnation = None;
        }
    }
}

#[test]
fn given_a_copy_returning_to_an_old_node_when_cleanup_replays_should_preserve_the_new_copy() {
    let mut history = History {
        capacity: 6,
        records: Vec::new(),
        copies: [Some(ConfigurationEpoch::STATIC), None, None],
        service: Service::Serving {
            node: 0,
            epoch: ConfigurationEpoch::STATIC,
        },
    };
    let delayed = history
        .reserve_cut(1, 1)
        .expect("space for cut, restart and confirmation");
    history.restart().expect("reserved restart record");
    assert!(
        history.restart().is_none(),
        "only the confirmation slot remains reserved"
    );
    history.confirm().expect("move to node 1");
    let second = history.reserve_cut(0, 0).expect("space to move back");
    history.confirm().expect("return to node 0");
    history.retire(second);
    history.retire(delayed);
    let epoch = ConfigurationEpoch::from(2);
    let serving = Service::Serving { node: 0, epoch };
    assert_eq!(history.service, serving);
    assert_eq!(history.copies, [Some(epoch), None, None]);
    let previous = history.records.clone();
    assert!(
        history.reserve_cut(2, 0).is_none(),
        "one slot cannot hold the cut and confirmation"
    );
    assert!(history.reserve_cut(2, usize::MAX).is_none());
    assert_eq!(history.records, previous);
    assert_eq!(history.service, serving);
    assert_eq!(history.copies, [Some(epoch), None, None]);
}

fn next_epoch(epoch: ConfigurationEpoch) -> Option<ConfigurationEpoch> {
    u64::from(epoch)
        .checked_add(1)
        .filter(|next| *next < u64::MAX)
        .map(ConfigurationEpoch::from)
}

#[test]
fn given_epochs_when_advancing_should_refuse_to_reach_the_last_value() {
    assert_eq!(
        next_epoch(ConfigurationEpoch::STATIC),
        Some(ConfigurationEpoch::from(1))
    );
    assert_eq!(next_epoch(ConfigurationEpoch::from(u64::MAX - 1)), None);
    assert_eq!(next_epoch(ConfigurationEpoch::from(u64::MAX)), None);
}
