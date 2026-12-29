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

use std::collections::BTreeSet;
use std::collections::btree_map::Entry;

use iggy_common::ConsumerKind;

use super::Progress;

#[derive(Clone, Default)]
pub(super) struct UncertainStores {
    first: Option<u64>,
    delete: bool,
    additional: BTreeSet<u64>,
}

impl UncertainStores {
    pub(super) fn insert(&mut self, offset: Option<u64>) -> bool {
        let Some(value) = offset else {
            return !std::mem::replace(&mut self.delete, true);
        };
        if self.first.is_none() {
            self.first = Some(value);
            true
        } else {
            self.first != offset && self.additional.insert(value)
        }
    }

    fn remove(&mut self, offset: Option<u64>) {
        match offset {
            None => self.delete = false,
            Some(_) if offset == self.first => self.first = self.additional.pop_first(),
            Some(value) => {
                let _removed = self.additional.remove(&value);
            }
        }
    }

    pub(super) fn contains(&self, offset: Option<u64>) -> bool {
        offset.map_or(self.delete, |value| {
            self.first == offset || self.additional.contains(&value)
        })
    }
}

/// Keeps an in-flight group offset mutation recorded as an uncertain store if its future is
/// dropped before settling, and removes it on a definitive refusal or no-op within the same
/// assignment.
pub(super) struct PendingUncertainStore<'a> {
    progress: &'a Progress,
    partition: u32,
    offset: Option<u64>,
    assignment: Option<u64>,
    inserted: bool,
    created: bool,
}

impl<'a> PendingUncertainStore<'a> {
    pub(super) fn begin(progress: &'a Progress, partition: u32, offset: Option<u64>) -> Self {
        if progress.consumer.kind != ConsumerKind::ConsumerGroup {
            return Self {
                progress,
                partition,
                offset,
                assignment: None,
                inserted: false,
                created: false,
            };
        }
        let mut generations = progress.generations();
        let assignment = generations.joined.get(&partition).copied();
        let entry = generations.ownership.entry(partition);
        let created = matches!(entry, Entry::Vacant(_));
        let inserted = entry.or_default().uncertain_stores.insert(offset);
        drop(generations);
        Self {
            progress,
            partition,
            offset,
            assignment,
            inserted,
            created,
        }
    }

    pub(super) fn clear_if_definitive(self) {
        if !self.inserted {
            return;
        }
        let mut generations = self.progress.generations();
        if generations.joined.get(&self.partition).copied() == self.assignment
            && let Some(record) = generations.ownership.get_mut(&self.partition)
        {
            record.uncertain_stores.remove(self.offset);
            if self.created
                && record.stored.is_none()
                && record.uncertain_read.is_none()
                && record.uncertain_stores.first.is_none()
                && !record.uncertain_stores.delete
            {
                let _removed = generations.ownership.remove(&self.partition);
            }
        }
    }
}
