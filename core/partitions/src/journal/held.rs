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

use super::{JournalBuffer, PartitionJournal};
use journal::Storage;

#[expect(
    unsafe_code,
    reason = "only the owning shard can reach the journal cells, and no reference leaves this call"
)]
impl<S> PartitionJournal<S>
where
    S: Storage<Buffer = JournalBuffer>,
{
    pub(crate) fn any_command(&self, from: u64, matches: impl FnMut(&[u8]) -> bool) -> bool {
        self.commands.borrow().any_command(from, matches)
    }

    /// Lowest resident op at or above `op`.
    pub fn held_from(&self, op: u64) -> Option<u64> {
        let op_to_storage_offset = unsafe { &*self.op_to_storage_offset.get() };
        let data = op_to_storage_offset
            .range(op..)
            .next()
            .map(|(held, _)| *held);
        let command = self.commands.borrow().ops(op..).next();
        match (data, command) {
            (Some(data), Some(command)) => Some(data.min(command)),
            (data, command) => data.or(command),
        }
    }
}
