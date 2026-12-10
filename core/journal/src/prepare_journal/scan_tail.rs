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

use super::{JournalError, truncate_or_fail};
use crate::file_storage::FileStorage;
use std::io;

#[derive(Clone, Copy)]
pub(super) enum TailHandling {
    Repair,
    Refuse,
}

impl TailHandling {
    pub(super) async fn damaged(
        self,
        storage: &FileStorage,
        pos: u64,
        reason: &'static str,
    ) -> Result<(), JournalError> {
        match self {
            Self::Repair => truncate_or_fail(storage, pos, reason).await,
            Self::Refuse => Err(JournalError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "WAL at {} cannot be inspected past byte {pos}: {reason}",
                    storage.path().display()
                ),
            ))),
        }
    }
}
