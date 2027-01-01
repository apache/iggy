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

//! Support for the tests that record log events.

use std::sync::LazyLock;

use tracing::Dispatch;
use tracing::subscriber::NoSubscriber;

/// `tracing` caches for the whole process whether a callsite is enabled. While at most one
/// dispatcher is registered, it asks the default of the thread that reaches the callsite first,
/// so a test without a subscriber can disable an event that another test records. A second
/// dispatcher that lives as long as the process makes it ask all registered dispatchers.
static SECOND_DISPATCH: LazyLock<Dispatch> =
    LazyLock::new(|| Dispatch::new(NoSubscriber::default()));

/// Call this before installing a subscriber that records events.
pub fn keep_callsites_recordable() {
    let _dispatch: &Dispatch = LazyLock::force(&SECOND_DISPATCH);
}
