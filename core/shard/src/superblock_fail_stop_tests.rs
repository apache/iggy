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

//! The bound must stay disabled at 0: the simulator asserts a wedged
//! replica survives fenced in-process, and only the server arms it.

use super::superblock_wedged;

#[test]
fn zero_bound_never_fires() {
    assert!(!superblock_wedged(u64::MAX, 0));
}

#[test]
fn bound_fires_at_and_past_the_threshold() {
    assert!(!superblock_wedged(119, 120));
    assert!(superblock_wedged(120, 120));
    assert!(superblock_wedged(121, 120));
}
