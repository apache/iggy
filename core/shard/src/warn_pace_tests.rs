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

#[test]
fn given_a_repeating_warning_when_paced_should_print_once_per_window() {
    let mut pace = WarnPace::default();
    assert!(pace.admit(0), "the first event prints");
    assert!(!pace.admit(WARN_PACE_TICKS - 1), "the window holds it back");
    assert!(pace.admit(WARN_PACE_TICKS), "the next window prints again");
    assert!(!pace.admit(WARN_PACE_TICKS), "and opens a new quiet window");
}
