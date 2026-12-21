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

//! The wall clock behind a trait.
//!
//! Production code reads the system time through [`IggySystemClock`]. The
//! simulator and the tests implement [`Clock`] themselves, so a run sees the
//! time that they choose.

/// A source of the current wall-clock time.
pub trait Clock {
    /// The timestamp type that this clock returns.
    type Realtime;

    /// Returns the current wall-clock time.
    fn realtime(&self) -> Self::Realtime;
}

mod impls;
pub use impls::IggySystemClock;
