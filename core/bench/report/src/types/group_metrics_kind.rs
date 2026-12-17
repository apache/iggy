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

use crate::actor_kind::ActorKind;
use derive_more::derive::Display;
use serde::{Deserialize, Serialize};

/// The actors that a group of metrics holds.
#[derive(Debug, Copy, Clone, Eq, Hash, PartialEq, Serialize, Deserialize, Display)]
pub enum GroupMetricsKind {
    /// All producers of the run.
    #[display("Producers")]
    #[serde(rename = "producers")]
    Producers,
    /// All consumers of the run.
    #[display("Consumers")]
    #[serde(rename = "consumers")]
    Consumers,
    /// The producers and the consumers together, only in the kinds that run both. The charts
    /// leave this aggregate out.
    #[display("Producers and Consumers")]
    #[serde(rename = "producers_and_consumers")]
    ProducersAndConsumers,
    /// All producing consumers of the run.
    #[display("Producing Consumers")]
    #[serde(rename = "producing_consumers")]
    ProducingConsumers,
}

impl GroupMetricsKind {
    /// Label of one actor of the group, for "per actor" texts.
    #[must_use]
    pub const fn actor(&self) -> &str {
        match self {
            Self::Producers => "Producer",
            Self::Consumers => "Consumer",
            Self::ProducersAndConsumers => "Actor",
            Self::ProducingConsumers => "Producing Consumer",
        }
    }
}

/// The group that holds an actor of this kind.
impl From<ActorKind> for GroupMetricsKind {
    fn from(kind: ActorKind) -> Self {
        match kind {
            ActorKind::Producer => Self::Producers,
            ActorKind::Consumer => Self::Consumers,
            ActorKind::ProducingConsumer => Self::ProducingConsumers,
        }
    }
}
