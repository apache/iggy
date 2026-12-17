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

use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display, EnumString, IntoStaticStr};

use super::OptionKey;
use crate::types::message::{HeaderKind, HeaderValue};

/// Storage guarantee required at explicit operation completion. Both policies persist data.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Display,
    EnumString,
    AsRefStr,
    IntoStaticStr,
    ValueEnum,
)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase", ascii_case_insensitive)]
pub enum Durability {
    /// Quorum commit without an additional stable-storage barrier.
    #[default]
    Replicated,
    /// Quorum commit backed by recoverable stable-storage copies.
    Persisted,
}

impl Durability {
    /// The topic options that take a durability: one for messages, one for
    /// explicit consumer offset stores and deletes.
    pub const KEYS: [OptionKey; 2] = [OptionKey::Durability, OptionKey::ConsumerOffsetDurability];

    /// Whether completion waits for stable-storage copies.
    #[must_use]
    pub const fn is_persisted(self) -> bool {
        matches!(self, Self::Persisted)
    }
}

impl From<Durability> for HeaderValue {
    fn from(durability: Durability) -> Self {
        let name: &'static str = durability.into();
        // Both names are short ASCII, always a valid string header value.
        Self::new_unchecked(HeaderKind::String, name.as_bytes())
    }
}
