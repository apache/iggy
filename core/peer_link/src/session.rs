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

use crate::error::{LinkError, SettingsError};
use iggy_binary_protocol::requests::system::bind_session::SessionIdentity;
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::version::{
    IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN, PLACEMENT_STATUS_PROTOCOL, ROUTES_BY_EPOCH,
};
use ring::rand::{SecureRandom, SystemRandom};

/// Binds in a row that a node may refuse as behind the session before the
/// link starts a new one. A node that lags catches up within its read
/// budget, so a refusal that repeats comes from a cluster whose metadata
/// went back, such as one restored from older disks: it never reaches the
/// commits the session saw until it makes as many new ones.
const BINDS_BEHIND_BEFORE_NEW_SESSION: u32 = 3;

/// The one session a link holds on the peer cluster.
///
/// Every connection of the link binds the same session, so the peer sees one
/// client whatever node a request reaches. Request ids come from one counter
/// and never name two requests, also across a new session, because the peer
/// answers a request whose id it has already seen from this client with the
/// outcome of the first. Only the attempts of one write share an id.
pub struct Session {
    client_id: u128,
    bind_secret: BindSecret,
    register_identifier: u128,
    fence: u64,
    protocol: u32,
    bound: Option<Bound>,
    next_request: u64,
    metadata_watermark: u64,
    binds_behind: u32,
}

/// The session a link holds on the peer cluster now.
///
/// Two values are equal only for the same session of the same cluster: the
/// link draws a new client id for each session it starts, and a cluster that
/// did not register the session refuses its connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerSession {
    client_id: u128,
    session: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bound {
    pub(crate) client_id: u128,
    pub(crate) session: u64,
    pub(crate) user_id: u32,
    pub(crate) fence: u64,
    pub(crate) protocol: u32,
}

impl Bound {
    pub(crate) const fn same_session(self, other: Self) -> bool {
        self.client_id == other.client_id
            && self.session == other.session
            && self.fence == other.fence
    }
}

impl Session {
    pub(crate) fn new() -> Result<Self, LinkError> {
        Ok(Self {
            client_id: random_u128()?,
            bind_secret: random_secret()?,
            register_identifier: random_u128()?,
            fence: 1,
            protocol: IGGY_PROTOCOL_VERSION_MIN,
            bound: None,
            next_request: 1,
            metadata_watermark: 0,
            binds_behind: 0,
        })
    }

    pub(crate) const fn server_protocol(maximum: u32) -> u32 {
        let version = if maximum < IGGY_PROTOCOL_VERSION {
            maximum
        } else {
            IGGY_PROTOCOL_VERSION
        };
        if version < PLACEMENT_STATUS_PROTOCOL {
            IGGY_PROTOCOL_VERSION_MIN
        } else {
            version | ROUTES_BY_EPOCH
        }
    }

    pub(crate) const fn client_id(&self) -> u128 {
        self.client_id
    }

    pub(crate) const fn fence(&self) -> u64 {
        self.fence
    }

    pub(crate) const fn protocol(&self) -> u32 {
        self.protocol
    }

    pub(crate) const fn uses_static_routes(&self) -> bool {
        self.protocol & ROUTES_BY_EPOCH == 0
    }

    pub(crate) fn bind_secret(&self) -> BindSecret {
        self.bind_secret.clone()
    }

    /// The same value for every retry of one registration, so the peer
    /// registers one session however often the request arrives.
    pub(crate) const fn register_identifier(&self) -> u128 {
        self.register_identifier
    }

    pub(crate) const fn bound(&self) -> Option<Bound> {
        self.bound
    }

    pub(crate) const fn bind_at(
        &mut self,
        expected_fence: u64,
        session: u64,
        user_id: u32,
        protocol: u32,
    ) -> Option<Bound> {
        if self.fence != expected_fence {
            return None;
        }
        self.protocol = protocol;
        let bound = Bound {
            client_id: self.client_id,
            session,
            user_id,
            fence: self.fence,
            protocol,
        };
        self.bound = Some(bound);
        self.binds_behind = 0;
        Some(bound)
    }

    pub(crate) const fn record_protocol_at(&mut self, expected_fence: u64, protocol: u32) {
        if self.fence != expected_fence {
            return;
        }
        self.protocol = protocol;
        if let Some(bound) = &mut self.bound {
            bound.protocol = protocol;
        }
    }

    /// A node took a bind of the session.
    pub(crate) const fn note_bound(&mut self) {
        self.binds_behind = 0;
    }

    /// A node refused a bind because it has not applied the metadata that
    /// the session saw. `true` once that happened often enough in a row
    /// that the link should start a new session.
    pub(crate) const fn note_bind_behind(&mut self) -> bool {
        self.binds_behind = self.binds_behind.saturating_add(1);
        self.binds_behind >= BINDS_BEHIND_BEFORE_NEW_SESSION
    }

    /// The session as callers of the link tell it apart from the next one.
    pub(crate) const fn current(&self) -> Option<PeerSession> {
        match self.bound {
            Some(bound) => Some(PeerSession {
                client_id: self.client_id,
                session: bound.session,
            }),
            None => None,
        }
    }

    pub(crate) const fn identity(&self) -> Option<SessionIdentity> {
        match self.bound {
            Some(bound) => Some(SessionIdentity {
                client_id: self.client_id,
                session: bound.session,
                metadata_watermark: self.metadata_watermark,
            }),
            None => None,
        }
    }

    /// Forgets `lost` and takes a new identity. A session other than `lost`
    /// stays, so a late failure of an old connection cannot end the session
    /// that replaced it.
    pub(crate) fn reset(&mut self, lost_fence: u64, lost_session: u64) -> Result<(), LinkError> {
        if self.fence != lost_fence || self.bound.is_none_or(|bound| bound.session != lost_session)
        {
            return Ok(());
        }
        self.fence = self.fence.saturating_add(1);
        self.client_id = random_u128()?;
        self.bind_secret = random_secret()?;
        self.register_identifier = random_u128()?;
        self.protocol = IGGY_PROTOCOL_VERSION_MIN;
        self.bound = None;
        self.metadata_watermark = 0;
        self.binds_behind = 0;
        Ok(())
    }

    pub(crate) const fn next_request_id(&mut self) -> u64 {
        let id = self.next_request;
        self.next_request = self.next_request.saturating_add(1);
        id
    }

    pub(crate) const fn metadata_watermark(&self) -> u64 {
        self.metadata_watermark
    }

    pub(crate) fn observe_metadata_commit(&mut self, commit: u64) {
        self.metadata_watermark = self.metadata_watermark.max(commit);
    }
}

fn random_u128() -> Result<u128, LinkError> {
    let random = SystemRandom::new();
    loop {
        let mut bytes = [0_u8; 16];
        random
            .fill(&mut bytes)
            .map_err(|_| SettingsError::RandomSource)?;
        let value = u128::from_le_bytes(bytes);
        if value != 0 {
            return Ok(value);
        }
    }
}

fn random_secret() -> Result<BindSecret, LinkError> {
    let mut secret = Box::new([0_u8; 32]);
    SystemRandom::new()
        .fill(secret.as_mut_slice())
        .map_err(|_| SettingsError::RandomSource)?;
    Ok(BindSecret::new(secret))
}
