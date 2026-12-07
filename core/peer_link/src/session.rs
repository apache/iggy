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
use ring::rand::{SecureRandom, SystemRandom};

/// The one session a link holds on the peer cluster.
///
/// Every connection of the link binds the same session, so the peer sees one
/// client whatever node a request reaches. Request ids come from one counter
/// and are never used twice, also across a new session, because the peer
/// drops a request whose id it has already seen from this client.
pub struct Session {
    client_id: u128,
    bind_secret: BindSecret,
    register_identifier: u128,
    bound: Option<Bound>,
    next_request: u64,
    metadata_watermark: u64,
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
    pub(crate) session: u64,
    pub(crate) user_id: u32,
}

impl Session {
    pub(crate) fn new() -> Result<Self, LinkError> {
        Ok(Self {
            client_id: random_u128()?,
            bind_secret: random_secret()?,
            register_identifier: random_u128()?,
            bound: None,
            next_request: 1,
            metadata_watermark: 0,
        })
    }

    pub(crate) const fn client_id(&self) -> u128 {
        self.client_id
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

    pub(crate) const fn bind(&mut self, bound: Bound) {
        self.bound = Some(bound);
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
    pub(crate) fn reset(&mut self, lost: u64) -> Result<(), LinkError> {
        if self.bound.is_none_or(|bound| bound.session != lost) {
            return Ok(());
        }
        self.client_id = random_u128()?;
        self.bind_secret = random_secret()?;
        self.register_identifier = random_u128()?;
        self.bound = None;
        self.metadata_watermark = 0;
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
