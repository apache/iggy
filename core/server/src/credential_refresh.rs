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

//! The thread that keeps the credentials of an object store fresh.
//!
//! A source of credentials that expire gets a thread of its own, which
//! fetches the first credentials and then fetches new ones before the last
//! ones expire. What it fetches goes into a cell that every shard's store
//! reads, so one refresh reaches every shard. The `s3` backend and the
//! `gcs` backend and peers use the same loop.
//!
//! Log lines name the source and the expiry, never a key or a token.

use std::future::Future;
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use iggy_object_store::credentials::{CredentialError, CredentialTransport, HttpTransport};
use tracing::{error, info, warn};

use crate::server_error::ServerError;

/// How long the boot waits for the first credentials. A source that has not
/// answered by then is an outage, and the node boots without credentials.
const FIRST_FETCH_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest wait for one request to a source.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// A source of credentials that expire, with the cell that the shards read
/// them from.
pub trait Refresh: Send + 'static {
    /// What log lines and errors call the store, such as `the s3 backend`.
    fn subject(&self) -> &str;

    /// What log lines call the source.
    fn source_name(&self) -> &'static str;

    /// The URL of the service that hands out the credentials.
    fn endpoint(&self) -> &str;

    /// Fetches once, puts what came into the cell, and returns when it
    /// expires, `None` for credentials that never do.
    fn fetch(
        &self,
        transport: &impl CredentialTransport,
    ) -> impl Future<Output = Result<Option<SystemTime>, CredentialError>>;
}

/// When a refresher fetches again after a failed fetch.
#[derive(Debug, Clone, Copy)]
pub struct RetryDelays {
    pub first: Duration,
    pub max: Duration,
}

impl RetryDelays {
    pub const DEFAULT: Self = Self {
        first: Duration::from_secs(1),
        max: Duration::from_mins(1),
    };
}

/// What the first fetch of a refresher found: the expiry of the credentials
/// that it handed out, or why it handed out none.
pub type FirstFetch = Result<Option<SystemTime>, CredentialError>;

/// Starts the thread that keeps the cell of `refresh` fresh, and waits for
/// its first fetch at most [`FIRST_FETCH_TIMEOUT`].
///
/// # Errors
/// [`ServerError::TieredStorageCredentials`] when the source refuses the
/// first fetch for a reason that a retry cannot fix, and
/// [`ServerError::TieredStorageCredentialsThread`] when the thread does not
/// start.
pub fn start_and_wait(refresh: impl Refresh) -> Result<(), ServerError> {
    let name = refresh.source_name();
    let subject = refresh.subject().to_owned();
    let (first_sender, first) = mpsc::sync_channel(1);
    spawn(refresh, Waiter::FirstFetch(first_sender))?;
    match first.recv_timeout(FIRST_FETCH_TIMEOUT) {
        Ok(Ok(expires_at)) => {
            info!(
                source = name,
                expires_at = expires_at.map(rfc3339),
                "{subject} has its first credentials"
            );
            Ok(())
        }
        Ok(Err(error)) if error.is_transient() => {
            warn!(
                source = name,
                %error,
                "{subject} has no credentials yet, so the node boots without them and keeps \
                 fetching"
            );
            Ok(())
        }
        Ok(Err(error)) => Err(ServerError::TieredStorageCredentials {
            subject,
            source_name: name,
            source: error,
        }),
        Err(RecvTimeoutError::Timeout) => {
            warn!(
                source = name,
                "the credential service of {subject} did not answer in time, so the node boots \
                 without credentials and keeps fetching"
            );
            Ok(())
        }
        Err(RecvTimeoutError::Disconnected) => Err(ServerError::TieredStorageCredentialsThread {
            subject,
            source: std::io::Error::other("the refresher stopped before its first fetch"),
        }),
    }
}

/// Starts the thread that keeps the cell of `refresh` fresh, and waits only
/// until it runs, not for its first fetch. A fetch that fails, even for
/// good, is logged and tried again, so a store that only some features read
/// never stops the boot.
///
/// A refresher that cannot run at all would leave its cell empty until the
/// node restarts, with nothing fetching. So the caller hears of it here.
///
/// # Errors
/// [`ServerError::TieredStorageCredentialsThread`] when the thread does not
/// start, or cannot build its runtime or the client of the credential
/// service.
pub fn start(refresh: impl Refresh) -> Result<(), ServerError> {
    let subject = refresh.subject().to_owned();
    let (started_sender, started) = mpsc::sync_channel(1);
    spawn(refresh, Waiter::Started(started_sender))?;
    let reason = match started.recv() {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(reason)) => reason,
        Err(_) => "the refresher stopped before it ran".to_owned(),
    };
    Err(ServerError::TieredStorageCredentialsThread {
        subject,
        source: std::io::Error::other(reason),
    })
}

/// What the caller that starts a refresher waits for.
enum Waiter {
    /// The outcome of the first fetch.
    FirstFetch(SyncSender<FirstFetch>),
    /// That the refresher runs, or why it cannot. Its first fetch comes
    /// later.
    Started(SyncSender<Result<(), String>>),
}

impl Waiter {
    /// Tells the caller that the refresher cannot run, because of `reason`.
    fn cannot_run(self, reason: String, failure: impl FnOnce(String) -> CredentialError) {
        // A send fails only when the caller stopped waiting, and then nobody
        // is left to hear the reason.
        match self {
            Self::FirstFetch(first) => {
                let _: Option<()> = first.send(Err(failure(reason))).ok();
            }
            Self::Started(started) => {
                let _: Option<()> = started.send(Err(reason)).ok();
            }
        }
    }
}

fn spawn(refresh: impl Refresh, waiter: Waiter) -> Result<(), ServerError> {
    let subject = refresh.subject().to_owned();
    std::thread::Builder::new()
        .name("iggy-credentials".to_owned())
        .spawn(move || match compio::runtime::Runtime::new() {
            Ok(runtime) => runtime.block_on(run(refresh, waiter)),
            Err(error) => waiter.cannot_run(
                format!("no runtime for the refresher: {error}"),
                CredentialError::Unreachable,
            ),
        })
        .map(drop)
        .map_err(|source| ServerError::TieredStorageCredentialsThread { subject, source })
}

/// The body of the refresher thread.
async fn run(refresh: impl Refresh, waiter: Waiter) {
    let transport = match HttpTransport::new(refresh.endpoint(), REQUEST_TIMEOUT) {
        Ok(transport) => transport,
        Err(error) => {
            waiter.cannot_run(
                format!(
                    "the credential service at {:?}: {error}",
                    refresh.endpoint()
                ),
                CredentialError::Refused,
            );
            return;
        }
    };
    let first = match waiter {
        Waiter::FirstFetch(first) => Some(first),
        Waiter::Started(started) => {
            // A send fails only when the caller stopped waiting, and the
            // refresher keeps fetching either way.
            let _: Option<()> = started.send(Ok(())).ok();
            None
        }
    };
    keep_fresh(&refresh, &transport, first, RetryDelays::DEFAULT).await;
}

/// Fetches credentials for `refresh` for as long as the node runs: the
/// first ones at once, each next ones before the last expire, and after a
/// failed fetch again with a delay that doubles up to `delays.max`.
/// `first` gets the outcome of the first fetch. A first fetch that the
/// source refuses for good ends the refresher, because the node does not
/// boot. Without `first`, every failure is logged and fetched again.
pub async fn keep_fresh<R: Refresh>(
    refresh: &R,
    transport: &impl CredentialTransport,
    mut first: Option<SyncSender<FirstFetch>>,
    delays: RetryDelays,
) {
    let source = refresh.source_name();
    let subject = refresh.subject();
    let mut retry = delays.first;
    loop {
        let wait = match refresh.fetch(transport).await {
            Ok(expires_at) => {
                retry = delays.first;
                if let Some(first) = first.take() {
                    // A send fails only after the caller stopped waiting for
                    // the first fetch, and the refresher keeps going.
                    let _: Option<()> = first.send(Ok(expires_at)).ok();
                } else {
                    info!(
                        source,
                        expires_at = expires_at.map(rfc3339),
                        "refreshed the credentials of {subject}"
                    );
                }
                // Credentials without an expiry need no refresh.
                let Some(expires_at) = expires_at else {
                    return;
                };
                iggy_object_store::credentials::next_refresh(expires_at, SystemTime::now())
            }
            Err(failure) => {
                let transient = failure.is_transient();
                if let Some(first) = first.take() {
                    // A send fails only after the caller stopped waiting for
                    // the first fetch. The failure decides the rest either way.
                    let _: Option<()> = first.send(Err(failure)).ok();
                    if !transient {
                        return;
                    }
                } else if transient {
                    warn!(source, error = %failure, retry_in = ?retry, "could not refresh the credentials of {subject}");
                } else {
                    error!(source, error = %failure, retry_in = ?retry, "the credential service refused to refresh the credentials of {subject}");
                }
                let wait = retry;
                retry = (retry * 2).min(delays.max);
                wait
            }
        };
        compio::time::sleep(wait).await;
    }
}

pub fn rfc3339(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A refresher whose credential service has an address that is no URL,
    /// so its thread ends before its first fetch.
    struct NoService;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the endpoint of the stub is no URL, so its thread ends before the first fetch, \
                  and the stub fetch has nothing to await"
    )]
    impl Refresh for NoService {
        fn subject(&self) -> &'static str {
            "geo peer \"dc-b\""
        }

        fn source_name(&self) -> &'static str {
            "web identity"
        }

        fn endpoint(&self) -> &'static str {
            "not a url"
        }

        async fn fetch(
            &self,
            _: &impl CredentialTransport,
        ) -> Result<Option<SystemTime>, CredentialError> {
            Ok(None)
        }
    }

    #[test]
    fn given_a_refresher_that_cannot_run_when_starting_without_waiting_should_tell_the_caller() {
        let Err(ServerError::TieredStorageCredentialsThread { subject, source }) = start(NoService)
        else {
            panic!("a refresher that cannot run started");
        };

        assert_eq!(subject, "geo peer \"dc-b\"");
        assert!(source.to_string().contains("not a URL"), "{source}");
    }
}
