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

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{Client, ConsumerGroupClient, Identifier, IggyError};
use tokio::sync::Mutex;
use tracing::{debug, error, info, trace};

use crate::client_wrappers::client_wrapper::ClientWrapper;

const ORDERING: Ordering = Ordering::SeqCst;

/// Whether the stream and the topic of a group are still the ones that the member joined.
pub type RejoinCheck = Box<dyn Fn() -> BoxFuture<'static, Result<(), IggyError>> + Send + Sync>;

/// The membership of a group reader. The reader joins in `build()`, joins again after the
/// client loses its session, and leaves in `close()`.
pub struct Membership {
    client: IggyRwLock<ClientWrapper>,
    stream: Arc<Identifier>,
    topic: Arc<Identifier>,
    group: Identifier,
    /// Only `IggyConsumer` creates a missing group.
    create: bool,
    joined: AtomicBool,
    /// Closing a reader stops pending joins before they can recreate a deleted group.
    closed: AtomicBool,
    /// Runs around each join after the first one.
    rejoin_check: OnceLock<RejoinCheck>,
    joined_before: AtomicBool,
    /// Rises at each `forget`, so a join that a forget overtook does not count as joined.
    forgets: AtomicU64,
    /// Serializes the joins and the leave, so a leave never overtakes a join in flight.
    turn: Mutex<()>,
}

impl Membership {
    pub(crate) fn new(
        client: IggyRwLock<ClientWrapper>,
        stream: Arc<Identifier>,
        topic: Arc<Identifier>,
        group: Identifier,
        create: bool,
    ) -> Self {
        Self {
            client,
            stream,
            topic,
            group,
            create,
            joined: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            rejoin_check: OnceLock::new(),
            joined_before: AtomicBool::new(false),
            forgets: AtomicU64::new(0),
            turn: Mutex::new(()),
        }
    }

    /// Runs `check` before and after each join that follows the first one. Another stream or
    /// topic can have taken a numeric id while the client had no session. The first check set
    /// stays.
    pub(crate) fn check_rejoins(&self, check: RejoinCheck) {
        let _: &RejoinCheck = self.rejoin_check.get_or_init(|| check);
    }

    /// Whether the group was joined before and no checked join followed the loss of that
    /// membership. A join with a lost reply can have landed in another topic, so a read before
    /// the check could return the messages of that topic.
    pub(crate) fn awaits_check(&self) -> bool {
        self.rejoin_check.get().is_some()
            && self.joined_before.load(ORDERING)
            && !self.joined.load(ORDERING)
    }

    /// Joins the group unless the member already joined in this session. A server treats a
    /// second join from the same session as a no-op. So a create or a join with an unknown
    /// outcome is abandoned at once: the next join looks the group up and joins again, which
    /// changes nothing when the lost one landed.
    pub(crate) async fn join(&self) -> Result<(), IggyError> {
        self.ensure_open()?;
        if self.joined.load(ORDERING) {
            return Ok(());
        }
        let forgets = self.forgets.load(ORDERING);
        let _turn = self.turn.lock().await;
        self.ensure_open()?;
        let check = self
            .rejoin_check
            .get()
            .filter(|_| self.joined_before.load(ORDERING));
        if let Some(check) = check {
            check().await?;
            self.ensure_open()?;
        }
        self.join_group().await?;
        if self.closed.load(ORDERING) {
            self.leave_group().await;
            return Err(IggyError::ClientShutdown);
        }
        if let Some(check) = check
            && let Err(error) = check().await
        {
            self.leave_group().await;
            return Err(error);
        }
        if self.closed.load(ORDERING) {
            self.leave_group().await;
            return Err(IggyError::ClientShutdown);
        }
        self.joined_before.store(true, ORDERING);
        // The session that joined can end while the join is in flight.
        if self.forgets.load(ORDERING) == forgets {
            self.joined.store(true, ORDERING);
        }
        Ok(())
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "every request of the join goes through this client guard, and a read guard \
                  blocks only a caller that takes the write side of the shared client lock"
    )]
    async fn join_group(&self) -> Result<(), IggyError> {
        let (stream_id, topic_id, group_id) = (&self.stream, &self.topic, &self.group);
        let client = self.client.read().await;
        self.ensure_open()?;
        trace!("Validating consumer group: {group_id} for topic: {topic_id}, stream: {stream_id}");
        if client
            .get_consumer_group(stream_id, topic_id, group_id)
            .await?
            .is_none()
        {
            self.ensure_open()?;
            if !self.create {
                error!("Consumer group does not exist and auto-creation is disabled.");
                return Err(IggyError::ConsumerGroupNameNotFound(
                    group_id.to_string(),
                    Identifier::from_identifier(topic_id),
                ));
            }
            info!("Creating consumer group: {group_id} for topic: {topic_id}, stream: {stream_id}");
            match client
                .create_consumer_group(stream_id, topic_id, &group_id.get_string_value()?)
                .await
            {
                Ok(_) | Err(IggyError::ConsumerGroupNameAlreadyExists(_, _)) => {}
                Err(error) => {
                    abandon_uncertain(&client, &error).await;
                    error!(
                        "Failed to create consumer group {group_id} for topic: {topic_id}, stream: {stream_id}: {error}"
                    );
                    return Err(error);
                }
            }
        }
        self.ensure_open()?;
        info!("Joining consumer group: {group_id} for topic: {topic_id}, stream: {stream_id}");
        if let Err(error) = client
            .join_consumer_group(stream_id, topic_id, group_id)
            .await
        {
            self.joined.store(false, ORDERING);
            abandon_uncertain(&client, &error).await;
            error!(
                "Failed to join consumer group: {group_id} for topic: {topic_id}, stream: {stream_id}: {error}"
            );
            return Err(error);
        }
        info!("Joined consumer group: {group_id} for topic: {topic_id}, stream: {stream_id}");
        Ok(())
    }

    /// The session that joined is gone, so the next refresh joins again.
    pub(crate) fn forget(&self) {
        let _: u64 = self.forgets.fetch_add(1, ORDERING);
        self.joined.store(false, ORDERING);
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, ORDERING);
        self.joined.store(false, ORDERING);
    }

    fn ensure_open(&self) -> Result<(), IggyError> {
        if self.closed.load(ORDERING) {
            return Err(IggyError::ClientShutdown);
        }
        Ok(())
    }

    /// Lets the server give the partitions to the other members at once, instead of after the
    /// connection times out. It leaves also when a reconnect forgot the join, because the
    /// session that joined can still hold the member. It abandons a leave with an unknown
    /// outcome, as a join does.
    pub(crate) async fn leave(&self) {
        self.close();
        let _turn = self.turn.lock().await;
        self.leave_group().await;
    }

    async fn leave_group(&self) {
        let (stream_id, topic_id, group_id) = (&self.stream, &self.topic, &self.group);
        let client = self.client.read().await;
        trace!("Leaving consumer group: {group_id} for stream: {stream_id}, topic: {topic_id}");
        if let Err(error) = client
            .leave_consumer_group(stream_id, topic_id, group_id)
            .await
        {
            abandon_uncertain(&client, &error).await;
            // Expected for a member that the server already dropped, and for a deleted group.
            debug!(
                "Failed to leave consumer group: {group_id} for stream: {stream_id}, topic: {topic_id}. {error}"
            );
        }
    }
}

/// A group write with an unknown outcome blocks every later metadata write of the client,
/// also those of the application, until someone resolves or abandons it.
async fn abandon_uncertain(client: &ClientWrapper, error: &IggyError) {
    if let IggyError::OperationUncertain(op) = error {
        // An operation that the client no longer retains is already free.
        let _: Option<()> = client.abandon_operation(*op).await.ok();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use futures::future::ready;
    use iggy_binary_protocol::codes::{
        CREATE_CONSUMER_GROUP_CODE, GET_CONSUMER_GROUP_CODE, JOIN_CONSUMER_GROUP_CODE,
        LEAVE_CONSUMER_GROUP_CODE,
    };

    use crate::clients::reader::fixtures::{
        GROUP_ID, PRIMARY, STREAM_ID, TOPIC_ID, connect_to_one_replica, identifier,
    };
    use crate::links::fake_cluster::{Answer, endpoint, eventually};

    /// A reconnect clears the joined flag, while the session that joined can still hold the
    /// member on the server.
    #[tokio::test]
    async fn given_a_reconnect_after_the_join_when_leaving_should_send_the_leave_and_ignore_a_missing_member()
     {
        let (client, cluster) = connect_to_one_replica().await;
        cluster.script(
            &endpoint(PRIMARY),
            LEAVE_CONSUMER_GROUP_CODE,
            [Answer::Refuse(IggyError::ConsumerGroupMemberNotFound(
                1,
                identifier(TOPIC_ID),
                identifier(STREAM_ID),
            ))],
        );
        let membership = Membership::new(
            IggyRwLock::new(ClientWrapper::Tcp(client)),
            Arc::new(identifier(STREAM_ID)),
            Arc::new(identifier(TOPIC_ID)),
            identifier(GROUP_ID),
            false,
        );
        membership.joined.store(true, ORDERING);
        membership.forget();

        membership.leave().await;

        assert_eq!(
            cluster.count(LEAVE_CONSUMER_GROUP_CODE),
            1,
            "the close leaves whatever the client knows of its session"
        );
    }

    #[tokio::test]
    async fn given_a_replaced_topic_when_joining_again_should_send_no_join() {
        let (client, cluster) = connect_to_one_replica().await;
        let membership = Membership::new(
            IggyRwLock::new(ClientWrapper::Tcp(client)),
            Arc::new(identifier(STREAM_ID)),
            Arc::new(identifier(TOPIC_ID)),
            identifier(GROUP_ID),
            false,
        );
        let replaced = || IggyError::StreamIdNotFound(identifier(STREAM_ID));
        membership.check_rejoins(Box::new(move || ready(Err(replaced())).boxed()));
        membership.joined_before.store(true, ORDERING);

        assert_eq!(membership.join().await, Err(replaced()));

        assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 0);
        assert!(!membership.joined.load(ORDERING));
        assert!(
            membership.awaits_check(),
            "no read may start before a join passes its check"
        );
    }

    #[tokio::test]
    async fn given_a_pending_group_lookup_when_closed_should_neither_create_nor_join() {
        let (client, cluster) = connect_to_one_replica().await;
        let membership = Membership::new(
            IggyRwLock::new(ClientWrapper::Tcp(client)),
            Arc::new(identifier(STREAM_ID)),
            Arc::new(identifier(TOPIC_ID)),
            identifier(GROUP_ID),
            true,
        );
        cluster.hold(GET_CONSUMER_GROUP_CODE);
        let (result, ()) = tokio::join!(membership.join(), async {
            eventually("group lookup", || {
                cluster.count(GET_CONSUMER_GROUP_CODE) == 1
            })
            .await;
            membership.close();
            cluster.release(GET_CONSUMER_GROUP_CODE);
        });
        assert_eq!(result, Err(IggyError::ClientShutdown));
        assert_eq!(cluster.count(CREATE_CONSUMER_GROUP_CODE), 0);
        assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 0);
    }
}
