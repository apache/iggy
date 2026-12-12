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

use std::sync::Arc;
use std::time::Duration;

use cucumber::{World, given, then, when};
use iggy::prelude::*;
use tokio::time::{sleep, timeout};

use crate::helpers::env;

#[derive(Debug, Default, World)]
pub struct ScalingContext {
    client: Option<IggyClient>,
    members: Vec<ClusterMember>,
    revision: u64,
    request: Option<MaintainClusterNode>,
    mutation: Option<ClusterMutation>,
}

impl ScalingContext {
    const fn client(&self) -> &IggyClient {
        self.client.as_ref().expect("authenticated client")
    }

    const fn mutation(&self) -> ClusterMutation {
        self.mutation.expect("maintenance receipt")
    }
}

#[given("I am authenticated on the cluster leader")]
async fn authenticate(world: &mut ScalingContext) -> Result<(), IggyError> {
    let tcp = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: env::leader_address(),
        ..TcpClientConfig::default()
    }))?;
    Client::connect(&tcp).await?;
    let client = IggyClient::create(ClientWrapper::Tcp(tcp), None, None);
    client
        .login_user(&env::root_username(), &env::root_password())
        .await?;
    world.client = Some(client);
    Ok(())
}

#[when("I read cluster members one at a time")]
async fn read_members(world: &mut ScalingContext) -> Result<(), IggyError> {
    let query = PageQuery {
        limit: 1,
        ..PageQuery::default()
    };
    let (first, last) = timeout(Duration::from_secs(15), async {
        loop {
            let first = world.client().get_cluster_members_page(&query).await?;
            let next = first.members.next.expect("cursor for second voter");
            let last = world
                .client()
                .get_cluster_members_page(&PageQuery {
                    cursor: Some(next),
                    ..query
                })
                .await?;
            if first.revision == last.revision
                && first
                    .members
                    .items
                    .iter()
                    .chain(&last.members.items)
                    .all(|member| member.storage_incarnation.is_bound())
            {
                return Ok::<_, IggyError>((first, last));
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("both static disks should bind")?;
    assert_eq!(first.cluster_id, last.cluster_id);
    assert_eq!(first.members.items.len(), 1);
    assert_eq!(last.members.items.len(), 1);
    assert!(last.members.next.is_none());
    world.revision = first.revision;
    world.members = first.members.items;
    world.members.extend(last.members.items);
    Ok(())
}

#[then("I should see voters 0 and 1 in order with bound storage")]
fn verify_members(world: &mut ScalingContext) {
    for (slot, member) in world.members.iter().enumerate() {
        assert_eq!(usize::from(member.node_id.get()), slot);
        assert_eq!(member.committed_role, ClusterCommittedRole::Voter);
        assert!(member.storage_incarnation.is_bound());
    }
}

#[when("I request maintenance for node 1 at the observed revision")]
async fn maintain(world: &mut ScalingContext) -> Result<(), IggyError> {
    let request = MaintainClusterNode {
        request_id: ClusterRequestId::generate()?,
        expected_revision: world.revision,
        node_id: ClusterNodeId::try_from(1)?,
    };
    let receipt = world.client().maintain_cluster_node(&request).await?;
    assert!(!receipt.existing);
    world.request = Some(request);
    world.mutation = Some(receipt);
    Ok(())
}

#[then("replaying the request should return the same operation")]
async fn replay(world: &mut ScalingContext) -> Result<(), IggyError> {
    let request = world.request.as_ref().expect("maintenance request");
    let replayed = world.client().maintain_cluster_node(request).await?;
    assert_eq!(
        replayed,
        ClusterMutation {
            existing: true,
            ..world.mutation()
        }
    );
    Ok(())
}

#[then("the active operation should show maintenance on node 1")]
async fn active(world: &mut ScalingContext) -> Result<(), IggyError> {
    let operation = world
        .client()
        .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
        .await?;
    assert_eq!(operation.operation_id, world.mutation().operation_id);
    assert_eq!(operation.kind, ClusterOperationKind::Maintenance);
    assert_eq!(operation.state, ClusterOperationState::InProgress);
    assert_eq!(operation.node_id.get(), 1);
    Ok(())
}

#[when("I cancel the maintenance operation")]
async fn cancel(world: &mut ScalingContext) -> Result<(), IggyError> {
    let receipt = world.mutation();
    let cancelled = world
        .client()
        .cancel_cluster_operation(&CancelClusterOperation {
            request_id: ClusterRequestId::generate()?,
            expected_revision: receipt.revision,
            operation_id: receipt.operation_id,
        })
        .await?;
    assert_eq!(cancelled.operation_id, receipt.operation_id);
    Ok(())
}

#[then("the operation should be cancelled")]
async fn cancelled(world: &mut ScalingContext) -> Result<(), IggyError> {
    let selector = ClusterOperationSelector::Operation(world.mutation().operation_id);
    let operation = world
        .client()
        .get_cluster_operation(selector, &PageQuery::default())
        .await?;
    assert_eq!(operation.state, ClusterOperationState::Cancelled);
    Ok(())
}
