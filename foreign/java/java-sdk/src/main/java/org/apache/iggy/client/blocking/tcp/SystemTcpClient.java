/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.client.blocking.tcp;

import org.apache.iggy.client.blocking.SystemClient;
import org.apache.iggy.cluster.ClusterIdentity;
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.system.ClientInfo;
import org.apache.iggy.system.ClientInfoDetails;
import org.apache.iggy.system.MetadataChanges;
import org.apache.iggy.system.MetadataChangesQuery;
import org.apache.iggy.system.OptionSpec;
import org.apache.iggy.system.OptionsScope;
import org.apache.iggy.system.PageQuery;
import org.apache.iggy.system.Snapshot;
import org.apache.iggy.system.SnapshotCompression;
import org.apache.iggy.system.Stats;
import org.apache.iggy.system.SystemSnapshotType;

import java.util.List;
import java.util.Optional;

final class SystemTcpClient implements SystemClient {

    private final org.apache.iggy.client.async.SystemClient delegate;

    SystemTcpClient(org.apache.iggy.client.async.SystemClient delegate) {
        this.delegate = delegate;
    }

    @Override
    public Stats getStats() {
        return FutureUtil.resolve(delegate.getStats());
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        return FutureUtil.resolve(delegate.getClusterMetadata());
    }

    @Override
    public ClusterIdentity getClusterIdentity() {
        return FutureUtil.resolve(delegate.getClusterIdentity());
    }

    @Override
    public List<OptionSpec> describeOptions(OptionsScope scope) {
        return FutureUtil.resolve(delegate.describeOptions(scope));
    }

    @Override
    public Snapshot snapshot(SnapshotCompression compression, List<SystemSnapshotType> snapshotTypes) {
        return FutureUtil.resolveInterruptibly(delegate.snapshot(compression, snapshotTypes));
    }

    @Override
    public MetadataChanges getMetadataChanges(MetadataChangesQuery query) {
        return FutureUtil.resolve(delegate.getMetadataChanges(query));
    }

    @Override
    public void retireGeoOrigin(String origin) {
        FutureUtil.resolve(delegate.retireGeoOrigin(origin));
    }

    @Override
    public ClientInfoDetails getMe() {
        return FutureUtil.resolve(delegate.getMe());
    }

    @Override
    public Optional<ClientInfoDetails> getClient(Long clientId) {
        return FutureUtil.resolve(delegate.getClient(clientId));
    }

    @Override
    public List<ClientInfo> getClients() {
        return FutureUtil.resolve(delegate.getClients());
    }

    @Override
    public String ping() {
        return FutureUtil.resolve(delegate.ping());
    }

    @Override
    public ClusterMembers getClusterMembersPage(PageQuery query) {
        return FutureUtil.resolve(delegate.getClusterMembersPage(query));
    }

    @Override
    public ClusterOperation getClusterOperation(ClusterOperationSelector selector, PageQuery query) {
        return FutureUtil.resolve(delegate.getClusterOperation(selector, query));
    }

    @Override
    public ClusterMutation admitClusterNode(ClusterRequest.AdmitClusterNode request) {
        return FutureUtil.resolve(delegate.admitClusterNode(request));
    }

    @Override
    public ClusterMutation cancelClusterOperation(ClusterRequest.CancelClusterOperation request) {
        return FutureUtil.resolve(delegate.cancelClusterOperation(request));
    }

    @Override
    public ClusterMutation moveClusterPartition(ClusterRequest.MoveClusterPartition request) {
        return FutureUtil.resolve(delegate.moveClusterPartition(request));
    }

    @Override
    public ClusterMutation evacuateClusterNode(ClusterRequest.EvacuateClusterNode request) {
        return FutureUtil.resolve(delegate.evacuateClusterNode(request));
    }

    @Override
    public ClusterMutation redistributeClusterNodes(ClusterRequest.RedistributeClusterNodes request) {
        return FutureUtil.resolve(delegate.redistributeClusterNodes(request));
    }

    @Override
    public ClusterMutation replaceClusterNode(ClusterRequest.ReplaceClusterNode request) {
        return FutureUtil.resolve(delegate.replaceClusterNode(request));
    }

    @Override
    public ClusterMutation maintainClusterNode(ClusterRequest.MaintainClusterNode request) {
        return FutureUtil.resolve(delegate.maintainClusterNode(request));
    }

    @Override
    public ClusterMutation promoteMetadataVoters(ClusterRequest.PromoteMetadataVoters request) {
        return FutureUtil.resolve(delegate.promoteMetadataVoters(request));
    }

    @Override
    public ClusterMutation removeMetadataVoter(ClusterRequest.RemoveMetadataVoter request) {
        return FutureUtil.resolve(delegate.removeMetadataVoter(request));
    }

    @Override
    public ClusterMutation activateRelease(ClusterRequest.ActivateRelease request) {
        return FutureUtil.resolve(delegate.activateRelease(request));
    }
}
