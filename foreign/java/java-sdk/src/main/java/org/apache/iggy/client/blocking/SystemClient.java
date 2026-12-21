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

package org.apache.iggy.client.blocking;

import org.apache.iggy.cluster.ClusterIdentity;
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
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

public interface SystemClient {

    Stats getStats();

    ClusterMetadata getClusterMetadata();

    /**
     * Gets what tells this cluster apart from every other one: its name, its geo origin and its cluster uid, as
     * the answering node reports them.
     */
    ClusterIdentity getClusterIdentity();

    /**
     * Describes the option catalog for a resource scope: every key its create command accepts, with
     * the kind, default and bounds of each.
     *
     * <p>A key outside the catalog is refused at create and the binary transports carry only the
     * error code back, so this is the only way to learn which keys a server knows. A scope with no
     * keys yet returns an empty list.
     */
    List<OptionSpec> describeOptions(OptionsScope scope);

    /**
     * Captures a diagnostic snapshot of the server state, such as logs, config and resource usage, as a
     * compressed ZIP archive.
     *
     * <p>The request requires root or the global {@code manageServers} permission.
     * When present, {@link SystemSnapshotType#All} must be the only entry.
     * The HTTP client accepts archives of up to 64 MiB. TCP reserves 256 bytes of that limit for the frame header.
     * The server reports {@code SNAPSHOT_FILE_COMPLETION_FAILED} (9000) if another collection is running,
     * collection fails, or the archive exceeds the TCP frame limit. A timeout does not stop collection.
     *
     * @throws IggyOperationNotSupportedException if the client does not support snapshots
     */
    default Snapshot snapshot(SnapshotCompression compression, List<SystemSnapshotType> snapshotTypes) {
        throw new IggyOperationNotSupportedException("snapshot", getClass().getSimpleName());
    }

    /**
     * Reads one page of the node's metadata change log, or of its current state.
     *
     * <p>Every committed metadata operation that changes public state leaves records such as a stream created, a
     * topic renamed or a session closed. A mirror keeps a cursor, asks for the records after it and stores the
     * returned {@link MetadataChanges#next()}. On expired or reset it rebuilds from current state pages and follows
     * the changes after the anchor they return. Requires root or the global manage servers permission, and the query
     * is checked before anything is sent.
     *
     * @throws org.apache.iggy.exception.IggyValidationException invalid command for a query the rules refuse
     * @throws org.apache.iggy.exception.IggyServerException unauthorized without the manage servers permission
     */
    MetadataChanges getMetadataChanges(MetadataChangesQuery query);

    /**
     * Retires the geo peer {@code origin}, a datacenter that never returns.
     *
     * <p>The cluster then follows nothing of it again: its shadow topics serve what they hold until their
     * retention removes it, and a client may delete them. A datacenter that comes back needs another origin
     * name. Requires root or the global manage servers permission.
     *
     * @throws org.apache.iggy.exception.IggyInvalidArgumentException for an origin the request cannot carry,
     *     before anything is sent
     * @throws org.apache.iggy.exception.IggyServerException unauthorized without the manage servers permission
     */
    void retireGeoOrigin(String origin);

    ClientInfoDetails getMe();

    /** The client of this ID, or empty when no client has it. */
    Optional<ClientInfoDetails> getClient(Long clientId);

    List<ClientInfo> getClients();

    String ping();

    default ClusterMembers getClusterMembersPage(PageQuery query) {
        throw new IggyOperationNotSupportedException(
                "getClusterMembersPage", getClass().getSimpleName());
    }

    default ClusterOperation getClusterOperation(ClusterOperationSelector selector, PageQuery query) {
        throw new IggyOperationNotSupportedException(
                "getClusterOperation", getClass().getSimpleName());
    }

    default ClusterMutation admitClusterNode(ClusterRequest.AdmitClusterNode request) {
        throw new IggyOperationNotSupportedException(
                "admitClusterNode", getClass().getSimpleName());
    }

    default ClusterMutation cancelClusterOperation(ClusterRequest.CancelClusterOperation request) {
        throw new IggyOperationNotSupportedException(
                "cancelClusterOperation", getClass().getSimpleName());
    }

    default ClusterMutation moveClusterPartition(ClusterRequest.MoveClusterPartition request) {
        throw new IggyOperationNotSupportedException(
                "moveClusterPartition", getClass().getSimpleName());
    }

    default ClusterMutation evacuateClusterNode(ClusterRequest.EvacuateClusterNode request) {
        throw new IggyOperationNotSupportedException(
                "evacuateClusterNode", getClass().getSimpleName());
    }

    default ClusterMutation redistributeClusterNodes(ClusterRequest.RedistributeClusterNodes request) {
        throw new IggyOperationNotSupportedException(
                "redistributeClusterNodes", getClass().getSimpleName());
    }

    default ClusterMutation replaceClusterNode(ClusterRequest.ReplaceClusterNode request) {
        throw new IggyOperationNotSupportedException(
                "replaceClusterNode", getClass().getSimpleName());
    }

    default ClusterMutation maintainClusterNode(ClusterRequest.MaintainClusterNode request) {
        throw new IggyOperationNotSupportedException(
                "maintainClusterNode", getClass().getSimpleName());
    }

    default ClusterMutation promoteMetadataVoters(ClusterRequest.PromoteMetadataVoters request) {
        throw new IggyOperationNotSupportedException(
                "promoteMetadataVoters", getClass().getSimpleName());
    }

    default ClusterMutation removeMetadataVoter(ClusterRequest.RemoveMetadataVoter request) {
        throw new IggyOperationNotSupportedException(
                "removeMetadataVoter", getClass().getSimpleName());
    }

    default ClusterMutation activateRelease(ClusterRequest.ActivateRelease request) {
        throw new IggyOperationNotSupportedException(
                "activateRelease", getClass().getSimpleName());
    }
}
