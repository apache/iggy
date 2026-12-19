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

package org.apache.iggy.client.async;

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
import java.util.concurrent.CompletableFuture;

/**
 * Async interface for system operations.
 */
public interface SystemClient {

    /**
     * Gets server statistics asynchronously.
     *
     * @return A CompletableFuture containing server statistics
     */
    CompletableFuture<Stats> getStats();

    /**
     * Gets cluster metadata asynchronously.
     *
     * @return A CompletableFuture containing the cluster roster
     */
    CompletableFuture<ClusterMetadata> getClusterMetadata();

    /**
     * Gets what tells this cluster apart from every other one asynchronously: its name, its geo origin and its
     * cluster uid, as the answering node reports them.
     *
     * @return A CompletableFuture containing the cluster identity
     */
    CompletableFuture<ClusterIdentity> getClusterIdentity();

    /**
     * Describes the option catalog for a resource scope asynchronously.
     *
     * <p>This is how a client learns which option keys a create command accepts: a key outside the
     * catalog is refused at create, and the binary transports carry only the error code back. A scope
     * with no keys yet answers with an empty list.
     *
     * @param scope the resource whose catalog to describe
     * @return A CompletableFuture containing the catalog entries
     */
    CompletableFuture<List<OptionSpec>> describeOptions(OptionsScope scope);

    /**
     * Captures a diagnostic snapshot of the server state as a compressed archive asynchronously.
     *
     * <p>The request requires root or the global {@code manageServers} permission.
     * The TCP client's {@code maxVsrFrameSize} must cover the archive plus the 256-byte header.
     * An oversized frame closes the connection and fails other pending requests on it.
     * The server reports {@code SNAPSHOT_FILE_COMPLETION_FAILED} (9000) if another collection is running,
     * collection fails, or the archive exceeds the server's TCP frame limit. A timeout does not stop collection.
     *
     * @param compression how the server compresses the archive
     * @param snapshotTypes which kinds of data to include. {@link SystemSnapshotType#All} must be the only entry
     * @return A future with the archive or an {@link IggyOperationNotSupportedException} if the client lacks support.
     */
    default CompletableFuture<Snapshot> snapshot(
            SnapshotCompression compression, List<SystemSnapshotType> snapshotTypes) {
        return CompletableFuture.failedFuture(
                new IggyOperationNotSupportedException("snapshot", getClass().getSimpleName()));
    }

    /**
     * Reads one page of the node's metadata change log, or of its current state, asynchronously.
     *
     * <p>A mirror keeps a cursor, asks for the records after it and stores the returned
     * {@link MetadataChanges#next()}. On expired or reset it rebuilds from current state pages and follows the
     * changes after the anchor they return. Requires root or the global manage servers permission. A query the rules
     * refuse completes exceptionally with invalid command before anything is sent.
     *
     * @param query where to start, which groups, the time range and the page size
     * @return A CompletableFuture containing the page
     */
    CompletableFuture<MetadataChanges> getMetadataChanges(MetadataChangesQuery query);

    /**
     * Retires the geo peer {@code origin}, a datacenter that never returns, asynchronously.
     *
     * <p>The cluster then follows nothing of it again: its shadow topics serve what they hold until their
     * retention removes it, and a client may delete them. A datacenter that comes back needs another origin
     * name. Requires root or the global manage servers permission.
     *
     * @param origin the origin name of the geo peer, 1 to 255 bytes when UTF-8 encoded
     * @return A CompletableFuture that completes when the cluster has retired the origin
     * @throws org.apache.iggy.exception.IggyInvalidArgumentException for an origin of the wrong length, before
     *     anything is sent
     */
    CompletableFuture<Void> retireGeoOrigin(String origin);

    /**
     * Gets information about the current client asynchronously.
     *
     * @return A CompletableFuture containing current client details
     */
    CompletableFuture<ClientInfoDetails> getMe();

    /**
     * Gets information about a specific client asynchronously.
     *
     * @param clientId The ID of the client to retrieve
     * @return A CompletableFuture containing client details, or empty when no client has this ID
     */
    CompletableFuture<Optional<ClientInfoDetails>> getClient(Long clientId);

    /**
     * Gets a list of all connected clients asynchronously.
     *
     * @return A CompletableFuture containing list of client information
     */
    CompletableFuture<List<ClientInfo>> getClients();

    /**
     * Pings the server asynchronously.
     *
     * @return A CompletableFuture that completes when ping succeeds
     */
    CompletableFuture<String> ping();

    default CompletableFuture<ClusterMembers> getClusterMembersPage(PageQuery query) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "getClusterMembersPage", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterOperation> getClusterOperation(
            ClusterOperationSelector selector, PageQuery query) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "getClusterOperation", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> admitClusterNode(ClusterRequest.AdmitClusterNode request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "admitClusterNode", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> cancelClusterOperation(ClusterRequest.CancelClusterOperation request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "cancelClusterOperation", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> moveClusterPartition(ClusterRequest.MoveClusterPartition request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "moveClusterPartition", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> evacuateClusterNode(ClusterRequest.EvacuateClusterNode request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "evacuateClusterNode", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> redistributeClusterNodes(
            ClusterRequest.RedistributeClusterNodes request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "redistributeClusterNodes", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> replaceClusterNode(ClusterRequest.ReplaceClusterNode request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "replaceClusterNode", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> maintainClusterNode(ClusterRequest.MaintainClusterNode request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "maintainClusterNode", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> promoteMetadataVoters(ClusterRequest.PromoteMetadataVoters request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "promoteMetadataVoters", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> removeMetadataVoter(ClusterRequest.RemoveMetadataVoter request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "removeMetadataVoter", getClass().getSimpleName()));
    }

    default CompletableFuture<ClusterMutation> activateRelease(ClusterRequest.ActivateRelease request) {
        return CompletableFuture.failedFuture(new IggyOperationNotSupportedException(
                "activateRelease", getClass().getSimpleName()));
    }
}
