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

package org.apache.iggy.client.blocking.http;

import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.iggy.client.blocking.SystemClient;
import org.apache.iggy.cluster.ClusterIdentity;
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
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
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

class SystemHttpClient implements SystemClient {

    private static final String STATS = "/stats";
    private static final String CLUSTER_METADATA = "/cluster/metadata";
    private static final String CLUSTER_IDENTITY = "/cluster/identity";
    private static final String CLIENTS = "/clients";
    private static final String PING = "/ping";
    private static final String OPTIONS = "/options";
    private static final String METADATA_CHANGES = "/metadata/changes";
    private static final String GEO_ORIGINS = "/geo/origins";
    private static final String SNAPSHOT = "/snapshot";
    private final InternalHttpClient httpClient;

    public SystemHttpClient(InternalHttpClient httpClient) {
        this.httpClient = httpClient;
    }

    @Override
    public Stats getStats() {
        var request = httpClient.prepareGetRequest(STATS);
        return httpClient.execute(request, Stats.class);
    }

    @Override
    public ClusterMetadata getClusterMetadata() {
        var request = httpClient.prepareGetRequest(CLUSTER_METADATA);
        return httpClient.execute(request, ClusterMetadata.class);
    }

    @Override
    public ClusterIdentity getClusterIdentity() {
        var request = httpClient.prepareGetRequest(CLUSTER_IDENTITY);
        return httpClient.execute(request, ClusterIdentity.class);
    }

    @Override
    public List<OptionSpec> describeOptions(OptionsScope scope) {
        var request = httpClient.prepareGetRequest(OPTIONS + "/" + scope.name().toLowerCase(Locale.ROOT));
        List<HttpOptionSpec> specs = httpClient.execute(request, new TypeReference<>() {});
        return specs.stream().map(HttpOptionSpec::toOptionSpec).toList();
    }

    @Override
    public Snapshot snapshot(SnapshotCompression compression, List<SystemSnapshotType> snapshotTypes) {
        var validatedTypes = SystemSnapshotType.validatedCopyOf(snapshotTypes);
        var body = new SnapshotRequest(
                compression.name(),
                validatedTypes.stream().map(SystemSnapshotType::name).toList());
        var request = httpClient.preparePostRequest(SNAPSHOT, body);
        return httpClient.executeSnapshot(request);
    }

    @Override
    public MetadataChanges getMetadataChanges(MetadataChangesQuery query) {
        query.validate();
        var request = httpClient.prepareGetRequest(METADATA_CHANGES + "?" + query.httpQuery());
        return MetadataChangesJson.read(httpClient.execute(request, JsonNode.class));
    }

    @Override
    public void retireGeoOrigin(String origin) {
        var path = GEO_ORIGINS + "/" + PathSegment.encode(origin, "Geo origin") + "/retire";
        httpClient.execute(httpClient.preparePostRequest(path, Map.of()));
    }

    @Override
    public ClientInfoDetails getMe() {
        throw new IggyOperationNotSupportedException("getMe", "HTTP");
    }

    @Override
    public Optional<ClientInfoDetails> getClient(Long clientId) {
        var request = httpClient.prepareGetRequest(CLIENTS + "/" + clientId);
        return httpClient.executeWithOptionalResponse(request, ClientInfoDetails.class);
    }

    @Override
    public List<ClientInfo> getClients() {
        var request = httpClient.prepareGetRequest(CLIENTS);
        return httpClient.execute(request, new TypeReference<>() {});
    }

    @Override
    public String ping() {
        var request = httpClient.prepareGetRequest(PING);
        return httpClient.executeWithStringResponse(request);
    }

    @Override
    public ClusterMembers getClusterMembersPage(PageQuery query) {
        return clusterRead("/cluster/members", query, ClusterMembers.class);
    }

    @Override
    public ClusterOperation getClusterOperation(ClusterOperationSelector selector, PageQuery query) {
        String path;
        if (selector instanceof ClusterOperationSelector.Active) {
            path = "active";
        } else if (selector instanceof ClusterOperationSelector.Request request) {
            path = "requests/" + request.requestId();
        } else if (selector instanceof ClusterOperationSelector.Operation operation) {
            path = operation.operationId().toString();
        } else {
            throw new IllegalArgumentException("A cluster operation selector is required");
        }
        return clusterRead("/cluster/operations/" + path, query, ClusterOperation.class);
    }

    @Override
    public ClusterMutation admitClusterNode(ClusterRequest.AdmitClusterNode request) {
        return httpClient.execute(httpClient.preparePostRequest("/cluster/members", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation cancelClusterOperation(ClusterRequest.CancelClusterOperation request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/operations/" + request.operationId() + "/cancel", request),
                ClusterMutation.class);
    }

    @Override
    public ClusterMutation moveClusterPartition(ClusterRequest.MoveClusterPartition request) {
        return httpClient.execute(httpClient.preparePostRequest("/cluster/moves", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation evacuateClusterNode(ClusterRequest.EvacuateClusterNode request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/evacuations", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation redistributeClusterNodes(ClusterRequest.RedistributeClusterNodes request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/redistributions", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation replaceClusterNode(ClusterRequest.ReplaceClusterNode request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/replacements", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation maintainClusterNode(ClusterRequest.MaintainClusterNode request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/maintenance", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation promoteMetadataVoters(ClusterRequest.PromoteMetadataVoters request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/metadata/voters", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation removeMetadataVoter(ClusterRequest.RemoveMetadataVoter request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/metadata/voters/remove", request), ClusterMutation.class);
    }

    @Override
    public ClusterMutation activateRelease(ClusterRequest.ActivateRelease request) {
        return httpClient.execute(
                httpClient.preparePostRequest("/cluster/activations", request), ClusterMutation.class);
    }

    private <T> T clusterRead(String path, PageQuery query, Class<T> type) {
        query.validate();
        var parameters = query.httpQuery();
        parameters.put("consistency", "linearizable");
        NameValuePair[] pairs = parameters.entrySet().stream()
                .map(item -> new BasicNameValuePair(item.getKey(), item.getValue()))
                .toArray(NameValuePair[]::new);
        return httpClient.execute(httpClient.prepareGetRequest(path, pairs), type);
    }

    /**
     * The REST body of a snapshot request. The server expects the variant names as written, such as
     * {@code Deflated}, while this mapper lowercases enums, so the names are sent as plain strings.
     */
    private record SnapshotRequest(String compression, List<String> snapshotTypes) {}

    /**
     * The REST shape of a catalog entry: the kind arrives as its lowercase name, the default as a JSON
     * array and each flag as a boolean, where the binary transport sends a kind code, raw bytes and one
     * flags byte. Mapping it here keeps {@link OptionSpec} the one shape a caller sees on either transport.
     */
    record HttpOptionSpec(
            String key,
            HeaderKind kind,
            byte[] defaultValue,
            String description,
            boolean updatable,
            boolean resettable,
            boolean secret,
            boolean readOnly,
            boolean critical) {
        OptionSpec toOptionSpec() {
            return new OptionSpec(key, new HeaderValue(kind, defaultValue), description, flags());
        }

        private int flags() {
            return flag(updatable, OptionSpec.FLAG_UPDATABLE)
                    | flag(resettable, OptionSpec.FLAG_RESETTABLE)
                    | flag(secret, OptionSpec.FLAG_SECRET)
                    | flag(readOnly, OptionSpec.FLAG_READ_ONLY)
                    | flag(critical, OptionSpec.FLAG_CRITICAL);
        }

        private static int flag(boolean set, int bit) {
            return set ? bit : 0;
        }
    }
}
