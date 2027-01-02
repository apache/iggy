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

// a2a_jwt exercises trusted-issuer (JWKS) tokens; both the legacy verifier and
// the server's ported trusted-issuer path verify them.
mod a2a_jwt;
mod cg;
// Raw TCP framing (connect, hand-crafted frames, root register) for the
// server suites that send what the SDK cannot.
pub mod raw_tcp;
// Legacy login codes (LOGIN_USER / LOGIN_WITH_PAT) have no the server handler;
// they must evict typed (MalformedLogin), not stall or reply empty-ok.
mod legacy_login_vsr;
// A non-replicated code no read serves (unknown, or table-listed without an
// arm) must deny typed (InvalidCommand) at the read gate, and an undeclared
// operation byte at the funnel, not stall or reply empty-ok.
mod unknown_code_vsr;
// A read held for the metadata frontier runs off the connection drain, so a
// frame pipelined behind it gets its reply first.
mod pipelined_frames_vsr;
// A failed credential login must report the credential failure, not the
// payload shape it fell through to.
mod login_credentials_vsr;
// Poll addressing + timestamp semantics: typed PartitionNotFound on a bad
// partition id, at-or-after timestamp polls.
mod poll_semantics_vsr;
// Create-topic static bounds deny typed before consensus.
mod topic_admission_vsr;
// Stats aggregates the cross-shard connected-client count, not a hardcoded 0.
mod stats_vsr;
// A geo topic on the `fs` object store: its sends reach the store before they
// commit, it takes new partitions and keeps its options.
mod geo_topic_fs;
// A geo topic in the `geo_link` mode on the `fs` object store, in the cluster
// that writes it: a replicated topic that tiers into the cluster's own bucket.
mod geo_link_fs;
// Two clusters that learn of each other's geo_link topics over the link
// between them: adoption, deletion, a topic created again, a link to the
// wrong cluster, a restart and a cut link.
mod geo_link_discovery;
// The consumer positions of geo_link topics over the link: from the origin to
// the shadow and back, a move back and a delete, a cut link and a restart.
mod geo_link_positions;
// Two clusters on fs: a geo_link topic of one becomes a linked shadow topic
// in the other, with a log of its own that refuses client sends.
mod geo_link_shadow_fs;
// Two clusters on fs that pull each other's geo_link topics: every message
// byte for byte at the origin's offsets, batches wider than one read, the
// link's position on the origin, both directions and a grown topic.
mod geo_link_flow_fs;
// The pull of a geo_link topic through faults: a restart of the peer, a moved
// shadow primary, an origin that stops and returns, a topic created again
// and an origin that lost the tail that the shadow holds.
mod geo_link_flow_faults_fs;
// The pull and the origin's retention: the link's group holds what the peer
// did not pull, and a peer that adopts a trimmed topic starts at its first
// offset.
mod geo_link_flow_retention_fs;
// geo_link topics that do not tier: two clusters without any object store, the
// hold of the link on the origin's retention, and tiering turned on later.
mod geo_link_untiered_fs;
// Consumer positions of a geo_link topic whose messages the peer pulled: a
// group or a plain consumer resumes in the peer after a failover.
mod geo_link_flow_positions;
// A peer that also reads the origin's bucket takes the sealed segments it
// lacks from there and pulls the rest over the link, and the link's position
// still releases the origin's retention.
mod geo_link_catchup_fs;
// An origin of geo_link topics that lost every disk: the recovery takes the
// sealed segments from the bucket and the tail from the peer's shadow, waits
// for the peer or restarts at the bucket's end, and the peer's shadow goes
// on pulling from the successor.
mod geo_link_recovery_fs;
// How soon the shadow serves a committed message across a delayed link, with
// one link read in flight and with several. Run by hand.
mod geo_link_latency_fs;
// Geo peers: two verified fs peers and one whose store refuses connections,
// against a server that keeps serving and writes nothing to a peer.
mod geo_peers;
// Two clusters on fs: a peer's geo topic appears as a shadow stream, refuses
// every client write, goes stale with the peer's store, and leaves after its
// delete.
pub mod geo_shadow_fs;
// Two clusters on fs that read each other's bucket: both take sends to the
// same geo topic, adopt each other's, stop and return, delete it, and never
// write to the other's bucket.
mod geo_two_clusters_fs;
// Two clusters on fs: a retired origin's bucket takes only the reads of
// polls, and its shadow topics expire by their own retention.
mod geo_retire_origin_fs;
// A consumer of a shadow topic reads a message once a manifest of the peer
// lists it, seconds behind, and the peer's bucket gets only the listings and
// reads of its manifests.
mod geo_shadow_follow_fs;
// A consumer group that moves between two clusters on fs resumes from about
// where it stopped, exactly after a drain, and keeps a move backwards.
mod geo_positions_fs;
// One group reads a geo topic with its shadow topics through the SDK's geo
// consumer: every message once with its origin, a shadow topic that appears
// later, and a move to the other cluster that resumes each log.
mod geo_consumer_fs;
// A geo topic grows from 2 to 4 partitions under traffic: the origin serves
// the new partitions and the shadow topic in the other cluster takes them.
mod geo_grow_partitions_fs;
// A geo peer whose region goes down: with keep_copy, a shadow serves what the
// peer published from the copy in this cluster's bucket; without it, nothing.
mod geo_peer_copy_fs;
// A geo topic of one cluster on fs in the geo_tiered mode, or switching
// between geo and geo_tiered under load and across a restart: the origin and
// the peer serve every message once and in order.
mod geo_tiered_fs;
// A geo topic whose object store goes down: its sends are refused as
// retryable, a normal topic keeps serving, and nothing refused is stored.
mod geo_mode_faults_fs;
// The geo topic scenarios on the `s3` backend, against Floci.
mod geo_mode_faults_s3;
pub mod tiered_storage_fs;
// The sweep of the store root for the objects of deleted partitions.
mod tiered_storage_orphans_fs;
// A server on the `gcs` backend, against fake-gcs-server: the claim, a geo
// topic read back from its long-term segments, and both token sources.
mod tiered_storage_gcs;
mod tiered_storage_s3;
// /metrics carries per-topic size and message count.
mod topic_metrics_vsr;
// Shared HTTP transport plumbing (session + verb helpers) for the raw-HTTP
// server suites below.
pub mod http_client;
// Raw-HTTP data-plane contract against the server's shard-0 listener.
mod http_vsr;
// Raw-HTTP page keys of the list routes.
mod http_list_pages;
// Raw-HTTP wire-contract residue against the server (status codes + typed error
// bodies); the RBAC matrix lives in permissions_scenario.
mod http_rbac;
// End-to-end HTTPS: the server serves the REST listener over TLS and negotiates
// HTTP/2 via ALPN.
mod http_tls;
// The iggy-view response header: on authenticated success and redirect
// responses only, never on errors or /ping, relayed from the primary.
mod http_view_header;
// An unqualified REST read must not answer below what the same caller was told
// committed, on the node that accepted the write and has not applied it yet.
mod http_read_your_writes;
// Binary GetClusterMetadata must serve the real roster from a VSR cluster.
mod cluster_metadata_vsr;
// A declared node.advertised_address outranks the bind address a
// cluster-disabled server would otherwise publish.
mod cluster_metadata_advertised;
// The scrape of a named node through any node of a cluster.
mod node_metrics;
// Listeners bound to :0 must publish the OS-chosen ports through the runtime
// config dump and both cluster-metadata spines.
mod port_discovery;
// A metadata view change must persist the advanced view and recover it from disk
// across a replica restart.
mod cluster_view_durability_vsr;
// A partition view change must persist the advanced view in that group's own
// superblock and recover it from disk across a replica restart.
mod partition_view_durability_vsr;
// 80-case race matrix with hardcoded HTTP variants (test_matrix bypasses
// the harness transport filter).
mod concurrent_addition;
// The node-wide cap on client sockets closes a socket past it at accept.
mod connections_limit_vsr;
mod consumer_offset_quota_vsr;
mod consumer_offset_recovery;
// A write that runs out of file descriptors flushes, then exits with status 4.
mod descriptor_exhaustion_vsr;
// The disk usage estimate stays within a stated bound of statvfs, and a
// sample picks up writes the server cannot charge.
mod disk_usage;
mod general;
// A server with the shared memory link on keeps its umask over the boot.
#[cfg(target_os = "linux")]
mod ipc_boot;
// Boot gives every shard its share of the node repair ring budget, and the
// shard tick reports it.
mod partitions_limit_vsr;
// The link of a cluster to a peer cluster reads what a client of the peer polls.
mod peer_link;
mod repair_ring_budget;
// The expired-token cleaner deletes under the reserved client id, and later
// writes must still commit behind that delete.
mod personal_access_token_cleaner_vsr;
// The per-shard segment cleaner deletes expired / oversize segments from disk.
mod message_cleanup;
mod message_retrieval;
// Server restarts, consumer-group barriers, and DeleteSegments maintenance.
// The full restart matrix (consumer variants included) runs under the server:
// a restarted replica rejoins via the view probe + journal repair.
mod delete_segments;
// A crash restart after `delete_segments` removed the segment that the WAL checkpoint
// cursor ends must serve the data written past it.
mod delete_segments_crash_recovery;
mod external_auth;
// Single sign-on of the web UI: a whole sign-in, every check that can refuse one,
// and the steps spread over the nodes of a cluster.
mod oidc;
pub mod scenarios;
// Stream and topic lists return exactly the entries the caller may read.
mod scoped_lists;
// A password change, a deactivation and a token delete or expiry end exactly
// the sessions and tokens they revoke, on every transport.
mod credential_revocation;
mod specific;
mod tcp_tls_client_auth;
mod telemetry;
