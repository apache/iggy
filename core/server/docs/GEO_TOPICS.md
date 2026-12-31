# Geo topics

A geo topic is a topic that several datacenters write at the same time, without any replication
traffic between them. Every datacenter runs its own Iggy cluster and its own object store bucket.
Each cluster writes the messages it accepts to its own bucket, and reads the buckets of the other
datacenters. Nothing is copied from one cluster to another, unless a peer's entry asks this cluster
to [keep a copy](#keep-a-copy-of-a-peer) of what that peer published.

This page is for operators. It covers the model, the setup of two clusters, the clients, the
delays, what fails and what is lost, and the limits of this version. The reference for each
part of the configuration is in the [server README](../README.md): [tiered
storage](../README.md#tiered-storage), [geo peers](../README.md#geo-peers), [geo topic
objects](../README.md#geo-topic-objects), [shadow streams](../README.md#shadow-streams),
[following peer manifests](../README.md#following-peer-manifests) and [consumer group
positions](../README.md#consumer-group-positions).

> [!IMPORTANT]
> **Status in this version.** A cluster writes its geo topics to its bucket, publishes them, and
> adopts the geo topics of its peers as shadow topics. A shadow topic follows the manifests that
> its origin publishes, and serves the published messages at the origin's offsets. A message that
> the origin committed and did not publish yet is readable only from the cluster that wrote it.
> Consumer groups carry their positions to the other datacenters through the buckets. See [What
> works in this version](#what-works-in-this-version).

## Contents

- [Words used on this page](#words-used-on-this-page)
- [What a geo topic is](#what-a-geo-topic-is)
- [What works in this version](#what-works-in-this-version)
- [How a message moves](#how-a-message-moves)
- [Prerequisites](#prerequisites)
- [Configure each cluster](#configure-each-cluster)
- [Create a geo topic](#create-a-geo-topic)
  - [The `geo_link` mode](#the-geo_link-mode)
  - [The `geo_tiered` mode](#the-geo_tiered-mode)
  - [Durations of a geo topic](#durations-of-a-geo-topic)
  - [Add partitions](#add-partitions)
- [Produce and consume](#produce-and-consume)
- [Kafka clients](#kafka-clients)
- [Delays](#delays)
- [What fails and what is lost](#what-fails-and-what-is-lost)
- [Failover and failback](#failover-and-failback)
- [Retire an origin](#retire-an-origin)
- [Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks)
- [Cost](#cost)
- [Metrics](#metrics)
- [Tunables](#tunables)
- [Limits of this version](#limits-of-this-version)

## Words used on this page

- **Datacenter**: a site that runs one Iggy cluster and one bucket.
- **Bucket**: where a cluster keeps its objects. It is the `[tiered_storage]` store of the
  cluster: an S3 bucket and key prefix, or a directory and prefix for the `fs` backend.
- **Origin**: the name of a cluster among the datacenters, `[geo] origin`. The origin of a
  message is the cluster that accepted it.
- **Peer**: another cluster whose bucket this cluster reads, one `[[geo.peers]]` table.
- **Log**: the messages of one partition, with their offsets. Each cluster writes only its own
  log of a geo topic.
- **Shadow stream** and **shadow topic**: how a cluster shows the geo topics of a peer. The
  shadow stream of the peer `dc-a` and its stream `orders` is `__shadow_dc-a_orders`.
- **Committed**: the message is stored and its cluster acknowledged it to the producer.
- **Published**: the message is in a long-term segment that the partition's manifest lists.
  Other datacenters read only published messages of a topic in the `geo` mode. They pull the
  committed messages of a topic in the `geo_link` mode over a link instead.
- **Proven**: a proof row in a stored fresh object binds the committed message to its offset. A
  cluster rebuilt after it lost its disks takes the proven messages back exactly.

## What a geo topic is

A geo topic is a topic type, `topic_type = geo`, fixed at creation. A normal topic never becomes
a geo topic, and a geo topic never becomes a normal topic.

Take two datacenters, `dc-a` and `dc-b`, with the stream `orders` and its geo topic `payments`
in each cluster:

- A producer connected to `dc-a` sends to `orders/payments` in `dc-a`. Cluster `dc-a` appends the
  messages to its own log and stores them in its own bucket.
- A producer connected to `dc-b` sends to `orders/payments` in `dc-b`. Cluster `dc-b` appends them
  to its own log in its own bucket.
- Each cluster reads the bucket of the other, and adopts the other's geo topic as a shadow topic.
  Cluster `dc-b` holds `__shadow_dc-a_orders/payments`, which is built to serve the log of `dc-a`,
  and cluster `dc-a` holds `__shadow_dc-b_orders/payments` for the log of `dc-b`.
- A consumer connects to one cluster. It reads that cluster's own topic, and reads the log of
  each other datacenter from the shadow topic in the same cluster.

The two logs are separate. Each one has its own offsets, assigned only by its origin. Offset 0
in the log of `dc-a` and offset 0 in the log of `dc-b` are two unrelated messages.

### The guarantee

Geo topics are built to give this guarantee: every message acknowledged in one datacenter
becomes readable in every other, exactly once, in the order its origin wrote it.

A message is stored once, in the log of the cluster that accepted it, and is never written back.
That is why a message cannot loop between datacenters or appear twice through replication. The
origin publishes its log in its bucket, and each peer serves that log from the bucket through a
shadow topic. A message becomes readable in another datacenter once its origin published it.

### What a geo topic is not

- It is not one merged log. A consumer that wants every message reads one log per datacenter.
- It has no order between datacenters. Messages written in `dc-a` keep the order `dc-a` gave them,
  and messages written in `dc-b` keep theirs. Nothing orders a message of `dc-a` against a message
  of `dc-b`.
- The same key written in two datacenters has no defined order. If `dc-a` and `dc-b` both write
  key `42`, no reader can tell which write came last.
- It is not a standby. No cluster is promoted, and no cluster ever writes into the log of another.
- It shares only geo topics and the positions of their consumers. Users, permissions, normal
  topics and the consumer groups themselves stay in the cluster that holds them. Create them in
  each cluster.

## What works in this version

| Part                                                                          | In this version |
| ----------------------------------------------------------------------------- | --------------- |
| Create a geo topic in mode `geo`                                              | Yes             |
| Add partitions to a geo topic, which its shadow topics take                   | Yes             |
| Delete partitions of a geo topic                                              | No              |
| Produce to a geo topic: each send is stored in the bucket before it commits   | Yes             |
| Poll a geo topic in the cluster that wrote it                                 | Yes             |
| Long-term segments, the partition manifest, merges, retention and deletes     | Yes             |
| Publish an object for each geo topic in the bucket, and a tombstone on delete | Yes             |
| Read and verify the bucket of each peer                                       | Yes             |
| Adopt the geo topics of each peer as shadow streams                           | Yes             |
| A shadow topic serves the published messages of its origin                    | Yes             |
| A command that retires an origin that never returns                           | Yes             |
| Recover the geo topics of a cluster that lost every disk, from its bucket     | Yes             |
| Consumer positions that move between datacenters                              | Yes             |
| Positions of plain consumers, and of Kafka groups through the Kafka gateway   | Yes             |
| One consumer group over a topic and its shadow topics, in the Rust SDK        | Yes             |
| Create a geo topic in mode `geo_link`, which replicates first and can tier    | Yes             |
| A link between clusters that adopts each `geo_link` topic in the peers        | Yes             |
| Pull the messages of a `geo_link` topic over that link into each peer         | Yes             |
| Consumer positions of a `geo_link` topic that move over that link             | Yes             |
| Add partitions to a `geo_link` topic, which its shadow topics take            | Yes             |
| Create a geo topic in mode `geo_tiered`, which replicates first               | Yes             |
| Switch a live geo topic between `geo` and `geo_tiered`                        | Yes             |
| Switch a topic into or out of `geo_link`, or between geo and normal           | No              |
| Geo topics in encrypted streams                                               | No              |
| Geo topics and their shadows through the Kafka gateway                        | Yes             |
| Keep a copy of a peer's published segments in this cluster's bucket           | Yes             |

## How a message moves

1. A producer sends to a partition of a geo topic. The shard that leads the partition adds the
   messages to its open upload window, which takes the sends of every geo partition of that
   shard.
2. The shard stores the window as one **fresh object** in its bucket, under
   `<prefix>/meta/fresh/`. A window closes when it holds 4 MiB, or when a send finds a free upload
   slot and `fresh_upload_interval` has passed since the last upload started. The object starts
   with an index that names the partition of each batch. It also carries a **proof row** for each
   batch that committed since the shard's last object: where its messages sit, and the offset and
   timestamp it committed at. So the bucket alone says which messages committed and where, which
   is what a cluster rebuilt after it lost its disks reads. Rows that no window takes within
   250 ms go out in an object of their own.
3. Once the object is stored, the partition commits a placed batch through its consensus: the
   batch header and where its messages sit in the fresh object, 320 bytes in all. The replicas
   store this record on their disks. The messages themselves are only in the bucket.
4. The producer is acknowledged when the placed batch commits. The message is **committed**.
   Polls in this cluster read it at once. The shard that stored the object holds it in memory
   until the long-term segment below takes its messages, even with `read_cache_size` at 0, and
   other polls read the bucket through the shard's read cache, `[tiered_storage] read_cache_size`,
   within the topic's own `read_cache_size` when it sets one. When the cache needs the room for
   newer objects first, it lets an object go before that, and polls of its messages read them from
   the bucket.
5. In the background, the partition's primary rewrites committed messages into **long-term
   segments** in the bucket, at most 64 MiB each, and commits each one to the partition's
   long-term log. It then stores the partition's **manifest**,
   `<prefix>/meta/<stream>/<topic>/<partition>/<created_revision>/manifest.bin`, which lists the
   long-term segments. The message is **published**. The manifest names the primary that wrote
   it, by its cluster and the view of the partition's consensus group, and a primary replaces it
   only over the manifest it read, so a primary that a later view deposed stores no more of them.
6. Each node of another datacenter that leads a shadow partition of this topic lists the
   manifests of the stream every `[geo] manifest_poll_interval`, reads each one that changed, and
   commits it to the shadow partition. Its shadow partitions then serve the messages that the
   manifest lists, from the long-term segments. The manifest is the only thing another datacenter
   reads of a partition: it never reads the fresh objects.
7. A sweep runs every minute. It starts a 10-minute grace period when no local placement
   references the fresh object above its partition's long-term floor. Each proof row also keeps
   the object until the floor covers its batch, and the object stays until a stored manifest lists
   every batch it holds or proves. After a partition move, the former holder checks the new
   assignment's manifest before it starts a separate 10-minute grace period.

The rest of the long-term work runs on the same primary: small segments are merged, the topic's
retention trims the oldest segments, and the objects that the log no longer lists are deleted
about an hour later.

A topic in the `geo_link` mode takes none of these steps: it commits like a replicated topic, and
the other datacenters pull its committed messages over a link, see
[How the link pulls](#how-the-link-pulls).

## Prerequisites

- **One cluster per datacenter.** Each cluster has its own `[cluster]` configuration. Every node
  of one cluster gets the same `[tiered_storage]` and `[geo]` sections.
- **One bucket per datacenter.** Use the `s3` backend for S3 or a store with its API, such as
  MinIO, Ceph RGW or R2, and the `gcs` backend for Google Cloud Storage. Do not point the `s3`
  backend at the S3 interoperability endpoint of GCS: GCS honors a create-only put only as its
  own precondition, and a node refuses a store that ignores create-only puts. The `fs` backend
  takes a directory, which suits tests on one host. The
  `mock_s3` backend keeps the objects in the memory of the server with the latency of
  `[tiered_storage.mock_s3]`, for benchmarks only: a restart loses every message of its geo topics,
  and no peer can read it. Create the bucket before the first start: a missing bucket stops the
  boot.
- **The bucket decides conditional writes.** It must refuse a create-only put over an object
  that exists, refuse a put with `If-Match` on an etag that the object does not have, and take
  one on the etag that it has: `If-None-Match: *` and `If-Match` on S3, `ifGenerationMatch` on
  GCS. Fresh objects and long-term segments are created only once, and each primary of a
  partition replaces the manifest only over the one it read, so a deposed primary cannot replace
  a newer one. Some S3-compatible stores decide `If-None-Match` and ignore `If-Match`. A node
  puts a probe object of its own under `meta/probes/` with each condition before its first
  upload, and a store that does not decide them stops the boot or runs no uploads, see
  [Tiered storage](../README.md#tiered-storage).
- **The bucket must not share fate with the cluster that writes to it.** A geo topic is exactly
  as durable as its bucket: the messages are only there, and the replicas hold only where they
  sit. Use a store that outlives the site, such as a regional cloud object store. The server
  cannot check this rule.
- **Credentials.** Each cluster needs read and write access to its own bucket: get, put, list
  and delete. On S3 that is `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and
  `s3:ListBucket`, and for the multipart uploads of long-term segments
  `s3:ListBucketMultipartUploads` on the bucket (`arn:aws:s3:::<bucket>`) and
  `s3:AbortMultipartUpload` on its objects (`arn:aws:s3:::<bucket>/*`). A node aborts a
  multipart upload that fails, and the sweep of abandoned uploads lists and aborts the ones
  that a crash or a cancelled put left.
  Without these two actions the sweep removes nothing and logs why, and S3 keeps charging for
  the parts of every abandoned upload. A bucket lifecycle rule that aborts incomplete multipart
  uploads is the alternative: it deletes no object. Each cluster needs only read access to the
  bucket of each peer: `s3:GetObject` and `s3:ListBucket`. On GCS, the role Storage Object User
  on the own bucket and Storage Object Viewer on each peer's bucket. The server never writes to
  a peer's bucket.
- **On GCS, one write per second per object.** GCS throttles a second write to one object name
  within a second. A partition stores its manifest at most once a second, within that limit. Each
  node rewrites one positions object per log, so set `[geo] consumer_offset_upload_interval` to
  `1 s` or more, or to `disabled`, on a `gcs` backend.
- **No lifecycle rule that expires or archives objects under the prefix.** The cluster deletes
  what it no longer needs. An object that a rule removes early is lost data. An object that a rule
  moves to a storage class that must restore it before a read, such as S3 Glacier Flexible
  Retrieval or Deep Archive, cannot be read: polls that need it fail with `TieredReadFailed` (96),
  and the sweep keeps a fresh object that it cannot read until a read succeeds.
- **The segment cleaner stays on.** `[data_maintenance.messages] cleaner_enabled = true` is the
  default. The cleaner starts the first rewrite of each partition after a node starts, and runs
  retention and the deletes of long-term objects. With it off, a geo topic publishes nothing and
  its fresh objects are never deleted.
- **No server-wide stream encryption.** With `[encryption] enabled = true`, every new stream gets
  a key, and a geo topic cannot be created in a stream with a key.

## Configure each cluster

Each cluster needs three things: its origin name, its own bucket, and the bucket of each peer.

### Origin

`[geo] origin` names the cluster. It holds 1 to 32 bytes of lowercase letters, digits and `-`,
starts with a letter, and does not end with `-`. Shadow stream names carry it, so pick it once:
this version has no procedure to rename an origin.

A cluster needs an origin for its own geo topics, not only for peers. Without an origin, the
cluster accepts a geo topic but publishes no object for it, and the topic's partitions refuse
every send with `TransientNotAccepted` (58).

### Own bucket

`[tiered_storage]` names the bucket of this cluster. The [tiered storage
section](../README.md#tiered-storage) of the server README describes each key, the credential
sources of the `s3` backend, and the store identity object `<prefix>/meta/identity`, with which
replica 0 claims the prefix for the cluster. The cluster accepts a geo topic only while every
node passes that check. Until then a create returns `FeatureUnavailable` (5).

Replica 0 writes the claim only while it is the caught-up metadata primary. If another replica
leads metadata when the cluster first starts, nothing claims the prefix, and geo topics are
refused. The README says how to move the lead back to replica 0.

### Peers

Each `[[geo.peers]]` table names one peer: its `origin`, which must equal that cluster's own
`[geo] origin`, and the keys of that cluster's `[tiered_storage]` section. A cluster reads at most
16 peers. Two peers cannot name the same bucket and prefix.

A peer can also carry a `link`, see [Link to a peer](#link-to-a-peer). A peer with a link and
no bucket sets `backend = "none"` and none of the store keys.

An `s3` peer reads with the first credentials that the node has, in this order:

1. The static keys `access_key_id` and `secret_access_key` of the peer's table. Set both or
   neither. In the environment they are `IGGY_GEO_PEERS_<n>_ACCESS_KEY_ID` and
   `IGGY_GEO_PEERS_<n>_SECRET_ACCESS_KEY`, where `<n>` is the peer's place in the list, from 0.
   A variable for one key of a peer replaces the whole list of peers from the file, so a peer
   whose keys come from the environment takes every key from there, as the example below
   shows.
2. Web identity, as for the own bucket: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`. EKS sets
   both for a pod with a service account role.
3. The role of the EC2 instance, from its instance metadata service.

With web identity or an instance role, the node reads the peer's bucket with its own role. That
role must be allowed `s3:GetObject` and `s3:ListBucket` on the peer's bucket. When the peer's
bucket is in another AWS account, either the policy of that bucket also grants both actions to the
role, or the node assumes a role of that account, see
[Read a bucket in another account](#read-a-bucket-in-another-account). If the peer's bucket
encrypts with a KMS key of its own, the role also needs `kms:Decrypt` on that key. The node fetches these credentials in the background. Until they arrive, the peer
counts as unreachable. That is also what a node shows that chose a source which hands out
nothing, such as an instance with no role attached or a role that refuses the token: the node
starts, keeps fetching, and logs each failure under the peer's name. Only a node on which no
source can be chosen does not start: no web identity variables, and
`AWS_EC2_METADATA_DISABLED` set to `true`. Peers that take the same role from the same STS
endpoint, and the own bucket when it takes it too, share one fetch.

#### Read a bucket in another account

With `role_arn` in the peer's table, an `s3` peer reads with the credentials of an IAM role, usually
one that the peer's AWS account owns. The node takes the credentials of the list above and calls
STS `AssumeRole` with them, so the peer's bucket policy does not have to name this cluster's role.
In the environment the key is `IGGY_GEO_PEERS_<n>_ROLE_ARN`.

```toml
[[geo.peers]]
origin = "dc-b"
backend = "s3"
bucket = "iggy-dc-b"
region = "us-east-1"
role_arn = "arn:aws:iam::210987654321:role/iggy-geo-reader"
# Only when the role's trust policy asks for one. Kept out of the printed configuration.
external_id = "dc-a-reads-dc-b"
```

- The role's trust policy lets this cluster's role assume it: the principal is the role of the
  node (its web identity or instance role, or the IAM user of the static keys), the action
  `sts:AssumeRole`, with a `sts:ExternalId` condition when `external_id` is set.
- The role's permissions allow `s3:GetObject` on the peer's objects and `s3:ListBucket` on the
  peer's bucket, and `kms:Decrypt` on the bucket's key when the bucket encrypts with a KMS key of
  its own.
- The node's own role is allowed `sts:AssumeRole` on `role_arn`.

The node calls STS in the peer's region, never at the peer's `endpoint`, unless
`AWS_ENDPOINT_URL_STS` is set. An empty `endpoint` is S3 in the peer's region. Both hosts, and the
STS of web identity, are in the domain of the region's AWS partition: `amazonaws.com` for `aws`
and `aws-us-gov`, `amazonaws.com.cn` for `aws-cn`, `c2s.ic.gov` for `aws-iso` and
`sc2s.sgov.gov` for `aws-iso-b`. A region of another partition needs `endpoint` for S3 and
`AWS_ENDPOINT_URL_STS` for STS, and a peer whose region is in another partition than its
`role_arn` is refused unless `AWS_ENDPOINT_URL_STS` is set. The session is named `iggy-geo-<origin>` after this cluster's
origin, so the peer account's CloudTrail shows which cluster reads. The node fetches the role's
credentials in the background and fetches new ones before they expire, each time with the current
credentials of the list above. Until the first ones arrive the peer counts as unreachable. A failed
refresh keeps the last credentials until they expire, is logged under the peer's name and is tried
again with a growing delay. Peers that assume the same role with the same credentials and external
ID, from STS at the same endpoint and region, share one fetch. `role_arn` is refused on `fs` and `gcs` peers. A peer with `role_arn` and
`keep_copy` has its segments read with the role and written to this cluster's bucket by the node,
never copied inside the store, see [Copies inside the store](#copies-inside-the-store).

A `gcs` peer takes a `[geo.peers.gcs]` table with the keys of `[tiered_storage.gcs]`, and gets its
token as the `gcs` backend does: from a service account key file or the metadata server.

A peer that does not answer never stops the boot and never delays local traffic.

#### Link to a peer

The `link` table of a peer says how this cluster dials that cluster to pull its `geo_link`
topics. A peer without `addresses` has no link.

```toml
[[geo.peers]]
origin = "dc-b"
backend = "none"

[geo.peers.link]
# Client TCP addresses of nodes of the peer, as host:port. At most 32. Any of them
# leads to the rest of the cluster.
addresses = ["iggy-1.dc-b.example.com:8090", "iggy-2.dc-b.example.com:8090"]
# The account this cluster signs in with. Set a personal access token, or a username
# and its password. With both, the token is used.
username = "dc-a-link"
password = ""
token = ""
connect_timeout = "5 s"
request_timeout = "30 s"
# The cluster that recovered the peer, as 32 lowercase hex digits, which the link may
# follow as the successor of the peer's cluster. Set it after an origin recovery of the
# peer, see "Recover an origin that lost its disks". Empty follows no successor unless
# this cluster reads the peer's bucket.
accept_successor_uid = ""

[geo.peers.link.tls]
enabled = true
# A PEM file of the authorities that signed the peer's certificates. Empty trusts the
# public authorities the server is built with.
ca_file = "/etc/iggy/dc-b-ca.pem"
# The name the peer's certificate must carry. Empty checks the host of the dialled
# address.
domain = ""
```

In the environment the keys are `IGGY_GEO_PEERS_<n>_LINK_ADDRESSES` (a JSON array),
`IGGY_GEO_PEERS_<n>_LINK_USERNAME`, `IGGY_GEO_PEERS_<n>_LINK_PASSWORD`,
`IGGY_GEO_PEERS_<n>_LINK_TOKEN`, `IGGY_GEO_PEERS_<n>_LINK_CONNECT_TIMEOUT`,
`IGGY_GEO_PEERS_<n>_LINK_REQUEST_TIMEOUT`, `IGGY_GEO_PEERS_<n>_LINK_ACCEPT_SUCCESSOR_UID`,
`IGGY_GEO_PEERS_<n>_LINK_TLS_ENABLED`, `IGGY_GEO_PEERS_<n>_LINK_TLS_CA_FILE` and
`IGGY_GEO_PEERS_<n>_LINK_TLS_DOMAIN`. The password and the token stay out of the printed
configuration.

A node refuses to start with a link that has addresses and no credentials, a username without a
password or the reverse, an address that is not `host:port`, the same address twice, a TLS key
set while TLS is off, a timeout of zero or a `request_timeout` under 1 s, an
`accept_successor_uid` that is not 32 lowercase hex digits, and any link key set on a peer that
has no addresses. Two peers cannot name the same address.

A node also refuses to start with a TLS `domain` that is not a valid server name, or a `ca_file`
that it cannot read as PEM certificates. It resolves the host names of `addresses` on a thread of
its own, never on a shard: once before it serves, waiting up to 2 s for the answers, then every
30 s, and every 2 s while a name does not resolve. A name that stops resolving keeps the addresses
it had.

The link reads the peer's catalog only, with the same reads as any client. Every 5 s the shard 0
of the metadata primary checks which cluster the link reaches, then lists the peer's streams and
the `geo_link` topics in them. It adopts each of them as a shadow topic, in the same shadow stream
as a topic read from the peer's bucket, and skips the peer's own shadow streams. A peer with a
bucket and a link gives its `geo_link` topics through the link and its `geo` topics through the
bucket. A peer with a bucket and no link still gives its `geo_link` topics that tier through the bucket:
they are adopted, nothing pulls their messages, and the node logs it and counts them in
`geo_shadow_topics_unlinked`.

A topic that a listing no longer shows is detached only once a read of the topic itself confirms
that it is gone or created again. The shadow topic is then removed after this cluster's
`[geo] tombstone_grace`, counted from that confirmation, and a topic created again is adopted as a
new shadow topic once the old one is removed. When the link settings of a peer are removed and
its bucket stays configured, the shadow topics whose topics did not tier in the peer stay, because
the bucket never held them. One of them is removed only once the bucket shows another topic under
its id. A listing that fails changes nothing. A topic that
the account can no longer list, but that still exists, keeps its shadow topic, and the node logs
it once. A change of `read_cache_size` or `read_ahead` of the topic reaches its shadow topic, and
so does a switch of the topic between `geo` and `geo_tiered` once the peer publishes the topic's
object again, and so do the partitions that the peer adds to the topic, see
[Add partitions to a `geo_link` topic](#add-partitions-to-a-geo_link-topic). A shadow topic keeps
the retention and other options that it was adopted with.

The link is used only while the cluster it reaches is the peer. The cluster must report the
peer's `origin` as its `[geo] origin`, and the `cluster_uid` that the first check since the node
started read. A cluster that reports another origin or another `cluster_uid` makes the link
unusable: the node logs it, counts it in `geo_link_identity_mismatches_total`, sets
`geo_link_state` to `wrong_cluster` and checks again on the next pass. The shadow streams also
record the `cluster_uid` of their origin, and a listing from another cluster changes none of them.
A cluster that has no `[geo] origin` or no `cluster_uid` yet is retried.

The account of the link needs these permissions in the peer:

- None to be told which cluster it reached: any signed-in client can ask a node for the cluster's
  name, its `[geo] origin` and its `cluster_uid`, with `get_cluster_identity` in the Rust SDK or
  `GET /cluster/identity`. A cluster reports no `cluster_uid` only before its first metadata
  operation committed. The nodes of the cluster are read the same way.
- To list streams and topics: the global `read_streams` or `manage_streams`, or `read_stream` or
  `manage_stream` on each stream whose `geo_link` topics this cluster takes. Streams outside the
  grants are not listed, and their topics are not adopted.
- To pull messages: `poll_messages` on each of those topics. A read or manage grant of streams or
  topics, global, on the stream or on the topic, also gives it.
- To create the group that holds the retention of each topic for this cluster, `__link_<origin>`
  with the `[geo] origin` of this cluster, and to store the position of the link as its offset:
  `manage_topic` on the topic, `manage_topics` or `manage_stream` on its stream, or the global
  `manage_topics` or `manage_streams`, the grant that deletes the topic's segments. A read grant
  is not enough, because a group under `__link_` holds the peer's retention, see
  [The position of the link](#the-position-of-the-link-and-the-retention-of-the-origin).
  Without it the link pulls, warns that it could not create the group or store its position, and
  holds nothing on the peer, see [How the link pulls](#how-the-link-pulls). The group also holds
  nothing while the peer does not name this cluster in its own `[[geo.peers]]`, see
  [The position of the link and the retention of the origin](#the-position-of-the-link-and-the-retention-of-the-origin).
- To read consumer positions, with `GetGeoPositions` (code 125): `poll_messages` on each topic of
  the peer whose positions this cluster takes. Those are the peer's `geo_link` topics that this
  cluster shadows, and the shadow topics in the peer of this cluster's own `geo_link` topics. The
  same grants give it. A topic outside the grants gives this cluster no positions, and the node
  counts the refusals in `geo_peer_position_failures_total`.
- To recover a lost cluster's `geo_link` topics, with `GetShadowPartition` (code 405) and the
  reads of the shadow topics: `poll_messages` on the shadow topics in the peer of the lost
  cluster's topics. The same grants give it.

It needs no other permission, `manage_servers` included.

#### Keep a copy of a peer

Set `keep_copy = true` in the `[[geo.peers]]` table of a peer, or `IGGY_GEO_PEERS_<n>_KEEP_COPY`
to `true`, and this cluster keeps a copy of what that peer published in its own bucket. The
shadow topics of the peer then keep serving the peer's published messages, at the peer's offsets,
while the peer's whole region is down, its bucket included. It is off by default, and a peer
without it is read exactly as before.

To copy only some of the peer's topics, list them in `keep_copy_topics`, with the names that the
peer gives them, not the name of the shadow stream:

```toml
[[geo.peers]]
origin = "dc-a"
# ... the keys of the peer's store
keep_copy = true
keep_copy_topics = ["orders/payments", "billing/*"]
```

`"<stream>/*"` names every topic of the stream, including the ones the peer creates later, and
only those: `"a/b/*"` selects each topic of the stream `a/b`, never a topic named `b/*` in the
stream `a`. `"<stream>/<topic>"` names the topic whose stream and topic names, joined by one `/`,
are the entry. Names may hold `/`, so `"/sales/events"` selects the topic `events` of the stream
`/sales`, and `"orders/eu/"` the topic `eu/` of the stream `orders`. An entry that splits into two
names in more than one way selects each of those topics: `"a/b/c"` copies both the topic `b/c` of
the stream `a` and the topic `c` of the stream `a/b`. A `*` other than the final `/*` of a stream
entry, an entry with no `/` between two non-empty names, or `"/*"` is refused at boot, and so is
`keep_copy_topics` without `keep_copy = true`. A name holds at most 255 bytes, so a stream entry
longer than that, or an entry with no split into a stream and a topic name of at most 255 bytes
each, is refused too. In the
environment, the list is one variable,
`IGGY_GEO_PEERS_<n>_KEEP_COPY_TOPICS='["orders/payments","billing/*"]'`. Empty, the default,
copies every topic of the peer. The topics that the list leaves out are read from the peer's
bucket, as without `keep_copy`: nothing of them is copied or held back, and they go stale with
the peer's region. A stream that the peer renames is matched by its new name.

The list is read at boot. After a change and a restart:

- A topic that left the list is read from the peer's bucket again, and its copy is deleted as
  the copy of a removed shadow topic is, after `[tiered_storage] orphan_grace`. Put it back
  within that time and the copy is used again where it stopped. The deletion first stores a
  removal marker beside the copy manifest, and deletes nothing for another
  `manifest_poll_interval` plus a little over an hour. The primary of each shadow partition reads
  that marker at least once a minute, and on finding it stops reading and writing the copy and
  reads the peer's bucket; a copy whose marker no pass could read for three minutes is not read
  either. So during a rolling restart that changes the list, a node that still selects the topic
  stops serving the copy before the metadata primary deletes it. The deletion then stores a
  version of the copy manifest that lists nothing, deletes the objects, the versions and the
  marker last, and stops before each delete once the topic is selected again, as after a rename
  of the peer's stream. A topic that comes back while the marker is there waits until the
  deletes in flight end and the next sweep removes the marker, then is copied again from what is
  left, and a copy manifest that lists a segment whose objects are gone has that segment copied
  again before it is served.
- A topic that entered the list is copied as the topic of a peer whose `keep_copy` was just
  turned on: the passes copy every segment that the peer's newest manifest lists and the
  topic's retention keeps, oldest first and up to 8 in each pass. The shadow serves a segment from
  the copy once it is copied. Until the first pass ends it reads the others from the peer's
  bucket. From then on it does so only for a segment that waited 30 seconds for its copy, and
  counts it in `geo_peer_copy_exposed_segments_total`. A topic with a long history thus serves
  part of it from the peer's bucket while the copy catches up.

How the copy works:

- The copy is eager and tied to the manifest poll. When the primary of a shadow partition reads a
  new manifest of the peer, it proposes the manifest to the partition and, at the same moment,
  starts copying each new long-term segment, its `.log` and its `.index`, from the peer's bucket
  into this cluster's bucket, whether or not a consumer reads it. A pass copies up to 8 segments
  at once and lists each one in the copy manifest once its objects are stored, together with the
  copies that ended meanwhile, so the shadow partition serves it without waiting for the rest of
  the pass. The next pass starts as soon as the pass ends while it copied one. A
  segment whose copy fails does not hold back the others, and the passes try the failed ones
  again after the others, the one that failed longest ago first. Each object is copied inside the
  store where the store allows it, see [Copies inside the store](#copies-inside-the-store), and
  otherwise read from the peer's bucket in ranges of 8 MiB as it is written to this one, so no
  segment is held in memory whole. Either way, this cluster's copy of a `.log` counts only when
  its CRC32C is the one the peer's manifest lists.
- The shadow partition serves a segment once the copy holds it. Its readable data is what the
  copy manifest lists, so each segment crosses between the regions once, and live consumers read
  this cluster's bucket. A segment that the manifest lists and the copy does not hold yet is not
  served: a poll of it finds no message, as a poll past the end does, and the consumer's next
  poll reads it once it is copied.
- The copy keeps the peer's keys below `<prefix>/meta/peers/<origin>/`. Its manifest has the
  format of the peer's manifests and lists only segments whose objects are stored: a pass stores
  both objects of a segment before it lists the segment. A pass that stops in between leaves
  objects that no manifest lists. A later pass stores and lists them again while the peer's
  manifest still lists their segment, and deletes them once the shadow partition committed a
  manifest that moved past it. A primary deletes no other object of the copy, so a former primary
  whose deletes arrive late cannot remove what a new primary copied and listed.
- Each change of the copy manifest is a new version, stored once under
  `<prefix>/meta/peers/<origin>/meta/<stream>/<topic>/<partition>/<created_revision>/manifest-<version>.bin`
  by a conditional create, and the highest version is the copy manifest. A former primary whose
  write arrives late finds its version taken and changes nothing, so it cannot hide a segment
  that a later primary copied. Older versions are deleted an hour later. A copy stores its first
  version before its first object, so the sweep of removed copies finds every copy.
- The peer's bucket serves a poll in three cases only. A segment that the copy still lacks after
  30 seconds, because its copy keeps failing or waits for others, is served from the peer's bucket
  anyway, so a broken copy never stops the shadow, and
  `geo_peer_copy_exposed_segments_total` counts it and the node logs a warning. A new primary
  reads the peer's bucket until its first copy pass has read the copy manifest, moments after it
  takes the partition, and reads there what the copy lacks until that pass ends. And while the
  node does not pass its store identity check, no segment is copied, so the segments the copy
  lacks are served from the peer's bucket at once, while those it holds are still served from the
  copy until three minutes after a pass last read the removal marker, and from the peer's bucket
  after that.
- While the peer's bucket does not answer, the segments in the copy keep serving.
- A new primary, and a node rebuilt on empty disks, read the copy manifest from this cluster's
  bucket on their first pass, which needs nothing of the peer.
- The copy follows the peer's trims through the manifests that the shadow partitions commit, and
  nothing else: it holds every segment that the shadow topic lists, so a consumer finds each one.
  While the peer is down nothing expires, as in the shadow topic. After the origin
  [retired](#retire-an-origin), the shadow topic commits the retention of the topic, and the copy
  follows it. A segment leaves the copy's manifest only once the shadow partition committed the
  manifest that trims it, not when the primary reads that manifest, so the copy never drops a
  segment that the shadow topic still serves. Its objects are deleted an hour later, so polls
  that planned to read them still can. After an origin recovery, the shadow partition's rewind to
  the rebuilt cluster drops the lost cluster's segments past what the rebuilt cluster took, and
  the copy drops them from its manifest once the rewind commits, so it copies the rebuilt
  cluster's segments at those offsets. Their objects wait until the rebuilt cluster's manifests
  pass them. A copy manifest records the writer of the segments it lists, and one that names no
  writer, as one that a build before replica wire revision 34 stored or one of a peer whose
  manifests name none, cannot tell the lost cluster's segments from the rebuilt cluster's. Such
  a copy keeps a segment of the lost cluster until the committed floor or trim point reaches its
  end, and copies the rebuilt cluster's shorter segments at those offsets only then.
- The copy of a shadow topic that left this cluster, such as one whose origin deleted the topic
  and whose `tombstone_grace` passed, is deleted by shard 0 of the metadata primary once its
  sweeps found it unheld for `[tiered_storage] orphan_grace`, 6 hours by default, and its
  removal marker for a little over an hour more, as above. With
  `orphan_grace = "disabled"` such copies stay.

##### Copies inside the store

When both clusters keep their data with the same provider, the node asks this cluster's store to
copy each object from the peer's bucket inside itself: S3 `CopyObject` and GCS `objects.rewrite`.
No byte of the segment passes through the node, and the store reports the CRC32C of the copy,
which must be the one the peer's manifest lists for the `.log`. A copy whose CRC32C differs is
never listed and counts as a failed copy: the next pass copies the object again in its place, and
the 30 second bound above applies. There is no setting for it: the node tries it whenever it can
and falls back by itself.

The store sends the copy with this cluster's credentials, so they must be allowed to read the
peer's bucket:

- `s3`: this cluster's identity, the keys or the role its nodes sign with, needs `s3:GetObject`
  on the peer's objects, `arn:aws:s3:::<peer bucket>/<peer prefix>/*`, besides its rights on its
  own bucket. Grant it in a bucket policy of the peer's bucket that names this cluster's role or
  account, or give both clusters one role that holds both rights. A peer bucket encrypted with a
  KMS key also needs `kms:Decrypt` on that key. AWS copies between the regions of one partition,
  so two clusters whose endpoints are both S3 service endpoints of AWS, such as
  `https://s3.<region>.amazonaws.com` or its dual-stack and FIPS forms, qualify whatever their
  regions, as long as both are in the standard partition, both in China, or both in GovCloud. A
  store with the S3 API at another endpoint, such as MinIO or Ceph, qualifies only when both
  clusters use the same endpoint, and it gets the same request as AWS. That holds also for an
  endpoint below `amazonaws.com` that is not the S3 service, such as a load balancer.
- `gcs`: this cluster's service account needs `storage.objects.get` on the peer's bucket, such as
  `roles/storage.objectViewer` granted on that bucket, besides its rights on its own. Any two
  buckets of Google Cloud Storage qualify, whatever their locations.
- `fs`, two different providers, two different S3 endpoints that are not both S3 service
  endpoints of one AWS partition, an `s3` peer with `role_arn`, or an object above 5 GiB on S3:
  the node reads and writes, as described above. With `role_arn` the node reads the peer's bucket
  with the role's credentials and writes its own with its own, since one copy request carries
  only one identity. No segment comes near 5 GiB: a
  long-term segment holds at most 1 GiB.

The node falls back to reading and writing when the store refuses a copy for a reason that a
retry does not change: access denied, not implemented, another refusal of the request, a copy
whose CRC32C the store does not report, or a finished GCS rewrite that names another object or
size. It then reads and writes every object of that peer on the shard for 15 minutes before it
tries a copy inside the store again, counts the refusal in
`geo_peer_server_side_copy_refusals_total` and logs a warning. Until a copy of the peer's objects
inside the store succeeded or was refused, the copy passes of the peer on a shard send one such
copy at a time and the others wait for its answer, so a store that refuses gets one request,
not one per partition. A copy that fails for a moment,
such as a throttled request or a 5xx, is retried as any other write and then fails its segment
without falling back: the pass goes on with the later segments and tries that one again after
them. A GCS rewrite that takes several calls resumes a retry with the token of its last answered
call. Each copy request, a retry included, is sent only while the node runs jobs on the peer's
store: once the peer retires or fails its identity check, the copies inside the store stop.

##### Merged segments

A peer merges its small long-term segments into larger ones, and the `.log` of a merged segment
holds the `.log` files of its sources back to back. When the copy holds every source, the node
builds the merged `.log` inside this cluster's store from the copies of the sources, and copies
only the merged `.index` from the peer's bucket, so the merged bytes do not cross between the
regions again:

- `gcs`: `objects.compose` joins at most 32 sources into a temporary object under
  `<prefix>/meta/uploads/`. The node checks the size and the CRC32C that the store reports for
  it, and a second compose creates the merged `.log` from it. The node then lists and deletes
  the temporary object.
- `s3`: a multipart upload whose parts are copies of the sources (`UploadPartCopy`), completed
  with the CRC32C of the whole object, which S3 checks. S3 takes a part below 5 MiB only as the
  last one, so a merge of sources below 5 MiB is copied from the peer's bucket instead. So is
  every merge on an S3-compatible store that reports no CRC32C for a copied part.
- `fs`: always copied from the peer's bucket.

The node finds the sources by their offsets: two or more segments of the copy that follow each
other from the first offset of the merged segment to its last. Their sizes and CRC32Cs must add up
to the size and the CRC32C that the peer's manifest lists for the merged segment, and the built
bytes are checked again before the key of the merged `.log` gets them. When they differ, the key
keeps what it held, and the node copies the merged segment from the peer's bucket. The sources
stay in the copy until the shadow partition committed the manifest that replaces them and the
merged segment is stored, built or copied. One copy manifest version then lists it in their
place. When the peer trims the merged segment before that, the sources leave the copy once the
shadow partition committed the trim. Their objects are deleted an hour later, as any trimmed
segment's.

A build that the store refuses, a source the copy lacks, or sources that do not add up make the
node copy the merged segment from the peer's bucket, as any new segment, and count it in
`geo_peer_compose_fallbacks_total` by reason: `unsupported`, `sources` or `check`. After a store
answered that it does not implement a build, the node asks it again only 15 minutes later. A build that
fails for a moment, such as a throttled request, fails its segment for the pass, which tries it
again later. A build reads only this cluster's bucket, so one that has the merged `.index` goes on
when the peer retires. `geo_peer_composed_segments_total` and `geo_peer_composed_bytes_total`
count the merged segments built inside the store, and `geo_peer_copied_bytes_total` counts only
the bytes read from the peer's bucket.

A build that a crash, or a copy pass that stops early, cuts short can leave its multipart upload
on `s3`, or its temporary object on `gcs`. The sweep of `[tiered_storage] abandoned_upload_grace`
removes it, so leave that sweep on with `keep_copy`, also with `part_size = "0"`. On `s3` it
needs the two multipart rights under "Credentials" in [Prerequisites](#prerequisites).

##### How fast the copy keeps up

The copies run as jobs of a class of their own. A shard has a tier service for this cluster's
store and one for the store of each peer, and `[tiered_storage.jobs] peer_copies` (8 by default)
is how many jobs of that class run at once in each of these services, not in the shard as a
whole:

- In the service of this cluster's store, a job is one copy inside the store, or the build of one
  merged segment. The part copies of a build also take slots of `jobs.parts_in_flight`, which it
  shares with the node's own uploads in parts. A build or an upload with no part in flight sends
  one even when they are all taken.
- In the service of a peer's store, a job is one object that streams through the node, with all
  the reads of it.

The setting caps jobs, not requests, and it does not count the small requests of the copies. The
reads of the copy manifests, the removal markers and the listings, the writes of the copy
manifests, and the reads of the sizes of a peer's objects each have a few slots of their own, so
a partition finds what its copy holds, and lists a segment once it is stored, however long the
copies of other partitions take. A slow write of a copy manifest can send a second request beside
its first, which counts in the separate `jobs.second_attempts`.

A copy inside the store holds no byte of the node and keeps its slot until the store answers, so
these jobs never wait behind the node's own segment uploads, and the node's own uploads, merges
and sweeps never wait behind them. A copy that streams through the node also takes a slot of
`jobs.uploads` for its put, as an upload does, and keeps it until the peer's bucket gave the whole
object. While that bucket answers slowly, such copies can hold every upload slot of the shard, and
the node's own segment uploads wait for them.

A copy inside the store between two regions takes as long as the provider takes to move the
object, and a peer that merges its long-term segments brings a burst of merged segments every few
minutes, which a store that cannot build them, see [Merged segments](#merged-segments), copies
from the peer's bucket. While `geo_peer_copy_behind_segments` stays above zero for long, or
`geo_peer_copy_exposed_segments_total` grows, raise `peer_copies`.

What it costs:

- The peer's published data is stored twice: in the peer's bucket and in this one. With
  `keep_copy_topics`, only the listed topics are stored twice and cross between the regions for
  the copy, and the topics left out cost what a peer without `keep_copy` costs.
- Every new segment crosses between the regions once, when the manifest that lists it is read,
  whether a consumer reads it or not. Polls then read this cluster's bucket. A merged segment
  built inside this cluster's store from the copies of its sources sends only its `.index`
  across, see [Merged segments](#merged-segments). A copy inside the
  store moves the bytes between the buckets without the node, and the provider bills its transfer
  between regions as it does for a read.
- A new segment reaches the shadow topic later by the time of its copy: one copy inside the store,
  or one read of the segment from the peer's bucket and one write to this cluster's, see
  [Delays](#delays).
- For each copied segment: a head of the peer's `.index`, then two copy requests to this
  cluster's bucket, or gets of 8 MiB to the peer's bucket and two puts, then a create of a copy
  manifest version, and later the deletes of the older version and, once trimmed, of its two
  objects. Each new primary lists the copy of its partition and the versions of its manifest
  once.
- For each merged `.log` built inside the store, in the place of its copy: on `gcs` two composes,
  a list and a delete, and on `s3` one part copy for each source and the two requests that begin
  and complete the upload. A `gcs` bucket with soft delete on also bills the temporary object for
  its retention, 7 days by default, whatever `part_size` is.
- The copy writes to this cluster's bucket only while the node passes its store identity check,
  as every other write of the cluster does. A node that stops passing it cancels its copy passes
  and its sweep of removed copies at once, and the next pass reads the copy manifest again.
- A peer with `keep_copy` needs a `[tiered_storage]` backend on this node, and a `prefix` that
  leaves room for the copy root of the peer. The server refuses to start otherwise.

What it does not cover:

- Messages that the peer committed and did not publish are only in the peer's bucket.
- The partition's offsets, such as its current offset, count the segments it committed, which can
  run ahead of what the copy holds for the time of a copy.
- Consumer group positions still move through the buckets, about a second behind, see [Consumer
  groups and positions](#consumer-groups-and-positions).
- With `keep_copy` turned off again, or the peer's entry removed, the node neither copies nor
  reads the copy, and deletes none of it. Delete `<prefix>/meta/peers/<origin>/` by hand once no
  cluster needs it. A topic that only left `keep_copy_topics` has its copy deleted by the node,
  see above.

### Two-cluster example

Two datacenters: `dc-a` with the bucket `iggy-dc-a` in `eu-central-1`, and `dc-b` with the bucket
`iggy-dc-b` in `us-east-1`, both on AWS S3.

On every node of `dc-a`, in `config.toml`:

```toml
[tiered_storage]
backend = "s3"
prefix = "iggy"
bucket = "iggy-dc-a"
region = "eu-central-1"

[geo]
origin = "dc-a"

[[geo.peers]]
origin = "dc-b"
backend = "s3"
prefix = "iggy"
bucket = "iggy-dc-b"
region = "us-east-1"
```

On every node of `dc-b`:

```toml
[tiered_storage]
backend = "s3"
prefix = "iggy"
bucket = "iggy-dc-b"
region = "us-east-1"

[geo]
origin = "dc-b"

[[geo.peers]]
origin = "dc-a"
backend = "s3"
prefix = "iggy"
bucket = "iggy-dc-a"
region = "eu-central-1"
```

The credentials go in the environment of each node. On a node of `dc-a`:

```sh
# Read and write keys for iggy-dc-a. Leave them out to use web identity or the
# instance role instead.
export IGGY_TIERED_STORAGE_ACCESS_KEY_ID="..."
export IGGY_TIERED_STORAGE_SECRET_ACCESS_KEY="..."
```

With web identity or an instance role the peer needs nothing here: its table in the file sets
no keys, and the node's role needs read access to `iggy-dc-b`.

With static keys for the peer, give the whole peer in the environment and leave its
`[[geo.peers]]` table out of the file. A variable for one key of a peer replaces the list of
peers from the file, so the two keys alone would leave a peer with no origin and the node
would not start:

```sh
# The first peer, iggy-dc-b, with read-only keys.
export IGGY_GEO_PEERS_0_ORIGIN="dc-b"
export IGGY_GEO_PEERS_0_BACKEND="s3"
export IGGY_GEO_PEERS_0_BUCKET="iggy-dc-b"
export IGGY_GEO_PEERS_0_REGION="us-east-1"
export IGGY_GEO_PEERS_0_ACCESS_KEY_ID="..."
export IGGY_GEO_PEERS_0_SECRET_ACCESS_KEY="..."
```

The other settings work from the environment too, for example `IGGY_GEO_ORIGIN=dc-a`.

For a store other than AWS, add its URL as `endpoint`, for example
`endpoint = "https://minio.dc-b.example.com"`. For an `fs` peer, set `backend = "fs"` and `path`
to the directory that holds the peer's objects.

A datacenter on Google Cloud uses the `gcs` backend. If `dc-b` keeps its bucket on GCS, its nodes
take:

```toml
[tiered_storage]
backend = "gcs"
prefix = "iggy"

[tiered_storage.gcs]
bucket = "iggy-dc-b"

[geo]
origin = "dc-b"
consumer_offset_upload_interval = "1 s"
```

and the nodes of `dc-a` read it with:

```toml
[[geo.peers]]
origin = "dc-b"
backend = "gcs"
prefix = "iggy"

[geo.peers.gcs]
bucket = "iggy-dc-b"
service_account_key = "/etc/iggy/dc-b-reader.json"
```

On GCE or GKE the nodes need no key file: the metadata server hands out the token of the
instance's service account, or of the pod's with Workload Identity.

### Check the setup

Start both clusters, in any order. Then check on every node:

1. `object_store_identity_verified` is 1. The node can write to its own bucket.
2. `geo_peer_identity_verified{origin="dc-b"}` is 1 on the nodes of `dc-a`, and
   `geo_peer_identity_verified{origin="dc-a"}` is 1 on the nodes of `dc-b`. The node reads the
   peer's bucket.

The gauges are on the HTTP endpoint `/metrics`, which takes a bearer token, such as a personal
access token:

```sh
curl -s -H "Authorization: Bearer $IGGY_TOKEN" http://dc-a-node-1:3000/metrics \
  | grep -E '^(object_store_identity_verified|geo_peer_identity_verified|geo_peer_unreachable)'
```

The node logs the reason when a check does not pass. The README lists the causes: a prefix
claimed by another cluster, metadata that was rebuilt, or a peer entry that points at the wrong
bucket.

## Create a geo topic

Create the stream in each cluster first. Then create the geo topic in each cluster where
producers write. Adoption creates only the read-only shadow topic in the other clusters, so a
cluster that takes writes needs its own geo topic, created there.

Choose the retention at creation. A geo topic keeps its name and its options for good, all but
its durations: see [Durations of a geo topic](#durations-of-a-geo-topic). It can take new
partitions later and never loses one: see [Add partitions](#add-partitions).

With the CLI, against a node of `dc-a`:

```sh
export IGGY_USERNAME=iggy IGGY_PASSWORD="..."
iggy --tcp-server-address dc-a-node-1:8090 stream create orders
iggy --tcp-server-address dc-a-node-1:8090 topic create orders payments 3 none 7days \
  --max-topic-size 500GB --set topic_type=geo
```

Over HTTP:

```http
POST /streams/orders/topics
Content-Type: application/json
Authorization: Bearer ...

{
  "name": "payments",
  "partitions_count": 3,
  "options": {
    "topic_type": "geo",
    "message_expiry": "7 days",
    "max_topic_size": "500 GB"
  }
}
```

With the Rust SDK:

```rust
use iggy::prelude::*;

let topic = client
    .create_topic(
        &Identifier::named("orders")?,
        "payments",
        &TopicCreateOptions {
            partitions_count: Some(3),
            topic_type: Some(TopicType::Geo),
            ..TopicCreateOptions::default()
        },
    )
    .await?;
```

The other SDKs set the same option keys, `topic_type` and `geo_mode`. `iggy options topic` lists
every topic option the server takes.

`geo_mode` defaults to `geo` on a geo topic. A client can also pick `geo_link`, see
[The `geo_link` mode](#the-geo_link-mode), or `geo_tiered`, see
[The `geo_tiered` mode](#the-geo_tiered-mode). The server stores `partition_resize_policy` as
`grow_only` on a geo topic. Only a geo topic can have `grow_only`: a normal topic that asks for it
is refused.

A geo topic has no durability choice, in any mode: its messages and its consumer offsets are
always `persisted`. The server ignores the `durability` and `consumer_offset_durability` options
on create, which the CLI and every SDK send as `replicated` unless told otherwise, and `GetTopic`
reports both as `persisted`, derived. The server still checks a value it ignores, so a create
that names one that is not `replicated` or `persisted` fails with `InvalidOptionValue` (4042).

A geo topic exists for the case where a whole cluster goes down, so what it acknowledged has to
outlive a power loss of every node at once. A `replicated` acknowledgement does not wait for the
disk, and in each mode such a loss can take back an acknowledged message:

- A send to a topic in the `geo` mode already waits for its upload to the bucket. With
  `persisted` it also waits until the record that places its batch is on disk on a quorum of the
  cluster's nodes. Without that record no datacenter can read the batch. On GCP, a power loss of
  every node of a cluster lost 70 of 10,500 acknowledged messages with `replicated` and none with
  `persisted`. The flush cost about 4 ms on a 65 ms send.
- A message of a topic in the `geo_tiered` mode is only in the cluster's local log until the
  rewrite uploads the segment that holds it.
- A peer pulls a message of a topic in the `geo_link` mode as soon as it commits, and its shadow
  topic would then hold what its origin lost.

An offset store waits in the same way. A node that answers a store before it is on disk can
come back without it, and after every node of a cluster stops at once the partition then
trusts no node's log: it elects a primary only once all of its nodes are back. With both
`persisted`, any quorum of them elects.

A geo topic that an earlier build of the server stored with `replicated`, and a shadow topic of
one, take `persisted` for both when a node loads its metadata, from a snapshot or from its log.
`GetTopic` then reports what the partitions run with. What such a topic acknowledged before that
load has the guarantee of `replicated` only.

### The `geo_link` mode

A topic in the `geo_link` mode writes like a normal topic: a send commits through replication
and never waits for an upload. `tiered_storage` works as on a normal topic. It is off unless the
create sets it, an update can turn it on, and nothing turns it off again. With it, the cluster
uploads each sealed segment to its own bucket, a poll reads committed messages from the local log
and from the uploaded segments, and `local_retention_age` and `local_retention_size` apply.
Without it, the topic needs no bucket in its own cluster or in any peer.

The other datacenters do not serve a `geo_link` topic from the bucket. Each of them pulls its
committed messages over a link to this cluster, with the settings of
[Link to a peer](#link-to-a-peer), into a shadow topic that is a replicated topic of its own. The
shadow topic tiers into its own cluster's bucket once the topic tiers and every node of that
cluster has a verified object store. Until then it stays on local disk. The link adopts the topic as a shadow topic in each peer, pulls its
messages into it at the origin's offsets and timestamps, and removes the shadow topic after a
delete, see [How the link pulls](#how-the-link-pulls). A peer that also reads this cluster's
bucket takes the sealed segments that its shadow topic lacks from there, and the link pulls the
rest, see [Catch up from the origin's bucket](#catch-up-from-the-origins-bucket).

The server fixes `durability` and `consumer_offset_durability` of a `geo_link` topic to
`persisted`, as in every geo mode, and reports them as derived. The link hands over committed
messages only, and with `persisted` a committed message is on disk on a quorum of the nodes, so a
power loss of the whole cluster cannot take back a message that another datacenter already holds.

A cluster needs a `[geo] origin` to take a `geo_link` topic, because the shadow streams of the
other datacenters carry that name. The six durations of a geo topic are accepted. Only
`tombstone_grace` has an effect: it is how long the tombstone of the topic's object stays in
the bucket after a delete. A topic that does not tier has no object there. The topic keeps no
fresh objects and no positions there, and a delete removes its segments as it does for any tiered
topic, without waiting for that grace.
Its consumer positions move over the link instead, see
[Positions of `geo_link` topics](#positions-of-geo_link-topics).

#### How the link pulls

A cluster pulls the `geo_link` topics of each peer that has link settings, and needs a
`[geo] origin` of its own to do so. Each shard pulls the partitions of the linked shadow topics
whose log this node leads, as the primary of the partition that serves its view and applied the
log the view started with. A node that restarts does not pull until its partition rejoins the
current view. The shard looks for these partitions every 500 ms, so a new primary starts to pull
within that time after it applied its view.

1. For each such partition, the shard reads the origin's partition with `FetchMessages`
   (code 109), from the shadow's next offset. One read names up to
   `[geo] link_partitions_per_read` partitions that the same node of the origin leads. The origin
   answers as soon as one of them has a message, or after `[geo] link_read_wait`, with at most
   `link_read_bytes` of messages, and at most `link_partition_read_bytes` of one partition. It
   serves committed messages only, and a `geo_link` topic is `persisted`, so they are on disk on a
   quorum of its nodes.
   The shard keeps up to `[geo] link_reads_in_flight` reads of a partition at the origin at once.
   Each starts where the one before it ends, and the origin answers them in turn, so a message
   that commits while an answer travels to this node finds the next read already waiting.
2. The shard checks the checksums of each batch and appends it whole through the shadow
   partition's own consensus, at the offsets and with the timestamps that the origin gave it. A
   batch that a read cut is joined with its rest from the next read. The partition appends a batch
   only at its next offset, and refuses one that repeats or skips offsets, so a primary that has
   not yet seen its demotion appends nothing twice. Clients cannot send to the shadow topic.
3. A partition goes into the next read as soon as an answer came back, while the shadow partition
   still proposes the batches of that answer, and without waiting for their commit. The shadow
   partition proposes as many batches at a time as its pipeline holds, so a large answer of small
   batches takes several commits to propose. The answers that came back wait until the batches
   before them are proposed, so a partition holds at most `link_reads_in_flight` answers beside the
   one it proposes. Once the batches commit, the shadow topic serves them, and tiers them into this
   cluster's bucket like any tiered topic.

The link reads only while it reaches the cluster that the shadow stream came from: it compares
the `cluster_uid` of that cluster with the one the stream recorded, and drops what a read brought
when the link changed its session during the read. A read that fails waits 50 ms before the next,
doubling up to 5 s. A peer that has `geo_link` topics and no link settings has them adopted, and
nothing pulls them. Once the node runs with link settings for the peer, it pulls them into the
shadow topics it already has.

The gauge `geo_link_pull_state` shows each partition in one state:

- `pulling`: the origin answers the reads.
- `catching_up`: the shadow partition takes the origin's sealed segments from the origin's bucket,
  see [Catch up from the origin's bucket](#catch-up-from-the-origins-bucket).
- `waiting_for_link`: the link, or the origin's partition, does not answer. The shadow keeps
  serving what it holds, and the link reads again after the wait above.
- `origin_lost_tail`: the origin's partition ends below the shadow's end, so the origin lost offsets
  that the shadow holds. The origin answers a read past its end like a read at its end, with
  nothing, so the link finds a lost tail by reading the shadow's last offset whenever a read that
  waited out `link_read_wait` brought nothing, and after the link failed or the origin fenced a
  read whenever the next read brought nothing, also when it returned early with the messages of
  another partition. A partition that holds no message reports its last offset as 0, the same as
  one whose only message, offset 0, retention removed. So when that read of offset 0 finds nothing,
  the link asks the origin where its log ends with `GetPartitionEnd` (406). An origin older than
  that command refuses it, and against such an origin a shadow that holds only offset 0 does not
  report the loss. The shadow is never truncated: it pulls nothing, logs it, and checks again after
  a pause of one second. Each check is a waiting read and then that read of the last offset. It
  pulls again once the origin's log passes the shadow's end. The offsets in between keep what the
  shadow pulled before, which can differ from what the origin wrote at them again. A batch of the
  origin that starts below the shadow's end and reaches past it is skipped, because a partition
  appends whole batches only, and its offsets above the shadow's end count in
  `geo_link_skipped_offsets_total`.
- `fenced`: the origin fenced the last read, because its partition is another incarnation than
  the one the read named. Either the topic was deleted and created again, and the listing of
  the peer then detaches the old shadow topic and adopts the new one, as
  [Link to a peer](#link-to-a-peer) describes, or the origin node that served the read does not
  know the create of the topic yet. The link reads again after the wait above, and the next
  read that the origin answers ends the state. Each read after a fence asks the other origin
  nodes for the partition's route before the node that fenced it, and passes over a route of
  another incarnation while another node may name the shadow's. A read of the old incarnation
  stays fenced, so the shadow never pulls messages of another history.

An empty shadow partition starts at the first offset that the origin held when the link first
read it, so a shadow of a topic whose retention already removed its first messages starts above
zero. While the origin's partition holds no message, that first read brings nothing, and the link
reads offset 0 alone to learn where the origin's log ends, which is where the shadow starts. When
the origin removes messages that the shadow did not pull yet, also after that first read while the
shadow is still empty, the shadow skips them: it continues at the first offset that the origin
holds. The node that leads the shadow logs the range once the origin proves it gone, and counts
the offsets in `geo_link_skipped_offsets_total` once the first batch there commits, once however
often the link reads them again. A view change that loses the reply of that commit leaves the
offsets uncounted: the batch commits, the node that proposed it does not learn it, and the next
primary reads on past the skip. Only the log then names the range. Those offsets never hold a
message in the shadow. The first batch after the skip starts a new segment and records, under its
checksum, the offset where the skip starts. A restart, a state transfer and a rebuild of the
segment chain take the skip only from a segment that ends just below that offset, so a lost
segment or a segment that lost its last messages stops the partition from loading instead of
passing as a skip. A replica that takes over the pull of a shadow partition that is still empty
starts where its own first read finds the origin's log.

##### Catch up from the origin's bucket

A node that has both a link and the store of a peer, with a `backend` other than `none`, reads
the sealed segments of the peer's `geo_link` topics from the peer's bucket when a shadow partition
falls far behind, so that the origin does not serve the whole backlog over the link. A node with a
link and no store pulls everything over the link, and so does every node for a topic that does not
tier.

1. A read of the link that stops before the origin's end, with more than
   `link_partition_read_bytes` of messages of the size it brought still ahead, says that the
   shadow partition is more than one read behind. Only then does the shard read the manifest of
   the origin's partition from the peer's bucket, at most once per `[geo] manifest_poll_interval`.
   A read that stops a few messages short, as one does when commits overtake it, reads no
   manifest. Until the first answer after the link comes back, the link keeps one read of the
   partition out, so a shadow far behind finds out before the link pulls more.
2. While the shadow's next offset is below the first offset of the newest segment that the
   manifest names, at least one whole sealed segment lies ahead of the shadow in the bucket. The
   shard reads the segment that holds the shadow's next offset, 4 MiB at a time, a batch longer
   than that whole, and appends its batches through the same linked requests as the link: the
   same bytes, offsets and timestamps, each checked against its checksums, each only at the
   shadow's next offset.
3. It takes no batch that ends past the origin's end at the last answer of the link, so the
   bucket never gives the shadow a tail that the origin lost after it uploaded it. Before the
   link answered once, it takes nothing from the bucket, and while the link is down, it takes no
   more than that end.
4. From the newest segment of the manifest on, the link pulls the rest: that segment and what the
   origin did not seal yet.

A segment that starts above the end of the segment before it, and whose object says that it starts
after a gap, starts the shadow's log after a gap as well. A hole that nothing marks, offsets below
the first segment of the manifest, and a partition whose origin lost its tail are left to the
link. A read of the bucket that fails, or that holds batches that do not continue the shadow's
log, leaves the partition to the link for 5 s. The shard reads the peer's bucket through the
peer's own tier service, in its housekeeping class, and only while the node reads the peer's root
as the cluster that the shadow stream came from.

A cluster that recovers the origin asks every node of this cluster where it holds the shadows of
the lost cluster, see [Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks),
and restarts each partition past what the shadow held when it asked. So for 10 minutes after the
last such question, the node takes nothing more of the lost cluster from the bucket into its
shadows. This also holds for a batch read before the question and not yet handed to the shadow,
also one that waits for room in the partition. The link still pulls. Within a minute of the
recovery's end the node reads the root as the successor's, and the shadows follow the successor
from where they end. Only a question about the lost cluster whose log a shadow of the node holds
counts, whichever successor it names, and a user that may poll the shadow topic can ask it, see
`GetShadowPartition` in the binary protocol's commands. A node whose metadata is behind what the
asker's link saw of this cluster refuses the question before it reads it and stops nothing. A
shadow that grows past the cutover meanwhile stops the attempt when the recovery asks again before
its record. A question that starts the 10 minutes while none run logs a warning with the origin,
the lost cluster and the successor that the question names.

The link stores the position of the shadow partition on the origin the same way, whichever way it
took the batches, so the origin's retention moves while the shadow catches up. The batches taken
from the bucket count in `geo_link_bucket_batches_total` and `geo_link_bucket_bytes_total`, and
not in the `geo_link_pulled_*` counters.

##### The position of the link and the retention of the origin

Every `[geo] link_position_interval` at most, the link stores on the origin how far each shadow
partition committed, as the offset of the external group `__link_<origin>` of the origin's
topic, with the `[geo] origin` of the pulling cluster. It creates the group when it is missing.
To an origin node that negotiated client protocol 0.12.8 or later, the request names the
incarnation of the topic that the link pulls, and such a node creates no group on a topic that
took the id of a deleted one in between. It refuses the request with `HistoryUnavailable`, as it
fences the reads of the link on that topic, and the link takes it for a refusal as described
below. An older node would commit the incarnation unchecked, so it gets the request without it
and creates the group on the topic that has the id.
A position that did not move is stored again every 30 s, or every `link_position_interval` when
that is longer, so a store that reached the origin late cannot keep the group below the shadow's
position.

Each store names a link generation: the incarnation of the shadow partition, then the view in
which the storing replica leads it. The header of the store holds 32 bits of the incarnation,
and a recovered shadow partition takes one in microseconds, so the store ends with the full
incarnation as well and the origin orders stores by it. The link names the generation only to an
origin node that negotiated client protocol 0.12.8 or later with it. An older node refuses a
store that names a generation, so it gets each store without one or the incarnation after it,
and keeps none. The origin keeps the highest generation with the offset, the incarnation and the
view in the offset file, across restarts and in state transfers. An offset file written before
it held the full incarnation reads as the 32 bits that the header held. It refuses a store that
names a lower one, so a shadow primary that a view change deposed cannot move the position back
with a store it decided before. Such a store that a newer one overtook in the origin's log
commits without effect. A shadow topic adopted again later has a newer incarnation and stores as
before. A shadow whose partitions come back with an older incarnation or lower views, such as
one restored from a backup, is refused until the position is reset, and so is a shadow rolled
back to a build on client protocol 0.12.7 or earlier, whose stores name no generation: delete
the offsets of `__link_<origin of the peer>` on the topic, or the group, as a user that may
manage the topic. The next store of the peer then starts the position over.

The origin refuses a store for other reasons too: when the partition holds as many external group
offsets as `[partition] consumer_offsets_max` allows, when the link's user may not manage the
topic, see [Link to a peer](#link-to-a-peer), or when its partition is another incarnation than
the one that the link pulls. The error says which. For every refusal but a missing group, which
the link creates, the shadow logs a warning with the group and the error when the first store of a
partition is refused and at most every five minutes after, counts each refused store in
`geo_link_refused_position_stores_total`, and doubles the wait between its stores with each
refusal in a row, up to 30 s or `link_position_interval`, whichever is longer. The pulls go on,
but the origin's retention does not wait for the peer on that partition until it takes a store.
A refusal for another incarnation is the exception: the origin fences the reads of the link on
that topic too, and the pull of the old topic stops once the listing of the peer detaches it,
see `fenced` in [How the link pulls](#how-the-link-pulls).

The origin's retention never removes a message above the lowest offset that such a group
stored, so a peer that lags or is down holds the origin's retention, beside the consumers of the
origin itself. A group holds nothing until its first store. A shadow partition that holds nothing
yet stores the offset 18446744073709551615, the largest 64-bit value, which stands one below offset
0, from the first store after it is adopted: it holds every message of the origin's partition, so
a link that drops before the first pull commits loses nothing within the cap below. Its first
commit replaces it with the last offset it pulled. Every group whose name starts with
`__link_` counts as one of these, and the positions that move over the link never carry them. A
client that joins such a group, or commits through it, stores consumer group offsets, which are
kept apart from the external offsets and hold nothing.

Only the group of a peer that the origin names in its `[[geo.peers]]`, with a link or not,
holds anything. The group of any other origin is kept and holds nothing.

A peer pulls on its own link settings, so the origin may have none for it. For a recovery of the
origin from its bucket to ask every peer whose shadow can hold its tail, see
[Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks), the origin's
metadata primary records each peer whose group a `geo_link` topic that tiers holds, within about
a second of the group's creation, as an empty object
`<prefix>/meta/pullers/<stream_id>-<topic_id>-<created_revision>/<origin of the peer>`. A group
named for this cluster's own origin, or for a name that no origin can have, records nothing. The
key is the whole record. The sweep of the topic objects, once a minute, lists the records and
stores again each one that a group names and the bucket lost. A record stays when the group is
deleted, and goes with the topic's other objects once its tombstone grace ends, so a peer that
pulls the topic no more stays recorded, see
[Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks) for when to
delete it. A peer creates its group with its first store of a position, within about a second of
the first batch that its shadow commits, so a loss of every disk of the origin within that time
and the next pass leaves the peer unrecorded. A peer whose link account may only read the
topic creates no group, see [Link to a peer](#link-to-a-peer), so nothing records it.

On a `geo_link` topic the prefix is reserved: creating or deleting a group whose name starts with
`__link_`, and storing or deleting its offsets, takes the permission that deletes the topic's
segments, `manage_topic` on the topic or a manage grant that covers it. A user that may only read
the topic can neither pin its retention with a group of its own nor release the hold of a peer.

A hold is capped by two settings of the origin. Every node reads them, so give them the same values
on every node:

- `[geo] link_hold_max_age`, 7 days by default: the hold keeps a segment at most this long past
  the topic's `message_expiry`. It does not bound a topic that never expires.
- `[geo] link_hold_max_size`, unlimited by default: each partition keeps at most this many bytes
  past its share of `max_topic_size`. It does not bound a topic without a `max_topic_size`.

On each pass the primary judges the retention three times, over the same segments and with the
same barrier of the origin's own consumers: with the topic's limits and no hold, at the lowest
held offset, and with the limits widened by the cap and no hold. Retention removes up to the
second, never below the third and never past the first. A topic with neither an expiry nor a size
limit removes nothing, as before. A peer that stays away longer than the cap loses what it did
not pull: the origin warns once per partition, and the peer continues above the gap when it
returns, counting the missing offsets in `geo_link_skipped_offsets_total`, see
[How the link pulls](#how-the-link-pulls). The gauge `geo_link_hold_bytes` shows what each hold
keeps past the topic's own retention.

The primary judges the holds from its own copy of the partition, and a committed truncation does
not say which view asked for it. A primary cut off from its backups, or one whose truncation was
on its way when the peer stored its first position, can so commit a truncation past a hold. So a
replica of a `geo_link` partition on a node that names peers removes nothing past a trim that the
partition's own log commits, even before its copy of the metadata has a link group. On every pass
that enforces a truncation, the primary of the current view commits how far it may go while the
holds it applied stand, up to the cap judged with its own clock, and ends the trim at the last
sealed segment that may leave. It sends no trim while another waits to commit, or while a store
of a held position waits in its pipeline. The log orders that trim after every position the peers
stored before it. No replica removes a held segment, whether it applied the hold yet or not, and
a deposed primary commits no trim at all. When it removes the segments, each replica also keeps
every segment that holds an offset above the holds that it applied, up to the same cap judged
with its own clock, and stops at any position of a group newer than the link groups it knew when
the removal started. A sealed segment that ends at a held position, or below it, can go, because
the peer committed all of it. A client's `DeleteSegments` on the topic takes the same steps, so a
hold within the cap keeps back the segments it names, as the origin's own consumers do. A
truncation held back this way stays pending and goes ahead once the hold moves or passes the cap.

While a peer is down:

- The origin keeps every segment that holds an offset above the lowest held one, past
  `message_expiry` and past `max_topic_size`, up to the cap.
- With `tiered_storage` those segments are in the origin's bucket, and its local disk stays
  bounded: `local_retention_age` and `local_retention_size` still move the uploaded segments off.
- Without `tiered_storage` they are on the local disk of each replica. Size the disks for what a
  peer can miss within `link_hold_max_age`, or set `link_hold_max_size`.

To release the hold of a peer that is gone for good before the cap does, remove it from the
origin's peers and restart the origin's nodes, or stop it pulling and delete the consumer group
`__link_<origin of the peer>` from each `geo_link` topic of the origin, as a user that may manage
the topic. A peer that still pulls creates the group again on its next store, from its own
position. The origin's retention then removes what expired at its next pass.

##### Retention of a linked shadow topic

A linked shadow topic keeps the `message_expiry` and `max_topic_size` that the origin's topic had
when it was adopted, which a geo topic cannot change. Where it tiers, it does so into this
cluster's bucket with the local retention of this cluster. Expiry counts from the timestamps that the origin gave the
messages, so a shadow removes a message about when the origin does, and a message pulled late
lives only for what is left of its time. The shadow holds its own copy: it serves what it pulled
without the origin's bucket or the link, and keeps it after the origin removed it.

### The `geo_tiered` mode

A topic in the `geo_tiered` mode writes like a normal topic: a send commits through replication
and never waits for an upload. The long-term rewrite then writes the committed messages into
long-term segments in the bucket, at the latest `long_term_rewrite_max_interval` after the last
rewrite, and the partition manifest lists them. Peers read only those segments, so they see a
message once its rewrite is published, not at its commit. The topic keeps `tiered_storage` off.
Its durabilities are `persisted`, as in every geo mode: until the rewrite uploads a message, the
cluster's local log is its only copy, see [Create a geo topic](#create-a-geo-topic).

The partition keeps its local segments until the rewrite covers them. Past that point
`local_retention_age` and `local_retention_size` remove whole local segments, as on a tiered
topic, and a poll below what the disk holds reads the long-term segments from the bucket. A
segment above the rewrite is never removed. The same limits apply to a topic in the `geo` mode,
whose local segments the rewrite covers in the same way.

The partition's manifest also says that the partition may hold messages that only the local
disks hold, which an [origin recovery](#recover-an-origin-that-lost-its-disks) cannot bring
back. The leader stores a manifest that says so at once when it starts to lead the partition,
in a new topic, after a restart or after a change of leader, and when the partition takes the
`geo_tiered` mode, without waiting for the 1 s between two stores of the manifest. Sends do not
wait for that store: a `geo_tiered` partition never waits on the bucket to take a send. Each put
of the manifest replaces only the manifest the leader last read or stored, so a late put of a
former leader never replaces a newer one. A leader whose put finds a manifest of a later view of
the partition was deposed and stores none in its view.

```bash
iggy topic create my-stream orders 3 none --set topic_type=geo --set geo_mode=geo_tiered
```

#### Switch between `geo` and `geo_tiered`

A topic update switches a live geo topic between the two modes:

```bash
iggy topic update my-stream orders --set geo_mode=geo_tiered
iggy topic update my-stream orders --set geo_mode=geo
```

The switch is one metadata operation, and the update returns once it commits. Each node then
applies the mode to the partitions it holds in its next reconciler pass, which a commit starts
at once and which runs at the latest after `[sharding] reconcile_periodic_interval` (1 s by
default). Until the leader of a partition applies it, that partition writes its sends in the
old mode: a send that the client makes right after a switch to `geo` can still commit as a
`geo_tiered` send, without an upload first, and one made right after a switch to `geo_tiered`
can still go through the store. The node logs `geo topic partition writes its next sends in its
new mode`, with the `stream_id`, `topic_id`, `partition_id` and `geo_mode`, when a partition it
holds takes the mode. From the line on the partition's leader on, every send of that partition
is written in the new mode.

Sends already on their way finish in the mode they started in, and a send never overtakes an
earlier one of its partition: a send that arrives while sends of the old mode are unanswered
waits for them. After a switch to `geo`, the leader holds the sends of a partition until the
long-term rewrite has stored every batch the partition wrote in the `geo_tiered` mode and the
leader has stored a manifest that lists them. It starts that rewrite at once, so the wait is
about one rewrite and one store of the manifest, a second or two. A new leader of a partition
that still holds such a batch, after a restart or a change of leader, holds them the same way
until its first store of the manifest, which it makes at once. A held send is refused as
`TransientNotAccepted` (58), and producers send it again, for one of three reasons: it was held
for 10 s, as while the bucket does not answer; holding it would take the held sends of its
partition past their share, `[tiered_storage] fresh_partition_pending_bytes`; or holding it
would take the sends that wait on the shard past its cap,
`[tiered_storage] fresh_pending_bytes`. The later sends of that partition held behind it are
refused with it in the same step, so none commits ahead of the one sent again. When the
partition stops placing, as after a switch back to `geo_tiered`, or stops being led here, its
held sends are refused at once that way. A partition is then never placed above a batch that no
stored manifest lists, so an origin recovery brings back each proven message. The manifest that
lists the last of those batches is the first one that no longer says the partition may hold
messages only the local disks hold. After a switch to `geo_tiered`, the leader stores a manifest
that says so again at once, as [The `geo_tiered` mode](#the-geo_tiered-mode) describes, and
takes sends without waiting for it. Messages stay where they were written: the partition holds
both kinds, every read serves them in offset order, and the long-term rewrite takes both. A node
that restarts or a primary that changes during the switch reads the committed mode and goes on
with it.

After an origin recovery, that wait can be open-ended. The recovery can leave an adopted long-term
segment under the key the partition's whole tail would take, and the rewrite then stores no segment
while the only batch above the floor makes that key: it waits for a later batch to end the segment
past the adopted key, and a partition held behind its whole tail commits none, so its sends go on
being refused. Switch the topic back to `geo_tiered` to clear it. That mode takes the next send
whole, without a hold, so the rewrite ends its segment past the adopted key and stores it, and the
topic can be set to `geo` again.

A change of the partition's view, or of its configuration as at the cut of a move, refuses with
`TransientNotAccepted` (58) every send that came before it and still waits on the shard, even
when this node leads the partition again: another leader may have committed later sends of the
same producer in between. A held send is refused at once. A staged send, one that waits for the
upload of its fresh object, is refused at the first of these: the next tick of the shard, which
comes every 10 ms on a shard that keeps up, the end of the upload, or the next send of the
partition. An upload that started goes on, and the sweep deletes the object later if no batch
needs it. A send that comes while this node changes the view of the partition, even to one it
will lead, waits for nothing and is refused at once.

A switch leaves the durabilities alone: every geo mode is `persisted`, so the topic stays
`persisted` in both directions. The server refuses a switch into or out of `geo_link`, and any
change between a geo topic and a normal one.

### What a create refuses

| Request                                                                              | Answer                        |
| ------------------------------------------------------------------------------------ | ----------------------------- |
| `geo_mode` `geo` or `geo_tiered` while a node does not pass the store identity check | `FeatureUnavailable` (5)      |
| `tiered_storage=true` in the `geo_link` mode while a node does not pass that check   | `FeatureUnavailable` (5)      |
| `geo_mode=geo_link` in a cluster that sets no `[geo] origin`                         | `InvalidConfiguration` (2)    |
| A geo topic in a stream that has an encryption key                                   | `FeatureUnavailable` (5)      |
| `geo_mode` on a normal topic                                                         | `InvalidOptionValue` (4042)   |
| A duration of a geo topic on a normal topic                                          | `InvalidOptionValue` (4042)   |
| `partition_resize_policy=grow_only` on a normal topic                                | `InvalidOptionValue` (4042)   |
| `tiered_storage=true` on a geo topic in the `geo` or `geo_tiered` mode               | `InvalidOptionValue` (4042)   |
| `partition_resize_policy` other than `grow_only` on a geo topic                      | `InvalidOptionValue` (4042)   |
| A `durability` or `consumer_offset_durability` that is not valid                     | `InvalidOptionValue` (4042)   |
| Any topic create in a shadow stream                                                  | `ShadowStreamReadOnly` (1021) |

After the create, the topic refuses changes, all but a change of its durations, of its
`read_cache_size` and `read_ahead`, of its local retention, of its mode between `geo` and
`geo_tiered`, turning on `tiered_storage` in the `geo_link` mode, and new partitions:

| Request on a geo topic                                                      | Answer                           |
| --------------------------------------------------------------------------- | -------------------------------- |
| An update of its name, or of an option that the text above does not name    | `OptionNotUpdatable` (4103)      |
| A reset of a duration, a read cache key or its mode                         | `OptionNotResettable` (4104)     |
| A switch into or out of `geo_link`                                          | `InvalidOptionValue` (4042)      |
| Deleting partitions                                                         | `PartitionResizeDisabled` (2023) |

A `FeatureUnavailable` from a cluster that is not ready is worth retrying while its nodes pass
their store identity checks. `object_store_identity_verified` shows when each node does.

### Durations of a geo topic

A geo topic can set its own value for six server settings. Each one overrides the setting of the
same name for this topic, on every node of the cluster. For a duration that the topic does not
set, each node applies its own setting.

| Topic option                      | Overrides                                | Bounds                         |
| --------------------------------- | ---------------------------------------- | ------------------------------ |
| `fresh_upload_interval`           | `[tiered_storage] fresh_upload_interval` | `0` to `10 s`                  |
| `consumer_offset_upload_interval` | `[geo] consumer_offset_upload_interval`  | `0` or `disabled`, up to `1 s` |
| `positions_publish_interval`      | `[geo] positions_publish_interval`       | longer than `0`                |
| `tombstone_grace`                 | `[geo] tombstone_grace`                  | longer than `0`                |
| `positions_resume_timeout`        | `[geo] positions_resume_timeout`         | `0` or longer                  |
| `long_term_rewrite_max_interval`  | `[geo] long_term_rewrite_max_interval`   | at least `1 s`                 |

A value is a number of microseconds or a duration like `50 ms`. The meaning of each one is in
[Tunables](#tunables).

- Set durations when creating the topic or update them later. Sends and offset stores use new upload intervals immediately. A rewrite takes a new ceiling on its next pass. A publish interval applies from the next full round, within the node's `positions_publish_interval`. Changes to `positions_resume_timeout` affect the startup wait for polls and offset reads at the next node start. A crowded partition waiting for peer views uses the new timeout on its next pass.
- An update cannot reset a duration to the node's setting. To follow the node again, set the
  node's value.
- A normal topic refuses them. A shadow topic has none: its cluster applies its own settings,
  because the durations of a topic do not go to other datacenters.
- The topic's object records its `tombstone_grace`, so the grace still applies after the delete,
  when the topic is gone from metadata.

One fresh object carries the sends of every partition that a shard leads, of all its topics. So
the `fresh_upload_interval` of a topic is the longest time that its sends wait for an upload to
start, not a pace of their own. A shard uploads at the shortest interval among the sends that it
holds. When it holds sends of a topic with a short interval, the sends of a topic with a long
interval go with those uploads. They are answered sooner than their interval asks, and save no
requests on that shard.

With the CLI:

```sh
iggy topic create orders payments 3 none 7days --set topic_type=geo \
  --set fresh_upload_interval=50ms --set tombstone_grace=6h
iggy topic update orders payments --set consumer_offset_upload_interval=200ms
```

`iggy topic get` shows the durations that the topic sets. Every SDK has typed fields for them in
its topic create options, its topic update and its topic read model.

A geo topic can also set `read_cache_size` and `read_ahead`, as any topic can. They override the
`[tiered_storage]` settings of the same name for the reads of the topic that go to the bucket:
long-term segments, and fresh objects that the shard does not hold. `read_cache_size` is shared
evenly between the topic's partitions, and each share is a limit within the read cache of the
shard, not a reservation. `0` keeps nothing that those reads fetch, and turns readahead off. The
fresh objects that a shard uploaded stay in memory for the polls at the tail whatever the topic
sets. An update can change both and cannot reset them. See [tiered
storage](../README.md#tiered-storage) in the server README.

The topic's object carries both keys, so each shadow topic of the topic in another datacenter
reads with the same values: it takes them at its adoption, and follows each update. A key that
the geo topic does not set is unset on the shadow topic too, and the nodes that hold the shadow
apply their own settings. The values are kept as the origin set them, also when they do not fit
the nodes of the other cluster: a share of `read_cache_size` below 8 blocks of a node's
`read_cache_block_size` keeps nothing on that node, which logs it once for each such partition,
and a partition reads ahead at most an eighth of its share. A client cannot set them on a shadow
topic. An update typically reaches the shadow topics within about 35 seconds, and later while
earlier shadow operations are queued, see [Delays](#delays). After a recovery of the origin, a
shadow topic follows the successor's updates. While the origin's bucket does not answer, and after
its origin retired, a shadow topic keeps the last values it took.

### Add partitions

A geo topic has the `partition_resize_policy` `grow_only`, which a create cannot change. Add
partitions as to any topic, with `create_partitions` in an SDK, `iggy partition create` or a
Kafka `CreatePartitions`. A delete of partitions is refused with `PartitionResizeDisabled` (2023).

```sh
iggy partition create orders payments 2
```

- Each new partition takes sends once the topic's object counts it, within about two seconds.
  Until then it refuses sends with `TransientNotAccepted` (58), which the SDKs retry.
- The metadata primary stores the topic's object with the new count once the new partitions
  commit. Each peer then adds the same partitions, with the same ids, to its shadow topic,
  within about the time an adoption takes. A new partition of a shadow topic reads as empty
  until its origin publishes its first manifest.
- Existing messages stay where they are. A key that is hashed to a partition can map to
  another partition after the growth, so the messages of one key end up in two partitions, each
  in order. Readers that need one order per key must read both.
- `max_topic_size` stays the topic's limit, so each partition's share of it shrinks.
- Consumer groups take the new partitions as on a normal topic, in the origin and on the
  shadow topics. A new partition has no group position until a group commits on it in some
  datacenter. A position that arrives from another datacenter before this cluster holds the
  partition applies once it does.
- The growth of each datacenter's geo topic is its own: the geo topics of the same name in
  other datacenters keep their counts.
- A shadow topic never loses a partition. When the object of its origin counts fewer
  partitions than the shadow topic holds, the metadata primary logs a warning once and keeps
  them.

#### Add partitions to a `geo_link` topic

A topic in the `geo_link` mode grows the same way, with the same policy and the same refusals.
What differs:

- A new partition takes sends as soon as it commits. Like every send of the mode, it never
  waits for the topic's object in the bucket.
- A peer with a link learns the new count from its next listing of the link, within 5 seconds,
  and adds the same partitions, with the same ids, to its shadow topic. A peer without link
  settings learns it from the topic's object in the bucket, as for a topic in the `geo` mode.
  Both routes plan the same growth. A peer that has both takes the growth of its linked shadow
  topics from the link alone.
- Every partition of a geo topic, in any mode, carries the incarnation of its topic, the
  revision the topic was created at, including the partitions added later. The link reads each
  new partition, and stores its position there, under the same incarnation as the others, so a
  growth fences no partition of a linked shadow topic.
- The link pulls a new partition as it pulls the others, from the first offset that the origin
  still holds. The consumer positions of the new partition move over the link once both clusters
  hold it.
- The group `__link_<origin>` holds the origin's retention of a new partition from the first
  position that the peer stores there, which it does once the shadow partition is adopted, before
  it pulled anything. Until then the retention of the origin does not wait for that peer on the
  new partition.

### What happens after a create

1. The metadata primary stores the topic's object,
   `<prefix>/meta/topics/<stream_id>/<topic_id>/<created_revision>`, within about a second.
2. The primary of each partition reads that object back before it takes messages. Until then the
   partition refuses sends with `TransientNotAccepted` (58), which the SDKs retry, and logs one
   warning.
3. The metadata primary of each peer lists the topic objects of this cluster every 5 seconds. It
   adopts the new topic into the shadow stream `__shadow_<origin>_<stream>`, with the same topic
   id, topic name and partition ids, and the `read_cache_size` and `read_ahead` that the topic
   sets.

## Produce and consume

### Producers

A producer writes to the geo topic of the cluster it is connected to. The server has no notion
of a producer's home datacenter: a message belongs to the log of the cluster that accepted it.

The producer is acknowledged after its messages are stored in the bucket and the placed batch
commits. When the bucket does not answer, a send is answered with `TransientNotAccepted` (58),
which the SDKs retry, after at most 3 attempts at the upload within 10 seconds. A shard also
answers 58 while it holds `fresh_pending_bytes` (32 MiB by default) of sends that wait for the
bucket or for their partition, sends held after a switch of `geo_mode` included, or
`fresh_partition_pending_bytes` (8 MiB by default) of the sends of one partition.
[Tunables](#tunables) says when to raise them. When the messages a partition committed and no
long-term segment holds yet pass `long_term_backlog_limit`, its sends are slowed: each waits 10 ms
to 250 ms before the shard takes it. A `geo` partition is never refused for it. A `geo_tiered`
partition keeps those messages on its local disk until the rewrite publishes them, so past twice
the limit its sends are answered with 58 until the rewrite catches up, for example once the
bucket answers again. A send that waits for its delay is checked again when the wait ends: past
twice the limit it is answered with 58, and so is every later send of its partition that waits
behind it, so none commits ahead of the one sent again.

A send to a shadow topic returns `ShadowStreamReadOnly` (1021). No SDK retries it, since a
shadow topic never takes a send.

### Consumers

A consumer connects to the cluster of its own datacenter, and reads:

- the geo topic, for the messages written in this datacenter, for example `orders/payments`;
- the shadow topic of each peer, for the messages written there, for example
  `__shadow_dc-b_orders/payments` in `dc-a`.

A client recognizes a shadow stream by the read-only key `shadow_origin`, which names the origin.
A stream read reports it, alone or in a listing, and no other stream carries it. Every SDK has a
typed getter for it, and for the `topic_type` and `geo_mode` of a topic. A shadow topic reads as a
geo topic with the `geo_mode` of its origin, although this cluster stores it as a normal topic and
runs none of a geo topic's write path for it. In every mode it reads as `persisted` for its
messages and its consumer offsets, and its partitions run with both. The CLI shows the origin in
`iggy stream list`, and the type, the mode and the origin in `iggy topic get`.

A shadow topic is read like any other topic, by stream name and topic name or id. It has the
topic id and the partition ids of its origin's topic, and it is built to serve the origin's
offsets.

A shadow topic reads long-term segments from the origin's bucket. A message becomes available after the origin publishes it. See [Delays](#delays).

After a restart, a non-linked shadow partition can return `TransientNotAccepted` (58) until it replays the peer manifest that covers its last durable offset. Retry the poll. If your stored position is ahead of the available messages, wait for the shadow partition to catch up. Only [recovery of an origin that lost its disks](#recover-an-origin-that-lost-its-disks) can move the position back when the messages it passed are gone.

The Rust SDK reads the topic and its shadow topics as one consumer. Add `with_shadows()` to the
builder of a consumer group:

```rust
let mut consumer = client
    .consumer_group("billing", "orders", "payments")?
    .with_shadows()
    .build();
consumer.init().await?;
let mut outcome = Ok(());
while let Some(received) = consumer.next().await {
    // The consumer reads on after an error of one topic.
    let Ok(received) = received else { continue };
    // received.origin tells where the message was written.
    if let Err(error) = consumer.commit(received.checkpoint()).await {
        outcome = Err(error);
        break;
    }
}
consumer.shutdown().await?;
outcome?;
```

- The consumer reads `orders/payments` and the topic `payments` of each shadow stream of
  `orders`, such as `__shadow_dc-b_orders`. It finds them by `shadow_origin` and by name. It lists
  the streams again every `discovery_interval`, 5 seconds by default, so it starts to read a
  shadow topic that appears later without a restart, and stops reading one that is gone, such as
  the shadow of a retired origin.
- Each message tells where it was written: in the origin that the `shadow_origin` of its shadow
  stream names, or in this datacenter. A client cannot read the origin of the cluster it is
  connected to, so a message of the topic in this cluster is marked local, with no origin name.
- Order holds within one origin and partition only. Nothing orders the messages of two origins.
- Messages of a shadow topic arrive seconds after those of the topic in this cluster, see
  [Delays](#delays). A topic that is slow or has no messages does not hold back the others.
  The joins of the shadow topics share the requests of the client, so a slow join can delay
  the other joins, but not the topics already read.
- `sources` chooses the topics: `GeoSources::Both`, the default, `GeoSources::LocalOnly` or
  `GeoSources::ShadowsOnly`.
- The consumer finds only the shadow streams that the user may read, because a list of the streams
  holds no other stream. A shadow topic that the consumer cannot open is reported once, and the
  other topics are read on. The geo consumers of one client share a listing of the streams that
  is younger than half their `discovery_interval`.
- `init()` refuses HTTP, which cannot join a consumer group, and, when the consumer reads the
  topic in this cluster, a topic that is not a geo topic or a stream that is a shadow stream.

The Java SDK has the same consumer: `withShadows()` on the reader builder of a consumer group
builds an `IggyGeoConsumer`, with `sources(GeoSources)` and `discoveryInterval(Duration)`:

```java
IggyGeoConsumer consumer = client.reader(StreamId.of("orders"), TopicId.of("payments"),
                Consumer.group(ConsumerId.of("billing")))
        .withShadows()
        .build()
        .get();
// next() fails with a GeoReadException for an error of one topic, and the consumer reads on.
GeoReceivedMessage received = consumer.next().get();
consumer.commit(received.checkpoint()).get();
consumer.shutdown().get();
```

The other SDKs have it too, with the same sources and discovery interval:

| SDK | Geo consumer | Documentation |
| --- | --- | --- |
| Python | `client.geo_consumer_group(...)` | [Python](../../../docs/sdk/python/intro.mdx) |
| C++ | `client.GeoGroupConsumer(...)` | [C++](../../../docs/sdk/cpp/intro.mdx) |
| PHP | `$client->geoConsumerGroup(...)` | [PHP](../../../docs/sdk/php/intro.mdx) |
| Go | `reader.NewIggyGeoConsumer(...)` | [Go](../../../docs/sdk/go/intro.mdx) |
| C# | `IggyConsumerBuilder.WithShadows()` | [C#](../../../docs/sdk/csharp/high-level-sdk.mdx) |
| Node.js | `client.geoConsumerGroup(...)` | [Node.js](../../../docs/sdk/node/intro.mdx) |
| Swift | `client.geoConsumerGroup(...)` | [Swift](../../../docs/sdk/swift/intro.mdx) |

The Flink source of the Java connector reads them as one source with `withShadows()`. It
finds the shadow topics by the same rules, assigns their partitions as Flink splits, and stores
each topic's group offsets when a checkpoint completes. See the
[connector README](../../../foreign/java/external-processors/iggy-connector-flink/iggy-connector-library/README.md#geo-topics-and-shadow-topics).
In Flink SQL, an `iggy` table with `'shadows' = 'true'` reads them the same
way, and its `origin` metadata column names the origin of each row, NULL for
the topic in this cluster. See
[Flink SQL and the Table API](../../../foreign/java/external-processors/iggy-connector-flink/iggy-connector-library/README.md#flink-sql-and-the-table-api).

#### How fast a shadow topic reads

Without `keep_copy`, a poll of a shadow topic whose bytes are not in the read cache of the shard
waits for the peer's bucket in another region. What bounds its consumers is then how many bytes
wait for that bucket at once:

- **Bytes per fetch.** The Rust SDK keeps one fetch in flight for each partition, so a partition
  reads one fetch per answer of the server. A fetch ends at `count` messages or at `max_bytes`,
  whichever comes first. The partitions of one fetch share both, and `max_bytes` also counts the
  framing of the records. The SDK asks for 1000 messages and 1 MiB by default. With messages of
  13.5 KB, a fetch of one partition then ends at 1 MiB. With a `count` of 100 and a `max_bytes` of
  2 MiB, which fits all 100 records and their framing, it ends at 1.35 MB. Raise both for a
  consumer that has to catch up on a few partitions.
- **Reads at once on a shard.** Each read reserves three times the bytes that its poll can
  return, and at least 3 MiB, out of `[sharding] deferred_poll_max_inflight_bytes` (64 MiB by
  default), until the bucket answers. One read reserves at most `deferred_poll_max_read_bytes`
  (16 MiB by default). All topics of the shard share these bytes, so slow reads of a shadow topic
  also hold back the topic in this cluster. `deferred_poll_read_waits_total` counts the reads that
  waited for room, and `deferred_poll_inflight_bytes` stays near the limit while they do. Raise
  the limit when the counter grows and consumers fall behind. Each shard can then hold that much
  more memory.
- **Readahead.** A reader in order finds the next bytes fetched already, up to the topic's
  `read_ahead`. The fetches of readahead take `[tiered_storage.jobs] speculative_fetches` slots
  on each shard, counted for each bucket. Raise it when a shard reads many shadow partitions and
  `remote_read_demand_bytes_total` grows faster than `remote_read_ahead_bytes_total`.

With `keep_copy`, polls read this cluster's bucket instead, see [Keep a copy of a
peer](#keep-a-copy-of-a-peer).

### Consumer groups and positions

- The topic and each shadow topic are separate topics, so a consumer group keeps one position per
  log in each cluster.
- A group is known across datacenters by its name on the topic. The group `billing` of
  `orders/payments` in `dc-a` and the group `billing` of `__shadow_dc-a_orders/payments` in
  `dc-b` read the same log, and share one position on each of its partitions. So do the group
  `billing` of `__shadow_dc-b_orders/payments` in `dc-a` and the group `billing` of
  `orders/payments` in `dc-b`.
- A group that stores its offset itself, with `StoreConsumerOffset`, gets the answer only once
  the node's bucket holds the position it stored. So an acknowledged store survives a datacenter
  that fails right after it. The SDKs' manual commits send this request, and so do their
  client-side automatic commits. The stores of one log that arrive while a put of its positions
  runs, or within `[geo] consumer_offset_upload_interval` (50 ms by default) of the start of the
  last one, share the next put.
- A poll that commits on read (`auto_commit`, `CommitPolicy::OnRead` in the Rust SDK) is
  committed by the server and answered at once. Its offset reaches the bucket with the next
  store of the node's positions, at most `[geo] positions_publish_interval` (1 s by default)
  later, so a failover can read again what such a group consumed in that time. If the
  partition's position table is full and excludes the group, `auto_commit` still advances the
  local offset without publishing it to the bucket, so a failover can replay more messages than
  one publish interval.
- Each cluster takes the positions that the other clusters store in their buckets when they are
  higher, within `[geo] positions_poll_interval` (1 s by default) of their store. A group that
  moves to another datacenter resumes from where it stopped: see [Failover and
  failback](#failover-and-failback).
- The node that leads a partition stores its positions, as it uploads its messages. Groups
  commit at the leader, and the other replicas hold the same positions. A node that stops leading
  a partition but still follows it refreshes that partition in its object when a holder advances
  to a higher reset or leaves the table, without rewriting the object on normal forward offset
  advances, and the new leader stores the partition at its first round. A node drops partitions
  it no longer hosts from its object (and deletes the object once none remain), ignores objects
  of replicas outside a partition's replica set when checking its own bucket, and deletes objects
  left behind by departed replicas. The other clusters take the highest position across the
  nodes, so older ones do not win.
- A node replaces only the object that it stored last. When a put that it gave up on reaches the
  bucket late, the bucket refuses it, so an older position never replaces an acknowledged one.
- A position is a reset counter and an offset. Of two positions the one with the higher reset
  wins, and within one reset the higher offset. A group that stores an offset below the one it
  had, a seek backwards, or deletes its offset, counts one reset up, so the other datacenters
  take the move instead of undoing it.
- A position from another datacenter never moves a group that has members in this cluster. The
  consumers that read here decide its position here, and the other datacenters take it once the
  group stops there.
- A position ahead of what this cluster serves is kept. The group's polls wait there until the
  messages arrive, and the position is never moved back. Only the [recovery of an origin that lost
  its disks](#recover-an-origin-that-lost-its-disks) moves one back, when the messages it passed are
  gone.
- A delete of the offset that a group took from another datacenter counts one reset up like any
  other, so it starts over in every datacenter.
- A group created in this cluster after a position for its name arrived starts from that
  position. Its first polls are answered with `TransientNotAccepted` (58), which the SDKs retry,
  until the position is bound to it.
- Deleting a group in one cluster stores a tombstone for its name, which keeps its old position
  from coming back from the other clusters. The other clusters keep their groups of that name.
  The leader of a partition stores the tombstone only once its node's metadata holds the delete.
  A new leader whose metadata has not caught up with the group's creation keeps its position.
- A partition holds the positions of up to 4,096 consumer groups, 4,096 external offsets and 4,096
  plain consumers, those of the other datacenters included. Once a kind holds more than 4,032
  entries, cleanup removes only the excess above the 4,032 floor, dropping tombstones and deleted
  offsets only after both every hosted replica's object in this cluster's own bucket and every
  non-retired peer confirm them: each peer must explicitly publish the holder (active or in its
  bounded list of up to 512 recently forgotten holders per kind) at or above the ended position
  with no node of that peer publishing an older one, and no local replica's bucket object may still
  hold an older one. Publishing bounded forgotten records lets the other datacenter confirm and
  drop the same dead entry even when this datacenter forgets it first. An absent holder, an empty
  listing, or a peer with a short nonempty list that omits the holder still blocks removal. While
  a crowded partition waits for a peer with no kept view yet, folding unknown holders of crowded
  kinds pauses for at most `positions_resume_timeout` before folding them anyway (counted by
  `geo_positions_crowded_wait_timeouts_total`). While a kind is full, an offset store of a new
  consumer that would wait for the bucket is answered with `TooManyConsumerOffsets` (3024), and
  the node logs one warning per partition and consumer kind each time that kind becomes full (so
  two kinds filling together warn twice). The consumers that have a position go on.
- Membership, generations and partition assignments do not move. Consumers join and rebalance in
  the cluster they connect to.
- A consumer that reads the topic with its shadow topics joins an ordinary group of its name on
  each topic. Each topic keeps its own positions, which move between the datacenters as above,
  and the consumer commits each message to the topic it came from. A group that moves to another
  datacenter resumes each log from its own position there.
- Each topic balances its partitions among the members of its group on its own. A member can hold
  partitions of the topic and of shadow topics at once, and two members can hold different totals.
- Grant read permissions on each shadow stream as on any other stream.

#### Positions of `geo_link` topics

The positions of a `geo_link` topic and of its shadow topics follow every rule above, with the
link in place of the buckets. They are the same positions, merged and taken the same way, so a
group that moves between datacenters resumes as it does on a `geo` topic. A position is never
stored in a bucket, and a peer that has only a bucket gets none.

- Each node keeps, in memory, the positions of the partitions of each `geo_link` log that it
  leads, refreshes partitions it stopped leading but still follows when a holder advances to a
  higher reset or leaves, and drops partitions it no longer hosts, as its object in a bucket
  would hold them. It updates them every `[geo] positions_publish_interval`.
- Every `[geo] positions_poll_interval`, shard 0 of each node that leads a partition of a
  `geo_link` topic or of a linked shadow topic asks each peer it has a link to for the positions
  of every such log, on every node of the peer, and takes the highest of each holder. So
  positions move from the origin to its shadows, from each shadow back to the origin, and
  between two clusters that shadow the same origin, through any link between two of them.
- A node takes nothing from a link that changed its session during the read, and nothing for a
  shadow topic whose stream came from another cluster than the one the link reaches now. A
  detached shadow topic neither gives nor takes positions.
- The groups whose names start with `__link_` belong to the link itself, such as the group that
  holds the retention of a topic for a peer that pulls it. They are never sent or taken.
- A group that stores its offset itself is answered at the commit. The other datacenters ask for
  the positions, so nothing in this cluster can wait until they hold one. A failover can read
  again what a group consumed in the last `positions_publish_interval` plus the peer's
  `positions_poll_interval`.
- After a start, the group polls of a `geo_link` topic or a linked shadow topic wait for the
  positions of every peer this node has a link to and that did not retire, for at most
  `[geo] positions_resume_timeout`. A peer that has a link and no bucket counts, and the bucket of
  a peer counts only for `geo` topics. Until a node has read the positions of its own partitions
  of a log once since it started, it answers the peers' requests for that log with
  `TransientNotAccepted` (58), so they ask again rather than take nothing. It has read them once
  a round found its storage verified and each of its replicas of the log built at the current
  revision of its partition and leading a running view with its commits folded or following one.
  So a replica that boot has not built yet, or that still looks for its view or folds its commits
  after a restart, keeps the answer back, and so does a log that the node's metadata gained while
  the round ran. A replica that recovery refused at the current revision of its partition, or that
  awaits state transfer after losing local data, does not, because it cannot lead until repaired
  and the partition's primary on another node answers for it. A partition that no node of a peer
  answers for keeps its group polls waiting, until the timeout.
- A peer that has no link settings gets no positions of `geo_link` topics. The node that adopted
  shadow topics of such a peer logs it once and counts them in `geo_shadow_topics_unlinked`.

### Plain consumers and Kafka groups

A plain consumer, which reads without a group, carries its positions between datacenters too. So
does a Kafka group that reads through the Kafka gateway. The rules of a group apply, with these
differences:

- A plain consumer is known by its id: the number its client sets, or the hash of its name. The
  same consumer has the same id in every cluster.
- The Kafka gateway keeps the offsets of the Kafka group `billing` as the external offsets of the
  Iggy group `kafka.cg.billing` on the topic. They are known by that name. They are apart from the
  offsets that the Iggy group stores as itself.
- A store of either waits for the bucket, as a group's `StoreConsumerOffset` does. So the gateway
  answers a Kafka `OffsetCommit` once the node's bucket holds the offset. An acknowledged commit
  survives a datacenter that fails right after it.
- The gateway creates the Iggy group at the Kafka group's first commit to a topic. In the other
  datacenter, the gateway's first `OffsetFetch` comes before that commit, so it reads the
  offsets by the group's name.
- After a start, the polls of plain consumers and the gateway's offset reads on geo and shadow
  topics wait for the peers' positions, as group polls do, with `TransientNotAccepted` (58). The
  gateway answers such an `OffsetFetch` with `COORDINATOR_LOAD_IN_PROGRESS` (14), which Kafka
  clients retry.
- With the coordinator log of several gateways, Iggy answers `OffsetFetch` on the partitions of
  geo and shadow topics, because only Iggy holds what another datacenter moved. The log adds its
  commit metadata where it holds the same offset.
- Neither has members in Iggy. So a position from another datacenter moves it at any time, also
  while it reads here. Read a log with one plain consumer or one Kafka group in one datacenter at
  a time. Two datacenters that read one log under one name at once undo each other's moves.

### Duplicates

A send that was not acknowledged can still have committed. A producer that retries it in another
datacenter can write it twice, once in each log. Consumers that must not process it twice
deduplicate on an id of their own, such as the message id that the producer sets.

## Kafka clients

Kafka clients use geo topics through the [Kafka gateway](../../../gateways/kafka/README.md). The
gateway of a datacenter lists the geo topics of that datacenter under their own names. It lists
the shadows of the other datacenters' geo topics under the name of the origin, a dot, and the name
of the topic.

### Create a geo topic with Kafka tools

Create the geo topic in each datacenter that writes, with the topic configuration
`iggy.topic.type=geo`. Use the Kafka Admin client:

```java
try (Admin admin = Admin.create(Map.of("bootstrap.servers", "gateway-dc-a:9092"))) {
    NewTopic orders = new NewTopic("orders", Optional.of(4), Optional.empty())
            .configs(Map.of("iggy.topic.type", "geo"));
    admin.createTopics(List.of(orders)).all().get();
}
```

The test suite runs this code
([`CreateGeoTopic.java`](../../../gateways/kafka/tests/java/CreateGeoTopic.java)).
`kafka-topics.sh --config iggy.topic.type=geo` does not work: the tool refuses a key that Kafka
does not have before it sends the request.

- A topic without this configuration is a normal topic. `DescribeConfigs` shows
  `iggy.topic.type` for each topic. An alter of it is refused.
- A geo topic name is at most 216 bytes, so each datacenter can name its shadow
  `<origin>.<name>`. A longer name answers `INVALID_TOPIC_EXCEPTION` (17).
- A geo topic keeps the configuration it was created with. `DescribeConfigs` shows its
  `retention.ms` and `retention.bytes` as read-only. The gateway refuses a configuration alter
  of it with `INVALID_CONFIG` (40). A `CreatePartitions` adds partitions to it, as on a normal
  topic: see [Add partitions](#add-partitions).
- A cluster takes geo topics only after its store identity check passes. Until then, in a
  cluster without `[geo] origin`, and in an encrypted stream, `CreateTopics` answers
  `POLICY_VIOLATION` (44). A `validate_only` request answers 44 for an encrypted stream too.

### Produce with Kafka clients

A Kafka producer writes to the geo topic of its own datacenter. The gateway answers `acks=1` and
`acks=all` once the node's bucket holds the batch, as Iggy answers its own producers. A producer
with `acks=0` gets no answer, as in Kafka. Idempotent producers work as on a normal topic.

### Shadows for Kafka clients

The gateway of `dc-b` lists the shadow of the geo topic `orders` of `dc-a` as `dc-a.orders`.
MirrorMaker 2 names the topics that it copies from another cluster in the same way.

- A shadow is read-only. A produce to it, a delete of it and a `CreatePartitions` of it answer
  `INVALID_TOPIC_EXCEPTION` (17), as Kafka answers a write to an internal topic. This holds
  after its origin retires too. A configuration alter answers `INVALID_CONFIG` (40).
- A `CreateTopics` of the shadow's name answers `TOPIC_ALREADY_EXISTS` (36). So a tool that
  creates only missing topics takes the shadow. Once `dc-b` holds shadows of `dc-a`, a create of
  `dc-a.<name>` that `dc-a` has no geo topic for answers `INVALID_TOPIC_EXCEPTION` (17).
- A topic that the gateway's topic mapping file maps has a shadow under the Kafka name of that
  topic. Give the gateways of all datacenters the same mapping file. An override that targets a
  shadow lists it under the override's key.
- A shadow takes its name from a local topic or an override of the same name. That topic is
  hidden while the shadow exists. A local topic whose name no shadow takes stays reachable.
- A stream is a shadow only when Iggy reports its `shadow_origin`, whatever its name.
- With `IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED=true`, a client that asks for `dc-a.orders` before
  `dc-b` holds any shadow of `dc-a` creates a local topic of that name. Subscribe with a pattern,
  or wait until the shadow exists.
- A request that may name a shadow answers `NOT_LEADER_OR_FOLLOWER` (6) while a gateway starts,
  until it has read the shadows. Clients retry it.

### Read the messages of every datacenter

A consumer that wants the messages of every datacenter reads the local topic and the shadows.
Subscribe with a pattern that matches all of them, for example `(dc-a\.|dc-b\.)?orders`. The same
pattern works in each datacenter.

- Run one Kafka group in one datacenter at a time. See
  [Plain consumers and Kafka groups](#plain-consumers-and-kafka-groups).
- A log has the same offsets in each datacenter, so the group continues each log from the offset
  that it committed.

To move the group to `dc-b`:

1. Stop the group in `dc-a`, so it commits nothing more.
2. Check that `dc-b` holds its last offsets. `kafka-consumer-groups.sh --describe --group <group>`
   on the gateway of `dc-b` must show each topic, the local one and the shadows, at the offsets
   that the gateway of `dc-a` showed.
3. Start the group in `dc-b`. Where a shadow is behind the committed offset, `Fetch` answers
   `NOT_LEADER_OR_FOLLOWER` (6) until the shadow reaches it, never `OFFSET_OUT_OF_RANGE` (1).

### Move from a merged topic

A team that runs active-active on Kafka often copies the topic of each datacenter into the other
one, with MirrorMaker 2 or a copy job. Its consumers then read one merged topic. With geo topics:

- Producers write to the local geo topic, as before.
- Consumers subscribe with a pattern to the local topic and the shadows, not to a merged topic.
- There is no order between datacenters. A consumer gets each log in order, and no order across
  logs.
- A log has the same offsets in each datacenter. So a group that moves needs no offset
  translation.
- No copy job runs, and no header has to stop a copy from coming back.

## Delays

| From                            | To                                   | How long                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------- | ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Send                            | Committed and acknowledged           | One upload of the fresh object and one commit. A busy shard adds up to `fresh_upload_interval`, 10 ms by default, or the wait for a free upload slot. A partition past `long_term_backlog_limit` adds 10 ms to 250 ms.                                                                                                                                                               |
| Committed                       | Readable in the origin cluster       | At once.                                                                                                                                                                                                                                                                                                                                                                             |
| Committed                       | Published                            | The partition's next rewrite, every 1 s to `[geo] long_term_rewrite_max_interval`, 10 s by default, plus the upload and the commit of the segment. The manifest is stored after the commit, at most once a second: the commits within a second share the next store.                                                                                                                 |
| Published                       | Readable in another datacenter       | Up to `[geo] manifest_poll_interval` (5 s by default) until the peer lists the manifest. The peer then reads and commits it. If the manifest advances the offset, the replica must record it in its local superblock before it serves the new range.                                                                                                                                 |
| Published                       | In the copy of a peer that keeps one | With `keep_copy`, the peer starts the copy when it reads the manifest. It copies the segment within the store or reads it from the origin's bucket and writes it to its own. The copy can delay reads further. See [Keep a copy of a peer](#keep-a-copy-of-a-peer).                                                                                                                  |
| Committed                       | Readable in another datacenter       | The wait for publication plus the delay from publication to the remote read.                                                                                                                                                                                                                                                                                                         |
| Geo topic created               | Shadow topic in each peer            | About a second to store the topic object, then up to 5 s until a peer lists it.                                                                                                                                                                                                                                                                                                      |
| `geo_link` partitions added     | Shadow topic of a peer with a link   | Up to 5 s until the next listing of the link, then the next pass of the peer's planner and one commit in the peer.                                                                                                                                                                                                                                                                   |
| Read cache updated              | Shadow topic reads with it           | Typically about a second to store the topic object again, then up to 30 s until a peer reads it again and up to 5 s until its next pass, then one commit in the peer. Earlier shadow operations queued in the peer can delay it by more passes.                                                                                                                                      |
| Group offset store              | Acknowledged, position in the bucket | One commit of the store, one commit of the fold and one put of the node's object of the log. A put that runs, or one that started less than `[geo] consumer_offset_upload_interval` (50 ms by default) before, delays it to the next put.                                                                                                                                            |
| Poll with `auto_commit`         | Position stored in the bucket        | Up to `[geo] positions_publish_interval` (1 s by default), then a commit and an upload. A full table can leave the offset local. A crowded partition can wait up to `positions_resume_timeout` for missing peer views before publishing a new holder.                                                                                                                                |
| Position stored                 | Taken by another datacenter          | Up to `[geo] positions_poll_interval` (1 s by default), then one read and one commit. A full destination table can block adoption until a slot opens.                                                                                                                                                                                                                                |
| Committed on a `geo_link` topic | Readable in another datacenter       | One read over the link, which the origin answers as soon as the message commits while the shadow partition waits on it, then one commit in that cluster. About the round trip between the datacenters plus two commits. Not measured in this version.                                                                                                                                |
| `geo_link` offset store         | Taken by another datacenter          | Up to `[geo] positions_publish_interval` plus the peer's `[geo] positions_poll_interval`, one request per node and a commit. A full table can block publication or adoption. A crowded partition can wait up to `positions_resume_timeout` for missing peer views.                                                                                                                   |
| Geo topic deleted               | Shadow topic detached in each peer   | The origin sweeps once a minute. A peer rereads known objects every 30 seconds. To detach, it must start another read of the same tombstone at least one minute after the first read completes.                                                                                                                                                                                      |
| Shadow topic detached           | Shadow topic removed                 | The peer counts its own `[geo] tombstone_grace` from the tombstone's timestamp. Complete listings that confirm two minutes of absence can remove the shadow sooner.                                                                                                                                                                                                                  |

A geo topic can override the origin's grace period. See [Durations of a geo topic](#durations-of-a-geo-topic). If the origin removes the tombstone before the confirmation read, two minutes of confirmed absence can remove the attached shadow directly. A failed listing cannot confirm absence. Linked shadows use the local grace period after the link confirms deletion.

Each partition adjusts its rewrite interval between 1 s and `[geo] long_term_rewrite_max_interval`,
10 s by default, toward the interval at which a long-term segment comes out 80% of 64 MiB full. A
segment cut at 64 MiB starts the next rewrite as soon as it commits, so a partition that commits
more than 64 MiB a second rewrites back to back. Its manifest is still stored at most once a second,
with what the long-term log holds then. A change that came within the second is stored once the
second passed, also when nothing follows it. A long-term log that did not change is not stored
again, but for one repeat 2 minutes after a new primary's first store. After a node starts, its
partitions rewrite nothing until the first pass of the segment cleaner, one
`[data_maintenance.messages] interval` after the start, 1 minute by default.

`partition_long_term_rewrite_lag_messages` shows how far publication trails commits on the
origin. It is the most committed messages that one partition of the shard holds and no long-term
segment holds yet.

The manifest is the only source of a shadow partition: it never serves an offset past the end of
the last long-term segment that the manifest it committed lists. The slowest step is the rewrite
interval of a partition with little load. Such a partition waits the longest interval, so a shadow
of it is about `[geo] long_term_rewrite_max_interval` plus `[geo] manifest_poll_interval` behind.
A lower `long_term_rewrite_max_interval` brings messages to the shadow topics sooner. It also leaves
more and smaller long-term segments on quiet partitions: more merge work and more manifest stores,
still at most one store a second per partition. At `1 s` a partition rewrites every second.

In a test with two single-node clusters on one host and an `fs` bucket, with one send every
50 ms for a minute, a consumer of the shadow topic read each message this long after the origin
acknowledged it. At that load each partition rewrites every 10 s, the default longest interval.

| `manifest_poll_interval` | Median | 95th percentile | Longest |
| ------------------------ | ------ | --------------- | ------- |
| `5 s`, the default       | 8.9 s  | 13.4 s          | 14.0 s  |
| `1 s`                    | 6.0 s  | 10.4 s          | 11.0 s  |

## What fails and what is lost

| Event                                                              | Effect                                                                                                                                                                                                                                                                                                                                                                                                        |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| One node of a cluster fails                                        | The partitions elect another primary as for any topic. Nothing is lost.                                                                                                                                                                                                                                                                                                                                       |
| A cluster's bucket does not answer                                 | Its `geo` topics refuse sends with 58. Polls that need bytes from the bucket get 58, which the SDKs retry. A group's own offset store on a geo or shadow topic commits, and is answered with `TransientNotCommitted` (57) after 10 s, which the SDKs send again. Rewrites wait. Peers mark the shadow topics of that origin stale.                                                                            |
| A cluster's bucket does not answer, on a `geo_tiered` topic        | The topic takes sends into its local log, slowed past `long_term_backlog_limit` and refused with 58 past twice it, since no rewrite publishes them. Polls, offsets, rewrites and peers behave as in the row above.                                                                                                                                                                                            |
| A cluster fails and returns, its bucket stays                      | On restart the cluster replays its consensus log, and the rewrite publishes the committed messages it had not published. A geo topic is always `persisted`, in every mode, so it keeps every acknowledged message and offset, and a quorum of its nodes serves it: see [above](#create-a-geo-topic).                                                                                                          |
| A cluster is destroyed with its disks, its bucket stays            | A cluster rebuilt on empty disks takes back its geo topics when an operator asks for it: see [Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks). The published messages come back, and so do the committed ones that self-describing fresh objects prove. The other committed messages are lost.                                                                                 |
| A cluster is destroyed and never returns                           | Its shadow topics in the other clusters stop growing. Retire its origin in each of them: see [Retire an origin](#retire-an-origin). Its shadow topics then expire by their own retention.                                                                                                                                                                                                                     |
| A bucket is lost                                                   | Every message of the geo topics of that cluster is lost, committed or published. This is the reason for the deployment rule.                                                                                                                                                                                                                                                                                  |
| A cluster's bucket refuses reads for good                          | A poll that needs bytes from the bucket gets `TieredReadFailed` (96), which a retry does not change: the bucket denies the read, holds the object in an archive class, or lost it. A poll that reads messages before it, as on a tiered `geo_link` topic, returns them, and the next poll, from that object, gets 96 while it stays unreadable. The sweep keeps each fresh object whose index it cannot read. |
| A peer's bucket does not answer                                    | This cluster keeps the last manifest that each shadow partition committed, removes no shadow topic except those whose grace ended, and sets `geo_shadow_topics_stale` for that origin. Polls of a shadow topic that need bytes from that bucket get 58, which the SDKs retry. Local traffic is not affected.                                                                                                  |
| A live shadow lags past the origin's delete delay                  | A poll returns messages before the gap. A missing first object gives `TransientNotAccepted` (58) and one early listing of that peer stream. If a post-miss listing confirms the committed manifest still names the segment, another miss gives `TieredReadFailed` (96). Missing copies and detached, linked or retired shadows give 96.                                                                       |
| A peer's whole region is down, its bucket too, with `keep_copy`    | The shadow topics of that origin keep serving every segment the copy holds, at the origin's offsets: what the origin published until the outage, less the segments whose copy was still running, which they did not serve before either. The messages the origin did not publish stay in its region. See [Keep a copy of a peer](#keep-a-copy-of-a-peer).                                                     |
| The link to a peer does not answer                                 | The linked shadow topics of that peer keep serving what they pulled and stop growing, and `geo_link_pull_state` shows `waiting_for_link`. The peer keeps every message that they did not pull yet, see [How the link pulls](#how-the-link-pulls). Once the link answers, they pull on from their end.                                                                                                         |
| A peer that has `geo_link` topics is destroyed with its disks      | Its linked shadow topics keep what they pulled. A cluster rebuilt in its place takes the topics back from its bucket and the tail from the fullest shadow, which then follows it: see [Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks). The link refuses a cluster rebuilt without a recovery.                                                                                 |
| A peer's whole region is down, its bucket too, without `keep_copy` | As when the peer's bucket does not answer: the shadow topics of that origin serve none of its messages until its bucket answers again, and `geo_shadow_topics_stale` counts them.                                                                                                                                                                                                                             |
| A peer's object counts fewer partitions than its shadow            | The shadow topic keeps every partition and serves what it holds. The metadata primary logs a warning once. A geo topic never deletes a partition, so only a store changed behind its cluster's back holds such an object.                                                                                                                                                                                     |

What a destroyed cluster loses for certain is what it committed and had not yet proven in a
stored fresh object. `fresh_proof_lag_seconds` shows how far behind the proofs are. A recovery
that adopts the unproven tail brings most of the rest back.

A cluster rebuilt on empty disks gets a new cluster id. Its store identity check then
refuses the old bucket prefix, and its geo topics are refused with `FeatureUnavailable`.
Give it another prefix, empty the old one once nothing needs it, or recover the geo
topics of the lost cluster from it, as the next sections describe.

## Failover and failback

A datacenter that takes over takes over the traffic, not the log. Nothing is promoted and
nothing is restored. The steps below assume `dc-a` fails and `dc-b` stays up, and that both
clusters already have the geo topic `orders/payments`.

### Failover

1. Point the producers of `dc-a` at `dc-b`. They write to `orders/payments` in `dc-b`, which
   appends to the log of `dc-b`. No setting changes in `dc-b`.
2. Let the producers retry in `dc-b` every send that `dc-a` did not acknowledge. Such a send may
   exist in both logs. See [Duplicates](#duplicates).
3. Start the consumers of `dc-a` in `dc-b`, at least `positions_poll_interval` (1 s by default)
   after `dc-a` failed. A group that read `orders/payments` in `dc-a` reads
   `__shadow_dc-a_orders/payments` in `dc-b`, and a group that read `__shadow_dc-b_orders/payments`
   in `dc-a` reads `orders/payments` in `dc-b`. Create the groups in `dc-b` with the same names,
   before or at the failover. Each group resumes from the position that `dc-a` last stored in its
   bucket and `dc-b` took, and skips nothing:
   - a group that stores its offsets itself resumes on the message after its last acknowledged
     store, and reads nothing again that it acknowledged;
   - a group that commits on read reads again at most what it consumed in the last
     `positions_publish_interval` plus `positions_poll_interval` before `dc-a` failed, provided
     neither `dc-a`'s nor `dc-b`'s 4,096-per-kind position table was full and blocked publication
     or adoption for that group.

   `dc-b` takes the positions of `dc-a` only for a group with no members in `dc-b`. A group whose
   consumers start sooner keeps the position `dc-b` took before them, and reads again what came
   after it. Plain consumers and Kafka groups move the same way, by their ids and names. Start
   them in `dc-b` only after they stopped in `dc-a`, see
   [Plain consumers and Kafka groups](#plain-consumers-and-kafka-groups).
4. Consumers in `dc-b` read the messages that `dc-a` published or proved before it failed from
   the shadow topic `__shadow_dc-a_orders/payments`. The messages that `dc-a` acknowledged and did
   not publish stay in the log of `dc-a` until it returns. A group whose position is past what the
   shadow topic serves waits there.

### Planned failover

To move a group with no message read twice:

1. Stop the group's consumers in `dc-a`. A group that stores its offsets itself has every
   acknowledged store in the bucket of `dc-a` already. A group that commits on read has its last
   commit there within `positions_publish_interval`, 1 s by default.
2. Wait until `dc-b` shows the positions, `positions_poll_interval` later:
   `GET /streams/__shadow_dc-a_orders/topics/payments/consumer-offsets?consumer_kind=consumer_group&consumer_id=billing&partition_id=0`
   on a node of `dc-b`, or the SDK's `get_consumer_offset`.
3. Start the consumers in `dc-b`. Each group resumes on the next message.

### Failback

1. Start `dc-a`. It replays its consensus log, and its rewrite publishes the committed messages
   it had not published yet. There is nothing to reconcile: `dc-b` never wrote into the log of
   `dc-a`.
2. Move the producers back to `dc-a`, or leave them in `dc-b`. Either way, each message goes to
   the log of the cluster that accepts it.
3. Move the consumers back to `dc-a`. After it starts, `dc-a` answers the group polls of geo and
   shadow topics with `TransientNotAccepted` (58) until it took the positions of every peer, or
   until `positions_resume_timeout`, 10 s by default, passed. So each group continues from where
   it got to in `dc-b`, and reads the messages that `dc-a` acknowledged before it failed and
   never published once it reaches them. They read the messages written in `dc-b` during the
   outage from the shadow topic `__shadow_dc-b_orders/payments` in `dc-a`.

## Retire an origin

If the datacenter of an origin never returns, retire the origin in each surviving cluster:

```bash
iggy geo retire dc-a
```

Over HTTP, send `POST /geo/origins/dc-a/retire`. The command needs root or the global
`manage_servers` permission. The cluster commits the retirement through its metadata, so every
node keeps it across restarts. A retirement of an origin that is retired already changes nothing.

After the command:

- The nodes send the origin's bucket no request but the reads of polls, and after each start
  one read of its identity object, which the polls wait for. A node serves the polls only when
  that object names a cluster that the retirement recorded, or a successor that recovery records
  prove. They list none of its topic objects, manifests or consumer group positions.
  `geo_peer_retired` is 1 for that origin.
- After a node starts, its group polls wait for the positions of the other peers only.
- The shadow topics of the origin stop growing. A poll reads the messages that the last
  committed manifest lists, from the bucket.
- Each shadow partition drops its oldest segments by the retention of its topic in the origin:
  `message_expiry`, and `max_topic_size` shared between the partitions. The last segment stays.
  The segment cleaner runs this, so `[data_maintenance.messages] cleaner_enabled = false` stops
  it.
- A shadow topic is removed once its `message_expiry` passed since the retirement, and a shadow
  stream once it holds no topic. A topic whose messages never expire stays.
- A user with the permission to delete streams or topics can delete the shadow streams and
  shadow topics of the origin. For any other origin, these deletes stay refused.

A retirement cannot be undone, and it names the origin. A node never reads a peer entry with that
origin name again, whatever its bucket holds. A datacenter that comes back needs another
`[geo] origin`, and the other clusters need a peer entry for that name.

Keep the `[[geo.peers]]` entry of the retired origin while consumers read its shadow topics,
because a node reads the bucket through that entry. Remove the entry after that. Iggy never
writes to or deletes from the bucket of a peer, so cleaning the retired origin's bucket is the job
of the operator. Clean it only after its shadow topics are gone.

## Recover an origin that lost its disks

When every node of a cluster lost its disk and its bucket is intact, a cluster rebuilt on
empty disks can take back the geo topics of the lost one from the bucket. It runs only when
the operator names the lost cluster: without that, a rebuilt cluster refuses the bucket, as
[What fails and what is lost](#what-fails-and-what-is-lost) says.

### What comes back

For each partition of each geo topic that the lost cluster held:

- **The published messages**, from the partition's long-term segments, up to the floor F. Those
  are the segments that its manifest lists, and the ones that the lost cluster stored after that
  manifest and that follow it without a gap. The recovery takes such a segment only when the
  bucket holds its `.log` and its `.index`, its metadata and size match its key, the store keeps a
  checksum of it, and it is newer than the lost cluster's claim of the bucket.
- **The proven messages.** Each fresh object of the self-describing format carries proof
  rows, which bind the batches that committed to their offsets and timestamps. The batches
  that proofs name from F on without a gap come back at exactly those offsets and
  timestamps, up to P.
- **The adopted messages**, unless `recover_unproven = false`. A fresh object also names
  the offsets its writer expected each of its batches to take. The batches that no proof
  names and that follow P without a gap come back at those offsets, up to the cutover Q.
  Of two batches that expect one offset, the one written in the higher consensus view wins,
  then the one of the later writer, then the later object of that writer. A batch that
  loses one offset is dropped whole, and the first offset that no batch expects ends the
  adoption. An adopted batch takes the timestamp of the batch before it plus one, or the
  time its object was written if that is later.

For a partition of a `geo_tiered` topic the same holds, but only the batches that the topic
wrote in the `geo` mode have fresh objects and proofs. What it committed in the `geo_tiered`
mode past the last long-term rewrite lived only on the lost disks, and nothing in the bucket
says how much of it there was. The recovery takes the long-term segments, also those that no
manifest lists yet, and any proven batches that follow them without a gap, and gives the next
message the offset after the cutover.

The recovery flags such a partition with `unuploaded_tail_lost` in its report, and logs a
warning that names the partition. That is every partition of a topic whose object names
`geo_tiered`, and every partition whose last manifest says it may hold messages only its disks
hold. The leader stores a manifest that no longer says so only once the long-term segments it
lists hold every such message, in the `geo` mode. So a partition of a `geo` topic that was
switched from `geo_tiered` and whose rewrite had not yet stored what it wrote in that mode is
flagged, and one that never ran `geo_tiered`, or whose rewrite stored all of it, is not.

Some cases are under-reported. A switch to `geo_tiered` does not wait for the bucket: the leader
takes sends before it has stored the manifest that says so, and the topic object in the bucket
names the new mode only after the next pass of the metadata leader. A loss of every disk before
both reach the bucket can leave a partition with sends past its last rewrite and no flag. The
same holds once the topic is switched back to `geo` while the marked manifest has not reached
the bucket, as when its puts fail: the topic object names `geo` again, the stored manifest
carries no mark, and the bucket reads as for a topic that never ran `geo_tiered`. During an
outage of the whole bucket the topic object never names `geo_tiered` either, so the window
lasts as long as the outage. Treat a partition as flagged when you know that its topic ran
`geo_tiered` while the bucket failed.

The recovery deletes no long-term segment itself, and the report lists each one above the
manifest's floor that it did not take, and why. How long one stays depends on where its key sits.
One that the rebuilt cluster's new segments pass with other bounds is dead at once, since the log
never lists its key again. One whose key a rewrite of the rebuilt cluster registered, because a
segment it planned would end there, stays until that registration expires, about an hour after the
rewrite made it, and is dead from then on.
In both cases the delete follows about an hour after it is dead, with no merge or trim, and the
segment can be the only copy of what it holds, so copy what you need before. The recovery never
writes over them: when its next segment would get the key of one, it ends that segment at another
batch. A partition whose only batch above the floor makes that key rewrites nothing until the next
batch commits.

The proven messages come back exactly once. The adopted ones are at least once: one can be
a send that the lost cluster refused and the producer sent again, and a committed batch can
be missing when another batch took its offsets. Turn adoption off for at most once. Two
proofs that bind one offset to different batches end P below that offset, and nothing is
adopted for that partition.

Fresh objects of the format before (`IGGYFRS1`) say neither whose batches they hold nor
where those committed, so their messages come back only when they were published. The
recovery reports each such object.

For each partition of each `geo_link` topic that the lost cluster held:

- **The sealed segments** that the bucket holds above the trim point of the partition's
  manifest, at their offsets, gap marks included. Retention leaves a trimmed segment in the
  bucket for a while, and the recovery does not take it back. The recovery walks them from the
  first one and stops at the first segment that does not follow
  the one before it, that lacks its index, its metadata or its checksum, or that does not start
  where a marked gap ends. The report lists where it stopped and how many segments it left out.
- **The tail** past the last segment it took, or past the trim point when retention removed
  every segment, from the linked shadow topic of a peer. The recovery asks every peer that it
  has a link to, and every peer that the bucket records as one that pulled the topic, see
  [The position of the link and the retention of the origin](#the-position-of-the-link-and-the-retention-of-the-origin),
  for its shadow of the partition, over the link, and takes the tail from the one whose shadow
  ends highest. A recorded peer that the rebuilt cluster has no link settings for gives no
  answer. It names the partition by the lost cluster, its stream and topic ids and the revision
  that created the topic, not by its names, so the shadow of an earlier topic of the same name
  never gives a tail. Of two that end at the same offset it takes the first in `[[geo.peers]]`,
  then in `[[geo.recover_links]]`.
  A shadow serves the origin's own batches, so the tail comes back byte for byte, at the
  origin's offsets and with its timestamps and producers. A peer that answers without a shadow,
  or with one that ends at the segments' end, holds nothing more. After a walk that stopped
  before a segment the bucket still lists, a node of the peer that also reads the bucket could
  take that segment and the ones after it into the shadow, past the segments' end, until the
  rebuilt cluster claims the bucket. A node that heard the recovery's question takes nothing
  more from the lost cluster's bucket, as the next item describes. So such a shadow holds
  nothing more once every node of its peer named it and one at least named it unsettled, as the
  backups of a peer on 0.10.1-edge.19 on revision 34 or later do. The recovery takes any other
  such shadow as no answer: one of a peer that runs one node, of a peer on an earlier build, or
  of a peer with a node that could not be reached, refused the question or holds no shadow yet.
  Set `recover_accept_link_loss = true` for it once that peer cannot take the segment, such as a
  peer of one node on revision 34 or later, which stops taking it when asked. The recovery takes
  the whole tail, whatever its size: it stores it in the bucket next to the plan in pages of
  16 MiB, one partition after the other, so it holds one page in memory at a time, and each
  replica installs it page by page too. A tail that the peer gives only in part stops the
  recovery, which asks again at the next check.
- **Each node of a peer hears the question**, and the first node that names a shadow answers
  for the peer. A node that reads the lost cluster's bucket takes nothing more of it into its
  shadows for 10 minutes, see
  [Catch up from the origin's bucket](#catch-up-from-the-origins-bucket), so no shadow grows past
  the cutover while the rebuilt cluster finishes. Each question starts the 10 minutes again, and
  while the recovery pulls the tails it asks each peer again every 5 minutes, so a long pull, as
  of a tail past a damaged segment, keeps the shadows where they were. Once it took every tail,
  the recovery asks each peer again before it stores its record. A shadow that now ends past the
  cutover, as one does when batches on their way at the first question commit later, stops the
  attempt, and the next check plans the partition again. So does a peer that no longer answers,
  or whose shadow now starts above the segments' end and goes on past the cutover, or may hold
  batches that commit later, unless `recover_accept_link_loss` is set, which goes on without it
  as at the first question and reports the loss with that answer. A peer that gives no answer
  now, whose loss the first question accepted already, keeps its first answer in the report, which
  tells where its shadow ends. The recovery stores its record, restores the topics and claims the
  bucket after the second round, renewing each peer's fence through the restore and across any
  retry that resumes an already-won record. Once a peer whose shadows were asked about sees the
  recovery record in the lost cluster's bucket, its bucket catch-up for that cluster stays
  stopped until the bucket changes hands. A second round that takes longer than 7 minutes stops
  the attempt too, as soon as its time is up. The second round asks 16 partitions at once, and
  all the peers of each at once. The first question of the round to a peer goes alone and the
  others wait for its outcome, and once a peer's link fails in the round, the recovery asks that
  peer no more in that round while partition-local refusals keep asking the rest.
- **A read of a shadow tells only what it committed.** Only a settled acting primary of the
  shadow partition names the partition as settled. It names the partition as unsettled while it
  holds a batch of messages that it prepared and did not commit yet, one parked or waiting for
  its pipeline, a view change or state transfer, or operations that its group committed before
  it took over and that it has not applied yet. Backups, replicas in view change or recovery,
  and nodes that store no copy also name it as unsettled, so a failover or voter move before
  the follow-up read cannot mistake them for settled. A node whose stored copy of the partition
  is not built yet does not name it at all. The other operations that the primary prepares,
  such as the stores of consumer offsets, hold nothing back. The end of a read at a node that did not name the shadow settled is
  only where the shadow ends at least: such batches can commit past it, until they commit or its
  group drops them, as when its backups answer heartbeats and withhold their acknowledgements. The
  recovery waits meanwhile as for a peer it cannot reach, so unless `recover_accept_link_loss` is
  set, a batch that commits later is never past the cutover. With it set, the recovery takes what
  such a shadow committed as a tail like any other, and reports the loss of what commits past the
  cutover. An unsettled answer still tells where the peer holds the shadow, so the recovery reads
  what it committed also when only its primary answers, and one batch that waits for its commit
  does not cost the committed tail. Earlier builds of revision 34 refuse the question instead,
  and when no other node of such a peer names the shadow, the recovery gets no answer from that
  peer and, with `recover_accept_link_loss` set, goes on without its tail. The reason in
  the report and the log names the node that served the read and its answer to the question.
- **The origin and its peers need 0.10.1-edge.19 on replica wire revision 34 or later** before
  the origin loses its disks. Earlier development builds of 0.10.1-edge.19 report revision 26
  and lack these safeguards, so check both values with `iggy-server --build-identity`. Peers on
  0.10.1-edge.18 (revision 33) or earlier name a shadow whose primary holds batches it did not
  commit as settled, and do not stop taking the lost cluster's segments from its bucket once
  asked, so a recovery can restart a partition below what their shadows hold. An origin on such a
  build records no peer that pulls its topics either, see
  [Upgrade from replica wire revision 33 to 34](../../../docs/server/upgrading.mdx#upgrade-from-replica-wire-revision-33-to-34).
- **Until every peer answers**, the recovery waits. A peer that cannot be reached, or whose
  shadow partition cannot serve the read yet, may hold the longest tail, and a partition that
  restarts below what a shadow holds writes other messages at offsets that shadow already
  took. The same holds for a shadow whose copy breaks, so that it gives no tail, and that goes
  on past the longest tail: one that starts above the segments' end, one with a hole further
  on, which the pull finds only as it reaches it, or one with a batch that fails its
  checksums or that the peer refuses to read for good. The recovery restores nothing, logs
  which peers it asked and why each one is not settled, and tries again at the next check, so
  the topics refuse sends meanwhile. A break that a pull found holds for 5 minutes: the checks
  in that time take the copy as broken without pulling it again, unless the peer's shadow
  partition is another incarnation or ends at or below the break. The first check after that
  pulls the copy again, which may be whole by then, as when another replica of the peer serves
  it. A recorded peer that the rebuilt cluster has no link settings for needs them, in
  `[[geo.peers]]` or `[[geo.recover_links]]`, or the delete of its record once you confirmed on
  that peer that it holds no shadow of the topic, see [Procedure](#procedure). A peer that pulls
  the topic no more, or that you cannot reach, can still hold the only copy of the tail, which
  the delete loses. With `recover_accept_link_loss = true` it goes on without those peers: it
  takes the longest tail of the peers that answered whole, or none, and every message past it
  is lost. A shadow whose copy breaks gives none of what it holds, not even the part below the
  break, so the loss runs from the cutover to the end that the shadow holds. The report and the
  log name each peer it went on without. A peer's linked shadow that holds some of the lost
  messages reports `origin_lost_tail` until the rebuilt partition passes its end, see
  [How the link pulls](#how-the-link-pulls).

Every linked peer must run 0.10.1-edge.16 or later for the recovery to keep the tail. An
earlier build lets a primary that saw a newer view go on serving reads until it steps down, and
where its log holds nothing at the start of the recovery's read, it leaves the partition out of
its reply instead of refusing as not primary. The recovery takes that as a shadow that ends at
the segments' end, so it can restart the partition there and lose the tail messages that the
peer's current primary holds, even with `recover_accept_link_loss = false`. Upgrade every peer
before you recover an origin.

Every replica installs the same segments and tail, so the partition starts from one state on
each. The segments stay in the bucket and are served from there. The tail is written to the
local disk and uploaded again once its segments seal.

A restored topic takes its partitions, compression, retention, its own `tombstone_grace`, the
only one of its durations that the object records, and its `read_cache_size` and `read_ahead`
from its topic object. It keeps its mode, `geo`, `geo_tiered` or `geo_link`, and is `persisted`
as every geo topic is, although its topic object records no durability. Its segment size is the
node's. A `geo_link` topic that did not tier left nothing in the bucket, so the recovery does not
restore it. Neither does it restore one that turned `tiered_storage` on shortly before the disks
were lost, when the bucket did not hold its topic object yet. The peers that pulled such a topic
keep their shadow topics and warn about each. The link moves no messages and no positions for such
a shadow topic, and local reads go on. It is removed as after a delete once the rebuilt cluster
gives its topic id to a new topic of any kind, or once the bucket holds a tombstone of the topic,
so copy what it holds before you create topics there. When you delete a restored topic on the
rebuilt cluster before a peer listed it there, that peer keeps its shadow topic the same way.

The positions of the consumers of `geo` and `geo_tiered` topics come back with their partitions:
those that the lost cluster's nodes stored in the bucket. When the merged objects across nodes
exceed 4,096 holders of one kind on a partition, recovery retains 4,096 by dropping ended entries
(tombstones and deleted offsets) first and then the lowest live positions, so live consumers above
them can be dropped if more than 4,096 live holders exist. A consumer can have read further than
the messages that came back, and the rebuilt cluster gives those offsets to new messages. Let
`next` be the first offset the rebuilt cluster will assign to new sends (`Q + 1`, where `Q` is
`cutover_through`, the last offset taken, or `0` when no messages were taken). A native consumer
or group at or past `next` moves back to `Q` (or unset when `next` is `0`), one reset higher,
while a Kafka external group (which stores the next offset to read) keeps `next` itself and moves
anything above `next` back to `next`, one reset higher. The peers that took the old position take
this one. The consumer reads every message sent since the recovery. In a peer it can read some of
them twice, those it consumed there before the peer took the move. `positions_moved_back` in the
report counts only the retained entries moved back. An object of positions that does not decode is
left out, with a warning. The positions of `geo_link` topics are not in the bucket, so they come
from the peers alone, and none moves back.

Nothing else comes back from the bucket: consumer groups, users and permissions, normal topics
with their consumer offsets, and the idempotent producer state of the published messages are not
in it. The producers of proven and adopted batches are restored, so their retries are still
recognized. The rebuilt cluster also takes the higher positions that its peers hold, as a returning
cluster does: create the groups again with their names, and each one starts from its position.

### Procedure

1. Stop the lost cluster for good, and revoke its credentials to the bucket. Nothing stops a
   node of it that still runs from writing, except that it never replaces a manifest that the
   rebuilt cluster stored: it logs the `cluster_uid` that owns the bucket and stores nothing.
2. Read the lost cluster's `cluster_uid`, the second line of `<prefix>/meta/identity`.
3. Start the rebuilt cluster on empty disks, with the same `[tiered_storage]` section and the
   same `[geo] origin` as the lost one on every node, and on every node also:

   ```toml
   [geo]
   origin = "dc-a"
   recover_cluster_uid = "0123456789abcdef0011223344556677"
   # Optional: take back only what the bucket proves.
   #recover_unproven = false
   # Optional: go on with geo_link topics without the peers that do not answer.
   #recover_accept_link_loss = false

   # Optional: a peer that pulled geo_link topics and that this cluster neither
   # reads nor pulls from.
   #[[geo.recover_links]]
   #origin = "dc-q"
   #[geo.recover_links.link]
   #addresses = ["dc-q-1.example.com:8090"]
   #token = ""
   ```

   Or `IGGY_GEO_RECOVER_CLUSTER_UID`, `IGGY_GEO_RECOVER_UNPROVEN` and
   `IGGY_GEO_RECOVER_ACCEPT_LINK_LOSS`. Only the lowest metadata voter, replica 0, runs the
   recovery, but every node that names the lost cluster holds cluster changes off while it
   waits, and the next voter can take the recovery over if replica 0 is lost. A cluster that
   recovers `geo_link` topics needs the link settings of the peers that pulled them, see
   [How the link pulls](#how-the-link-pulls), also of those that the lost cluster had no settings
   for. A peer that the rebuilt cluster does not read or pull from takes them in a
   `[[geo.recover_links]]` table, which holds its `origin` and a `link` table with the keys of
   [Link to a peer](#link-to-a-peer). Give these tables to every metadata voter, since the next
   voter takes the recovery over if replica 0 is lost. The link account of such a peer needs
   `poll_messages` on the shadow topics in that peer of the lost cluster's topics. Up to 16 such
   tables count apart from the 16 `[[geo.peers]]`, so a recovery can ask 32 peers. Nothing is
   pulled over them, and the node dials them only while `recover_cluster_uid` is set. The
   recovery asks them about every `geo_link` topic, as it asks the peers of `[[geo.peers]]` with
   a link, and one that does not answer makes
   it wait as any other peer does, unless `recover_accept_link_loss` is set. A node refuses to
   start with an entry whose `origin` or address this cluster, a peer or another entry names: a
   peer of `[[geo.peers]]` takes its link in its own table. In the environment the keys are
   `IGGY_GEO_RECOVER_LINKS_<n>_ORIGIN` and `IGGY_GEO_RECOVER_LINKS_<n>_LINK_` followed by the
   name of a key of the link, such as `IGGY_GEO_RECOVER_LINKS_<n>_LINK_ADDRESSES` (a JSON array),
   where `<n>` is the place of the entry in the list, from 0. A variable for one key of an entry
   replaces the whole list from the file, as for the peers. The bucket records each peer that
   pulled a topic and whose link account may create its `__link_` group, see
   [The position of the link and the retention of the origin](#the-position-of-the-link-and-the-retention-of-the-origin),
   and the recovery waits for a recorded peer that it has no link settings for, in
   `[[geo.peers]]` or `[[geo.recover_links]]`. Its log names the record of each such peer, of
   every `geo_link` topic, in one error. A peer whose link account
   may only read the topic is not recorded, and without its link settings the recovery does not
   ask it. A recorded peer that pulls the topic no more, as one whose hold you released, makes
   the recovery wait as well: once you confirmed on that peer that its stream
   `__shadow_<origin>_<stream>` holds no shadow of the topic, delete its record
   `<prefix>/meta/pullers/<stream_id>-<topic_id>-<created_revision>/<origin of the peer>`, and
   the next check goes on without it. If that leaves the topic no peer to ask, the recovery still
   waits: give it the link settings of a peer that answers, or set `recover_accept_link_loss`. A
   peer that stopped pulling keeps what its shadow holds, so the delete of the record of a peer
   that you cannot check loses its tail as `recover_accept_link_loss` would.
   Create no stream before the recovery ends: it restores the streams and topics under the ids
   they had, and refuses a cluster that holds other streams.
4. Replica 0 recovers once it is the caught-up metadata primary, as it would claim an empty
   bucket. If another replica leads metadata, open a maintenance window on that replica. It
   hands its lead to another voter. Repeat until replica 0 leads, then cancel the windows.
   Restarting the leading replica works too. Replica 0 checks the bucket every 5 seconds until
   the recovery ends, and so does every node once the restored topics reach its metadata.

   Until the recovery ends, every metadata primary refuses evacuations, redistributions,
   replacements, maintenance windows and metadata voter changes with
   `ClusterOriginRecoveryPending` (15065). A node holds them off once a check finds the
   bucket claimed by the lost cluster while `recover_cluster_uid` names that cluster or its
   metadata holds topics the recovery restored. After a restart, or while the bucket does not
   answer, it holds them off from the start. A primary that does not run the recovery still
   admits a maintenance window of its own, and, before the first topic is restored, the
   removal, evacuation or replacement of replica 0. Cancelling an operation is never refused. Replica 0 starts no recovery while a
   maintenance window or a metadata voter change is open, nor, before the first topic is
   restored, while an evacuation, a redistribution or a replacement is open. Cancel it to let
   the recovery start.

   If replica 0 is lost before the first topic is restored, remove it from the metadata
   voters with `RemoveMetadataVoter`, issued while another voter leads metadata. The lowest
   voter that stays then runs the recovery in its place. Once a topic is restored, replica 0
   owes the claim of the bucket, and every metadata primary refuses a new removal, evacuation
   or replacement of replica 0 with `ClusterOriginRecoveryPending` (15065), so the recovery
   waits until replica 0 comes back with its disk. Only one that a primary admitted before
   its check saw the restore gets further: the removal fails with `ClusterStoreClaimHeld`
   (15051), and the moves of the evacuation wait for the recovery.
5. The recovery is done when `object_store_identity_verified` is 1 on every node, and replica
   0 logs `the retired cluster's geo topics are recovered and this cluster owns the store`.
   Each restored topic carries a mark in metadata that names the lost cluster, so every node
   that builds one of its partitions, now or later, installs what the recovery took of it
   first, whatever its own configuration says. The partitions then serve their messages and
   take new sends after the cutover.
6. Read the report, `<prefix>/meta/recovery/<cluster_uid>/report.json`.
7. Remove `recover_cluster_uid` and any `[[geo.recover_links]]` entries from every node. Once
   the bucket names the rebuilt cluster, the key does nothing, except that a node that restarts
   with it holds cluster changes off until its first check reads the bucket. Each node then
   closes its recovery-only links and stops resolving their host names; removing the entries
   keeps them from running on a future recovery.
8. On every node of each peer that pulls this cluster's `geo_link` topics over a link and does
   not read its bucket, name the rebuilt cluster in that peer's `[[geo.peers]]` entry for this
   origin, and restart the node:

   ```toml
   [geo.peers.link]
   accept_successor_uid = "89abcdef0123456700112233445566ff"
   ```

   Or `IGGY_GEO_PEERS_<n>_LINK_ACCEPT_SUCCESSOR_UID`. The value is `successor_cluster_uid` of
   the report, which a peer's warning names too. Until it is set, such a peer pulls nothing from
   the rebuilt cluster, see below. A peer that also reads the bucket needs no setting. Once the
   peer follows the rebuilt cluster the key does nothing, and a later recovery needs it changed
   to the cluster that one rebuilds, or removed on a peer that reads the bucket.

A recovery that fails logs the reason and runs again at the next check, 5 seconds later. Each
attempt finds what an earlier one stored and goes on. Once an attempt stored the record that
names the rebuilt cluster, a later attempt plans nothing again: it restores the topics and
partition counts that the record names, and keeps the plans and the report that attempt stored.
It publishes that report again before it claims the bucket, so the report is there even when the
attempt that stored the record stopped before it published the report, and replica 0 logs it once
the recovery is done. If one of those topics no longer has its object in the bucket, as after a
node of the lost cluster that still runs deleted a tombstoned topic, the recovery stops and names
the topic. It stops the same way, naming the partition and the object, when one of those topics
is tombstoned and an object that its plans read is gone, as after such a node deleted only some
of the topic's objects. It refuses a topic of another `[geo] origin`, a cluster that already
holds streams, and a bucket that another cluster recovered already. It also refuses a bucket
with a topic object that this build cannot read, damaged or in a format it does not know, so
that it never recovers only some of the topics. The log names the object and its format marker,
the first 8 bytes, such as `IGGYTOP3`. A peer that the bucket records as a puller of a
`geo_link` topic and that the rebuilt cluster has no link settings for stops the recovery too:
give it a link in `[[geo.recover_links]]`, or delete its record once you confirmed on that peer
that it holds no shadow of the topic, rather than accept the loss.

Such a refusal or stop lasts until an operator changes the bucket, the metadata or the
configuration, so replica 0 then admits cluster changes again until an attempt gets further.
The other nodes that name the lost cluster still hold them off. To give the recovery up, remove
`recover_cluster_uid` from every node and restart each one. A node whose metadata holds
topics the recovery restored holds cluster changes off until those topics are deleted or the
recovery ends.

A `geo_link` partition that a linked peer does not answer for also stops the whole recovery,
unless `recover_accept_link_loss` is set. That failure needs no operator, as with a bucket
that does not answer: an attempt goes on once every peer answers, and until then replica 0
and the other nodes that name the lost cluster still hold cluster changes off. To go on
without the peers that stay silent, set `recover_accept_link_loss` and lose what they hold
past the longest tail of the others.

### What it writes

Before it claims the bucket, under `<prefix>/meta/recovered/<cluster_uid>/`, where
`<cluster_uid>` is the rebuilt cluster's own, so that two clusters that recover the same lost
one never write the same object:

| Object                                            | Content                                                                                                                                                                                                                                                               |
| ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `<stream>-<topic>-<partition>-<created_revision>` | The plan of one partition: its long-term segments and the batches taken above them, or for a `geo_link` partition the segments taken and the tail. Every replica installs it into its empty partition, so the replicas start from the same state. Its ids are in hex. |
| `<attempt>.tail-<page>`                           | One page of the tail of a `geo_link` partition, up to 16 MiB of whole batches, which its plan lists. Each attempt of the recovery writes pages under an id of its own, which its plan names, and deletes the pages of a plan it replaces. Both are in hex.            |
| `report.json`                                     | The report, stored before the record. A later attempt publishes it under the key below when the attempt that stored the record did not.                                                                                                                               |

Then under `<prefix>/meta/recovery/<cluster_uid>/`, where `<cluster_uid>` is the lost
cluster's:

| Object        | Content                                                                                                                                              |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `record`      | The retirement of the lost cluster: the rebuilt cluster's `cluster_uid` and, per partition, where F, P and Q end. Written once, never changed.       |
| `report.json` | What each partition took and dropped, for operators.                                                                                                 |

The rebuilt cluster replaces `<prefix>/meta/identity` with its own identity. A node of the lost cluster that comes back finds the new identity at its next check, within a minute, and stops writes. The rebuilt cluster recovers the lost cluster's fresh batches only up to the cutover of each partition in the record, and peers read only published segments. The rebuilt cluster owns the log from that point.

A peer that follows the partitions' manifests commits only a manifest that the cluster it reads
the bucket as stored. Until the lost cluster's nodes stop, they can store manifests after the
rebuilt cluster read the bucket, with segments at offsets where the rebuilt cluster puts other
messages, and a peer that still reads the bucket as the lost cluster's commits them. Once the
peer reads the bucket as the rebuilt cluster's, a shadow partition whose log the lost cluster
wrote keeps of it only the segments that end below the end of F in the record, the segments
that the rebuilt cluster took as they were. When the lost cluster merged some of those segments
after the rebuilt cluster read the bucket, the shadow keeps only the segments before the first
one that the rebuilt cluster lists otherwise. The first manifest of the rebuilt cluster that the
peer reads drops the rest from the end of the shadow's log, and the shadow then follows the
rebuilt cluster's manifests. The peer logs a warning that names the partition and how many
segments it dropped. A consumer of the shadow that read the dropped messages does not see them
again, and one whose offset passed them skips the rebuilt cluster's messages up to that offset,
unless the lost cluster's nodes stored its position past the cutover: the shadow then takes the
position that the recovery moved back, as above. Every replica keeps the end that the shadow's log had before the rewind, until the rebuilt
cluster's manifests pass it, and keeps the offsets that its consumers committed below that end. A
replica of the shadow partition that missed the rewind takes the shorter log, and those offsets,
from a state transfer. A replica that restarts keeps those offsets as well, and one that stopped
after the rewind committed and before it recorded the shorter log takes it at the restart.

The trim point of a shadow partition never goes down, since its consumers moved past the offsets
it trims. The lost cluster can also have trimmed segments after the rebuilt cluster read the
bucket, and the rebuilt cluster still lists them. Until the rebuilt cluster's own trim point
reaches the shadow's, the shadow commits each manifest of the rebuilt cluster without the
segments that end at or below its trim point, so the trimmed messages do not come back. For that
while the manifest that the shadow committed differs from the one in the bucket, and a consumer
of the shadow does not read what the rebuilt cluster lists at or below the shadow's trim point.
Once the rebuilt cluster trims as far, the two agree again. A segment that the rebuilt cluster
merged across the shadow's trim point would bring trimmed offsets back, so the shadow commits no
manifest that lists it, and follows the rebuilt cluster again once it trims that segment. If the
shadow drops the lost cluster's segments in the meantime, it keeps only those that the rebuilt
cluster trims or lists as they are once it trims that segment.

A peer follows the recovery record from the lost cluster to its successor. Its identity check skips this lookup if the bucket identity already matches the cluster that its shadow streams follow.

The reads of manifests still look the records up for a shadow partition whose committed manifest names the lost cluster as its writer while the bucket names the successor, as after the identity check stopped handing out the records, see [Cost](#cost).

If the lost cluster was the only one in the peer's metadata for this origin, its shadow streams also follow the successor's topic objects. A confirmed tombstone detaches its topic. A new topic of a shadowed stream gets a shadow topic. A stream without a shadow stream gets none, and the peer logs it.

A peer that pulls the `geo_link` topics over the link learns of the rebuilt cluster from the
link itself. The rebuilt cluster answers the link's identity check with its own `cluster_uid`
and, once the recovery is done, the clusters it recovered and the revision that the recovery ended
at. A topic above that revision is a new one, also when it has the id and the revision of a topic
that the recovery could not restore. A cluster
restored from a copy of the bucket, such as a recovery drill that the link can reach, answers
the same way, so that answer alone proves nothing. A link that expects one of those clusters
takes the rebuilt one as its successor only with a proof:

| The peer                       | `link.accept_successor_uid` | The link follows the rebuilt cluster when                |
| ------------------------------ | --------------------------- | -------------------------------------------------------- |
| Only dials the origin          | Empty                       | Never.                                                   |
| Only dials the origin          | Set                         | The key names it.                                        |
| Also reads the origin's bucket | Empty                       | The record in the bucket names it.                       |
| Also reads the origin's bucket | Set                         | The record in the bucket names it, and the key does too. |

Until then the link stays in `connecting` and pulls nothing from the rebuilt cluster, and the
peer warns once with the rebuilt cluster's `cluster_uid` and the `accept_successor_uid` line
that would accept it. A node that restarts takes the first cluster its link reaches, and moves
no shadow stream to it under the same rules. Once the link follows the rebuilt cluster, the peer
moves its shadow streams of that origin to it in one commit. The shadow topics keep their
ids and what they hold, and pull on from their end, so a peer adopts nothing again. The peer's
link also creates its `__link_<origin>` group again on the rebuilt cluster with its next store,
which holds the messages it has not pulled from then on. Users are not in the bucket, so create
the link's account again on the rebuilt cluster with the permissions of
[Link to a peer](#link-to-a-peer), the manage grant of each `geo_link` topic included. A link that expects a cluster that the
rebuilt one does not name refuses it as before. A peer that could not reach the origin through
two recoveries in a row refuses the second rebuilt cluster: a rebuilt cluster names only the
cluster it recovered, not that cluster's predecessors.

The report lists, per partition:

| Field                               | Meaning                                                                             |
| ----------------------------------- | ----------------------------------------------------------------------------------- |
| `floor`                             | F, the last published offset. `null` without one.                                   |
| `proven_through`                    | P, the last offset that proofs name without a gap from F.                           |
| `cutover_through`                   | Q, the last offset taken. The next send takes the one after it.                     |
| `proven_batches`, `adopted_batches` | Batches taken from proofs and from claims.                                          |
| `conflict_at`                       | The first disputed offset, see below. `null` without one.                           |
| `dropped`                           | Each batch left out, with its object, its offsets and why.                          |
| `segments_taken_back`               | Long-term segments taken that the manifest does not list.                           |
| `segments_left`                     | Each long-term segment above the manifest's floor that was not.                     |
| `positions_moved_back`              | Iggy offsets past Q moved back to Q and Kafka offsets past Q + 1 moved to Q + 1.    |
| `geo_mode`                          | `geo` or `geo_tiered`, as the topic object last named it.                           |
| `unuploaded_tail_lost`              | The lost disks may have held messages past the cutover.                             |

`linked_partitions` lists, per partition of a `geo_link` topic:

| Field                                   | Meaning                                                                                                                                      |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `store_from`, `store_through`           | The first and the last offset of the segments taken. `null` without one.                                                                     |
| `store_stopped_at`, `store_stop_reason` | The first segment that the walk did not take, and why.                                                                                       |
| `segments_left_out`                     | Segments in the bucket that the walk did not take.                                                                                           |
| `tail_from`                             | The peer whose shadow gave the tail. `null` without a tail.                                                                                  |
| `cutover_through`                       | The last offset the partition holds. The next send takes the one after it.                                                                   |
| `peers`                                 | Each peer asked: the end its shadow held and why it is not settled, at the first question, or at the second for a peer lost only then.       |
| `link_loss_accepted`                    | `recover_accept_link_loss` went on without a peer that `peers` gives a reason for.                                                           |

The reasons a batch is dropped: `lost_overlap` (a batch of a higher view, writer or object
expected one of its offsets), `past_gap` (an offset before it is not taken),
`overlaps_proven` (it expected offsets that a proven batch holds), `proven_past_gap` (a
proof names it past a gap), `invalid_proof` (its proof does not match the batch),
`proofs_conflict` (two proofs bind one offset to different batches, or one proof crosses the
floor F, so nothing is adopted), `adoption_off`, and `invalid_producer`. `skipped_objects` lists
the fresh objects not read, such as `not_self_describing` ones.

`conflict_at` is the first offset that two different proofs bind, or the offset after F when a
proof crosses F: the published segments end inside the batch it proves, so the offsets above F
that it binds are disputed. The partition is recovered below that offset either way.

The reasons a long-term segment is left: `incomplete` (the bucket lacks its `.log` or a whole
`.index`), `past_gap` (an offset before it is not taken), `overlaps` (it starts at or below the
last offset of the segments taken), `earlier_cluster` (it is no newer than the lost cluster's claim
of the bucket), `metadata` (its key or size contradicts its metadata), `no_checksum`, `gone`
(deleted while the recovery ran), and `log_full` (the partition holds as many segments as it can).

An `earlier_cluster` segment is not proof that a cluster before the lost one wrote it. Restoring or
copying the store identity object moves the claim forward, as the orphan sweep in
[Tiered storage](../README.md#tiered-storage) notes, so the lost cluster's own segments can carry
this reason, including the only copy of committed messages. Check such a segment before you discard
it.

## Cost

A geo topic is designed so that cross-datacenter traffic is paid only for what consumers in one
datacenter read from the shadow topics of another. Message bytes cross between datacenters only
when a poll of a shadow topic reads them from the peer's bucket. The cross-datacenter requests,
per peer:

- each node reads the peer's store identity object once a minute, and every 5 seconds while the
  check does not pass, and a recovery record under the peer's root only when the object names a
  cluster that the shadow streams did not come from;
- each manifest or positions pass that reads an object of the peer reads the identity object
  before and after it: two more gets per group of up to 16 changed manifests per shard on both
  regular `[geo] manifest_poll_interval` passes and early refresh passes, and every
  `[geo] positions_poll_interval` per node while the peer's positions change;
- after an origin recovery, a listing of changed manifests reads the recovery records from the
  lost cluster to its successor once per shard, for the manifests of the successor whose shadow
  partitions committed one of the lost cluster, unless the identity check holds those records
  already. This goes on, also after the identity check passes, until each such partition commits
  a manifest of the successor;
- the metadata primary lists the peer's topic objects every 5 seconds, reads each new object,
  and reads each known object again every 30 seconds;
- every `[geo] positions_poll_interval`, shard 0 of each node that leads a partition of a geo or
  shadow topic lists the peer's consumer group positions, one page per 1,000 objects, and reads
  each object that changed: one per log and node of the peer that leads a partition of the log
  whose groups moved;
- every `[geo] manifest_poll_interval`, shard 0 of each node lists the manifests of each peer
  stream for which the node leads a shadow partition, and the shard that owns the partition reads
  each manifest that changed;
- every `[geo] positions_poll_interval`, shard 0 of each node that leads a partition of a
  `geo_link` topic or of a linked shadow topic sends each node of each linked peer one
  `GetGeoPositions` per such log, and one more per 4 MiB page of an answer that changed. An
  answer that did not change since the last one is 9 bytes;
- gets for the segments and indexes that polls of the shadow topics read.

Polls read segments and indexes. When an origin object is missing, a poll can also trigger one early manifest listing for that peer stream before the next interval or backoff expires. Requests that arrive while a pass runs share the next refresh. The node never reads the peer's fresh objects.

In a test where the peer stored about a hundred fresh objects a second for 30 s and no consumer
read the shadow topic, the node sent the peer's bucket six listings of the manifests and three
manifest reads, one for each manifest the peer stored in that time, and nothing for its fresh
objects or segments.

Requests to a cluster's own bucket:

- one put per fresh object: up to one object per `fresh_upload_interval` on each shard, plus one
  for each object that fills to 4 MiB first;
- up to four puts a second on a shard whose sends are more than 250 ms apart, for the proof rows
  that no object with messages carried in that time;
- a get for each run of blocks a poll misses in the shard's read cache, and gets for the rewrites
  and merges, which read the messages back;
- a put for each long-term segment and its index, and a put of the partition's manifest at most
  once a second, only when its long-term log changed. The manifest is one object, about 88 bytes
  per segment it lists, that each put rewrites whole;
- up to one put a `positions_publish_interval` on each node for each log in which a partition
  that the node leads had its consumer groups move;
- while groups store their offsets themselves, up to one put a `consumer_offset_upload_interval`
  on each node for each log in which they store, 20 a second at the default 50 ms. Each put
  rewrites the node's whole object of the log: 18 bytes plus the group's name for each group on
  each partition of the log that the node leads;
- listings of the replica's fresh objects every minute, and the deletes of fresh and long-term
  objects.

A fresh object can outlive the 10-minute local grace period. A move can leave batches or proofs
on the former writer. The new primary records its first committed offset frontier for the view
in the manifest's object metadata (`prior_end`). For each moved partition row, a row that holds
batches waits until the current configuration's manifest covers `prior_end`, while a row that
holds only proofs waits until the manifest covers each proof's end offset and does not require
full frontier coverage. Once every moved row passes, the former writer waits another 10 minutes
for outstanding polls. If it cannot verify coverage, it keeps the object. This also applies
after a switch to `geo_tiered`.

Retention controls the lifetime of the long-term segment. Each replica keeps 320 bytes per
batch on disk. On GCS, a bucket with soft delete on keeps each deleted fresh object billable
for its retention period, seven days by default, so turn soft delete off on the bucket to avoid
it.

## Metrics

All metrics are on the HTTP endpoint `/metrics` of each node, with a `shard` label. Counters carry
the `_total` suffix, and histograms the `_bucket`, `_sum` and `_count` suffixes.

### Buckets and peers

| Metric                                      | Meaning                                                                                                                                                                        |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `object_store_identity_verified`            | 1 while the node passes the store identity check of its own bucket.                                                                                                            |
| `object_store_unreachable`                  | 1 while its own bucket does not answer the check.                                                                                                                              |
| `geo_peer_identity_verified`                | Per `origin`: 1 while the node reads the peer's bucket, whose identity object names a cluster that the shadow streams came from or a proven successor.                         |
| `geo_peer_unreachable`                      | Per `origin`: 1 while the peer's bucket does not answer the check.                                                                                                             |
| `geo_peer_retired`                          | Per `origin`: 1 once this cluster retired the origin. The node then sends its bucket only the reads of polls, and one identity read after a start.                             |
| `geo_shadow_topics_stale`                   | Per `origin`: stale shadow topics, counted on the metadata primary. A shadow topic adopted over a link is stale while the last listing of the link failed.                     |
| `geo_link_state`                            | Per `origin` and `state`: 1 for the state of the link, 0 for the others. `not_configured`, `connecting`, `connected`, `unreachable`, `refused` or `wrong_cluster`.             |
| `geo_link_identity_mismatches_total`        | Per `origin`: checks of the link that reached a cluster with another `[geo] origin` or another `cluster_uid`.                                                                  |
| `geo_shadow_topics_unlinked`                | Per `origin`: shadow topics of `geo_link` topics adopted from the bucket of a peer that has no link, counted on the metadata primary.                                          |
| `geo_peer_manifest_requests_total`          | Per `origin` and `request`, `list` or `get`: requests for the peer's manifests.                                                                                                |
| `geo_peer_manifest_failures_total`          | The same requests that failed, and the manifest reads of a pass that found another claim on the bucket.                                                                        |
| `geo_peer_manifests_refused_total`          | Per `origin`: manifests that this cluster refused.                                                                                                                             |
| `geo_peer_manifest_commands_total`          | Per `origin`: commands that committed a manifest to a shadow partition.                                                                                                        |
| `geo_peer_manifest_listed_seconds`          | Per `origin`: Unix time of the last listing that succeeded, on shard 0.                                                                                                        |
| `geo_shadow_partitions_behind`              | Per `origin`: shadow partitions whose committed manifest is behind the listed one.                                                                                             |
| `geo_shadow_manifest_lag_seconds`           | Per `origin`: the longest time one of them has been behind.                                                                                                                    |
| `geo_peer_position_requests_total`          | Per `origin` and `request`, `list` or `get` in the bucket, or `link` for one node over the link: requests for the peer's consumer group positions.                             |
| `geo_peer_position_failures_total`          | The same requests that failed.                                                                                                                                                 |
| `geo_peer_positions_adopted_total`          | Per `origin`: positions of the peer that the partitions here proposed to take.                                                                                                 |
| `geo_positions_stored_total`                | Objects of consumer group positions that the node stored in its bucket.                                                                                                        |
| `geo_positions_store_failures_total`        | The ones the bucket refused.                                                                                                                                                   |
| `geo_positions_commits_confirmed_total`     | Explicit offset stores that received a successful reply, normally after upload or without an upload if the group disappeared or the shadow detached.                           |
| `geo_positions_commits_uncertain_total`     | Held offset stores answered with `TransientNotCommitted` (57) after timing out or losing leadership.                                                                           |
| `geo_positions_commits_refused_total`       | Stores refused with `TooManyConsumerOffsets` (3024) for lack of room in the geo table, including reservation failures before a reply is held.                                  |
| `geo_positions_crowded_wait_timeouts_total` | Times a crowded partition reached `positions_resume_timeout` and proceeded with unknown holders despite missing peer views.                                                    |
| `geo_positions_resume_waiting`              | 1 while group polls on the shard wait for the peers' positions after the node started.                                                                                         |

### Write path

| Metric                               | Kind      | Meaning                                                                                                 |
| ------------------------------------ | --------- | ------------------------------------------------------------------------------------------------------- |
| `fresh_uploads`                      | counter   | Fresh objects the shard stored.                                                                         |
| `fresh_upload_bytes`                 | counter   | Bytes of those objects.                                                                                 |
| `fresh_upload_retries`               | counter   | Attempts after an attempt that failed.                                                                  |
| `fresh_upload_failures`              | counter   | Objects the bucket refused. Their sends were answered as not accepted.                                  |
| `fresh_sends_denied`                 | counter   | Sends the shard answered as not accepted, for any reason.                                               |
| `fresh_sends_denied_partition_share` | counter   | Of those, sends past `fresh_partition_pending_bytes`, what the waiting sends of one partition may hold. |
| `fresh_sends_denied_shard_cap`       | counter   | Of those, sends past `fresh_pending_bytes`, what the waiting sends of the shard may hold.               |
| `fresh_uploads_in_flight`            | gauge     | Uploads that hold one of the shard's `fresh_uploads` slots.                                             |
| `fresh_staged_sends`                 | gauge     | Sends whose messages the shard holds and whose record has not reached its partition.                    |
| `fresh_window_wait_seconds`          | histogram | How long an upload window stayed open after its first send.                                             |
| `fresh_upload_seconds`               | histogram | How long the upload of a fresh object took.                                                             |
| `fresh_commit_seconds`               | histogram | How long a send waited for its answer after its fresh object was stored.                                |
| `fresh_object_size_bytes`            | histogram | Size of each fresh object the shard stored, in bytes.                                                   |
| `fresh_proof_lag_seconds`            | gauge     | How long the oldest proof row of a committed batch has waited for a stored object.                      |
| `fresh_confirmations`                | counter   | Fresh objects of proof rows alone, stored when no window closed within 250 ms.                          |

### Fresh objects

The first shard of each node sweeps the fresh objects that this replica wrote.

| Metric                            | Kind    | Meaning                                                                                                                                                                                                                                                                                   |
| --------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `fresh_objects`                   | gauge   | Fresh objects of this replica that the last sweep that settled listed. A held sweep leaves it unchanged.                                                                                                                                                                                  |
| `fresh_object_bytes`              | gauge   | Their bytes.                                                                                                                                                                                                                                                                              |
| `fresh_object_oldest_age_seconds` | gauge   | Age of the oldest one when that sweep settled. It grows when publication stops, but not while sweeps are held.                                                                                                                                                                            |
| `fresh_objects_unnamed`           | gauge   | Objects that no record names, which wait out their 10 minutes.                                                                                                                                                                                                                            |
| `fresh_objects_due`               | gauge   | Objects past their 10 minutes that the last sweep left in the bucket.                                                                                                                                                                                                                     |
| `fresh_objects_proving`           | gauge   | Objects past their 10 minutes that the last sweep kept: for proofs until a stored manifest lists their batches and those of their proof rows, for remote coverage, for the grace after a move or after a failed read. Objects in their 10 minutes do not count.                           |
| `fresh_objects_unreadable`        | gauge   | Objects that no record names and whose index a sweep found unreadable, because the bucket refused the read for good or the index does not decode. An object counts until it is deleted or named again, also after a later read succeeds, so the count can exceed `fresh_objects_proving`. |
| `fresh_listings_truncated`        | gauge   | Listings of the last sweep that stopped at their share of keys. `fresh_objects` is then low.                                                                                                                                                                                              |
| `fresh_objects_deleted`           | counter | Fresh objects this replica deleted.                                                                                                                                                                                                                                                       |
| `fresh_sweeps_held`               | gauge   | 1 while the last sweep deleted nothing because a shard could not tell what it reads.                                                                                                                                                                                                      |

A sweep deletes nothing while a placing partition of this node is rebuilt, waits for a state
transfer, recovers its storage after a restart, has yet to prove the log of a view it took, or is
a learner copy during a move, since the copy still reads those objects or may still lack batches
that name them. `fresh_sweeps_held` is then 1. Only a sweep that settles sets `fresh_objects`,
`fresh_object_bytes` and `fresh_object_oldest_age_seconds`, so during a hold they keep the values
of the last sweep that settled and stay flat while the bucket fills. Watch `fresh_sweeps_held` to
see a hold. A hold that lasts longer than the 10 minutes of grace is also logged as a warning.

A sweep keeps an object past its 10 minutes until the stored manifest of each partition of this
node with batches or proof rows in it lists every batch the object holds or proves, because a
recovery from the bucket starts at that manifest. For the batches the object holds, the sweep
takes the long-term floor that this node had committed at an earlier sweep that already found the
object unnamed, up to about 10 minutes before, so a manifest that lags the commit by a second
under a steady stream of sends does not keep it. While the primary of a partition fails to store
its manifest, the objects of the partition stay and `fresh_objects_proving` grows.

An object with batches or proof rows of a partition that has no copy on this node, as after a
move, stays until the manifest of the partition's current assignment covers them, and 10 minutes
more after that, as [Cost](#cost) describes. A missing manifest, or one the sweep cannot read,
keeps it. This applies to the topics in the `geo` and the `geo_tiered` mode. `fresh_objects_proving`
counts the objects past their 10 minutes that the last sweep kept, so after a move it can read zero
while the objects of the partition are still in their 10 minutes, even before the new primary
stores a manifest that covers the move.

A sweep also keeps an object while the bucket refuses to read its index or such a manifest, for
example after a policy change that denies reads under `<prefix>/meta/fresh/`, or while the index
it reads is damaged, since the messages behind it can still be whole. A read that fails for a
moment, and a failed read of the manifest of a partition of this node, log a warning with the
error. An index that the bucket refuses for good or that does not decode counts in
`fresh_objects_unreadable` and logs one warning per object. Each later sweep reads them again. An
object stays in that count until it is deleted or named again, even after a later read succeeds. A
policy that also denies the read of `<prefix>/meta/identity` fails the store identity check
instead, and the node then stores and sweeps no object until the check passes again.

### Long-term segments

These cover the partitions that the shard leads.

| Metric                                     | Kind    | Meaning                                                                             |
| ------------------------------------------ | ------- | ----------------------------------------------------------------------------------- |
| `partition_long_term_rewrite_lag_messages` | gauge   | Most committed messages of one partition that no long-term segment holds yet.       |
| `partition_long_term_backlog_bytes`        | gauge   | Most bytes of messages one partition committed that no long-term segment holds yet. |
| `topic_partition_long_term_lag_messages`   | gauge   | Per partition this node leads: committed messages no long-term segment holds yet.   |
| `topic_partition_long_term_lag_bytes`      | gauge   | Their bytes, absent until the partition counted them.                               |
| `partition_long_term_delayed_sends`        | counter | Sends held for the backlog or behind unpublished whole batches, each counted once.  |
| `partition_long_term_segments`             | gauge   | Most segments in the long-term log of one partition, of the 65,536 a log takes.     |
| `partition_long_term_merges`               | counter | Merges of small segments that committed.                                            |
| `partition_long_term_merged_segments`      | counter | Segments that those merges replaced.                                                |
| `partition_long_term_trims`                | counter | Trims that retention sent, one per pass until the trim commits.                     |
| `partition_long_term_dead_objects`         | gauge   | Objects the log no longer lists, which wait to be deleted.                          |
| `partition_long_term_deleted_objects`      | counter | Long-term objects deleted, the log and the index of a segment counted as one.       |
| `partition_long_term_unannounced_objects`  | gauge   | Objects in the bucket that the log does not list and may still list later.          |

The two `topic_partition_long_term_lag_*` series carry the labels `stream`,
`topic` and `partition`, so one slow partition shows by name.

### Copies of peers

These cover the shadow partitions whose primary is on the shard, of the peers with `keep_copy`.

| Metric                                     | Kind    | Meaning                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------------------------------ | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `geo_peer_copied_segments_total`           | counter | Per `origin`: segments copied into this cluster's bucket.                                                                                                                                                                                                                                                                                                                  |
| `geo_peer_copied_bytes_total`              | counter | Per `origin`: bytes of their `.log` and `.index` objects that came from the peer's bucket. A `.log` built inside this cluster's bucket does not count, see [Merged segments](#merged-segments).                                                                                                                                                                            |
| `geo_peer_composed_segments_total`         | counter | Per `origin`: merged segments whose `.log` the store built from the copies of their sources, see [Merged segments](#merged-segments).                                                                                                                                                                                                                                      |
| `geo_peer_composed_bytes_total`            | counter | Per `origin`: bytes of those `.log` objects.                                                                                                                                                                                                                                                                                                                               |
| `geo_peer_compose_fallbacks_total`         | counter | Per `origin` and `reason`: merged segments whose `.log` came from the peer's bucket although the copy held sources of it. `reason` is `sources` (the copy lacks a source), `check` (the sources or the built object differ in size or CRC32C) or `unsupported` (the store cannot build it, `fs` included, or refused to).                                                  |
| `geo_peer_copy_failures_total`             | counter | Per `origin`: copy passes that stopped early. The next pass goes on.                                                                                                                                                                                                                                                                                                       |
| `geo_peer_copy_exposed_segments_total`     | counter | Per `origin`: segments not copied within 30 s, served from the peer's bucket. While the node does not pass its store identity check, each segment that the copy lacks counts at once.                                                                                                                                                                                      |
| `geo_peer_copy_deleted_objects_total`      | counter | Per `origin`: objects of the copy deleted after they left it.                                                                                                                                                                                                                                                                                                              |
| `geo_peer_server_side_copies_total`        | counter | Per `origin`: objects that the store copied inside itself, see [Copies inside the store](#copies-inside-the-store).                                                                                                                                                                                                                                                        |
| `geo_peer_server_side_copied_bytes_total`  | counter | Per `origin`: bytes of those objects.                                                                                                                                                                                                                                                                                                                                      |
| `geo_peer_copy_fallbacks_total`            | counter | Per `origin` and `reason`: objects read from the peer's bucket and written to this one rather than copied inside the store. `reason` is `unsupported` (the stores cannot copy between them, `fs` included), `denied` (this cluster's credentials may not read the peer's bucket), `refused` (another refusal) or `no_checksum` (the store reported no CRC32C of the copy). |
| `geo_peer_server_side_copy_refusals_total` | counter | Per `origin` and `reason`, as above: refusals of a copy inside the store, after each of which the shard reads and writes for 15 minutes.                                                                                                                                                                                                                                   |
| `geo_peer_copy_behind_segments`            | gauge   | Per `origin`: segments that the shadow partitions list and the copy lacks.                                                                                                                                                                                                                                                                                                 |

### Link pulls

Each shard exports these for the linked shadow partitions it pulls, with the labels `origin`,
`stream_id`, `topic_id` and `partition_id` of the shadow partition in this cluster.
`geo_link_pull_state` also has a `state` label.

| Metric                                   | Kind    | Meaning                                                                                                                                                                                                    |
| ---------------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `geo_link_offset_lag`                    | gauge   | Offsets that the origin committed, at its last answer, and the shadow partition does not hold yet.                                                                                                         |
| `geo_link_time_lag_milliseconds`         | gauge   | How long ago the origin stored the last batch that the shadow partition appended. 0 while it holds everything the origin committed.                                                                        |
| `geo_link_pulled_bytes_total`            | counter | Bytes of the batches that the link pulled and appended.                                                                                                                                                    |
| `geo_link_pulled_batches_total`          | counter | Batches that the link pulled and appended.                                                                                                                                                                 |
| `geo_link_bucket_bytes_total`            | counter | Bytes of the batches that the shadow partition took from the origin's bucket, see [Catch up from the origin's bucket](#catch-up-from-the-origins-bucket).                                                  |
| `geo_link_bucket_batches_total`          | counter | Batches that the shadow partition took from the origin's bucket.                                                                                                                                           |
| `geo_link_skipped_offsets_total`         | counter | Offsets that the shadow partition skipped, because the origin removed them before the link pulled them.                                                                                                    |
| `geo_link_refused_position_stores_total` | counter | Stores of the shadow partition's position that the origin refused, so its retention does not hold for the peer. See [The position of the link](#the-position-of-the-link-and-the-retention-of-the-origin). |
| `geo_link_pull_state`                    | gauge   | 1 for the state of the pull, 0 for the others: `pulling`, `catching_up`, `waiting_for_link`, `origin_lost_tail` or `fenced`. See [How the link pulls](#how-the-link-pulls).                                |

A partition's series go when this node stops leading its log.

### Link holds

Each shard exports this on the origin for the partitions of its `geo_link` topics that it leads,
with the labels `origin` of the peer, and `stream_id`, `topic_id` and `partition_id` of the
partition in this cluster.

| Metric                | Kind  | Meaning                                                                                                                                                                                                                                   |
| --------------------- | ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `geo_link_hold_bytes` | gauge | Bytes of the whole segments that the position of the peer keeps past the topic's own retention, up to the cap. See [The position of the link and the retention of the origin](#the-position-of-the-link-and-the-retention-of-the-origin). |

It counts bytes, not time, because the primary sums the segments it already walks for retention,
and bytes are what a hold costs in the bucket on a topic with an expiry or a size limit alike. A
series goes when this node stops leading the partition, or the peer's group stops holding it.

Alert on these first:

- `object_store_identity_verified` at 0: the node cannot write geo topics.
- `fresh_upload_failures` or `fresh_sends_denied` that keep growing: producers are refused.
- `partition_long_term_rewrite_lag_messages` or `fresh_object_oldest_age_seconds` that keep
  growing: publication stopped, and the window a destroyed cluster would lose grows with them.
- `fresh_sweeps_held` at 1 for longer than 10 minutes: the sweeps delete no fresh object, and the
  object gauges no longer move.
- `partition_long_term_delayed_sends` that keeps growing: the rewrites fall behind and the
  producers of those partitions are slowed.
- `partition_long_term_segments` near 65,536: the log stops taking segments when it is full.
- `geo_peer_identity_verified` at 0 or `geo_shadow_topics_stale` above 0: a peer is not read.
- `geo_link_state` other than `connected` for a peer with a link, or
  `geo_link_identity_mismatches_total` that grows: the link does not reach the peer, or reaches
  another cluster.
- `geo_shadow_topics_unlinked` above 0: a peer has `geo_link` topics and no link to pull them.
- `geo_link_pull_state` other than `pulling` or `catching_up`, or
  `geo_link_time_lag_milliseconds` that keeps growing: a linked shadow topic falls behind its
  origin, and the origin holds more of its bucket for it. `origin_lost_tail` needs an operator,
  and so does a `fenced` state that lasts.
- `geo_link_skipped_offsets_total` that grows: a linked shadow topic lost messages that its
  origin removed before the link pulled them.
- `geo_link_refused_position_stores_total` that grows: the origin does not hold its retention
  for a linked shadow topic, so an outage of the link can lose messages that it did not pull yet.
- `geo_link_hold_bytes` that keeps growing on the origin: a peer does not pull, and the origin's
  bucket keeps its backlog until `link_hold_max_age` or `link_hold_max_size` passes.
- `geo_peer_manifests_refused_total` that grows: a peer published a manifest that this cluster
  refused. The shadow partitions keep the last manifest they committed.
- `geo_shadow_manifest_lag_seconds` that keeps growing past a few `manifest_poll_interval`: shadow
  topics fall behind their origin.
- `geo_peer_copy_behind_segments` that keeps growing, `geo_peer_copy_failures_total` that grows
  on every pass, or any `geo_peer_copy_exposed_segments_total`: the copy of a peer falls behind,
  its shadow topics lag by it, and an outage of its region would serve less of it.
- `geo_peer_server_side_copy_refusals_total` with `reason="denied"`: the copy of a peer works, but
  every segment passes through the node, because this cluster may not read the peer's bucket
  from inside the store. Grant the read, see [Copies inside the store](#copies-inside-the-store).

## Tunables

| Key                                              | Default     | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------ | ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `[tiered_storage] fresh_upload_interval`         | `10 ms`     | The shortest time between the starts of two uploads of fresh objects on one shard, unless an object fills to 4 MiB first. `0` uploads as soon as a slot is free. Up to `10 s`. A longer interval makes fewer and larger objects, and makes every producer wait longer. A geo topic can set its own.                                                                                                                                       |
| `[tiered_storage] long_term_backlog_limit`       | `1 GiB`     | The bytes of messages one partition may have committed that no long-term segment holds yet. Past it, the primary holds each send to that partition for 10 ms, up to 250 ms at twice the limit. Past twice it, a `geo_tiered` partition answers with 58, a `geo` one never. Its next rewrite then waits only the shortest interval, 1 s after its last. `0` turns this off. Otherwise at least `64 MiB`.                                   |
| `[tiered_storage] fresh_pending_bytes`           | `32 MiB`    | The most bytes of messages one shard holds for sends to geo topics that have not reached their partitions: in the open window, in fresh objects that upload or wait for a slot, and in stored objects whose partition has no room yet. A send past it is answered with 58 and sent again by the client. A send larger than it still gets in while nothing waits on the shard. At least `4 MiB`, one fresh object.                         |
| `[tiered_storage] fresh_partition_pending_bytes` | `8 MiB`     | The most of `fresh_pending_bytes` that the waiting sends of one partition hold. A send past it is answered with 58 the same way. A send larger than it still gets in while nothing of its partition waits. At least `4 MiB`, and at most `fresh_pending_bytes`.                                                                                                                                                                           |
| `[tiered_storage.jobs] fresh_uploads`            | `16`        | Uploads of fresh objects running at once on one shard, apart from segment uploads. 16 slots cover puts up to 160 ms at the 10 ms default interval. What fresh uploads hold counts in `fresh_pending_bytes`, so more slots take no more memory for them. Consumer position puts on the round shard have as many separate slots again, outside `fresh_pending_bytes`, so a round of many logs does not delay producers.                     |
| `[tiered_storage.jobs] peer_copies`              | `8`         | Jobs of `keep_copy` copies that run at once in each tier service of a shard: in the service of this cluster's store, the copies and merged segment builds inside it, and in the service of a peer's store, the objects that stream through the node. It caps jobs, not requests, and the small reads and the manifest writes have slots of their own. Raise it while `geo_peer_copy_behind_segments` stays above zero. At least 1.        |
| `[geo] positions_publish_interval`               | `1 s`       | How often a node stores the consumer group positions of led partitions in its bucket when changed. A group that commits on read and fails over replays at most this plus the peer's poll interval unless a full source or destination 4,096-entry table blocked publication or adoption. A geo topic can set its own.                                                                                                                     |
| `[geo] consumer_offset_upload_interval`          | `50 ms`     | The shortest time between two puts of a log's positions for the offsets that groups store themselves, whose answers wait for the put. A store that finds no put running and the interval passed is stored at once. A longer interval makes fewer puts under steady stores, and answers them later. `disabled` answers them at the local commit and leaves them to `positions_publish_interval`. Up to `1 s`. A geo topic can set its own. |
| `[geo] positions_poll_interval`                  | `1 s`       | How often a node lists the positions that each peer stores, and asks each linked peer for the positions of `geo_link` topics, and takes those that win. A shorter interval reads the peer's bucket or link more often. The node reads at most once a pass of its partition reconciler, `[sharding] reconcile_periodic_interval`.                                                                                                          |
| `[geo] positions_resume_timeout`                 | `10 s`      | Bounds the startup wait for peer positions on polls and offset reads. It also bounds how long a crowded partition waits for missing peer views before accepting unknown holders. A geo topic can override it. Updates apply at the next start for the startup wait and the next pass for the crowded wait.                                                                                                                                |
| `[geo] manifest_poll_interval`                   | `5 s`       | How often shard 0 of each node lists the manifests of each peer stream for which the node leads a shadow partition. A shorter interval brings published messages to shadow topics sooner, and lists the peer's bucket more often. It is also how often, at most, a linked shadow partition that is behind reads the manifest of its origin's partition, see [Catch up from the origin's bucket](#catch-up-from-the-origins-bucket).       |
| `[geo] long_term_rewrite_max_interval`           | `10 s`      | The longest wait between two rewrites of a geo partition into long-term segments, which a partition with little load waits. Its shadow topics are about this plus `manifest_poll_interval` behind. A lower value publishes sooner, and leaves more and smaller segments on quiet partitions: more merges and manifest stores, still at most one a second. At least `1 s`, which rewrites every second. A geo topic can set its own.       |
| `[geo] link_read_wait`                           | `5 s`       | How long the origin holds a read of the link that finds no new message. A read returns as soon as a message is there, so this does not delay messages. A longer wait sends fewer reads to an idle origin. The origin shortens it to its `[sharding] deferred_poll_max_wait`. At most `10 min`.                                                                                                                                            |
| `[geo] link_read_bytes`                          | `16 MiB`    | The most bytes of messages that one read of the link returns. The origin also cuts a read at its `[sharding] deferred_poll_max_read_bytes`.                                                                                                                                                                                                                                                                                               |
| `[geo] link_partition_read_bytes`                | `1 MiB`     | The most bytes of messages of one partition in one read, so that one busy partition leaves room for the others. At most `link_read_bytes`.                                                                                                                                                                                                                                                                                                |
| `[geo] link_partitions_per_read`                 | `32`        | The most partitions of one node of the origin that one read names. More partitions take more reads. From 1 to 1000.                                                                                                                                                                                                                                                                                                                       |
| `[geo] link_reads_in_flight`                     | `4`         | How many reads of one partition the link keeps at the origin at once. Each starts where the one before it ends, so a new message finds the next read already waiting, and a busy partition gets up to this many reads of `link_partition_read_bytes` per round trip. `1` waits for each answer. Each read is a deferred poll of the link's session, which the origin's `deferred_poll_max_pending_per_session` bounds. From 1 to 32.      |
| `[geo] link_position_interval`                   | `1 s`       | How often, at most, the link stores on the origin how far each shadow partition committed. The origin holds about this much more than the shadow lacks.                                                                                                                                                                                                                                                                                   |
| `[geo] link_hold_max_age`                        | `7 days`    | On the origin: how much longer than a `geo_link` topic's `message_expiry` the position of a peer keeps what the peer did not pull. Past it, retention removes those messages and the peer skips them. No effect on a topic that never expires. `0 s` keeps nothing past the expiry.                                                                                                                                                       |
| `[geo] link_hold_max_size`                       | `unlimited` | On the origin: how many bytes more than its share of `max_topic_size` each partition of a `geo_link` topic keeps for the peers. No effect on a topic without a `max_topic_size`.                                                                                                                                                                                                                                                          |
| `[geo] recover_cluster_uid`                      | empty       | On every node: the `cluster_uid` of a cluster that lost every disk, whose geo topics this cluster takes back from its bucket. See [Recover an origin that lost its disks](#recover-an-origin-that-lost-its-disks).                                                                                                                                                                                                                        |
| `[geo] recover_unproven`                         | `true`      | Whether that recovery also takes the batches no proof names, at the offsets their writer expected. `false` takes back only what the bucket proves.                                                                                                                                                                                                                                                                                        |
| `[geo] recover_accept_link_loss`                 | `false`     | Whether that recovery goes on with a `geo_link` partition while a linked peer gives no answer, or holds offsets the recovery cannot take, as a shadow whose copy breaks. `false` waits for every peer and keeps the topics unwritable. `true` takes the longest tail of the peers that answered whole, and loses what the others hold past it. Delete a recorded peer's record only once you confirmed it holds no shadow of the topic.   |
| `[[geo.recover_links]]`                          | empty       | On every metadata voter, while `recover_cluster_uid` is set: the links of peers that pulled `geo_link` topics and that this cluster neither reads nor pulls from, each an `origin` and a `link` table. Up to 16, apart from the 16 peers. The recovery asks them as it asks the linked peers, and pulls nothing over them.                                                                                                                |
| `[geo] tombstone_grace`                          | `24 h`      | How long this cluster keeps a deleted topic's objects and tombstone. A topic can override this value at the origin. A peer uses its own grace for detached shadows and can remove a store-backed shadow sooner after two minutes of confirmed absence.                                                                                                                                                                                    |
| `[[geo.peers]] keep_copy`                        | `false`     | Whether this cluster keeps a copy of the segments that this peer publishes in its own bucket, and serves the peer's shadow topics from it while the peer's region is down. See [Keep a copy of a peer](#keep-a-copy-of-a-peer).                                                                                                                                                                                                           |
| `[[geo.peers]] keep_copy_topics`                 | empty       | The topics of this peer that the copy holds, as `"<stream>/<topic>"` or `"<stream>/*"` with the names the peer gives them. Empty copies every topic. The others are read from the peer's bucket as without `keep_copy`. Needs `keep_copy`. See [Keep a copy of a peer](#keep-a-copy-of-a-peer).                                                                                                                                           |

The keys that a geo topic can set for itself are in
[Durations of a geo topic](#durations-of-a-geo-topic), with `read_cache_size` and `read_ahead`.

The two bounds of waiting sends protect the memory of a node when the bucket or a partition stops
answering. A node holds at most `fresh_pending_bytes` times its shards for them. The share of one
partition keeps a partition that stops answering from taking the room of the others on its shard.
A send past a bound is refused for a moment, and the SDKs send it again. Raise both when producers
send batches of several MiB to the same partition at once. With batches of 10 KB to 10 MB from 32
producers on 64 partitions, 17 % of sends were refused once at the defaults.
`fresh_sends_denied_partition_share` and `fresh_sends_denied_shard_cap` count these refusals.

The other `[tiered_storage]` keys apply to geo topics as they do to tiered topics: the timeouts
and retries of store calls, and the job caps of `[tiered_storage.jobs]`. Each shard runs one tier
service per peer with the same caps, so the reads of a slow peer take no slot of the cluster's own
bucket. A copy of `keep_copy` that streams through the node takes one of `jobs.uploads` too, see
[How fast the copy keeps up](#how-fast-the-copy-keeps-up).

This version closes fresh objects early at 4 MiB and allows three attempts and 10 seconds per fresh object. Regular rewrites cap long-term segments at 64 MiB, while merges near the segment count limit can reach 1 GiB. The grace period for unnamed fresh objects is 10 minutes. A move can extend that period until the new primary confirms coverage and another 10 minutes pass. An unlisted long-term object stays for one hour.

## Limits of this version

- **Shadow topics serve only published messages.** A message reaches the shadow topics of the
  peers after its origin's next rewrite and manifest and the peer's next listing, seconds after
  its commit, not at its commit.
- **A copy holds only published segments.** With `keep_copy`, a peer's region that goes down
  takes with it the messages that the peer committed and had not published, and the segments
  that this cluster had not copied yet. The store copies inside itself only between buckets of
  one provider that this cluster's credentials can read, see [Copies inside the
  store](#copies-inside-the-store); otherwise every copied byte passes through the node.
- **Only offset stores wait for the bucket.** A poll that commits on read and a delete of an
  offset are answered at their commit. A node whose store identity check of its own
  bucket does not pass publishes no positions, and answers the stores at their commit. A store on
  a detached shadow topic is answered at its commit too: its origin deleted the topic, so no node
  publishes or takes its positions.
- **A position reaches another datacenter one poll after its store.** A group started there
  sooner reads from the position that datacenter took before.
- **A store of exactly the offset a group had when another datacenter's position arrived is not
  seen as a change.** The group keeps reading from the other datacenter's position.
- **Deleted topics leave a node's positions object behind** when the node was down at the
  delete. A node deletes its object of a log its cluster no longer holds while it runs.
- **No encrypted streams.** A geo topic in a stream with an encryption key is refused with
  `FeatureUnavailable` (5), because its sends reach the bucket before the stream's encryption
  runs.
- **Kafka names of shadows.** The Kafka gateway lists a shadow as `<origin>.<topic>`, or under
  the key of an override that targets it. A local topic or an override of the same name is
  hidden while the shadow exists. See [Shadows for Kafka clients](#shadows-for-kafka-clients).
- **No member check for plain consumers and Kafka groups.** A position from another datacenter
  moves them also while they read here. Read a log with one of them in one datacenter at a time.
- **Frozen options, and partitions that only grow.** A geo topic keeps its name and its options,
  including `message_expiry` and `max_topic_size`. Only its durations, read cache keys, local
  retention and its mode between `geo` and `geo_tiered` can change. It can take new
  partitions and never loses one, and keys hashed to partitions move after a growth. In every
  mode it is always `persisted`.
- **No reset of a duration.** An update cannot return a duration of a geo topic to the node's
  setting. Set the node's value instead.
- **Local retention of a `geo_tiered` topic waits for consumers.** A segment that the long-term
  rewrite covers still stays on disk while a stored consumer offset is below its end, as on any
  topic, so one stalled consumer holds the local copy. The partition's stats count only what is
  on local disk.
- **A `geo_tiered` topic loses its unrewritten tail with its origin.** A recovery of an origin
  that lost every disk restores what the long-term segments in the bucket, listed in a manifest or
  not, and the proofs hold, and reports the rest as lost without counting it.
- **A `geo_link` topic without `tiered_storage` is not recovered.** A cluster that lost every disk
  gets it back only by hand, from the shadow topic of a peer. The same holds for a topic whose
  object the bucket did not hold yet.
- **A `geo_link` recovery waits for every linked peer.** A
  [recovery of an origin](#recover-an-origin-that-lost-its-disks) that holds a `geo_link` topic
  restores nothing until every peer answers over the link, or `recover_accept_link_loss` is set. A
  peer that the bucket records as a puller and that the rebuilt cluster has no link settings for
  makes it wait too, until it gets them in `[[geo.recover_links]]` or `[[geo.peers]]` or its
  record is deleted. It does not compare the shadow's incarnation with the bucket's.
- **Upgrade all geo peer clusters to revision 28 in one maintenance window.** Revision 27 rejects a whole `IGGYPOS3` object or link page containing forgotten kinds 3 and 4. It publishes no forgotten records, which can block cleanup on revision 28 and cause 3024 for new holders. For rollback, restore every data directory and object-store root together. Revision 27 rejects version 3 snapshots, `IGGYRPL2`, `IGGYPOS3` and marked offset prepares. It treats versioned notes and adoptions as no-ops.
- **Peers on older builds stop following this build's manifests.** This build writes manifests
  that 0.10.1-edge.2 and earlier builds cannot decode, so their shadows of this cluster's topics
  take no new segment until they are upgraded. Upgrade the clusters that hold shadows first, see
  the upgrade guide of the server.
- **A restored topic takes the node's segment size**, not the one the lost cluster gave it.
- **A peer follows one recovery at a time.** The rebuilt cluster names only the cluster it
  recovered, so a peer that missed a recovery refuses the cluster after it.
- **Consumer positions of a `geo_link` topic are not in the bucket.** The rebuilt cluster takes
  them from its linked peers, as any starting cluster does, see
  [Positions of `geo_link` topics](#positions-of-geo_link-topics).
- **A peer that is down holds the origin's bucket up to a cap.** The origin keeps every message
  that the peer did not pull for up to `[geo] link_hold_max_age` past `message_expiry`, 7 days by
  default, and `link_hold_max_size` past each partition's share of `max_topic_size`, unlimited by
  default. A topic with a size limit and no expiry is held without limit unless
  `link_hold_max_size` is set. A peer away for longer loses what it did not pull. A group of a peer
  that a node does not name in `[[geo.peers]]` holds nothing on that node.
- **A lost tail is not repaired.** A linked shadow partition whose origin lost offsets that the
  shadow holds keeps them, and pulls again only above its own end.
- **Pulls start with the link settings of the node.** Settings added to a peer take effect when
  the node restarts with them.
- **Offset stores of `geo_link` topics do not wait for peers.** After a local commit, a peer can lag by `positions_publish_interval` plus its `positions_poll_interval`. A full table can block publication or adoption for longer. Missing peer views can also delay a new holder on a crowded partition by up to `positions_resume_timeout`.
- **A whole cluster that restarts serves no positions of `geo_link` topics until its nodes read
  them again.** Its nodes keep them in memory only and read them again from their partitions. A
  node answers for a log at its first round after its storage is verified and each of its
  replicas of the log is built and has joined a normal view, which can take longer than
  `positions_publish_interval` after the start. Until then it answers the peers' requests for
  the log with `TransientNotAccepted`.
- **Each cluster's geo topic is created there.** Adoption creates only shadow topics. Nothing
  checks that the geo topics of the same name in two clusters have the same partition count or
  options.
- **A recreated topic waits for its old shadow.** A peer can adopt the new topic of the same name once the old shadow expires or the store confirms its absence for two minutes.
- **A cluster with geo topics needs an origin.** Without `[geo] origin`, a geo topic takes no
  messages.
- **Up to 16 peers.** A cluster reads at most 16 peers. A recovery also dials up to 16 peers of
  `[[geo.recover_links]]`, which pull nothing.
- **Geo topics do not lock the store identity claim.** Once a topic is tiered, replica 0 never
  claims the prefix again. A geo topic does not have that effect: replica 0 keeps claiming again
  after any check that did not pass. With the `fs` backend, keep the mount of the bucket directory
  reliable, or a dropped mount is claimed as an empty bucket.
- **Retention works on whole long-term segments.** Retention removes the oldest long-term segments
  that expired or exceed the size budget, never the last one, and never past the lowest offset
  that a consumer or consumer group of the origin cluster committed on the partition. The size
  budget of one partition is at least 64 MiB.
- **Deleting segments keeps the bucket.** A client's delete of segments on a geo topic does not
  remove long-term segments. Only retention and a delete of the topic do.
- **65,536 long-term segments per partition.** Merges keep the count down. A full log takes no new
  segment until merges or retention free room.
- **No origin name for the topic in this cluster.** A client cannot read the origin of the
  cluster it is connected to, so a geo consumer labels those messages as local only.
