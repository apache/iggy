<!-- markdownlint-disable MD053 -->

- Feature Name: `tiered_storage`
- Start Date: 2026-09-29
- RFC PR: [apache/iggy#4404](https://github.com/apache/iggy/pull/4404)
- Discussion: [apache/iggy#4685](https://github.com/apache/iggy/discussions/4685)
- Iggy Issue: [apache/iggy#4686](https://github.com/apache/iggy/issues/4686)

## Summary

[summary]: #summary

Move sealed segment files from a partition's local directory to an object store (S3 and compatible
stores first, GCS and Azure Blob behind the same abstraction) and serve them back through an
in-memory read cache, without changing what clients see. The partition primary uploads a segment once it
seals and commits a `tiered_up_to_offset` floor to the partition's state-machine log, a second log
of the partition's consensus group that shares the data log's op sequence but holds no messages,
where a small state machine applies it on every replica. Each replica
may then evict its local copy under a per-topic local retention policy. A tiered segment stays in
the partition's segment list, backed by a small local marker, so offset and timestamp resolution
never touch the network. Total retention is evaluated on the primary over local and remote data
together and replicated as the existing `TruncatePartition` watermark. Object store access goes
through an Iggy-owned abstraction with one compio-native HTTP transport and a small signer per
provider, so no third-party storage crate and no tokio runtime enter the server.

## Motivation

[motivation]: #motivation

Local disk alone does not scale to terabyte partitions, and most reads target the tail. Operators
size NVMe for peak retention today and pay for it whether the data is read or not. Tiered storage
keeps hot data on local disk and moves cold data to storage that costs an order of magnitude less,
while reads of that data stay transparent to clients and go through a local cache.

The expected outcomes are:

- Retention expressed in total data rather than local disk size, with a separate, smaller local
  retention envelope.
- Local disk usage bounded by the local envelope, independent of total retention.
- Reads of tiered data served through a cache. A cold poll with a local index can fetch just the
  requested log range. A shard that lacks the index fetches or rebuilds it once.
- A bucket layout that is self-describing enough to be the foundation for backups and restores.
- The same tier service, provider layer, key layout and cache reusable by any later storage mode.

This RFC targets the following model: a replicated local log stays the write path, the
acknowledgement never waits on object storage, and sealed segments are copied out afterwards. It
does not propose a diskless architecture. Object-storage-first systems were surveyed for mechanics
worth borrowing (see [Prior art](#prior-art)). The write path they use is rejected here because the
VSR log already sequences and replicates, which is the job their coordinators exist for. A topic mode
with the semantics of Redpanda's cloud topics, where a write is acknowledged once its data is in
object storage and the VSR log still orders it, is a follow-up built on this RFC, together with
partitions that follow another cluster's bucket. Both have since shipped as geo topics (see
[Forward compatibility](#forward-compatibility)). The README
advertises "data backups and archiving to disk or S3", and no archiver exists on master. This RFC
is what makes that sentence true.

## Guide-level explanation

[guide-level-explanation]: #guide-level-explanation

### For operators

Tiered storage is enabled per node by choosing a backend in `config.toml`, and switched on per
topic. A node needs a backend and, for the object store backends, credentials:

```toml
[tiered_storage]
backend = "s3"                # "none" (default) | "fs" | "s3" | "gcs"
bucket = "iggy-prod"
endpoint = ""                 # empty = AWS; set for MinIO, Ceph, R2
prefix = "iggy"               # credentials from the config, the environment or the node's role
```

At boot the node probes the bucket once and refuses to start only on a deterministic
misconfiguration, such as rejected credentials, a missing bucket, or a store that ignores
conditional creates. A transient failure boots the node with `object_store_unreachable` raised, so
a restart during a store outage never costs the cluster a replica. The credentials need list, get, put and delete on the prefix, and the prefix must have no
lifecycle rule that deletes or archives objects: Iggy deletes them itself, and an archived object
cannot be read without a restore. The `fs` backend points at a directory on another filesystem. It
is what tests use and what "archive to disk" means.

Every node must reach the same store, and matching configuration cannot prove it: per-node `fs`
directories at one path, or a MinIO on each node's `localhost`, look identical. The cluster writes a
store identity object carrying its `cluster_uid` (see [Object layout](#object-layout)) under its
prefix, and a node uploads, evicts or deletes objects only after reading that object back through
its own backend since it booted. Enabling tiering on a topic is refused while any node cannot. A
store outage can prevent a replica from confirming a floored segment. It keeps the local log
until it can confirm the remote copy. A missing or different identity stops uploads, eviction and
deletions. Remote reads of the node's own store are not gated by the identity. A node booted
during an outage evicts nothing until the store returns. A node that finds tiered segments on disk with no
backend configured refuses to boot.

A topic opts in with options, at creation or later:

```text
iggy topic create my-stream events 8 none 30d \
  --set tiered_storage=true \
  --set local_retention_age=6h \
  --set local_retention_size=50GiB \
  --set segment_max_age=1h
```

From then on `message_expiry` and `max_topic_size` mean total data, local and remote together, and
`local_retention_age` and `local_retention_size` bound what stays on local disk once it is safely
in the store. Enabling `tiered_storage` is one-way until rehydration exists: an update or reset
that turns it off is refused with `OptionNotUpdatable`.

Each node exports read cache and fetch counters, the store identity and reachability gauges, the
shard's oldest segment upload lag, and the anomalies the verify pass and the orphan sweep find. A store outage affects neither producers
nor consumers of warm data while the disk has room: uploads retry, the floor stops, and cold reads
have their own admission cap. Local disk usage can grow beyond the envelope as segments awaiting
remote confirmation stay on disk. An outage that
outlasts the disk meets the node's [free-space reserve](#free-space-reserve), and producers get the
retryable `TransientNotAccepted` (58) instead of a full disk.

### For client developers

Nothing changes on the wire. A poll for a range that spans remote and local segments returns one
response, exactly as today. With a local index a cold poll can fetch just the needed log ranges.
A missing local index costs additional requests to check and fetch the remote hint or to rebuild
it from the log. Concurrent polls share that work on the partition primary. If the store is slow,
the poll returns what it read within a bounded wait, or `TransientNotAccepted` (58) if it read
nothing, and the SDKs retry 58. A store failure no retry can fix (rejected credentials, an archived or missing
object) answers a new non-retryable error, `TieredReadFailed`.

Consumer offsets, consumer groups, auto-commit and time-based polls behave the same. A segment that
a slow consumer has not read yet may be evicted locally, because the data remains readable. It is
never deleted from the store while a committed consumer offset points before it, except the offsets
of external consumer groups, which never hold retention.

### For contributors

A tiered segment has location `Remote`. Its `.log` has left the disk. The first poll that needs the
index uses the retained `.index`, fetches the hint or rebuilds it from the remote log. A marker in
the partition's chain file lets boot restore the segment metadata without the network. The poll plan
resolves a local or remote source per segment.
Remote segments are read through a read cache that the shard's own tier tasks fill with ranged
GETs, and a walk crosses into the next segment at byte zero, whatever its source.

All object store I/O lives in a new `core/object_store` crate behind an `ObjectStore` trait, with
`fs`, `s3`, `gcs` and in-memory implementations behind the same contract tests, and `azure` later. Object store requests run as cooperative tasks on the shard that owns the partition and
never block it.

## Reference-level explanation

[reference-level-explanation]: #reference-level-explanation

### Facts about master this design depends on

Verified on `master @ 6ce2f92a9`, before this RFC was implemented. The partition plane has since
gained the state-machine facility this RFC adds.

- Sealed segments hold only committed data and are byte-identical across replicas: the primary
  alone assigns offsets, checksums and timestamps, and encrypts payloads once. The sparse `.index`
  differs per replica. Rolls are keyed on committed bytes and decided by the same rule at
  materialization and in the WAL at prepare time, and `segment_size` is create-only.
- Every disk-backed partition has a WAL that writes bodies into the public `.log` at prepare time and
  always hard-links its tail and checkpoint-cursor segments. Boot reads the checkpoint-cursor
  segment's `.log`, restores replicated partition state from a checkpoint cut at the data log's
  commit point, and replays the WAL above it.
- Boot finds segments by their `.log` files, unlinks an `.index` or `.anchor` without one, refuses a
  gap as a hole unless an `.anchor` covers it, and accepts a missing front prefix. A refused
  partition is rebuilt from its peers.
- Partition file work runs on a per-shard I/O lane, one job per partition at a time, and a job that
  outlives its deadline stops the node. The install backup links every file in one such job.
- Retention is local per replica and removes sealed segments only, stopping at the WAL checkpoint
  and the consumer barrier, which external groups never hold. On a topic whose active segment never
  fills, `message_expiry` removes nothing.
- `DeleteSegments` resolves an offset on the primary, unclamped by the barrier, and commits
  `TruncatePartition`, raising `deleted_up_to_offset` in the metadata plane. Every replica enforces
  it clamped by the barrier, and its apply refuses a stale incarnation. Topic and partition deletes
  are two-phase: a history fence in the partition log, then completion in metadata.
- Segments contain only message batches, and offsets are independent of op numbers. Replicated
  partition state (consumer offsets, fences, session retirement, dedup receipts, producer state)
  rides the data log's journal and pipeline beside message batches, applies at commit in op order,
  is checkpointed at the commit point and travels in state transfer. Every prepare carries the
  partition incarnation. The partition plane has no general state-machine facility.
- A partition is replicated by its topic's members, every node by default, and only the primary
  serves polls. Primaries are spread and
  rebalanced through a drained view change that waits only for pending history writes. Nodes can
  differ in shard count. Consensus repair never reads sealed segment bytes.
- A disk poll runs as a detached task on the pump's thread and returns through a bounded completion
  lane that rejects new polls with 58 when full. The requester waits at most 10 s, and the SDKs do
  not retry its expiry. A failed disk walk returns an empty poll.
- Upgrades require fresh storage: boot refuses a different `STORAGE_FORMAT`, and the replica
  handshake refuses peers with a different release or storage format.
- Shards have no blocking thread pool, the server runs no tokio runtime, and `cyper`, a
  compio-native HTTP client, is already in use.
- Topic options live in a catalog with create-only, updatable and read-only keys and compile-time
  defaults. A node refuses a resource whose critical-keys marker names a key it does not know, but
  master records the marker only on update.

### Object layout

```text
{prefix}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}.log
{prefix}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}.index
{prefix}/meta/{stream_id}/{topic_id}/{partition_id}/{created_revision}/manifest.bin
```

Stream, topic and partition ids are reused after deletion, so `created_revision`, unique across the
cluster, identifies the partition incarnation. The segment key names its first offset. A replacement
segment starting there uses the same key. The cluster claims
its prefix through the store identity object, which carries `cluster_uid`, the id of the metadata
change log: the checksum of its first committed operation, which differs between two clusters of
the same name. Master's `cluster_id` cannot serve, since it is
a hash of the cluster name, whose default every cluster shares. A node whose `cluster_uid` differs
from the identity object's neither uploads, evicts, deletes nor reads remote segments under that
prefix, so a second cluster, or a cluster rebuilt empty, pointed at an occupied prefix is refused
instead of overwriting or deleting what is there: the operator picks a new prefix or restores from
it. Only a partition configured to follow another cluster reads under that cluster's prefix. A
partition builds every key from the prefix its chain file records (see
[The local marker](#the-local-marker)), never from its local ids at read time. The zero-padded stem
matches the on-disk name, so a listing sorts by offset.

The `.log` object holds the canonical bytes of a sealed segment, including the original ciphertext
for an encrypted stream. Its user metadata carries the offsets, timestamps, size and log hash, so a
listing plus HEAD rebuilds segment metadata without a download. New `.index` objects carry the same
segment metadata. Their own length depends on the uploader's sparse index stride.

### The local marker

A tiered segment leaves a marker, a small fixed-size record holding its offsets, timestamps, size,
incarnation and commit-path checksum, with a checksum of its own. Markers live in one file per
partition, `remote.chain`, rather than one per segment, which halves the files a remote segment
leaves for the install backup to link under its deadline. The chain file records the partition's
object prefix once, when the file is created, and holds each sealed segment's hash, the advances
whose check is pending, the markers and a trim point: the front
the replica's own retention left, recorded when it applies the enable of
`tiered_storage` and raised before any later front move unlinks anything. A partition created on a
tiered topic gets the file with its directory. Writes to the file are crash-safe, and eviction
appends and fsyncs a marker before it unlinks the `.log`. A lost chain file or a lost front is
either rebuilt and verified against the store, or the partition is rebuilt from its peers. A
replica never drives a front truncation or an object deletion from a front it cannot verify, and an
unverified front on the primary must not stall the floor. A state-transfer install carries the
sender's trim point. Until a replica holds the file it neither evicts nor, as primary, uploads,
deletes objects or truncates the front.

Boot rules:

- A torn last marker is truncated, since its `.log` was never unlinked. Any other undecodable record
  refuses the partition, because a marker read as absent would silently drop a tiered prefix.
- A stem with a marker and no `.log` is tiered, and its `.index` and `.anchor` are kept. A stem with
  both is local, and eviction resumes without re-uploading.
- Tiered segments are always a prefix of the chain, below the WAL checkpoint-cursor segment.
  Contiguity uses marker bounds, a missing middle `.log` with no marker is still a hole, and an
  `.anchor` gap is admitted whichever side is tiered.
- A crash can leave local files behind a durable trim. Boot checks the chain's partition
  identity and verifies that the trim covers each retired log completely. It checks the WAL
  checkpoint and the retained chain before reclaiming those files. The first live segment
  must start at or below the trim point plus one. Metadata at boot can trail the last
  truncation the replica enforced.
- A missing chain file is not a refusal by itself, since boot cannot tell it from a crash between
  the enable and the file's creation. A replica whose local log starts where nothing can be missing
  starts a new chain. Otherwise it rebuilds its markers from the store, only below its first local
  segment and never above the floor, and refuses the partition when a front stays unaccounted for.
  The rebuilt trim point is the truncation metadata already committed, so a rebuild drives no new
  truncation or deletion. A partition with no local data is never rebuilt from the store. Only the
  chain records which segments the consumer barrier kept below that truncation, so a replicated
  partition whose barrier lies below it is refused and rebuilt from its peers when its first local
  segment starts above the offset after the barrier and a floor or a leftover `.index` or `.anchor`
  shows that a segment left its disk. An offset that did not load counts as lying below every
  segment.
- A marker of another incarnation is quarantined with the partition. Quarantine, converge and the
  install sweep handle the chain file beside the other partition files.

In memory a segment gains a location, `Local`, `Uploaded` or `Remote`, and tiered segments stay in
the segment list, so resolving a poll's start by offset or timestamp is unchanged.

### Roles

Each replica checks the uploaded segment against its commit-path hash when checking a floor
advance. A mismatch blocks the floor advance and eviction. The hash describes the bytes consensus
agreed on rather than what a disk returns later. A segment not fully hashed that way, because it
sealed or was active before the replica applied the enable, or arrived by state transfer, is
hashed once from disk, a weaker guarantee named as such. Hashes are durable from the moment
they exist: a replica keeps each segment's hash, each applied advance's hash until its check has
run, and the check's result. State transfer carries them, so no restart, snapshot or install
loses a hash or a pending check.

Before evicting an indexed segment, a replica also checks that the remote index points to the
right batch boundaries. With a matching provider CRC32C and a readable local copy, this check
scans the local log and samples the remote body. If the local scan cannot verify the log, the
replica verifies the remote log and index using range reads.

#### Primary: upload and floor advancement

Upload is primary-gated. A segment is queued when it seals, and a per-shard loop finds local sealed
segments above the floor. Uploads are strictly oldest-first per partition, one in flight at a time,
so a seal never overtakes a backlog and enabling tiering on a topic with sealed history uploads
that history first. Uploads are rate-limited so they do not take the network from replication, a
partition whose eviction waits on its floor goes first, a growing upload lag raises an alarm, and a
failed upload retries with backoff and blocks the floor.

A rebalance does not wait for uploads: the old primary cancels them when it loses primacy. The new
primary first applies every command committed before its view started, so it acts on the latest
floor. It then lists the partition's prefix once to rebuild its deletion cursor, commits any
front truncation its trim point needs (see [Retention](#retention)), and only then uploads,
skipping every segment that is not `Local`.

Upload reads the sealed `.log` up to its committed size through its own file descriptor, which keeps
working if retention unlinks the file. It validates every batch checksum and compares the stream's
hash with the commit-path hash, so a primary's media fault fails the upload and raises an alarm
instead of reaching the store. The store verifies a body checksum, and the upload counts only when
it matches. A `.log` key that already exists counts as uploaded only after a HEAD shows the same
size, checksum and segment metadata. Before publishing the local index, the uploader matches each
entry's position, offset and timestamp to a batch in that same log traversal. If the store declines
the log PUT early, the uploader finishes the traversal before writing the hint. An index can start
at a later batch or repeat an identical entry. A lookup before its first entry starts at byte zero.
The hint size is bounded by the maximum number of batch headers in the largest legal segment,
times the index entry size. To reuse a whole index under a start-offset key, the uploader checks
the size bound and segment metadata, then verifies its entries against the batches in the stored
log. It replaces an unbound or stale hint using the observed index ETag. A concurrent change forces a retry from the log. The uploader rechecks the
log before reporting success. If retention retired the segment during upload, its objects are
scheduled for deletion and no advance covers it. The watermark alone never deletes an object.

On success the primary commits `AdvanceTieredFloor { start, up_to, hash }` through the partition's
state-machine log: the first offset the advance covers, the segment's last offset and its
commit-path hash. `start` is the segment's first offset, or `floor + 1` when no
offset between the two holds a message, because each is at or below `deleted_up_to_offset` or inside
a gap a durable `.anchor` records. Master's boot re-anchor leaves such a gap on a single-replica
partition after a crash that lost unflushed messages, and without this case the floor would stop
there forever. The command is fenced by view and bound to the partition incarnation like every op
of the group, apply still refuses a gap, and every replica checks the hash against its own bytes,
so a command a former primary prepared can only repeat a true statement.

#### Every replica: local eviction

A pass on the pump picks the segments. Before unlinking a local log, the replica verifies the
remote log and index outside the partition I/O lane. If the remote index is missing, it verifies
that the recorded log can rebuild it. The lane runs one local eviction job per confirmed segment.
A pass is staged when the floor rises, as
truncation enforcement is today, and by the cleaner's timer for segments that age out of the local
envelope with no floor change. Each pass replaces the queued cutoff so a wider local envelope can
keep logs whose eviction has not started.

The eligible run starts at the front and stops at the first of: the active segment, the WAL tail
segment, the WAL checkpoint-cursor segment, a segment that ends above the floor, a segment whose
hash check has not passed, or the local retention budget being satisfied. The WAL links its tail
and checkpoint-cursor segments and boot reads the latter, so evicting either would wedge boot on
every replica and free nothing. The run does not consult the consumer barrier. Per segment the job
appends the marker, fsyncs it and unlinks the `.log`. The owner then marks the segment `Remote` and,
as retention does after an unlink, drops what still names the file. The total size is unchanged.

The hash check compares each advance with the replica's own segment, which must end at `up_to` and
hash to `hash`. It runs when the advance applies: the ops that filled and sealed the segment precede
the advance in the group's op sequence, so every replica has committed them by then. A mismatch
never evicts that segment and raises a divergence alarm.

#### Free-space reserve

Tiered storage must never turn a store outage or a stalled floor into a full disk: each node keeps a
free-space reserve large enough for reclaim to run, producers get the retryable error before it is
crossed, and a shortfall on one node alone must not stop the cluster. The reserve exists because a
stalled floor frees nothing on any replica, every reclaim step writes before it frees, and master
stops a node whose WAL write fails. A partition whose ingest outruns its uploads is not throttled
on its own: it is bounded by the node's reserve like every other partition.

#### Partition state machines

The floor is replicated per-partition state that is not user data, and queue semantics, log
compaction and the key-value store need the same kind of state. This RFC therefore adds a general
facility for partition state machines and makes the floor its first machine. It follows Redpanda's
model, where state machines live on the partition's own consensus group, with one difference: the
commands are stored apart from the messages.

Every partition's consensus group gains a second log, the **state-machine log**. The group still
orders one op sequence, and each op is either a data op or a command, stored in exactly one of the
two logs. The data log keeps what it holds on master, message batches and the existing control
ops, so its journal, WAL and segments never see a command, and the state-machine log holds only
commands. Message offsets are already independent of op numbers, so neither log needs a mapping
between the two, where Redpanda's shared log needs an offset translator. Because the sequence is
shared, a command is prepared, fenced by view, committed and repaired like any op, both logs have
the same members and primary by construction, and on every replica a command applies only after
every op before it, including the data it describes. Recovery, repair and state transfer read both
logs and merge them by op number.

The facility provides:

- **Ownership.** Each command type has exactly one owning machine, and the facility applies every
  committed command to its owner in op order. A machine sees only its own commands.
- **Deterministic apply.** Apply reads only the command and the machine's own state, finishes in
  bounded time on the pump, and leaves slow work, such as eviction, to side effects staged after
  it. A command its machine refuses commits as a no-op, so a refusal never stops a replica, while a
  failure to persist the log stops it, as for data ops.
- **A shared checkpoint.** The data log's checkpoint is the group's one replay point. A snapshot of
  every machine at that op is durable before the data log publishes it, and rides as an optional
  tail of the checkpoint, written only when some machine holds state, so a partition with no
  machine state keeps its checkpoint unchanged. Boot restores both and replays the merged sequence
  above it, and the state-machine journal drops commands only below it.
- **State transfer.** An install carries the machines' snapshot with the data checkpoint at the
  transfer's commit point.
- **A share of the pipeline.** Commands share the group's pipeline with message batches under a cap
  on the slots they may hold, so a busy machine never stalls producers.
- **Primacy.** A new primary acts on a machine's state only after applying every command committed
  before its view started.

Mixed-version clusters cannot form, so no replica meets a command or a snapshot it does not know,
and a new machine or command type is a storage format change. The existing control ops stay in the
data log. Since the sequence is shared, moving one into a machine later changes where it is stored,
not when it applies.

#### The tiered floor machine

The machine holds one value, `tiered_up_to_offset`, empty until the first advance. Its state
belongs to the partition incarnation like the rest of the group's state, so it carries no
incarnation of its own and is removed with the incarnation. `AdvanceTieredFloor` applies as
follows:

- A `start` above `floor + 1` is refused, so the floor never jumps over a segment nobody uploaded.
  An empty floor counts as `floor + 1 = 0`. A `start` above `up_to` is refused.
- Otherwise the floor becomes `max(floor, up_to)`, so a repeated or lower advance changes nothing.

The state holds no per-segment data: keys and markers carry the segment list, so the snapshot stays
a few bytes, and each replica checks the hash outside the machine. The floor is monotone for the
life of the partition incarnation.

`TruncatePartition` stays in the metadata plane, where it already ships (see
[Unresolved questions](#unresolved-questions)).

### Segment lifecycle

| State | Local files | Remote | Transition out |
| --- | --- | --- | --- |
| Active | `.log` (written by the WAL), `.index` | none | rotation seals it |
| Sealed, local | `.log`, `.index` | none | primary upload succeeds |
| Uploaded | `.log`, `.index`, a marker if a crash interrupted eviction | `.log`, `.index` | floor committed, hash checked, local retention exceeded |
| Remote | marker, `.index` (optional) | `.log`, recoverable `.index` | total retention raises `deleted_up_to_offset` |
| Retired | none | deleted | terminal |

A segment never moves back from Remote to Sealed-local in the first delivery.

#### Bounding how long data stays unuploaded

Uploading part of the active segment would create objects that match no local file, and a replica
cannot roll by its own clock, because segment boundaries must be a function of the batches alone.
Batch timestamps qualify: the primary assigns them and every replica stores them unchanged. So the
age bound is a roll rule with no new operation. With the topic option `segment_max_age`, a batch
whose timestamp is at least `segment_max_age` past the active segment's first timestamp seals it
and starts the next one, at the same batch on every replica, so segments stay byte-identical. A
primary whose clock lags only delays a roll. One whose clock ran ahead leaves a far-future stamp
that master's monotone stamp floor carries forward, and the roll stays silent until the wall clock
passes it.

Both roll sites, materialization and the WAL at prepare time, apply the rule identically, so the
WAL's durable state gains `segment_max_age` and each cursor's first timestamp, a WAL format change,
restored from a batch header whenever a cursor is rewound or rebuilt. The rule also makes an
existing master defect likelier: a WAL truncation below a roll unlinks the rolled-into `.log` only
when the replacement re-rolls at the same offset, and boot refuses a leftover file as a hole, so
truncation must unlink every rolled `.log` above the rewound tail. `segment_max_age` is create-only
for the reason `segment_size` is: an update arrives through the metadata plane, unordered with the
data log, so replicas would roll at different batches.

The rule is not a tiering option. On any topic that keeps receiving writes it bounds how long the
active segment stays unsealed, gaps included, since the first batch after a gap seals the old
segment, and it lets `message_expiry` reach data on a topic that never fills a segment. A fully idle
partition is left open, because a roll ordered with the batches needs an operation in the data log.

`segment_max_age` is at least 10 minutes, Redpanda's lower bound for the same setting. Each segment
costs two PUTs, a floor command, a marker, an eviction job and in-memory state on every replica, and
the bound caps that at 144 segments a day per partition, so an adjacent-segment merger stays an
optimization. A topic with `preallocate_segments` cannot set it: preallocation reserves a full
`segment_size` per segment, so every small age-rolled segment would pin a full segment's space.

### Read path

The poll plan carries a local or remote source per segment, decided on the pump from the segment's
location. The plan stops where the poll's byte budget runs out rather than at the tail, because
remote segments make the chain as long as total retention. A walk that finds a segment planned as
local already evicted re-plans it as remote instead of failing the poll.

#### Read cache

Each shard keeps an in-memory cache of fixed-size blocks of remote objects, keyed by the full object
key, so the prefix and `created_revision` are part of every key and no incarnation ever reads
another's blocks. A poll's range maps to the blocks it overlaps, adjacent missing blocks are fetched
in one GET, and readers of the same block share one fetch. A fetch fills the cache even when its
poll stopped waiting, so the retry hits it.

Eviction is scan-resistant: a long sequential read turns over only a small part of the budget and
cannot evict blocks several consumers share. Readahead adapts to sequential readers, runs in a job
class that never competes with a waiting poll, and keeps what it fetched apart until its reader
arrives. Each shard has its own budget, with no cross-shard coordination, because a partition's
blocks are only ever read by the shard that owns it. A topic may limit what its partitions hold, as
a limit drawn from the shard's budget rather than a reservation, and may set its readahead. The
cache is lost on restart, and a cache of zero size reads each walk's range straight from the store.

#### Indexes for remote segments

A cold reader uses the local sparse index when available. For a key named by start offset alone,
the reader checks the remote index's segment metadata against the log before downloading the index.
Each ranged GET must match the observed index ETag and size. If a replacement makes a previously
valid range start past the end, the poll retries. An accepted index has entries that ascend inside
the log.

If the hint is missing, oversized, unbound or belongs to a different log, the reader rebuilds a local sparse
index by walking the recorded length of the log. It reads at most 1 MiB per GET, checks that all
ranges come from one object version and verifies batch checksums and offsets. It publishes the
completed index through the same staging file and rename as a normal fetch. A cold read of legacy
data can therefore cost one scan per local index rebuild. If retention retires the segment while
the fetch is reading it, waiting polls receive a retryable result. The fetch stops after the
outstanding request. Long-term segments key the log and index by both offsets. A reader fetches
the index for that exact range.

#### Latency, timeouts and errors

Tiering gives the poll plan the error channel it lacks today. Every wait a poll makes on the tier
sits under one deadline, set at admission and short enough that the reply, and any HTTP relay to
the primary, lands inside the 10 s read timeout, whose expiry the SDKs do not retry. A poll past its
deadline returns the batches it has, or 58 when it has none, and the fetch keeps running so the
retry hits the cache. Cold polls have their own per-shard admission cap, checked before a poll takes
a completion-lane slot, so a store outage never refuses a warm poll. A failed fetch is remembered
with backoff, so client retries reply at once and cost the store nothing.

Transient store errors (throttling, timeouts, transport errors, a full cache) reply 58. Permanent
ones (rejected credentials, an archived or missing object, a failed precondition, a malformed
response) reply a new non-retryable code, `TieredReadFailed`, which every SDK learns. The Java SDK's poll path, which retries 58 every 50 ms,
gains the backoff the Rust SDK has. Batch-checksum validation is always on for remote reads. Only
the primary serves polls, so cold reads and uploads happen on the same node, and after a rebalance
the new primary's cache is cold.

### Retention

| Envelope | Options | Applies to | Decided by | Consumer barrier |
| --- | --- | --- | --- | --- |
| Local | `local_retention_age`, `local_retention_size` | uploaded sealed segments | each replica, locally | no |
| Total | `message_expiry`, `max_topic_size`, `DeleteSegments` | local and remote together | primary, replicated as `TruncatePartition` | yes |

For a tiered topic only the primary evaluates total retention, and per-replica expiry is off, so
every replica's chain loses remote segments only through the replicated watermark. The primary
evaluates expiry and size over the full chain, counting remote segments by their markers, clamps the
result to the consumer barrier and commits `TruncatePartition`. Truncation enforcement removes a
remote segment's marker and index as it removes local files, and every removal path drops a
segment's marker whatever its location, so a marker left by an interrupted eviction cannot
resurrect a removed segment.

Before a topic enables tiering, each replica expires its prefix by its own clock, so fronts can
differ and the primary's need not be the furthest. Each replica records its front as the chain
file's trim point when it applies the enable. A primary whose trim point is above both the floor and
`deleted_up_to_offset` commits `TruncatePartition` up to it before uploading, so its first advance
passes the contiguity rule. The bound is the recorded and verified trim point (see
[The local marker](#the-local-marker)), never the first segment the primary happens to hold. On the
peers it removes only data the primary itself had expired or lost before tiering, which master's
boot accepts and nothing afterwards can tell from expiry.

The primary deletes objects only of segments its own barrier-clamped removal accepted, never
straight from the watermark, because `DeleteSegments` resolves its offset unclamped and the
watermark can sit above segments every replica still keeps. A replica that becomes primary lists the
prefix once and deletes every object whose segment ends at or below `deleted_up_to_offset`, its own
verified trim point and every consumer offset it committed or staged, which covers a primary move
mid-deletion and an upload that landed after its segment was deleted. It deletes nothing while the
offset of a consumer did not load, since a peer may keep a segment for it, and serves no state
transfer of the partition then, since the receiver would replace its own offsets with a table that
lacks that offset. It keeps a bounded number of those that its listing reads above that bound, and
deletes each once the bound passes the end its log records. The same primary lists the prefix again
and reads on from the first segment it did not read, after a read above the bound failed, after its
kept set was full, and after its queue of segments to delete was full. It never deletes merely below
its own front, since a replica that expired further before tiering has a front above segments its
peers still hold as markers.

A store that rewinds a consumer cancels a delete from the moment the primary stages it. The
cancellation stops only the requests the primary has not sent yet, so a backup that applies the
rewind, online or offline through the delete, can keep the marker of a segment whose objects a sent
request removes.

Deletion is two-phase: an object becomes deletable only a grace period after the removal that
retired it was accepted, and no housekeeping job deletes an object younger than the grace period,
whatever the reason. The grace covers a cold poll that resolved a key just before the truncation,
and a freshly uploaded object whose floor command has not landed yet. Deletion is idempotent and
bounded per pass. For keys named by start offset the delete checks the log's recorded range,
then deletes the observed index and log under their respective ETags. The store has no atomic
two-key delete. Identical index bytes may keep their ETag when the log widens. If only the hint
is deleted, cold readers can rebuild it. A late bound hint left without its log can be reclaimed
when its recorded range is eligible. A legacy orphan with no range stays until key reuse or
incarnation deletion. The partition's size statistic keeps meaning total retained bytes.

### Tier service and backends

All tier work runs on the shard that owns the partition, as cooperative compio tasks, with no
thread pool. Only calls that would block a shard, name resolution and `fs` directory listings, run
on short-lived threads. Each shard has one tier service owning its HTTP client, its slice of the cache and its
per-class caps. Every job runs as a detached task, the way disk polls do, never inline in a frame
handler, so the pump, including the consensus tick, keeps running between the task's awaits. Two
rules keep a 1 GiB upload from delaying the pump:

- Work is done in pieces, each ending in a real I/O await, and CPU-only stretches such as hashing
  yield to the reactor periodically, never inside a frame body.
- Concurrency is capped per class with a single-threaded counting semaphore, and demand fetches for
  waiting polls are never starved by uploads or speculative fetches. Object deletes run on their own
  quota, never gated on idleness, so deletion keeps pace with creation, and the rest of
  housekeeping (verify, manifests, the orphan sweep) runs when the shard is idle, within a quota.

Tier jobs do not run on the partition I/O lane. The lane holds one job per partition and stops the
node when a job outlives its deadline, so an upload there would block the partition's
materialization and could take the node down on a slow store. Only local file mutations, eviction
and marker and index removal, go through the lane. The `fs` provider never blocks a shard thread on
store I/O, and a hung mount affects only the provider, which sees it as a store outage.

#### The abstraction

The `ObjectStore` trait has a streamed PUT of exact length with an optional conditional create, a
ranged GET, HEAD, batch DELETE, a paged LIST, and an upload in parts that becomes one object only
when it completes. Keys are plain strings, errors are typed, and retries and timeouts live above
the trait. A tiered segment is one streamed PUT, since Iggy never produces a tiered segment above
the single-PUT limit, and no provider holds a whole tiered segment in memory. A put whose outcome
is unknown may be sent again: an attempt that finds its own object already there counts as a
success, so a slow put can get a second attempt without risking a duplicate.
Each provider is a sans-I/O signer, URL layout and response parser, unit-tested against recorded
fixtures, over one compio-native HTTP client per shard (`cyper` over rustls) whose hostname
resolution never blocks the shard.

The `s3` provider (AWS S3, MinIO, Ceph RGW, R2), `fs` (a directory on another filesystem, used by
Docker-free tests) and in-memory stores for tests and benchmarks ship first. `gcs`, over the GCS
JSON API, followed in phase 6, since GCS's S3 interoperability does not honour conditional creates.
`azure`, for Azure Blob including hierarchical namespaces, and `sim`, a store for the deterministic
simulator with fault injection, remain to be built. Every provider uses the store's conditional create and a
store-verified body checksum where the store offers them, and `fs` publishes atomically, so a crash
never leaves a torn object under a final key. Credentials are refreshed once per node and shared
with every shard: static first, then instance metadata, web identity and the GCS and Azure workload
identities. An upload has no total deadline, so a large segment on a congested link is never
restarted for being slow, but one that makes no progress is cancelled and retried, and one whose
shard loses primacy or whose incarnation retires is cancelled for good.

### Cluster interactions

- **State transfer.** The chain file travels as one artifact rather than one entry per segment,
  since the transfer manifest's entry count is capped. The receiver installs it, trim point
  included, with the machines' snapshot, and fetches indexes lazily. Only the contiguous stored
  prefix travels as chain records alone. At the first unconfirmed local segment the sender
  includes its log bytes and those of the remaining local suffix. Before retiring a local
  backup in favor of remote records, the receiver verifies the replacements and rechecks
  their object versions.
- **Delete.** The history fence of a two-phase delete is an op of the same sequence, so no floor
  command commits after it, and the next incarnation starts with an empty floor. When metadata
  completes the delete, the reconciler removes the directory, and the metadata primary queues its
  prefix for object deletion. An orphan sweep lists `{prefix}/` at incarnation granularity under a
  metadata revision snapshot, as a safety net. It deletes an incarnation only after two sweeps in a
  row found it absent from metadata and its newest object is past a grace period, and never touches
  objects older than the cluster's claim of the prefix.
- **Manifest object.** The primary uploads `manifest.bin` under `meta/` when the remote set changes,
  rate-limited. It is derived, never the source of truth for a live cluster, and serves followers in
  other clusters and the cross-check of a chain file rebuilt from the store. Its format is versioned
  and documented, and it is written after every object it names, because a follower reads it as the
  source of truth. A plain tiered topic is never restored from the bucket alone: it acknowledges a
  send before upload, so the bucket holds only a prefix of the log, and a restore would present a
  shorter log as the whole one.
- **Verify pass.** Housekeeping on the primary HEADs the stored segments once a day within a quota
  and compares each object's size and checksum with the partition's record, so a missing or
  divergent object is reported as an anomaly rather than found by a reader. Such an object above
  what total retention removed is data loss, never repaired automatically.

### Forward compatibility

Two follow-ups build on this RFC: partitions that follow another cluster's bucket, so a cluster in
another datacenter serves that data from object storage, and a topic mode with the semantics of
Redpanda's cloud topics: a write is acknowledged once its data is in object storage, the VSR log
still orders it, and any cluster that can read the bucket can serve it. Neither is designed here,
and neither commits to Redpanda's mechanism. Both have since shipped as geo topics and the shadow
topics that follow them.

The first is settled as far as it constrains this RFC. Each cluster has a bucket of its own and is
the only writer under its prefix. A cluster that follows another reads that cluster's prefix, and
nothing else connects the two: no data is replicated between clusters and none is copied between
buckets. A followed partition is a log of its own at the origin's offsets, next to the following
cluster's writable log of the same topic. The two are never merged and never ordered against each
other, so both clusters accept writes without coordinating. A follower learns what it can read from
the manifest alone, so it sees a segment once that segment is sealed, stored and listed there.

This RFC keeps both follow-ups possible:

- **Recorded prefixes.** Keys come from the prefix each chain file records, so a partition can name
  objects it did not upload under its own ids, as a follower or a restored partition must.
- **Read-only foreign prefixes.** A partition configured to follow another cluster reads under that
  cluster's prefix and runs none of the primary's store duties: no uploads, deletions, front
  truncations or sweeps.
- **The manifest as a contract.** It lists the floor, the trim point and the remote segments with
  their checksums, in a versioned format. A follower trusts nothing else: an object that no manifest
  lists is not committed data.
- **Recoverable sparse index.** Upload publishes the hint before advancing the floor. If retention
  later races that hint, the canonical log still supplies the cold reader's index.
- **Ranges, not segments.** A remote source in the poll plan names an object and a byte range in
  it, so data a later mode stores in objects other than whole segments can be read through the same
  plan, cache and deadline.
- **Shared machinery.** The tier service, providers, credentials, store identity, cache and the
  partition state-machine facility serve any later mode.

Left to the follow-ups: retention that accounts for followers, since the deletion grace covers
in-cluster readers only; stream keys for encrypted topics read by another cluster; consumer
positions that move with a failover between clusters, one per origin log; how far a follower lags,
which the seal and upload delay bounds here and only the object-storage write path lowers; and that
write path itself, its acknowledgement latency and how its data becomes per-partition objects,
including whether that data lands as this RFC's segment objects, sharing one read path, retention
and manifest, or in a format of its own.

### Configuration

The server section names the backend and its location (bucket, prefix and endpoint for `s3` and
`gcs`, a path for `fs`), the credentials, and the read cache's size and readahead, which topics can
override. It joins the server configuration with defaults, so existing files keep working, and
credentials follow the pattern of the cluster secrets, so they never appear in printed or
serialized configuration. Concurrency, bandwidth, timeouts, retries, the poll deadline, deletion
pacing and the orphan sweep's grace are tuning knobs settled in implementation. The free-space
reserve is a node setting, since it protects every partition on the disk. The defaults are
provisional until measured under load.

Topic options are catalog keys. Their defaults are catalog constants, not server configuration, so
there are no server-level local retention defaults.

| Key | Kind | Mutability | Default | Critical | Notes |
| --- | --- | --- | --- | --- | --- |
| `tiered_storage` | Bool | off to on only | off | yes | a new catalog mutability: turning it off is refused with `OptionNotUpdatable`; enabling is refused while any node cannot read the store identity |
| `local_retention_age` | expiry-style | updatable | 1 day | no | typed to tell "catalog default" from "unlimited", as `message_expiry` is; an explicit value above a finite `message_expiry` is refused, and the default yields to a shorter one |
| `local_retention_size` | size-style | updatable | unlimited | no | per topic, divided by partition count like `max_topic_size`; an explicit value above a finite `max_topic_size` is refused |
| `segment_max_age` | expiry-style | create-only | never | yes | age roll on any topic, tiered or not; at least 10 minutes; refused together with `preallocate_segments` |

The local keys mirror the total ones, and their cross-key rules are checked on create and update,
at admission and at apply, the way `max_topic_size` is checked against `segment_size`.
`tiered_storage` is critical so that a node that does not understand it refuses the topic instead of
serving it without tiering, and `segment_max_age` because a node that ignored it would roll at
different batches from its peers. Master records critical keys only on an update, so create
admission records explicitly set critical keys as well.

### Invariants

1. A replica evicts a local segment only when it ends at or below the committed floor and its own
   commit-path hash equals the advance's. The floor advances only after the primary stored both
   objects with every upload check passed (see [Roles](#roles)). No replica ever drops the last
   copy of committed data.
2. Replicas of the same sealed segment produce identical `.log` bytes. An uploader creates the log
   conditionally and verifies an existing log against the segment record. A replacement segment can
   reuse the first offset after the previous log is retired. An index bound to the old record is
   then rebuilt or replaced.
3. Local eviction never touches the active segment, the WAL tail or checkpoint-cursor segment, or a
   sealed segment not yet uploaded. Tiered segments are always a prefix of the chain.
4. Boot accepts a chain whose prefix is markers and refuses every other missing `.log`, every
   undecodable record but a torn last marker, and a front above the trim point. Outside rebuilding
   a lost chain file, boot never checks the chain against another plane.
5. Reads are transparent: a poll walk crosses a remote-to-local boundary by continuing at byte zero
   of the next segment, whichever source it has.
6. Deletion from the store is decided by the primary and replicated as an offset watermark, never
   by per-replica clocks, and objects are deleted only for segments a barrier-clamped removal
   accepted. A front truncation goes no higher than a verified trim point, so a front lost after
   the enable never reaches the peers or the store.
7. The tiered floor is monotone for the life of a partition incarnation, and an advance applies only
   to the incarnation it names and only contiguously with the floor.
8. The consumer barrier applies to total retention and to nothing else.
9. A segment with a local `.log` is read locally. The store is consulted only for segments whose
   local copy is gone.
10. The store must honour conditional creates, which the boot probe and the identity check
    enforce, since the identity object depends on them. A segment upload still never trusts one
    alone: neither a precondition failure nor an existing `.log` key is success without a size and
    checksum match.
11. Every tier wait of a poll runs under one deadline inside the read timeout, and cold polls never
    hold more completion-lane slots than their own cap, so a store outage never refuses a warm poll.
12. Tiering never fills a data disk. Producers are refused before a node crosses its free-space
    reserve, so reclaim can always run once the floor moves again.

### Failure handling

| Failure | Behaviour |
| --- | --- |
| Store unreachable during upload | Uploads retry with backoff, the floor stays and eviction waits. Producers and consumers are unaffected while the disk has room, and the upload lag gauge rises. Producers are refused before the free-space reserve, and eviction frees the space once the store returns. |
| Store unreachable during a cold poll | The poll returns what it read within its deadline, or 58. Fetches keep running past the deadline, so retries hit the cache, and the cold admission cap keeps warm polls serving. |
| Store refuses for a permanent reason | `TieredReadFailed`, which no SDK retries, and an alarm naming the cause. |
| Primary dies or is moved mid-upload | The old primary cancels its uploads. The new one starts from the latest committed floor, lists the prefix, truncates to a verified trim point if needed and re-uploads. An existing `.log` key counts only after a size and checksum match, and an existing `.index` is reused only for the same log record. |
| Upload lands after its segment was deleted | The uploader schedules the object's deletion. The listing on becoming primary catches what a lost primary left. |
| Primary's stream hash or a batch checksum fails during upload | The upload fails, the floor stays and an alarm rises. The other replicas still hold good copies. |
| Replica's hash differs from the advance's | That replica never evicts the segment and raises a divergence alarm. |
| Crash during eviction | A torn last marker is truncated at boot, and its `.log` was never unlinked. A marker beside its `.log` is a local segment whose eviction resumes without re-upload. The marker is fsynced before the unlink, so no crash leaves a hole. |
| Undecodable chain record, or chain front above its trim point | Boot refuses the partition and it is rebuilt from its peers, so a lost front never reaches the front truncation. |
| Chain file missing on a tiered partition | The replica rebuilds its markers from the store before serving the partition, or refuses it when a front stays unaccounted for or a segment that the consumer barrier kept below the committed truncation is not on local disk. The rebuilt trim point drives no truncation or deletion until verified. A single replica is rebuilt anyway, and its consumers below the offset it serves from skip to it. |
| Single-replica re-anchor gap | The `.anchor` stays beside the segment, and the segment's advance carries `start = floor + 1`, so the floor and eviction keep moving. |
| Log object missing on GET | Deletes stop at every committed or staged consumer offset, so a segment a replica still lists keeps its objects. A backup can still list one that it keeps for a rewind whose delete was already sent, as described under deletion, or one it holds until it applies the truncation. If it leads first, a poll from `first` or an older explicit offset reads objects that are gone, reported as `TieredReadFailed` and a metric. |
| Replica behind in the partition's op sequence | It evicts less until it applies the latest floor. Reads are unaffected. |
| Replica restarts or is rebuilt by state transfer | Markers rebuild segment metadata, fetched indexes stay on disk and the read cache starts empty. The floor comes back from the machines' snapshot at the checkpoint and the commands above it, or with the install's snapshot. |
| State-machine log or checkpoint unreadable | Boot refuses the partition and it is rebuilt from its peers, as for the data log. |
| Topic or partition deleted during an upload | No floor command commits after the delete's history fence, and the metadata primary queues the prefix for deletion. |
| WAL still hard-links an evicted segment | Eviction never touches the WAL tail or checkpoint-cursor segment. Below them, unlinking the public name is what retention does today. |
| Cache full | The cache trims on the failed reservation. A fetch that still finds no room fails as transient, and the poll replies 58. |
| Node boots during a store outage | It boots with `object_store_unreachable` raised and evicts nothing until it has read the store identity. Only a deterministic misconfiguration refuses boot. |
| Node finds the store identity missing or different | The node neither uploads, evicts nor deletes objects. Enabling tiering is refused until every node reads it. |
| Chain file present but the store lost or replaced an object | The verify pass reports it once found and once cleared. Nothing is repaired. |
| Clock skew against the store | One re-sign with the offset the store's rejection reports. A second failure is a hard error. |

### Implementation plan

Each phase is one reviewable PR or a short stack. The phases form a graph, not a chain:

| Phase | Needs |
| --- | --- |
| 1. Local model and the `fs` store | nothing |
| 2. Partition state machines and the floor | nothing |
| 3. Tier service and S3 | phase 1, for the trait and the semaphore only |
| 4. End to end | phases 1, 2 and 3 |
| 5. Age roll | the master fix that unlinks rolled `.log` files on WAL truncation |
| 6. The bucket as an archive | phase 4; the GCS and Azure providers need only phase 3 |

Phases 1, 2, 3 and 5 can proceed in parallel, and phase 4 is where the branches join. The on-disk
changes landed behind one `STORAGE_FORMAT` bump when tiering was enabled, so an older binary refuses
the directory instead of unlinking kept indexes and accepting a missing tiered prefix as a front
trim.

1. **Local model without a network.** The `ObjectStore` trait, the `fs` provider, the provider
   contract tests and the counting semaphore. On top of them the segment location and commit-path
   hash, the chain file with its boot rules and its rebuild from the store, eviction driven by a
   test-set floor, remote sources in the poll plan and the read cache, all against `fs`.
2. **Partition state machines and the floor.** The state-machine log in the partition's consensus
   group with its journal, checkpoint, recovery, repair, state transfer and pipeline share, the
   machine registry, then the floor machine and the per-replica hash check.
3. **Tier service and S3 provider.** The per-shard tier service with piece-wise tasks and class
   caps, the S3 provider, conditional create, the boot probe, retries, credentials, the `sim`
   backend, configuration, metrics, and a pump tick latency metric, the server's first latency
   distribution. Its defaults are provisional until phase 4 measures them.
4. **End to end.** The upload loop and the duties of a new primary, eviction staged on floor apply,
   the poll error channel and `TieredReadFailed` in every SDK, topic options and the store
   identity, the retention split, primary object deletion and the orphan sweep, the chain file in
   state transfer, and the free-space reserve. An upload backlog first exists here, so this phase
   also measures uploads, cold reads, eviction and deletion together on one shard against the pump
   tick latency, which settles the tuning defaults.
5. **Age roll.** `segment_max_age` as a general topic option, the roll rule in materialization and
   the WAL, and the WAL format change. Independent of tiering, so it can land first.
6. **The bucket as an archive.** Manifests under `meta/`, the verify pass, the orphan sweep, the
   rebuild of a lost chain file, and the GCS and Azure providers. Anything that watches manifests
   detects change by ETag: one LIST of a `meta/` prefix, then a conditional GET. Shallow restore of
   a plain tiered topic was dropped (see [Cluster interactions](#cluster-interactions)).

Tests per phase: crash-point and boot tests against `fs` and the simulator's storage harness for
phases 1 and 5, simulator scenarios with view changes, repair and restarts across both logs for
phase 2, provider contract tests against `fs` and S3 and GCS emulators for phase 3, and three-node
integration scenarios under `--features vsr` for phase 4.

Status: phases 1 to 5 and phase 6 without Azure are done. Still to be done: the `sim` store with
fault injection and the simulator scenarios that use it, the Azure provider, and defaults measured
under load.

## Drawbacks

[drawbacks]: #drawbacks

- Every partition's consensus group gains a second log, so recovery, repair, state transfer and
  checkpointing each handle two stores merged by op number, and commands take pipeline slots from
  message batches. The floor adds one command per uploaded segment, negligible at the default 1 GiB
  segment size but chatty with a short `segment_max_age` on many slow partitions.
- A new crate with its own HTTP client, signers and provider parsers is code the project has to own
  and keep correct against each provider's quirks, where a vendor SDK would have absorbed them.
- Tier work shares the shard's thread with producers and consumers, and compio has no scheduling
  groups to cap its CPU share. Piece-wise work with explicit yields and per-class caps bound how
  long the pump waits, but a shard with many cold readers and a large upload backlog gives tiering
  more of its CPU than a shares-based scheduler would.
- The state-transfer manifest, boot recovery, quarantine, converge and the install sweep all learn
  about a new file type, and each of those paths has crash-consistency rules to extend.
- Cold reads add a latency mode clients have not seen before. A poll can take tens to hundreds of
  milliseconds and can reply with a transient error, or with the new `TieredReadFailed`, which every
  SDK has to learn.
- Enabling tiering on a topic is a one-way door until rehydration is built, even for a topic that
  never uploaded anything.
- Every replica of a tiered topic hashes every committed byte once more on its pump.
- A quiet partition at the default segment size holds its active segment locally until the age roll
  lands, and a fully idle one holds it until its next write even then, so the bucket can trail the
  log by up to one segment per partition.
- Uploading at seal stores the local envelope twice, on disk and in the bucket, and uploads data
  that total retention may delete before it ever leaves the envelope. A topic whose total retention
  is close to its local retention pays for tiering and gets little from it.

## Rationale and alternatives

[rationale-and-alternatives]: #rationale-and-alternatives

### Why upload at seal rather than when a segment leaves the local envelope

The alternative uploads a segment only once local retention wants it gone. That saves storing the
local window twice and skips uploading data that total retention deletes first, and it is worse on
every other count:

- **Backup.** Uploading at seal keeps the bucket at most one segment per partition behind the log,
  bounded in time once the age roll lands. Uploading at the envelope's edge leaves the whole local
  window, hours or days of data, with no copy outside the cluster, and the bucket can serve as an
  archive and restore source only if it is close to complete.
- **Upload precedes eviction.** Once the segment leaves the envelope, the upload and floor
  commit can already be complete. The replica confirms the stored copy before freeing local space.
- **Smoother load.** Uploads follow the write rate, one segment per seal. With uploads at the
  envelope's edge, lowering a local retention option turns much of the envelope into an upload
  burst. With uploads at seal the cleaner can verify copies already present in the store.
- **One loop.** The upload loop needs only "sealed and above the floor", not a second evaluation of
  local retention on the primary that must agree with every replica's own.

The cost is recorded under drawbacks. KIP-405 and Redpanda make the same choice: both copy a
segment once it rolls, independently of local retention.

### Why a replicated floor rather than per-replica knowledge

One primary uploads each sealed segment and commits its floor advance. Every replica applies the
same advance and checks the segment hash. Before local eviction it also confirms that the stored
copy is still readable.

### Why the state machine holds one offset, not a manifest

Deterministic keys plus local markers carry the per-segment information for a live cluster, so the
state machine holds only the floor and its snapshot stays a few bytes wherever it is persisted. The
cost is that a fresh replica learns its remote segments from a peer through state transfer rather
than from the bucket, and restore from the bucket needs the lazily uploaded manifest. Both are
accepted.

### Why a second log in the partition's own group

The partition's consensus group already has the members, the primary, the view fencing and the
incarnation every machine needs. Each alternative lacks one of them. The metadata plane is one
cluster-wide group on one shard, reaches a partition's shard through a reconcile pass and is not
ordered with the partition's data. A control group per shard needs members independent of a node's
shard count while members now vary per topic, and the partition primary would forward every
command to another group's primary. A second group per partition doubles the groups, and its
primary can differ from the data primary after an election.

Inside the group, putting commands into the data log, as master does with its fences and session
retirement, would work for the floor at one command per gigabyte. The facility exists for machines
with far higher rates, such as per-message delivery state, and the data journal and WAL would then
carry every machine's commands. A second log keeps them for messages and gives the machines a
checkpoint of their own. The log shares the group's op sequence rather than having its own, so view
change, repair and commit keep working on one sequence and each command applies after the data it
describes, which a separate sequence would have to rebuild with cross-log ordering rules. Redpanda
shares one Raft log between data and state machines and needs an offset translator to keep its
commands out of Kafka offsets. Iggy's message offsets are independent of op numbers already, so
the split here is about storage, not offsets.

### Why an Iggy-owned object store abstraction

OpenDAL's S3 and GCS paths are tokio-bound through reqwest, and every vendor SDK drags a second
runtime into a server that runs none. The team ruled out third-party storage crates. Other systems
made the same choice (see [Prior art](#prior-art)): hand-written signers, their own HTTP client, a
per-shard connection pool and credential refresh in one place. Owning the abstraction also puts
every provider under one contract test suite.

### Why on-shard tasks rather than worker threads

compio has no scheduling groups, and discussion #3312 preferred staying on the shard with
cooperative yielding to keep shared-nothing and core affinity. The repository already has the two
primitives on-shard work needs: detached tasks that return through a completion lane, which is how
disk polls run, and an explicit yield to the reactor, which state transfer already uses for exactly
this kind of long walk. Worker threads would have needed cross-thread channels, a second client per
thread and a cache whose accounting lived off-shard, none of which exists today, while a cache
partitioned by shard needs no coordination at all. The partition I/O lane added in #4311 is not the
home either: it runs one job per partition under a deadline that stops the node, and the shard's
blocking-call offload runs one call at a time. The cost, a soft rather than hard cap on tiering's
CPU share, is recorded under drawbacks and watched through a pump tick latency metric.

### Why not a diskless architecture

WarpStream, Bufstream, KIP-1150 and Ursa batch many partitions into one object per broker, upload,
and have a coordinator assign offsets after the PUT. Their ack floor is buffer plus PUT plus commit,
250 to 500 ms at p50. Iggy's VSR log already sequences and replicates, which is the job those
coordinators exist for, and the only sub-10 ms diskless variants front object storage with a
replicated-disk WAL, which is what Iggy already has. Tiered storage with prompt uploads and small
local retention gives the same cost profile at lower ack latency. The semantics of Redpanda's cloud
topics fit, because there the replicated log stays the sequencer and only the payload reaches the
store before the acknowledgement. Those semantics are a planned follow-up for topics that trade ack
latency for cross-zone and cross-cluster reach (see [Forward compatibility](#forward-compatibility)).

### Impact of not doing this

Retention stays bounded by local NVMe, terabyte partitions stay expensive, backups stay a
connector-level copy that cannot be read back, and the README keeps advertising a feature that does
not exist.

## Prior art

[prior-art]: #prior-art

- **Redpanda tiered storage.** Leader-only uploads gated on the term, a Raft-replicated archival
  state machine with a lazily uploaded manifest, a local-deletion fence at the last uploaded offset,
  a persistent chunk cache, its own HTTP client and signers, scheduling groups for CPU fairness, and
  a scrubber that records anomalies without repairing them. This RFC copies the upload loop, the
  cache admission and persistence, the retry model and the probing rules. It diverges on what the
  state machine holds (one offset, not the manifest), on conditional PUTs (possible here because
  bytes are replica-identical), on stitching one poll across remote and local segments, and on
  explicit yields plus per-class caps instead of scheduling groups. Its state machines share the
  partition's Raft log with the data, and every machine sees every batch, so the slowest paces the
  rest. This RFC keeps the shared sequence and the per-machine snapshots, stores commands in their
  own log and gives each command type one owner. Its cloud topics replicate placeholders through
  Raft for data uploaded in multi-partition objects before the ack, reconcile it into per-partition
  objects, and let read replicas in another cluster follow the reconciled metadata from the bucket,
  the semantics this RFC's planned follow-ups aim for.
- **Apache Kafka KIP-405** tiered storage and **Apache Pulsar** ledger offload: the same shape as
  this RFC, whole sealed units copied to per-partition objects with an index object beside them.
- **Rivet's SQLite storage engine** (July 2026): a replicated hot tier with S3 never on the write
  path and a cold tier that doubles as the backup, with immutable keys, leases and watermarks kept
  in the metadata store, and two-phase deletion with a grace period. Borrowed: the grace period and
  the checksum comparison in the verify pass. Its later broker replacement supplies the ETag polling
  used for manifests here, and its listing cost, growing with the square of the node count, is why
  LIST stays off every hot path in this RFC.
- **KIP-1150 Diskless Topics** (accepted 2026-03-02) and Aiven's Inkless. KIP-1165 converts diskless
  data into ordinary KIP-405 segments through a per-partition leader, the strongest external signal
  that per-partition segment objects are the long-term format and that tiering should come first.
- **WarpStream, Confluent Freight, AutoMQ, Bufstream, StreamNative Ursa.** Object-storage-first
  streaming. Borrowed: treating API cost as a design input, LIST only for orphan reconciliation,
  cold readers isolated from the cache (Inkless), adaptive readahead (AutoMQ). Rejected: the
  leaderless coordinator, shared multi-partition write objects, asynchronous commits.
- **turbopuffer and SlateDB.** Object-store-native with conditional writes as the fencing primitive.
  SlateDB's measurement that large aligned cache parts cause p99 spikes motivated the small first
  fetch for cold polls.
- **Iggy discussions [#3312](https://github.com/apache/iggy/discussions/3312) and
  [#3232](https://github.com/apache/iggy/discussions/3232).** #3312 is the pre-RFC thread for this
  document. It converged on native compio access rather than OpenDAL, a local index, and
  infrastructure before format work, its participants prefer on-shard uploads with yielding, and
  hubcio prefers shipping sealed-segment compression first. #3232's spike against real S3 with
  `rusty-s3` and `cyper` established the transport this RFC assumes.

## Unresolved questions

[unresolved-questions]: #unresolved-questions

Open design decisions:

- **Master's control ops as machines.** Consumer offsets, fences, session retirement and producer
  state could move into machines. The shared sequence keeps their order, so only their storage,
  checkpoint and transfer format would change.
- **Compression ordering.** Per-flush-unit compression at seal is compatible with ranged GETs and
  whole-object compression is not. If compression lands first, tiering uploads segments unchanged.
- **Cache warmth after a primary move.** Warming the target during the drain, or accepting a burst
  of GETs after each move.
- **The idle-partition roll and an updatable age.** Both need a roll ordered with the batches, a
  data-log operation. Whether either is worth one is open.
- **Encryption at rest for unencrypted streams.** Bucket-side encryption headers, or plaintext
  objects documented as such. Encrypted streams already yield ciphertext objects.
- **A `segment_size` floor for tiered topics** above the catalog's 1 MiB, settled by measurement.
- **Placement and store identity.** Whether the rebalance should avoid giving primacy to a node that
  cannot read the store identity, rather than letting that node refuse the partition.
- **Identity and remote reads.** Remote reads of a node's own store are not gated by the store
  identity today. Whether a node whose identity check fails should also stop serving them is open.
- **Self-healing from local copies.** Re-uploading a missing object from a backup's local copy is
  cheap because segments are byte-identical. The verify pass only reports a missing object today.

Settled in implementation:

- **Total retention's watermark.** `TruncatePartition` stays in the metadata plane for tiered
  topics.
- **The segment checksum in the object key.** Not added: keys hold offsets only.
- **Eager WAL checkpoints.** Eviction that stops at the checkpoint-cursor segment requests a new
  checkpoint.
- **Indexes in the cache.** A remote segment's `.index` stays on disk once fetched and is not moved
  into the read cache.

Out of scope for this RFC: the two follow-ups in [Forward compatibility](#forward-compatibility),
which build on it, and, addressable later independently of it, restore and mount from the manifest,
adjacent-segment merging, compression at rest and log compaction,
protocol-aware recovery from a tiered object, stats wire fields, CLI and Web UI visibility,
rehydration, advisory local retention once a disk-space manager exists, and direct I/O.

Simulator versus integration coverage: the deterministic simulator covers the protocol (the floor
across view changes, restarts and slot reuse, the eviction rules, the chain file in state transfer,
the orphan sweep, the `sim` store with injected faults), and its storage harness covers the chain
file's crash points and boot rules and the two roll sites agreeing. Simulator partitions have no
directory, so byte-level reads, the read cache and cold-read latency need integration tests against
`fs` and MinIO, and the three-node scenarios need the `--features vsr` cluster harness. Real
provider quirks and cloud credential chains rely on the contract tests and manual verification.
