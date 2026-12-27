# Consumer offset storage

Status: accepted. Replaces the first design ([#4205](https://github.com/apache/iggy/pull/4205),
[#4289](https://github.com/apache/iggy/pull/4289)). Answers
[#3540](https://github.com/apache/iggy/issues/3540). Used by OffsetCommit and OffsetFetch
([#3542](https://github.com/apache/iggy/issues/3542)), and by DeleteGroups and OffsetDelete
([#4511](https://github.com/apache/iggy/issues/4511)).

## Decision

Kafka group offsets go in a third Iggy consumer kind, `ConsumerKind::ExternalGroup` (wire kind 3),
next to `Consumer` and `ConsumerGroup`.

| Property | Value |
| --- | --- |
| Key | The partition, plus Iggy consumer group `kafka.cg.<group>` on the mapped topic, resolved by name |
| Value | The Kafka offset as sent. Iggy does not read it |
| Membership | Not needed. The gateway never joins the group |
| Range check | None. 0 on an empty partition and the high watermark are both stored |
| Polling | Refused for this kind |
| Retention | Not held back by these offsets, as in Kafka |
| Group deleted | Its offsets go with it |

## Why not the first design

It stored offsets as `ConsumerGroup` offsets. Two server rules block that:

- Only a member that owns the partition can store or delete a group offset (`fence_group_offset`,
  `core/server/src/namespace.rs:369`). The fence stays. It holds for an empty group too
  (`partition_primary_routing/group_routing.rs:910`).
- A stored offset must be at most the last message, and an empty partition takes none
  (`store_offset_range_error`, `core/partitions/src/iggy_partition/offset_commits.rs:659`). A caught-up Kafka
  consumer commits last + 1. A Java consumer on defaults commits 0 on an empty partition.

A plain `Consumer` key passes both checks, but its name is hashed to 32 bits and deleting a group
leaves it behind.

## Gateway rules

- A commit stores the offset. If group `kafka.cg.<group>` is not on the topic, the gateway creates it
  and stores again. A group that already exists counts as created. An operator can delete the group,
  and the next commit creates it again. In a cluster, the node that holds the partition can learn of
  the new group a moment later. So the second store names the metadata that the node must have, and
  Iggy takes the store only then.
- A store counts only for the topic that the gateway read. At the first commit for a topic, the
  gateway reads the topic from Iggy, with the incarnation of each partition: a number that Iggy
  never gives to a partition again. The store names it, and Iggy refuses the store for any other. So
  if the topic is deleted and created again between that read and the store, the commit answers 14,
  and its offset does not land on the new topic. The Iggy group that such a commit creates can stay
  there without an offset.
- This does not protect a commit for which the gateway reads the topic only after it was created
  again. The gateway then stores the offset on the new topic and answers 0. That can happen at its
  first commit for the topic, and at each commit that makes it read the topic again. So the retry
  after a 14 counts for the new topic too. OffsetCommit v2 to v9 names a topic without its id, so
  the gateway cannot tell that the offset is from the older topic.
- The gateway checks later commits against what it read, as Kafka checks a commit against its
  metadata. It reads the topic again when Iggy's change log shows another one or more partitions,
  when a commit names a partition that it does not know, and after Iggy refused a store.
- A principal that a SASL or certificate listener signs in needs a read or manage permission to
  commit to a topic. It can be global on topics or streams, or on the topic's stream, or on the
  topic. Iggy needs the same from a user that creates a consumer group. `DescribeAcls` shows the
  global one as `READ` on the group. Without any of them, the partition gets
  `GROUP_AUTHORIZATION_FAILED` (30) and nothing is stored, also for a group that exists. The
  gateway warns of it at most once a minute. If the principal has no such permission on any topic,
  every partition gets 30 before the gateway looks at the group. So a refused commit does not extend
  the session of a member. Stream and topic ids come from Iggy's change log, so a
  topic it does not show yet gets `UNKNOWN_TOPIC_OR_PARTITION` (3), which clients retry. On a
  listener that authenticates no one, any client commits.
- The prefix keeps a Kafka group apart from a native Iggy group with the same name.
- On a geo topic, and on a shadow topic of another datacenter's geo topic, Iggy carries the
  offsets to the other datacenters
  ([`GEO_TOPICS.md`](../../../core/server/docs/GEO_TOPICS.md#plain-consumers-and-kafka-groups)).
  Iggy answers a commit there once the node's bucket holds the offset, about one upload later.
  In another datacenter, a read finds the offsets by the group's name before the gateway creates
  the Iggy group there.
- Group id: 1 to 246 bytes, else `INVALID_GROUP_ID` (24). Iggy names stop at 255. Unlike Kafka,
  an empty id is refused in OffsetCommit and OffsetFetch too.
- Negative offset: delete the key. A missing key or group counts as success. Kafka consumers read any
  negative offset as none.
- Metadata string and leader epoch: dropped here. OffsetFetch returns `""` and -1. The coordinator
  log keeps both, up to 4,096 bytes of metadata as in Kafka (see "More than one gateway").
- No key, unknown group or unknown topic: OffsetFetch returns -1 and no error.
- Any other failed read fails the whole group in OffsetFetch. A lost read never goes back as -1,
  because the consumer then resets its position. A read that its owning shard does not answer in
  time, or that finds the partition not loaded there, comes back from the server as
  `TransientNotAccepted`, not as "no offset".
- After its start, the gateway first reads which topics are shadows of another datacenter. Until
  then it cannot resolve a name that a shadow can have, such as `orders.events`. OffsetFetch and
  OffsetCommit answer 14 for it, and not -1 or 3.
- Null topic list (OffsetFetch v2+): read every Kafka topic that has group `kafka.cg.<group>`. Only
  the partitions with an offset come back. A topic deleted during the read is skipped.
- A failure that a retry can fix goes back as `COORDINATOR_LOAD_IN_PROGRESS` (14). The Java client
  fails an offset call on 6, and fails OffsetFetch on 7. `RequestTooOld` goes back as 14 too: the
  retry is a new request, and storing an offset twice does no harm. So does `HistoryUnavailable`,
  which refuses a call for a partition that was deleted and created again.
- A replayed write that Iggy already applied (`RequestAlreadyApplied`) counts as done.
- A failure sent as `UNKNOWN_SERVER_ERROR` (-1) is logged at `error!`: once per OffsetCommit
  request, and once per group in OffsetFetch.
- Committed offset below the oldest kept message: Fetch reads from the first kept message.

## The `__consumer_offsets` topic

Kafka keeps every commit as a record of its internal topic `__consumer_offsets`, and tools such as
Burrow and kminion's `offsetsTopic` mode read lag from that topic. With
`IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC=true`, the gateway serves it read only:

- At startup, before the listeners bind, the gateway creates Iggy topic `consumer_offsets` in the
  stream of the cluster id (`<default stream>.meta`). It retries a failure that a retry can fix, as
  for the cluster id. The topic has 1 partition and a 7-day expiry, Kafka's default
  `offsets.retention.minutes` and the age past which Burrow drops a commit. The gateway takes a
  topic that exists as it is, and warns when it has no expiry or no size cap. When Iggy refuses to
  read or create the topic, the gateway does not start, and names the permission its Iggy user
  needs.
- Kafka bounds this topic by compaction, which Iggy does not have. So the topic keeps at most
  4 GiB, in 64 MiB segments, and Iggy drops the oldest segments past that cap rather than refuse a
  send. At about 180 bytes a record, that holds some 24 million records. A cluster that appends
  more than about 39 records a second reaches the cap before the expiry, and the feed then holds
  less than 7 days. Burrow and kminion read the feed from its start once, then follow it, so this
  matters only when they start.
- After an OffsetCommit, the gateway appends one record per partition that it answered 0, in
  Kafka's own format: an `OffsetCommitKey` v1 (group, topic, partition) and an `OffsetCommitValue`
  v3 (offset, leader epoch, metadata, commit time), which Kafka 4.0 writes too. Burrow refuses value
  v2, and reads the metadata of v4 with a one-byte length. The value holds the commit's metadata,
  so metadata over Kafka's limit answers `OFFSET_METADATA_TOO_LARGE` (12), as with the coordinator
  log. A negative offset, and each partition that OffsetDelete answers 0, appends a record with no
  value, as Kafka does for a deleted offset. kminion drops that offset. Burrow skips the record and
  keeps the last offset.
- A group that DeleteGroups deletes, or whose offsets expire in the coordinator log, appends what
  Kafka appends. Each topic on which Iggy deleted the group's offsets appends a record with no value
  for each of its partitions, as that deletion lands, also when its request gave up before. So a
  retry that finds the group on fewer topics leaves none out. Once the group is gone from Iggy and
  from the coordinator log, and DeleteGroups answers 0 for it, a `GroupMetadataKey` v2 with no value
  follows. kminion drops the offsets on the first records, and Burrow drops the group only on the
  last one. An expiry that deletes only single partitions appends only their records, because the
  group can hold more.
- With the coordinator log, a topic that Iggy deletes appends a record with no value for each
  offset of it that the log held, as Kafka does, so kminion drops their lag. Without the
  coordinator log, the gateway does not know which groups committed to the topic, and appends
  none. Nor does a deletion that the gateway learns of only later, as one made while every gateway
  was down. kminion then keeps the lag of those offsets until their records expire.
- The records are a feed, not the store. A group reads its offsets back from Iggy as above, and
  the feed never fails a commit. Each gateway queues its records for one writer, which sends them
  in the order they queued, many requests to a send, on an Iggy client of its own. A deletion
  queues its records while its group takes no commit, so each commit of the group queues before
  or after them. Two commits of one group can run at the same time, and each queues its records
  when it ends, so their records can queue in either order.
- A request only queues its records and never waits for the writer, so a slow Iggy delays no
  commit and no deletion. A send that fails in a way that a retry can fix, as a timeout or a lost
  connection, goes again until it lands, before any later record: first after 100 ms, then at
  most every 5 s. A send that times out keeps its partition's lane in the SDK, and the writer
  settles it before it sends again. When Iggy cannot tell how that send ended, the writer abandons
  it and sends again, so its records can land twice, which neither reader minds. A send that Iggy
  refuses for another reason loses its records. The queue holds at most 100,000 records, and a
  request whose records do not fit loses them. At shutdown, the writer gets 3 s to send what
  waits. A failure warns at most once a minute.
- Every gateway appends to the same topic, so the feed holds the commits of every gateway, in the
  order Iggy took them.
- Metadata lists `__consumer_offsets` with `is_internal` set. ListOffsets, Fetch, DescribeConfigs
  and DescribeLogDirs serve it as any other topic. Produce, CreatePartitions, DeleteTopics,
  AlterConfigs and IncrementalAlterConfigs on it answer `INVALID_TOPIC_EXCEPTION` (17), as Kafka
  answers a client's append to an internal topic. CreateTopics answers `TOPIC_ALREADY_EXISTS`
  (36).
- Records written only by native Iggy consumers, which never pass the gateway, are not in the feed.

`kafka-console-consumer.sh --topic __consumer_offsets --formatter
org.apache.kafka.tools.consumer.OffsetsMessageFormatter` prints the records as Kafka's do.

## Calls

- Offset calls run on 4 offset slots. Each slot has an Iggy client for commits and one for reads,
  so a read never waits behind a commit, and no offset call waits behind Produce. The topic listing
  for a null topic list runs on a slot too.
- A request queues at most one call per slot, so a large request cannot hold up the others. Within
  that, its partitions, the groups of a v8 OffsetFetch and the topics of a null topic list run at
  once.
- A partition always takes the same slot. The partitions of a topic take the slots in turn.
- A commit keeps its slot until it ends, or for at most 45 s. The commits of a slot share one
  client, which sends one call at a time, so the commits of a partition reach Iggy in order, even
  after a caller gives up. The first commit of a group on a topic takes up to four calls, because
  the store finds no Iggy group, and the gateway creates it and stores again. No call of a commit
  starts after its 45 s, so an older commit never stores after a newer one.
- A read frees its slot at the deadline. A read cut off there drops its client, so the next read
  does not wait behind it.
- A request gives up at half of the minimum session timeout: 3 s at the default 6 s. A heartbeat
  on the same connection waits behind it, so a request also gives up at half of what is left of
  the session of the member that heartbeats there. A partition that the deadline leaves out
  answers 14 and makes no call.
- Cost: one Iggy call per partition. A null topic list costs one topic listing, one call per Kafka
  topic, and one call per partition of each topic that holds the group.

## Limits

| Limit | Value |
| --- | --- |
| Keys per partition, per kind | 4096, at most 262144: `partition.consumer_offsets_max` |
| Past the limit | `TooManyConsumerOffsets` (3024). Sent as `UNKNOWN_SERVER_ERROR`, logged at `error!` |

DeleteGroups (42) deletes the `kafka.cg.<group>` group on every Kafka topic, and its keys go with
it. OffsetDelete (47) deletes single keys
([`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md#deleting-groups-and-offsets)).

With the coordinator log, the gateway also deletes the offsets of a group without members, 7 days
after its last commit or after it lost its last member, whichever is later (see "More than one
gateway"). Without the log, the gateway deletes nothing on its own. No gateway then knows whether another
gateway or a standalone consumer still uses a group, and Iggy keeps no commit time.

The log does not know a group that committed only before the log was on. It also does not know a
group whose offsets an older gateway dropped from the log. Such a group keeps its keys, as every
group does without the log. They stay until an admin tool deletes the group, or an operator
deletes its Iggy group on each topic:

```bash
iggy consumer-group list <stream> <topic>
iggy consumer-group delete <stream> <topic> kafka.cg.<group>
```

## More than one gateway

With the coordinator log ([`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md#more-than-one-gateway)), the
log decides each offset:

- The coordinator of the group appends each commit to the log with its metadata, its leader epoch,
  the commit time and the topic's incarnation. Then it stores the commit in Iggy as above, and
  answers the client. So a commit takes as long as both writes. The commit counts only once the
  log holds it, and answers `COORDINATOR_LOAD_IN_PROGRESS` (14) when the log does not confirm it in
  the request's time.
- When the log refuses a commit, Iggy keeps what it holds. When the log holds a commit and Iggy
  fails, the client gets the error. Its next commit of that offset stores it in Iggy again.
- At the first commit for a topic, the gateway reads the topic from Iggy. Then it waits until the
  change log shows that topic, so the log names the topic's incarnation. The change log shows a
  topic that was created again up to about a second later. A commit that the change log does not
  catch up with in the request's time answers `COORDINATOR_LOAD_IN_PROGRESS` (14).
- The coordinator checks the member and its generation twice: when the commit arrives, and when
  the commit enters the queue of the log. The group cannot change between the second check and the
  queue. So a commit that waited never replaces a commit of a later generation. It answers the
  code of the second check, for example `ILLEGAL_GENERATION` (22).
- A commit equal to the logged one writes no record, until the logged one reaches its refresh age.
  That age is an hour, or a quarter of the offsets retention, whichever is less. So a group that
  commits on never expires. When a commit writes no record at all, the coordinator makes sure that
  no other gateway took the group over, as for `OffsetFetch` below. If one did, or if the
  coordinator cannot do that in the request's time, the commit answers `NOT_COORDINATOR` (16). After
  that, the coordinator makes the second check of the member here too, because a later generation can
  have logged the same offset.
- A coordinator that lost the group's log partition can append, but its record does not count,
  and the commit answers `NOT_COORDINATOR` (16). Nothing goes to Iggy then. A commit that counted
  before can still be on its way to Iggy. So Iggy can hold an older offset than the log for a
  while. The log answers `OffsetFetch`.
- `OffsetFetch` answers each partition the log holds an offset or a deletion for from the log,
  with the commit metadata. Iggy answers the other partitions, which hold offsets from before the
  log. After `DeleteGroups`, the log holds every offset of the group, so Iggy answers none. The
  coordinator first asks Iggy where the log partition ends, which costs one poll. So it never
  answers an offset older than one that another gateway confirmed before the request.
- Iggy answers every partition of a geo topic, which a shadow topic reads as, because another
  datacenter can move the group's offsets there and only Iggy holds what it moved. The change log
  tells the gateway which topics are geo. The log adds its commit metadata and leader epoch where
  it holds the offset that Iggy answers. So a late Iggy write of a coordinator that lost the log
  partition can win on a geo topic, as it can without the log.
- `DeleteGroups` and `OffsetDelete` delete in the log first and then in Iggy, while the group's
  commits wait. When the log refuses a deletion, Iggy keeps the offsets, and the client gets the
  code of the log, for example `NOT_COORDINATOR` (16). When the log holds a deletion and Iggy
  fails, the client gets the error. A retry then deletes the rest in Iggy.
- When Iggy deletes a topic, each owner removes the offsets of that incarnation from the log. A
  topic created again under the name keeps its own, as Kafka keeps offsets by topic id. The
  gateway learns of deletions from Iggy's change log, so the log needs `manage_servers` on the
  bridge's Iggy user.
- An answer skips each offset of an older incarnation than the change log shows. So a deletion
  that no gateway heard of, as while every gateway was down, changes no answer, and each load
  removes those offsets from the log.
- The coordinator deletes the offsets of a group without members once the retention passed since
  its last commit and since it lost its last member (`IGGY_KAFKA_OFFSETS_RETENTION_MINUTES`, 7 days
  by default, as Kafka's `offsets.retention.minutes`). Kafka counts only from the loss of the last
  member (KIP-211). A group that never had members counts from its last commit in both.
- It looks for such groups every 10 minutes, and takes at most 1,000 per check, 100 at a time. The
  rest wait for the next check. The groups that it took over less than 30 minutes ago wait too,
  also with a shorter retention ([`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md#more-than-one-gateway)).
- It deletes each group in the log and then in Iggy on every Kafka topic, as `DeleteGroups` does.
  Meanwhile the group's joins and commits answer `COORDINATOR_LOAD_IN_PROGRESS` (14), which
  clients retry. A consumer that comes back later finds no offset and starts at its
  `auto.offset.reset` position, as in Kafka.
- Each deletion leaves a mark in the log. The mark hides an offset that Iggy still holds, as after a
  deletion that failed there. The next check deletes what the mark hides in Iggy, and only then the
  log drops the mark, however often the deletion failed before. So the offset never comes back. If
  the log holds only marks of single partitions, the check deletes only their offsets, because Iggy
  can hold others from before the log.
- A check that cannot list the Iggy groups deletes nothing and warns once. The next check waits
  twice as long, up to an hour. The groups whose last deletion failed go last in a check, so that
  they hold no other group up.
- The log partition can move to another gateway while a deletion runs. An Iggy deletion that ends
  late can then remove a commit that the new owner just took. The log keeps answering
  `OffsetFetch`, and the group's next commit stores it in Iggy again.
- Only the coordinator answers offset requests for a group, so a commit made through another
  gateway answers `NOT_COORDINATOR`, and the client asks the coordinator.

A gateway that runs without the log stores its commits in Iggy only. Two cases do that:
`IGGY_KAFKA_COORDINATOR_LOG=false`, and a gateway that falls back to running without the log. Once
the log is on again, it answers the older offsets that it holds for those groups. It also counts
their retention from its own older commit times. So a group without members can lose its newer
offsets at the next check. Do not run gateways without the log on a stream whose log holds groups.

Without the coordinator log, offsets are shared, since the key depends only on the Kafka group id.
Membership is not. With `IGGY_KAFKA_BROKERS`, `FindCoordinator` names one gateway for every group,
so consumers and admin tools commit through that gateway. The others answer each group and offset
request with `NOT_COORDINATOR` (16). The cases below remain for gateways without the log and
without that list.

- Each gateway learns from Iggy's metadata change log which groups hold offsets. A group that one
  gateway creates lists on the others within about a second
  ([`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md#groups-that-only-hold-offsets)). That needs root or
  the global `manage_servers` permission on the bridge's Iggy user. Without it, each gateway scans
  every Kafka topic for the groups, and a scan answers for 10 s.

- A gateway with no members in a group accepts a commit with no generation, as admin tools and
  `assign()` consumers send, even when another gateway has live members in it. That commit
  overwrites their offsets. Point admin tools at the gateway that the group's consumers use.
- A commit that a gateway gave up on can still land after a newer commit made through another
  gateway. It then puts back the older offset, or deletes the key. Iggy cannot refuse the older
  write yet.
- `DeleteGroups` and `OffsetDelete` see only the members on their own gateway. Through a gateway
  with no members in a group, they delete offsets of a group that is live on another gateway. That
  includes offsets of the topics that its members subscribe to.

## Server side

[#4392](https://github.com/apache/iggy/pull/4392) adds the kind:

- Wire: `KIND_EXTERNAL_GROUP = 3`, next to kinds 1 and 2 in `core/binary_protocol/src/primitives/consumer.rs`.
- SDK: `ConsumerKind::ExternalGroup`. The enum is not `#[non_exhaustive]`, so this breaks the API.
- `core/partitions`: a third offset table, with recovery, state transfer and its own key count.
- Server: no fence and no range check for the kind, refuse polls, leave it out of
  `min_committed_offset`, delete its keys with the group (`partition_reconciler/consumer_groups.rs`).

## Upgrade

Every Iggy server must run a build with kind 3 before the first external group store. Nothing
enforces this yet ([#4416](https://github.com/apache/iggy/issues/4416)).

- A server with an older build refuses kind 3 with `InvalidCommand`. The gateway sends that as
  `UNKNOWN_SERVER_ERROR` and logs it at `error!`.
- A primary with the new build accepts the store. If most replicas of that partition run an older
  build, they cannot decode it, and the partition stops committing (`core/server/README.md`).

The Iggy HTTP API cannot carry kind 3. The gateway uses TCP, so this does not limit it.

## Reads in a cluster

OffsetCommit and OffsetFetch both go to the partition primary, whichever Iggy node the gateway
dials. So an OffsetFetch right after an OffsetCommit returns the committed offset.

## References

- Record mapping: [`BRIDGE_MAPPING.md`](BRIDGE_MAPPING.md)
- Scope: [`SCOPE.md`](SCOPE.md)
- Offset API: `core/common/src/traits/consumer_offset_client.rs`
