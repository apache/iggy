# Consumer group coordination

What [#3541](https://github.com/apache/iggy/issues/3541) added: `FindCoordinator` (10),
`JoinGroup` (11), `Heartbeat` (12) and `SyncGroup` (14), backed by an in-memory coordinator in
`src/group/`. [#3543](https://github.com/apache/iggy/issues/3543) added `LeaveGroup` (13).
[#3548](https://github.com/apache/iggy/issues/3548) added `DescribeGroups` (15) and `ListGroups`
(16). [#4511](https://github.com/apache/iggy/issues/4511) added `DeleteGroups` (42) and
`OffsetDelete` (47). This is Kafka's *classic* group protocol. Offsets are a separate concern and
live in Iggy ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md)).

| API key | Name | Versions | Notes |
| --- | --- | --- | --- |
| 10 | FindCoordinator | 0-4 | The gateway that owns the group's coordinator log partition, or `COORDINATOR_NOT_AVAILABLE` (15) while none is known. Without the log, the gateway with the lowest node id |
| 11 | JoinGroup | 0-9 | Parks until the group's join barrier completes |
| 12 | Heartbeat | 0-4 | Refreshes a session; `REBALANCE_IN_PROGRESS` is how a follower learns to rejoin |
| 13 | LeaveGroup | 0-5 | Removes members; survivors' parked joins and syncs are released at once |
| 14 | SyncGroup | 0-5 | Relays the leader's assignment blobs; a follower parks until the leader syncs |
| 15 | DescribeGroups | 0-6 | Members, assignment and state. A group that is not here but holds offsets in Iggy is `Empty`. Otherwise it is `Dead`, and v6 also returns `GROUP_ID_NOT_FOUND` (69) |
| 16 | ListGroups | 0-5 | Groups currently on this coordinator, plus the groups that hold offsets in Iggy as `Empty`. v4+ can filter by state, v5 by type `classic` |
| 42 | DeleteGroups | 0-2 | Deletes a group without members, with its offsets. While it has members: `NON_EMPTY_GROUP` (68). When it does not exist: `GROUP_ID_NOT_FOUND` (69) |
| 47 | OffsetDelete | 0 | Deletes offsets of a group. `GROUP_SUBSCRIBED_TO_TOPIC` (86) for a topic that a member subscribes to |

`kafka-protocol` can encode FindCoordinator v5 and v6 as well, and they are byte-identical to v4.
They are not advertised because `SCOPE.md`'s governance model only admits a version once it has
been manually tested.

## Admin views

`DescribeGroups` and `ListGroups` read the same in-memory map the join path writes. State strings
are `Empty`, `PreparingRebalance`, `CompletingRebalance` and `Stable`. `Empty` means the group
has no joined members. Either a v4+ client got a member id and did not rejoin with it yet, or
the group only holds offsets
([below](#groups-that-only-hold-offsets)). `Dead` is only the describe answer for an id
that is not in the map and holds no offsets.

`ListGroups` does not tick. It leaves sessions, pending ids and phases untouched, and it omits a
group whose member sessions and pending-id deadlines are all already past. `DescribeGroups` does
tick each named group, so that same id is then `Dead`, or `Empty` for a group that holds offsets.

While a group is not `Stable`, `DescribeGroups` leaves `protocol_data`, member metadata and
member assignment empty. Kafka does the same: during `PreparingRebalance` the stored assignment
is the previous generation, and a rejoined member has already replaced its subscription. A
`Stable` group whose own description does not fit `max_frame_size` is returned in that same
shape. Further groups that do not fit the remaining response are returned with a per-group
`UNKNOWN_SERVER_ERROR` (-1). The connection stays open.

A group id repeated in one `DescribeGroups` request is answered once, not once per repeat: a
second snapshot of the same members would otherwise multiply the encoded response by the repeat
count.

`kafka-consumer-groups.sh --list`, `--describe --members` and `--describe --state` use these
two APIs. With a bridge, the default `--describe` also reads each committed offset with
`OffsetFetch` (9) and each end offset with `ListOffsets` (2), and prints the lag.
`--reset-offsets` writes the new offsets with `OffsetCommit` (8). Both work for a group whose
consumers stopped, because that group is `Empty` while it holds offsets. Without a bridge,
`OffsetFetch` answers `COORDINATOR_LOAD_IN_PROGRESS` (14). `--delete` and `--delete-offsets` use
`DeleteGroups` and `OffsetDelete` ([below](#deleting-groups-and-offsets)). See
[OFFSET_STORAGE.md](OFFSET_STORAGE.md) for offset behavior and limits.

Each member reports the `client_id` and `client_host` of the connection that it last joined
through, as Kafka does. The client id is the first one that a request header on that connection
named, cut to 1,024 bytes. The host is a `/` and the peer IP address, for example `/10.0.0.7`. A
new member id starts with the client id, or with the `group_instance_id` of a static member,
then a UUID. A client that names neither gets `member-` and a UUID. `include_authorized_operations`
is answered with the omitted sentinel. There is no group ACL bitfield. `ListGroups` v5 sets `group_type` to
`classic`, which is the only protocol this coordinator runs.

## Groups that only hold offsets

A group with neither members nor pending member ids is removed from the map. Its offsets stay in
Iggy, and Kafka keeps such a group and reports it as `Empty`. So both APIs also report each group
that holds offsets in Iggy and has no members here. Such a group is `Empty`, with protocol type
`consumer` and no members. Iggy stores no protocol type. Kafka keeps `consumer` for a group whose
consumers left, and the Java admin client takes `consumer` or an empty type as a consumer group.

The gateway learns these groups from Iggy's metadata change log. Iggy keeps a log of its committed
metadata changes, and the SDK reads it with `get_metadata_changes`. The bridge reads it in one
background task, on an Iggy client of its own. At start, the task reads the current state of the
streams, topics and consumer groups. Then it reads the changes after that state, every 250
milliseconds. It keeps each Iggy group named `kafka.cg.<group>`
([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md)) on a topic that a Kafka name lists. When Iggy deletes a
topic or a stream, the groups on it go too. So a group that another gateway commits for appears
here within about a second, and no request costs an Iggy call per topic.

When Iggy no longer holds the changes after the task's position, the task reads the current state
again and goes on from there. A read that fails is tried again after a pause. The pause starts at
250 milliseconds and doubles up to 10 seconds. While reads fail, the groups of the last read that
ended stay the answer.

A commit through this gateway adds its group at once. A deletion through it removes the group at
once. Neither waits for the change log. Such a change stays on top of what the log shows until the
log shows it too, or for 10 seconds.

Until the first read of the current state ends, `ListGroups` answers `COORDINATOR_LOAD_IN_PROGRESS`
(14), and `DescribeGroups` answers 14 for each named group that is not in the map. The Java admin
client retries that code. A request then waits for that read until its offset deadline, 3 seconds
by default. If every read so far failed, for example because Iggy is down, both APIs report only the
groups in the map, as without a bridge. A `ListGroups` state filter without `Empty`, or a type
filter without `classic`, needs no groups from Iggy. `DescribeGroups` needs them only for a named
group that is not in the map.

### Without the change log

The change log needs root or the global `manage_servers` permission. When the bridge's Iggy user has
neither, Iggy refuses the read with `Unauthorized`. The gateway then logs one warning and finds the
groups with a scan for as long as it runs. A scan lists the Kafka topics, then calls
`get_consumer_groups` once per topic and keeps the Iggy groups named `kafka.cg.<group>`. It runs on
an Iggy client of its own, which sends the calls for 16 topics at once. So it never waits behind
Produce, and no offset call waits behind it. At most one scan runs at a time. A commit or a deletion
through this gateway changes the groups at once, as above. A group that another gateway created
appears with the next scan. A topic whose groups the bridge user cannot list is left out of a scan.

The groups of a scan answer at once for 10 seconds after the scan ends. So the `ListGroups` and the
`DescribeGroups` of one `kafka-consumer-groups.sh` run share one scan, which costs one Iggy call per
topic. After that, a request starts a new scan. Until 1 minute after the last scan ended, the
request still gets the groups of that scan at once. The new scan serves later requests. So kafka-ui,
which lists groups every 30 seconds, never waits for a scan. A request that finds no groups, or only
older ones, waits for the new scan until its offset deadline, 3 seconds by default.

A scan keeps running after its request stops waiting, for up to 30 seconds, and serves the next
request. A scan that reaches that limit keeps the groups it found, and the groups of the last scan
stay too. If a scan fails, the groups of the last scan that found them stay the answer. While the
first scan runs, both APIs answer 14 as above. If every scan so far failed, both APIs report only
the groups in the map.

A negative commit, or `OffsetDelete`, deletes an offset but not the Iggy group. So a group whose
offsets were all deleted that way still shows as `Empty`, until `DeleteGroups` deletes it. Without
a bridge, no group holds offsets, and both APIs report only the groups in the map.

## Deleting groups and offsets

`DeleteGroups` and `OffsetDelete` follow Kafka's rules for a classic group
(`ClassicGroup.validateDeleteGroup` and `validateOffsetDelete`).

| Group | `DeleteGroups` | `OffsetDelete` |
| --- | --- | --- |
| Has members of protocol type `consumer` | `NON_EMPTY_GROUP` (68) | Per partition: `GROUP_SUBSCRIBED_TO_TOPIC` (86) for a topic that a member subscribes to, else deleted |
| Has members of another protocol type | `NON_EMPTY_GROUP` (68) | `NON_EMPTY_GROUP` (68) |
| Has no members here, holds offsets in Iggy | Deleted | Deleted |
| Only has ids that wait to join | Deleted | Deleted |
| Not here, holds no offsets | `GROUP_ID_NOT_FOUND` (69) | `GROUP_ID_NOT_FOUND` (69) |
| Empty id, or longer than 246 bytes | `INVALID_GROUP_ID` (24) | `INVALID_GROUP_ID` (24) |

`DeleteGroups` deletes the Iggy group `kafka.cg.<group>` on every Kafka topic, and Iggy deletes its
offsets with it. It first lists the Kafka topics and the Iggy groups of each topic. It lists them on
the client of the scan, so the listing does not wait behind `OffsetFetch`. That costs one call per
topic, and at least three per deletion. In a cluster, that client can read a replica that missed a
recent commit. So `DeleteGroups` also deletes on each topic that a recent commit through this
gateway stored offsets of the group to. A commit is recent for a minute after it ends. When the
commit created the Iggy group, the gateway keeps the numeric id that the create returned, and
deletes by that id. No read can miss such a group. It answers a repeated group id once. A group that
only has ids that wait to join loses those ids only after its offsets are gone. So a deletion that
fails keeps them.

With the coordinator log, both APIs delete in the log first, and in Iggy only once the log holds the
deletion. So a gateway that lost the group to another one deletes nothing, also while it does not
know that yet ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md#more-than-one-gateway)). When the log refuses
an `OffsetDelete`, the whole group gets its code, and the admin client asks the new coordinator.

The gateway deletes an Iggy group by its numeric id, so a delete that lands late cannot hit a newer
group of the same name. Iggy never gives an id to a second group of the same topic. A topic that is
deleted and created again numbers its groups from the start, though. So right before the gateway
deletes by an id, it reads the group with that id. When that group has another name, the group to
delete went with the older topic, and the gateway looks it up by name instead. When the read finds
no group with that id, the gateway still sends the delete, because the node that it reads can be
behind. The read also finds none when the topic is gone, or when the new topic has no group with
that id yet. So a topic that is created again before or after the read can still lose the group that
takes the id, until the deletion ends. Only a check in Iggy, in one step with the delete, can
prevent that. Iggy answers the delete of a group once every partition of the topic dropped the
group, and it deletes the offsets after that. In a cluster, another replica can still list the group
for a short time. So the gateway then looks up the id on the topic every 5 to 100 milliseconds. It
looks on the client that deleted the group, which reads what it wrote. When the id is gone, or names
another group, the gateway answers. Then `OffsetFetch` returns -1 for the group, and the admin APIs
no longer find it.

`OffsetDelete` first finds out whether a group with no members here holds offsets. When the change
log, or the last scan, shows the group, that answers. Otherwise the gateway asks each requested
topic, which also finds a group that another gateway committed for a moment ago. Only a group that
no requested topic holds then takes the groups of the change log, or waits for a scan. They tell
whether the group holds offsets on another topic.

While a deletion runs, the group takes no commit, and no join that can add a topic. `JoinGroup` and
`OffsetCommit` answer `COORDINATOR_LOAD_IN_PROGRESS` (14), and clients retry. Each `JoinGroup` that a
member retries keeps its session, because the Java consumer sends no heartbeat while it joins. A
member that joins again with the subscription it has gets in, because an open rebalance removes the
members that do not join by its deadline. The deletion waits for each commit that passed its check
before the deletion began. So a commit lands whole before the deletion or whole after it. Also, no
member subscribes to a topic between the check of `OffsetDelete` and its deletions. If one of those
commits still runs at the deadline of the deletion, the deletion answers 14.

Only the gateway that deletes a group knows of the deletion, and it forgets it when it restarts. So
Iggy also refuses each offset of a group that it still deletes. Another gateway, and one that
restarted, then answers such a commit with 14 too. A retry after the deletion creates the Iggy group
again and stores the offset.

`DeleteGroups` and `OffsetDelete` give up at 25 seconds on a connection where no member heartbeats,
as on an admin client's. A deletion can list every topic, which takes longer than the offset
deadline. On a connection where a member heartbeats, they give up at the offset deadline.

A commit or a deletion counts until none of its Iggy calls can land. A call that its request
stopped waiting for goes on, and can still land. A call that Iggy has not answered after 30 seconds
ends in doubt, and Iggy can still run it. So the gateway sends it again until Iggy proves what it
did. When the SDK lost such a delete, the gateway deletes the group again, by numeric id, until Iggy
answers. Each call holds its lane for at most 45 seconds. A later write on the same client first
waits up to 45 seconds for the write in doubt to settle. A delete that still waits then is not sent,
and its deletion answers 14.

Iggy deletes the offsets of a group with the group. An acknowledged commit goes with them in three
cases:

- A partition took the commit before the deletion reached that partition.
- `DeleteGroups` answered 14 with its delete in doubt, and Iggy ran the delete after the commit.
- The Iggy server is older, and does not refuse the offsets of a group that it deletes.

When Iggy ends the session of the gateway, the SDK loses the commits in doubt of that session, and
they no longer count. A partition that took such a commit before still stores it. That does no harm,
because a partition runs its requests in order. An offset deletion of the next session waits there
for each commit of the group that is not done yet, so it lands after them. A partition that still
owes the retirement of ended sessions takes no request of any session until it retired them. And
Iggy gives the id of a group to no other group of the topic, so after `DeleteGroups` nothing reads
that offset.

A deletion that does not end by its deadline answers 14. The group then takes no join and no commit
until no Iggy call of the deletion can land. Some topics can then hold no offsets of the group while
others still do. A consumer that joins before the admin retries reads the former from
`auto.offset.reset` and the latter from their old offsets. A retry deletes the rest. When the
deletion ends before the retry, the retry finds no offsets of the group. Within a minute it still
answers 0, once, as Kafka answers the deletion that the client asked for. A retry that comes before
the deletion ended on each topic answers 14 again, because records for `__consumer_offsets` can
still follow. A later request answers `GROUP_ID_NOT_FOUND` (69).

Only the coordinator of a group knows its members, so every other gateway that
`IGGY_KAFKA_BROKERS` lists answers `NOT_COORDINATOR` (16). Kafka's admin clients ask
`FindCoordinator` first. Gateways that do not list each other cannot do that. Through one where a
group has no members, `DeleteGroups` deletes the group. `OffsetDelete` there also deletes offsets of
the topics that those members subscribe to
([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md#more-than-one-gateway)).

`OffsetDelete` reads the topics that the members subscribe to from their metadata for the selected
protocol, as Kafka does. It reads only the topic list of the consumer protocol's v0 prefix, which
every later version keeps. If a member's metadata does not decode or has a negative version, or the
group has not chosen a protocol yet, every topic counts as subscribed. A topic or partition that does not exist gets
`UNKNOWN_TOPIC_OR_PARTITION` (3). Any other partition gets 0. A partition that held no offset gets
0 too.

A call to Iggy that a retry can fix answers `COORDINATOR_LOAD_IN_PROGRESS` (14), and the Java admin
client retries it. `DeleteGroups` answers it for the group, and `OffsetDelete` for the whole
request. A second delete of an offset or a group does no harm. When Iggy refuses the bridge user,
`DeleteGroups` answers `GROUP_AUTHORIZATION_FAILED` (30). When the bridge user has no permission to
list the Iggy groups of a Kafka topic, `DeleteGroups` deletes nothing. It answers 30 for each group
to delete. The same applies to an override topic that the bridge user has no permission to read.
`Metadata` leaves such a topic out. A group can hold offsets there, so the gateway cannot delete all
of them. The log names the topics.

A SASL listener names principals, and so does an `SSL` listener that verifies client certificates.
When a listener names principals, both APIs require the principal to hold the global Iggy permission
`manage_topics` or `manage_streams`, as `DeleteTopics` does. Kafka asks for `DELETE` on the group,
and Iggy has no group permission. Without it, `DeleteGroups` answers `GROUP_AUTHORIZATION_FAILED`
(30) for every group, `OffsetDelete` answers it for the request, and the gateway deletes nothing. A
connection that proved no identity is `ANONYMOUS` and holds nothing, also on a `PLAINTEXT` listener
beside such a listener. When no listener names principals, any client that reaches the gateway can
delete groups and offsets.

The requests of a group member need a permission too: `JoinGroup`, `SyncGroup`, `Heartbeat` and
`LeaveGroup`. Kafka asks for `READ` on the group. Iggy has no permission for a single group, so a
principal needs what a commit needs, on at least one topic: a read or manage permission on topics or
streams, on a stream, or on a topic. With it, the principal can use every group. Without it, the
request answers `GROUP_AUTHORIZATION_FAILED` (30), and the group does not change. `poll_messages`
alone is not enough. For the same principal, `DescribeGroups` answers 30 for each group, and
`ListGroups` answers an empty list. Both answer in full for a principal with `read_servers`.
`OffsetCommit` asks for the same before it looks at the group, and then for a permission on each
topic ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md)). `ANONYMOUS` can use every group, as it can commit.

If the gateway did not read the permissions at the login, these requests answer
`COORDINATOR_LOAD_IN_PROGRESS` (14), and the client tries again. The change log shows the
permissions within about a second. `SyncGroup` answers `REBALANCE_IN_PROGRESS` (27) instead, and the
member joins again. If the gateway does not follow the change log, the requests answer 30.
`ListGroups` then answers an empty list with code 0.

## Assignment is the client's job

The gateway elects a leader, hands it every member's subscription metadata, and fans the blobs the
leader returns back out - one per member, exactly the bytes filed under that member's id, in the
same generation. It never decodes `ConsumerProtocolAssignment`, and it reads only the topic list of
a `ConsumerProtocolSubscription`, for `OffsetDelete`.

The practical consequence: **whatever assignor the client ships is the assignor** - range,
round-robin, sticky, cooperative-sticky, or a custom one. There is no supported subset to
document, and nothing to configure. Partitions come out disjoint because the leader's assignor
made them disjoint.

When two members list different protocols, the coordinator picks the one every member supports
with the most first-preference votes; a tie is broken by the leader's own list order. Kafka breaks
that tie by set iteration order, which is not deterministic - this one is, deliberately, so tests
can pin it.

## More than one gateway

The gateways share their groups through the coordinator log, the Iggy topic `coordinators` in the
stream `<default stream>.meta`. The log is on by default with `IGGY_KAFKA_BROKERS` and the bridge
(`IGGY_KAFKA_COORDINATOR_LOG`). It needs `manage_servers` on the bridge's Iggy user, to follow
Iggy's change log. Without it, a gateway with the log on by default runs without the log and logs
a warning. A gateway with `IGGY_KAFKA_COORDINATOR_LOG=true` does not start. The code is in
`src/coordinator/`.

- Each group belongs to one of 16 log partitions, by an FNV-1a hash of its id. The count never
  changes, since a new count would move nearly every group.
- Every gateway joins the Iggy consumer group `kafka-gateways` on the log topic, and Iggy spreads
  the partitions over the gateways. No gateway polls through that group. It only tells each
  gateway which partitions to claim. Each gateway reads its own share every second
  (`ConsumerGroupClient::sync_consumer_group`). Iggy can take until the group's rebalancing
  timeout to hand a partition over, 30 s by default. So a partition that leaves a gateway's share
  stays served there until the next gateway claims it, and its groups keep a coordinator.
- A gateway that Iggy gives a partition reads the partition from its last checkpoint. Then it
  appends a claim, numbered above every claim before it, and reads on to the claim. The first
  claim with the highest number owns the partition. The owner restores the groups of the
  partition and announces itself on the topic `coordinator_owners`. Every gateway reads the
  announcements to answer `FindCoordinator` and to name the controller, the owner of partition 0.
  A gateway that starts reads all of them before it serves its first client.
- Two gateways that add partitions to one topic at the same time can add them twice. So before the
  controller changes a topic, it reads whether another gateway announced partition 0 since. To add
  partitions, it reads that again after it read the partition count, right before it writes. A
  gateway that knows no controller changes no topic, and names controller -1.
- A new controller adds no partitions for its first 25 seconds, and answers `NOT_CONTROLLER` (41).
  By then the writes of the controller before it ended, so the partition count that the new one
  reads has them. The Kafka admin client retries that code for a minute by default. The new
  controller creates and deletes topics from the start.
- An owner repeats its announcements every 10 minutes. When its last one is more than 15 minutes
  older than the last one of all gateways, the owner is gone. That is at most 25 minutes after it
  stopped. The other gateways then drop it from Metadata, and `FindCoordinator` answers
  `COORDINATOR_NOT_AVAILABLE` (15) for its groups. An owner that crashed is replaced long before,
  except on a partition that no other gateway can load. While no gateway can announce itself, each
  owner stays.
- When the owner of partition 0 is gone, the owner with the lowest node id is the controller, until
  a gateway announces partition 0.
- The claim counts as soon as it is in the log. The new owner reads it back while the append still
  waits for its reply, which can be late on a slow link. So the groups keep a coordinator also
  then.
- The owner stores the state of each completed generation when the leader's `SyncGroup` arrives:
  members, subscriptions in the selected protocol, assignments and static instance ids. The group
  stays `CompletingRebalance` until the record is read back, so no member learns its assignment
  before it is stored. Kafka does the same. A static member that takes its instance id over in
  `Stable` is stored too, before it learns its new member id, as in Kafka. A failed store puts the
  old member back, except when a rebalance opened during the store. Then the new id stays, because
  the leader can already assign to it, and the member takes that id over with its next join. Other
  joins and leaves between generations are not stored, as in Kafka.
- A group whose members are all gone leaves the log within 5 s. The owner looks for its members in
  the step that queues the removal. So a group that forms again meanwhile stores its state after
  the removal, and a takeover finds it.
- Every write is checked. The owner reads each record it appends. When a newer claim comes before
  the record, the record does not count, and the owner answers `NOT_COORDINATOR` (16) and stops
  serving the partition. A load skips each record of an older claim that comes after a newer
  claim. So a gateway that lost a partition can still append, but nothing it appends then counts.
  The owner also follows its partitions with a waiting read (#4629). So another gateway's claim
  ends its coordination when it reads the claim, also for heartbeats, which write nothing.
- An offset read writes nothing either, and on a slow link the owner reads a claim late. So before
  it answers `OffsetFetch`, it asks Iggy where the partition ends, and reads up to there. It answers
  `NOT_COORDINATOR` (16) when it finds a newer claim, or when it cannot do that in the request's
  time. The requests that wait at the same time share one question.
- The reads of the log can hang while the other calls of a gateway work. The gateway then does not
  see the claim of another one. So once the last read to the end of the partition started over 2 s
  ago, a heartbeat asks Iggy the same question, and waits up to half a second for the answer.
  Without an answer, the heartbeat gets `NOT_COORDINATOR` (16) when that read started over half the
  member's session ago, or over half its rebalance timeout, whichever is shorter. The new owner
  starts each session again, and a rebalance there waits for the member that long. So the member has
  the other half to find it. Some clients rebalance on that code, so a shorter limit would turn a
  short failover of Iggy into a rebalance.
- A leave writes nothing either, and the new owner would keep the member and its partitions. So each
  `LeaveGroup` asks Iggy first. Without an answer within 3 s, it gets `NOT_COORDINATOR` (16), and the
  member stays.
- The owner stops serving a partition when another gateway claims it or an append fails. It also
  stops when it cannot make sure for 10 s that its copy of the partition is complete, or when it
  cannot read its share for 10 s.
- While the owner loads a partition, the calls for its groups answer
  `COORDINATOR_LOAD_IN_PROGRESS` (14), and clients retry. `SyncGroup` answers
  `REBALANCE_IN_PROGRESS` (27) instead, as in Kafka, and the member joins again. The Java consumer
  throws an exception when `SyncGroup` answers 14.
- A new owner restores each group `Stable` in its stored generation, and starts each member's
  session again. A member that heartbeats within its session timeout keeps its assignment, with
  no rebalance. The log does not say which members sent `SyncGroup`, because the leader's
  `SyncGroup` stores the generation before the other members get their assignments. So the new
  owner sets no sync deadline, as in Kafka. A member that died before its `SyncGroup` keeps its
  partitions until its session ends.
- The owner writes a checkpoint: every live group and offset again, between a begin and an end
  record. It writes one after 10,000 records, or after as many records as there are live
  entries when that is more, and when the last one is a day old, also across a change of owner.
  Each record names where the last complete checkpoint begins, so a load reads only from there.
  A checkpoint record only repeats what the log holds. So a checkpoint that stops before its end
  changes nothing for the next load, which starts at the checkpoint before it. Appends go between
  the checkpoint's chunks, so a commit waits for one chunk at most. Iggy keeps the log for 2 days.
- A commit equal to the logged one writes nothing, until the logged one reaches its refresh age.
  That age is an hour, or a quarter of the offsets retention, whichever is less.
- The owner deletes the offsets of a group without members 7 days after its last commit or after
  its last member left, whichever is later (`IGGY_KAFKA_OFFSETS_RETENTION_MINUTES`, Kafka's
  `offsets.retention.minutes`). It deletes them in the log first, then in Iggy
  ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md#more-than-one-gateway)).
- A new owner deletes no expired offsets for its first 30 minutes, the longest session, however
  short the retention is. The log can lack the state of a live group, for example a state that no
  longer fits Iggy's message size. Each live member of such a group gets `UNKNOWN_MEMBER_ID` (25)
  with its next request and joins again. A group with members keeps its offsets.
- Every record starts with a format version, a kind, its claim and the last checkpoint, and a
  claim's body starts with its node id, in every version. So an older gateway still sees a newer
  gateway's claim during a rolling upgrade. Any other record of a newer format stops the load, as
  in Kafka: the older gateway does not serve that partition. When the newer gateway is gone, the
  groups of the partition wait for one of that version. If it is partition 0, another gateway
  becomes the controller as above. An announcement reads in any version.
- The log topic is `persisted`: a claim that a crash of a quorum loses would let two gateways
  own one partition. So each commit and each stored generation also waits for a stable-storage
  write on a quorum. The owner topic is `replicated`. A gateway refuses a log topic that is not
  `persisted`. It also refuses one that expires records within 25 hours, or that has a max size,
  since either can drop the last checkpoint.
- On SIGTERM, the gateway stops accepting connections and leaves the Iggy group, so the others
  take its partitions over without waiting for its session to end. Its group requests in flight
  answer `NOT_COORDINATOR`, and their clients go to the new coordinator. Then the gateway closes
  its connections. All of it ends within the drain deadline, 25 s, even with an Iggy node that
  does not answer.
- `ListGroups`, `DescribeGroups`, `DeleteGroups` and `OffsetDelete` answer only for the groups of
  this gateway. The others get `NOT_COORDINATOR` per group. The Java admin client asks every
  broker and keeps one answer per group.

After a crash, the takeover waits for the Iggy session timeout, 1.2 times `heartbeat.interval`,
36 s by default. Each node reports its sessions once per `consumer_group.heartbeat_interval`. The
metadata primary ends the sessions that no node reported for the timeout, in a pass at the same
interval. So the session of a crashed gateway ends up to one interval before or after the
timeout. The successor then needs up to 4 s to read its lease and load the groups.
`tests/cluster_failover_tests.rs` checks that the takeover comes 31 to 45 s after the crash by
default. With an 8 s `heartbeat.interval` and a 1 s `consumer_group.heartbeat_interval`, it checks
8.6 to 14.6 s. A crash that also takes the metadata primary adds a view change of up to 10 s, and
the new primary starts the timeout again.

With `IGGY_KAFKA_COORDINATOR_LOG=false`, group membership is process memory alone. With
`IGGY_KAFKA_BROKERS`, every gateway's `FindCoordinator` then names the gateway with the lowest node
id, so the members of a group meet on that one gateway. The other gateways answer `ListGroups`
with no groups, and every other group and offset request with `NOT_COORDINATOR` (16). While the
coordinating gateway is down, the groups wait for it, and no gateway deletes a group.

Without `IGGY_KAFKA_BROKERS`, each gateway names itself as the coordinator. A client that can
reach two such gateways ends up in two independent groups under one name:

1. A client that joined on gateway A and later connects to B is told `UNKNOWN_MEMBER_ID` and
   rejoins on B with a fresh id.
2. Each group's leader assigns **all** partitions to its own members, so every partition has two
   consumers and every record is delivered twice.
3. Both groups commit against the same Iggy key, so committed offsets flip between the two
   groups' positions.

So run several gateways for consumers only with `IGGY_KAFKA_BROKERS`.

Without the coordinator log, group state does not survive a gateway restart. Clients recover on
their own. A member id the coordinator does not know is answered with `UNKNOWN_MEMBER_ID`, which
makes the Java and librdkafka clients discard it and join from scratch. Committed offsets are not
lost, because they live in Iggy.

## Timeouts

Every request that touches a group first expires whatever is overdue in it (sessions, unclaimed
member ids, an elapsed join or sync window), and a parked `JoinGroup` or `SyncGroup` handler sleeps
until that group's next deadline. The coroutine waiting on a barrier is therefore also the timer
that fires it. With the coordinator log, a sweep also does this for every group each `SWEEP_EVERY`
(5 s). Without the log, no background task does it.

Expiry is judged against the recorded deadline, not against when the expiry happens to run, so a
heartbeat that arrives after its own member's deadline finds the member already gone. A broker
whose timer thread has not fired yet would still accept it. This is stricter, and deterministic.

A member does not expire while its `JoinGroup` or `SyncGroup` waits for an answer, as in Kafka. Its
connection serves one request at a time, so it cannot send a heartbeat then. That includes the time
that the coordinator log takes to store a generation or a static member's new id.

If the surviving members are heartbeating, a dead member is evicted at most one heartbeat interval
after its deadline, and that same heartbeat returns `REBALANCE_IN_PROGRESS`, so the rebalance starts
in the same round trip. If *every* member is dead, no request names the group. With the coordinator
log, the sweep then drops the group within 5 s of its last deadline, and removes its stored
generation from the log. Without the log, nobody is evicted until the next request for that group,
at which point the joiner clears the stale ids and completes immediately. No consumer can observe
the difference, because there is no consumer. The only cost is stale memory, bounded by the caps
below.

## Generations

The generation id increments only when a join barrier completes. Leaving never bumps it: the
survivors keep the current generation and learn about the rebalance through
`REBALANCE_IN_PROGRESS` (27) on their next heartbeat, which the Java client handles as a graceful
rejoin rather than as lost partitions.

When a group empties, by leave or by expiry, it is dropped, so the next group under that name starts
again at generation 1. The pending-member-id window above is the one case that stays and reports
`Empty`. Kafka also keeps an `Empty` group that only holds committed offsets, and its generation
with it. This gateway reports that group as `Empty` from its offsets in Iggy ([Groups that only hold
offsets](#groups-that-only-hold-offsets)), but keeps no generation for it. This is safe because
member ids carry a UUID and every generation check is preceded by a membership check. So a stale
client is told `UNKNOWN_MEMBER_ID` before its generation is ever compared.

## Leaving a group

A dynamic consumer that closes cleanly sends `LeaveGroup`, and the survivors rebalance on their
next heartbeat instead of after `session.timeout.ms`. A survivor already parked in `JoinGroup` is
answered as soon as the leave completes the barrier. One parked in `SyncGroup` is answered
`REBALANCE_IN_PROGRESS` and rejoins, if the leader did not sync yet. After the leader's
`SyncGroup`, the parked survivor gets its assignment first, and rejoins after its next heartbeat. A
request left parked by the leaver itself on another connection is answered `UNKNOWN_MEMBER_ID`.

| Client | Dynamic member on close | Static member on close |
| --- | --- | --- |
| Java consumer, classic protocol | Leaves (best effort) | Never leaves; Java 4.1+ `CloseOptions.LEAVE_GROUP` forces it |
| Kafka Streams, classic protocol | Does not leave by default | Does not leave |
| librdkafka / kcat | Leaves on `rd_kafka_consumer_close`, v0 or v1 only | Leaves on unsubscribe, not on termination |
| Admin `removeMembersFromConsumerGroup` | | Leaves by `group_instance_id` with an empty `member_id`, v3+ |

How each identity in a request is resolved:

| `member_id` | `group_instance_id` | Result |
| --- | --- | --- |
| id of a member | null | removed, 0 |
| id handed out with `MEMBER_ID_REQUIRED` and not yet claimed | any | id dropped, 0 |
| id of a member holding `X` | `X` | removed, 0 |
| id of any member | `X`, held by another member | `FENCED_INSTANCE_ID` (82) |
| any | `X`, held by nobody | `UNKNOWN_MEMBER_ID` (25) |
| `""` | `X`, held by a member | that member removed, 0 |
| `""` | null or unheld | `UNKNOWN_MEMBER_ID` (25) |
| unknown | null | `UNKNOWN_MEMBER_ID` (25) |

A group that does not exist answers `UNKNOWN_MEMBER_ID` for every identity and is not created.
From v3 the response carries one entry per request identity, in request order, echoing exactly
the `member_id` and `group_instance_id` that were sent. Below v3 it carries one top-level code:
the request's own error, else the first member's.

## Static membership

`group.instance.id` (JoinGroup v5+) makes a member static, as KIP-345 defines it. One instance id
is held by at most one member, and the generated member id starts with the instance id.

A static member that joins with an empty member id while its instance id is held takes that
member over under a new member id, and the old member id is fenced. In `Stable` it keeps the
assignment and the generation:

| Group state when it returns | What happens |
| --- | --- |
| `Stable` | No rebalance. The member gets the current generation and syncs to its previous assignment. From JoinGroup v9 a returning leader is sent the roster with `skip_assignment` set. Below v9 the response names the previous leader, so the client acts as a follower and does not reassign. A rebalance opens only if the member's protocols change the group's selected protocol. With the coordinator log, the takeover is stored before the answer |
| `CompletingRebalance` | A rebalance opens, since the leader may already be assigning to the old member id |
| `PreparingRebalance` | The member counts as rejoined for the open barrier |

A static member joining for the first time is admitted at once, without the `MEMBER_ID_REQUIRED`
(79) round trip a dynamic member makes from v4, as in Kafka. The replacement does not count
against `max_members_per_group` or `max_total_members`, since the group does not grow. Kafka checks
`group.max.size` on a replacement too, though its default is unlimited.

`JoinGroup`, `SyncGroup`, `Heartbeat`, `OffsetCommit` and `LeaveGroup` that name an instance id
are checked against its holder. Another member's id gets `FENCED_INSTANCE_ID` (82), and an
instance id nobody holds gets `UNKNOWN_MEMBER_ID` (25). A request parked in `JoinGroup` or
`SyncGroup` by the replaced member is checked against the holder again when it resumes, so it is
answered 82. A request from the replaced member id that names no instance id gets 25, because
that member id is gone. Nothing is kept per replaced id: one is fenced for as long as another
member holds its instance id, and gets 25 once that holder leaves or expires.

A static member that rejoins without its instance id stays static. A dynamic member cannot become
static by naming an instance id: it gets 25, or 82 if another member holds it. A member id handed
out with `MEMBER_ID_REQUIRED` that comes back naming an instance id gets 25 and is dropped.

A static member that does not rejoin before a join window closes stays in the group and in the
leader's roster, as in Kafka, so it can come back to its assignment without another rebalance. A
dynamic member that does not rejoin is removed. When the sync deadline passes, every member of
that generation that has not synced is removed and the group rebalances, an absent static member
included, as in Kafka. The deadline still applies after the leader syncs and the group is
`Stable`. A member that syncs late, or a static member that returns to its assignment, no longer
owes a sync. The deadline does not survive a change of the owner ([More than one
gateway](#more-than-one-gateway)).

The session still bounds a static member. If it does not come back within `session.timeout.ms`,
it is evicted and the group rebalances, as for a dynamic member.

A static consumer does not send `LeaveGroup` on close, with either the Java client or librdkafka,
so its partitions stay assigned until it returns or its session expires. For prompt release use a
short `session.timeout.ms`, or Java 4.1+ `CloseOptions.LEAVE_GROUP`.

## Capacity caps

`GroupCoordinatorConfig` (`GatewayConfig.group`). The gateway binary sets each cap from the
variable after its name, and `initial_rebalance_delay` from
`IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS`. No variable sets the session timeouts.

| Setting | Default | Meaning |
| --- | --- | --- |
| `min_session_timeout` / `max_session_timeout` | 6s / 30min | Kafka's `group.min/max.session.timeout.ms`; outside the range is `INVALID_SESSION_TIMEOUT` (26) |
| `initial_rebalance_delay` | 3s | Kafka's `group.initial.rebalance.delay.ms`; a new group waits this out so consumers starting together land in one generation. `IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` sets it in milliseconds, `0` included |
| `max_groups`, `IGGY_KAFKA_MAX_GROUPS` | 1000 | A new group past the cap gets `COORDINATOR_NOT_AVAILABLE` (15, retriable) |
| `max_members_per_group`, `IGGY_KAFKA_MAX_MEMBERS_PER_GROUP` | 1000 | Kafka's `group.max.size`, at most 4096, because the SyncGroup of the leader holds one assignment per member. A member past the cap gets `GROUP_MAX_SIZE_REACHED` (81) |
| `max_total_members`, `IGGY_KAFKA_MAX_TOTAL_MEMBERS` | 10000 | Members of all groups, counted before a member id is minted. A member past the cap gets `COORDINATOR_NOT_AVAILABLE` (15) |
| `max_member_blob_bytes`, `IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES` | 64 KiB | One JoinGroup: the metadata of every protocol it lists, the protocol names, the protocol type and the instance id. Also each assignment of a SyncGroup. A larger one gets `INVALID_REQUEST` (42) |
| `max_group_roster_bytes`, `IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES` | 4 MiB | The member ids, instance ids and largest protocol metadata of one group, which bound the JoinGroup response of the leader. A member past the cap gets `GROUP_MAX_SIZE_REACHED` (81) |

The frame-level bounds guard (`core/kafka_wire/src/bounds_guard.rs`) bounds one request. These bound what
is *retained*: a member's subscription and assignment outlive the connection that sent them, up to
`max_session_timeout`. A member keeps at most 2 x `max_member_blob_bytes`, and with the
coordinator log the stored generation adds a copy, so 4 x. At the defaults the worst case is
about 1.2 GiB of opaque bytes without the log, and about 2.4 GiB with it.

This bound counts the groups that the coordinator holds. A group that empties frees its member
slots at once. The log keeps its stored generation until the sweep appends its removal, every
`SWEEP_EVERY` (5 s). While the append fails, each later sweep tries again. Until then, each member
of that group still adds up to 2 x `max_member_blob_bytes`, and a new member can already hold its
slot.

The caps are admission limits: the coordinator checks them as a group or a member joins and as
the leader syncs. `restore_groups` restores the groups of a coordinator log with every member.
So a gateway that takes over groups can go past its caps and past this bound. It warns for each
restored group over a cap. If the groups take it past `max_groups` or `max_total_members`, it
also warns. Past `max_members_per_group`, a restored group admits no new member, but its members
can rejoin. Past `max_member_blob_bytes` or `max_group_roster_bytes`, the coordinator refuses a
rejoin or a sync that is still over the cap. So the next rebalance of the group can fail, and
every gateway needs the same caps.

A group id is capped at 246 bytes. Kafka checks only that a group id is not empty, so the
protocol string limit of 32,767 bytes applies there. The Iggy offset key is `kafka.cg.<group>`,
and an Iggy name caps at 255 bytes. A longer id is `INVALID_GROUP_ID` (24) here rather than a
failure later at commit time.

A JoinGroup may list at most `MAX_PROTOCOLS_PER_MEMBER` (16) protocols; more is `INVALID_REQUEST`
(42). The byte cap above does not bound the count, protocol selection runs under the coordinator
lock, and stock clients list one or two assignors.

## What a real consumer can and cannot do

Without a bridge, a consumer completes JoinGroup and SyncGroup and then holds no partitions.
Metadata is a stub that answers `UNKNOWN_TOPIC_OR_PARTITION` (3) for every topic, so the leader's
assignor sees no partitions and hands every member an empty assignment. The consumer stays a
member and keeps heartbeating, but has nothing to fetch.

With a bridge, Metadata reports the partitions and a group member consumes. After `SyncGroup`, it
reads its start position with `OffsetFetch` (9) and later commits with `OffsetCommit` (8). Both
keep the offsets in Iggy ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md)). Without a bridge, both answer
`COORDINATOR_LOAD_IN_PROGRESS` (14), and the client retries them.

A dynamic consumer releases its partitions on close through `LeaveGroup`. A static one does not
send it (see [Static membership](#static-membership)), so a static consumer that stops for good
costs the survivors up to `session.timeout.ms` before they rebalance, as in Kafka. One that
restarts within that time takes its partitions back with no rebalance.

`ConsumerGroupHeartbeat` (68), the KIP-848 protocol, is not implemented and a client cannot fall
back from it. It is opt-in: a Kafka 4.0 client still defaults to `group.protocol=classic`, which reaches
these keys.
