- Feature Name: `horizontal_scaling`
- Start Date: 2026-11-08
- RFC PR: [apache/iggy#4791](https://github.com/apache/iggy/pull/4791)
- Discussion: [apache/iggy#5109](https://github.com/apache/iggy/discussions/5109)
- Iggy Issue: [apache/iggy#5110](https://github.com/apache/iggy/issues/5110)

## Summary

Add and remove nodes while an Iggy cluster is running. For example, a three-node cluster can grow to five and keep three copies of each partition. A new node first copies data without voting. Each affected group then agrees on which replicas take over. Iggy tells the operator when it is safe to stop the old node. The same checks apply to replacement and planned maintenance.

## Motivation

Consider a three-node cluster whose topics use a replication factor of three. Every node holds a copy of every partition and leads a third of them. Each node's CPU, memory, network, and disk work grows with the whole cluster's load. Adding two machines helps only if Iggy admits them and moves some partition copies and primaries onto them. Copying every partition onto all five machines adds redundancy but not capacity, because every node still serves every partition.

A partition primary handles sends, reads and replication. Every replica applies the log and can serve recovery. Tiered storage already moves sealed segments to object storage. Adding nodes spreads the remaining work across more machines. See `core/partitions/src/state_transfer.rs:30`.

The reverse operation matters too. An operator needs to remove unused nodes, replace a machine before its disk fails, or move work away before maintenance. These actions all need an answer to the same question: when can we stop using the old copy?

Iggy already assigns replicas and primaries per partition. A five-node cluster can place three copies of a partition on three of those nodes. The metadata group still starts with the whole configured roster. This proposal lets operators change that roster and move selected partition copies while the streaming server runs. See `core/metadata/src/stm/stream.rs:266` and `core/server/src/boot/recovery.rs:885`.

I propose keeping membership and compatibility in one RFC because they meet in the same recovery, routing, and durable-state rules. A node can run the same binary as its peers and still be unsafe to admit. Two different binaries can exchange frames and still disagree about how to apply an operation. We need explicit rules for both cases.

Iggy decides when a group can change and when a node can leave. Starting and stopping machines stays with the operator and their deployment tooling.

## Guide-level explanation

### Growing a cluster without raising every topic's replication factor

A replica is one copy of a partition's state. A replication factor of three means that each partition has three voting copies. A larger cluster can spread those copies across more machines.

Suppose nodes 0, 1 and 2 hold partitions A, B and C. The table shows one placement after nodes 3 and 4 join.

| Partition | Before | After |
| --- | --- | --- |
| A | 0, 1, 2 | 0, 1, 3 |
| B | 0, 1, 2 | 1, 2, 4 |
| C | 0, 1, 2 | 0, 3, 4 |

Each partition still has three copies. The planner weighs primary load, replica load, racks and free space. For storage, it estimates three quantities separately. How much history does the partition retain? How much disk must the destination reserve, including staging? How many bytes must cross the link? A sealed segment that the destination can read from the store can cost little to move.

When a topic uses `all`, its effective factor comes from the roster at creation. A topic created with three copies keeps three after expansion. A new topic created with `all` after expansion can use five. At migration, resolve any implicit member list against the original roster before admitting another node. See `core/metadata/src/stm/stream.rs:203` and `docs/clustering/multi-leader.mdx:27`.

### Joining and moving data

A group is the set of replicas responsible for one partition or for cluster metadata. A learner copies a group without taking part in its decisions. Learner status belongs to a group, not to the whole process. A node can already serve partition A while it learns partition B.

Scale out first admits the nodes and copies cluster metadata to them. Iggy changes the metadata group before moving selected data partitions. That gives the new nodes the cluster information needed to coordinate their assignments.

```mermaid
flowchart LR
    A["Admit nodes"] --> B["Copy metadata"]
    B --> C["Change metadata membership"]
    C --> D["Copy selected partitions"]
    D --> E["Complete each handover"]
    E --> F["Release old copies"]
```

Existing copies keep serving during the initial transfer. Before responsibility changes, the old group agrees on a final point in its history. The new group must install the required state through that point before it takes over. This RFC calls that point the handover point.

The operation reports progress: affected groups, completed moves, remaining bytes where measurable, and blockers. A node count alone does not mean completion.

### Removing and replacing nodes

Scale in first marks a node as leaving. Iggy stops assigning new copies to it, moves its partition copies and releases any old sources still needed for recovery. Iggy removes the node from metadata membership last. Only a durable completion result tells the operator that the machine and its disk can go.

Before accepting a removal, check every partition that depends on the node. The remaining nodes must fit its replication factor, rack constraints, local disk and retained-source duties. A topic with five copies needs at least five remaining nodes. Check store access and any duties tied to the departing slot. If a group cannot move, name it before starting evacuation. Recheck these conditions as work progresses.

Before removal completes, finish or hand over cleanup of the node's fresh objects and consumer position objects.

Replacement admits a new storage identity before retiring the old one. Reserve one free slot and enough temporary disk. The first release keeps 32 numeric slots, including slots held by learners. If all slots are occupied, the operator needs a safe removal first. Replacement cannot overwrite a live slot.

Move a healthy sole copy while its node still runs. If its disk fails first, an empty replacement cannot recreate acknowledged history. A plain tiered partition can rebuild a missing segment chain from the store when the required local log survives. The store alone cannot establish its tail. See `core/partitions/src/chain_rebuild.rs:20`.

### Maintenance and upgrades

Serving readiness and permission to stop a node are different questions. A node can serve its groups while stopping another node would leave one of those groups unable to elect a primary.

Before a stop, drain primary duties and check the metadata group and every affected partition. From five metadata voters through 32, at most two can be unavailable and still leave enough voters to elect. An existing outage uses part of that allowance. Keep rolling upgrades to one node at a time, as described in `docs/server/upgrading.mdx:63`.

For a one-copy or two-copy partition, evacuate the copy before a planned stop if service must continue. Refuse the stop when there is no eligible destination. A two-node metadata group still needs both nodes to elect.

Moving partition primaries alone leaves the metadata primary on the node. The current primary-transfer operation excludes the metadata group at `core/consensus/src/impls.rs:2404`. A maintenance assessment must account for the metadata election and wait for fresh evidence before the next stop. A rolling upgrade also needs a tested release pair.

### Retries and cancellation

Every administrative mutation carries a request identity and an expected version. Retrying the same request returns its existing operation instead of starting another move. Reusing that identity with different parameters is an error.

Cancellation stops work that can still be abandoned safely. Once a group commits its handover point, that transition must finish before a later transition can change the target. Cancellation cannot restore an old configuration by editing a file or deleting the new nodes.

An operation can therefore contain completed, unfinished, and blocked groups. Its status must keep those distinctions after a coordinator restart.

### What changes for contributors

For contributors, the main change is that a group's configuration becomes an explicit value with its own history instead of a fixed roster read at boot. Code that maps a member position to a node, counts a quorum, or compares views must name the configuration it works in.

Desired placement, the configuration a group actually committed, and what a node has observed are three different records, and the sections below keep them apart. Most new code sits beside the existing consensus, transfer, and reconciler paths rather than replacing them.

## Reference-level explanation

### Authority, configuration, and identity

The metadata log owns the node directory and operation plans. Each consensus group owns its actual replica configuration. A metadata plan permits a transition attempt but cannot establish that the group committed it.

The directory and cluster operations cover nodes of one cluster. Geo peers belong in a separate registry in replicated metadata. A request with an ID and expected revision can add, update or retire a peer and select which topics to shadow with which local options. Each node follows the committed state. A peer has a store to read and an identity to pin, with no vote, slot or replica endpoint.

The failure model covers process crashes, delayed or duplicated messages, network partitions, and storage loss, including a return to an older disk image with the same identity. It does not cover malicious replicas with valid cluster credentials. Authentication binds peers to identities but does not prove that a compromised peer reports truthful state.

The directory records admitted identities, endpoints, racks, maintenance intent, and removal. Desired assignments, actual assignments, and measurements stay distinct. Lag and byte counters are measurements, not membership records.

The implementation keeps these identities separate:

| Identity | Meaning |
| --- | --- |
| Node ID and node incarnation | The routing slot and its admitted storage identity. A process restart preserves the incarnation. |
| Recovery nonce | The existing per-boot value that matches recovery replies to the current process. |
| Partition incarnation | The existing lifetime identifier for delete and recreate. Moving a partition preserves it. |
| Configuration epoch | A monotonically increasing revision of one group's ordered voter set. |
| View | The primary-election revision within a configuration. |
| Connection generation | One installed peer link, including work already queued from that link. |
| Persistence generation | The local writer instance that owns an asynchronous storage completion. |

Reuse `ReplicaSet` for the mapping between group-local member positions and node IDs. A learner has no voting member position. Reordering the same nodes still changes the configuration because it changes the meaning of those positions.

Record each configuration as an ordered list of node IDs and their storage incarnations. Keep historical prepares under their original mapping. Static bootstrap uses unique IDs below the roster length at `core/configs/src/server_config/cluster.rs:1406`. A live directory can have gaps. Keep every slot below 32 and map group positions through the recorded configuration.

Reuse a slot only after committed removal and after fencing old traffic, disk work, lifecycle receipts and external writes. A bit set for an old incarnation cannot count for its successor. Refuse epoch or revision overflow.

### Bootstrap, admission, and peer connections

For an existing static cluster, activation records a directory derived from its original roster. It resolves any implicit assignments against that roster and preserves existing partition identities and effective topic factors. Each node must agree on the same bootstrap input.

Fresh cluster bootstrap cannot require committed identity bindings before the initial nodes can communicate. Use a restricted bootstrap and recovery path for the configured initial identities, then bind them through committed metadata. Normal voting traffic remains subject to the resulting configuration.

Dynamic admission binds a new storage incarnation to the cluster, node ID, endpoints, and operation. Public identity and the secret join authorization are different values. A lost admission response must not leave the operation complete but the joining node without its credential.

Extend the existing authentication and identity binding. Preserve the behavior of existing static deployments. The policy for dynamic admission in deployments that run without replica authentication is an open question below.

The message bus follows the committed directory. A removed endpoint stops reconnecting. An endpoint change preserves storage identity and installs a new connection generation. Carry that generation and the authenticated sender through shard queues to final dispatch. Keep literal IP addresses for replica traffic, as required at `core/configs/src/server_config/cluster.rs:619`. The separate proposal for DNS and bind addresses is [Discussion #4487](https://github.com/apache/iggy/discussions/4487).

The lower node ID dials the higher ID at `core/message_bus/src/connector.rs:113`. An existing node can dial a new higher ID once it knows the endpoint. Before admission it has no directory entry for that node. A joiner therefore needs a restricted way to contact a seed, including when the joiner has the highest ID.

### Learners, transfer, and resource limits

Reuse the existing manifests, checksums, staging, installation, and suffix replay. Materialize only groups named by the current assignment or an authorized incoming assignment.

Assign a tiered or geo partition only after the destination verifies the same store root. Creating such a topic requires every current local member to pass that check. Count the original directory members and each joiner whose disk is bound, including learners and draining nodes, until removal commits. Unbound reservations and remote peers do not count.

A learner cannot vote, acknowledge a consensus operation, report an absent prepare or become primary. It cannot keep partition admission open by answering a voter health probe. The current probe evidence is collected at `core/shard/src/primary_rebalance.rs:451`. A learner reports its applied position to the group serving its tail. That report can release transfer credit.

Transfer the offsets, producer sequences, installed consumer owners, retry state, retirement debt and configuration history needed at the cut. Include the checkpoint and suffix across both partition logs.

For plain tiered data, send the segment chain and remaining local data. The sender can omit a verified, contiguous stored prefix. The receiver must be able to read the objects that its installed chain names. See `core/partitions/src/state_transfer.rs:30` and `core/partitions/src/state_transfer.rs:600`.

Pin the snapshot, required log interval and object references for the transfer. Renew a transfer lease only while its source still covers that interval. If retention invalidates the offer, discard it and begin again from a coherent snapshot. Ordinary retention and session cleanup can continue outside these dependencies. See `core/partitions/src/state_transfer.rs:2572`.

Bound memory, staging disk, open files, bytes in flight, retries and concurrent transfers across all shards on each node. Reserve capacity for voting replication, repair and ordinary traffic. If a destination fills before handover, pause and keep the source. If the learner falls further behind under sustained writes, report its copy rate and the rate of new writes. An estimate based on idle traffic cannot promise a finish time.

### The durable handover

The transition has one immutable identity: group and partition incarnation, old and new configurations, node incarnations, operation revision, handover position, and a checksum of the full record. It also names the designated first primary of the target group.

```mermaid
flowchart TD
    A["Old group serves, learners copy"] --> B["Drain accepted work"]
    B --> C["Old group commits the handover point"]
    C --> D["Targets durably install and enter"]
    D --> E["New group commits confirmation"]
    E --> F["Publish assignment and retained sources"]
    F --> G["Release sources after recovery checks"]
```

For partition A, node 3 learns from the old group on nodes 0, 1 and 2. The old group commits its last operation. Nodes 0, 1 and 3 install the state through that operation and enter the new group. Node 2 keeps its old copy until the retirement checks pass.

Before pausing writes, stage every target by default. A reduced target set must include the designated primary and at least E(n) + f eligible targets within the lag bound. E(n) is the election quorum. The operator's requested margin f counts additional failures. Exclude planned disruptions and check the named rack losses separately. Staging shows that a copy is close enough to finish. Durable entry can occur only after the source commits the handover.

Stop admission for this group and drain accepted work, including internal operations. Start a one-second deadline when the source closes admission. If it expires before a proposal can escape, fence that attempt, reopen admission and retry later. Once a proposal can have reached the log, resolve its outcome through recovery before reopening. Keep uncertain replies and their retry identities. Report elapsed interruption after commitment. Recovery can wait indefinitely for missing voters.

The handover point is an internal operation and consumes no user message offset. Its durable publication covers the predecessor state needed for recovery, whatever the topic's ordinary acknowledgement policy. The old group commits it through the existing consensus algorithm.

Proof that the source committed the handover comes only from that commit path or from validated recovery replay. The record names the exact handover op, both configurations, the operation revision, the source incarnation, and the checkpoint or log state that covers it. A prepared record, an advertised position, or a metadata progress field is not enough.

This record is a statement by an authenticated source under the crash-failure model. It is not a new signature scheme for tolerating malicious replicas. Retained old voters can serve the record after leadership changes. If a primary fails before publishing it, source recovery must establish the same committed record before targets enter.

Once the handover is committed, the old configuration cannot append ordinary or internal operations after it. Enforce this in proposal admission, view adoption, pipeline rebuild, and recovery. A new primary must preserve a committed handover point. An uncommitted proposal can be abandoned only when the old configuration's recovery rules establish that it did not commit.

A target validates the source record and installs the matching state. Before reporting entry, persist the configuration, its designated starting view, the history that proves that view, and the recovery anchor. A restart must reconstruct all four. Detected loss of the installed state returns the target to non-voting recovery.

Unentered targets are excluded from all target-configuration vote and fallback collections, including empty votes and absence reports. Validate the configuration before collecting a vote or selecting history. A high advertised epoch or view cannot authenticate itself.

The designated primary can attempt a confirmation after the target write quorum has durably entered. The new group commits and persists that confirmation under its own configuration. This establishes progress after entry, but source deletion has a stronger gate below.

### Quorums and permission to delete old copies

Keep the existing write and election quorum functions. They are not interchangeable:

| Group size | Write quorum | Election quorum |
| --- | --- | --- |
| 1 | 1 | 1 |
| 2 | 2 | 2 |
| 3 | 2 | 2 |
| 4 | 2 | 3 |
| 5 | 3 | 3 |
| 7 | 3 | 5 |

In a seven-member target, three entered members can confirm if they include the designated primary. Five are needed for an election. If only five enter and one fails, four remain. Six entered members leave five after one failure. The readiness check before handover cannot guarantee entry or a successful recovery merge. Report which members and which history the group still needs.

The confirmation fixes a recoverable frontier `c`. Permission to retire source copies requires fresh target witnesses with durable state through `c`, not merely through the earlier handover point.

Let `W(n)` and `E(n)` be the existing write and election quorums for a target of size `n`. For a requested additional-failure budget `f`, the proposed initial policy requires:

```text
0 <= f <= min(n - E(n), W(n) - 1)
durable target witnesses through c >= E(n) + f
```

By default, use the largest f in this range. If a placement can survive the loss of any one rack, preserve that property when moving its replicas. Without rack information, report only node tolerance. Check simultaneous rack and node loss when that combination is requested.

After f more crashes, at least an election quorum of the eligible target witnesses still holds durable state through c. This proves an intersection between witness sets and election quorums. The model must also show that the recovery merge selects that history and obtains its bodies after all old sources disappear. A two-member group needs two for an election and one for an absence vote. Exercise both thresholds.

Exclude nodes scheduled for disruption. Evaluate each requested rack or zone loss as a set of nodes. Detected storage loss invalidates that witness. When several targets reference the same store object, their node count does not supply independent copies of that object. State the assumed store availability and protect the object's lifetime through recovery.

This is a conservative source-retirement policy. It is separate from the smaller threshold for starting the new group. Ordinary writes after confirmation keep the existing topic durability contract.

This policy needs the transition model and real-cluster tests described below before it is enabled. A paper's argument for a different quorum structure does not prove it for Iggy's capped write quorum.

### Assignment publication and local cleanup

Before a handover can commit, record the incoming learners and the duty to keep the old sources. When the new group confirms, publish its actual members and the remaining source-retention duties atomically.

The local reconciler keeps the union of current copies, authorized incoming copies, and required old sources. It cannot read departure from the voter set as permission to delete files.

Removal permission names the partition incarnation, node incarnation and local copy generation. A delayed cleanup or a retirement bit from an older configuration cannot release a newer copy. Today the reconciler counts retired members by numeric node ID at `core/server/src/partition_reconciler.rs:3141`. A live move must retain current copies, incoming learners and required old sources across restart. Only a committed logical deletion authorizes deleting the partition's entire shared prefix.

Retained sources can serve committed history under the recorded handover while ordinary writes remain closed. Bind each transfer to its group, configuration and immutable history. Today's partition offer requires a caught-up primary at `core/partitions/src/state_transfer.rs:2772`. Provide a recovery path for the interval between primaries. Test it with the old primary down and the designated new primary still missing state.

### Recovery and failure behavior

Recovery first validates file, cluster, and storage identity. It then reconstructs the committed configuration without voting and checks the durable state against it. It must not derive the expected member count from the same unchecked record it is validating.

After a restart, even with the same disk identity, a voter in a replicated group resumes acknowledgements and votes with a trusted log only after it uses fresh replies to bound its view and proves its log. Until then its untrusted vote can supply copies but cannot establish that a prepare is absent. Every other voter must answer unless it was explicitly retired as lost. Geo topics follow the same rule even though they persist writes before replying.

Keep the existing refusal of a corrupt published superblock slot. Recovery must not fall back to an older promise when it cannot identify the newer one safely. A transition record without its required application state never authorizes voting.

The node that claims the store must prove its metadata and catch up as metadata primary before recovering a geo origin from its bucket. If a voter of the original static roster never returns, an empty replacement can rejoin at its node ID and replica address. An operator can also use `--lost-voter` if the remaining voters can still elect and agree to record the missing voter as lost. This can lose acknowledged data. Replica 0 still holds the store claim.

A fresh incoming learner can need a partition older than its own storage. That is different from an existing voter that lost its only copy. Add an authorized incoming-copy path and keep the refusal to invent lost history.

After an asynchronous write, check the writer instance, copy generation and group configuration before acknowledging durable state. Install a group's configuration and member-indexed collections together on its owning shard. A single heartbeat batch can name several groups. Bind each entry and reply to its own configuration and to the sender on the installed link. See `core/partitions/src/persistence.rs:907`, `core/shard/src/lib.rs:7249` and `core/shard/src/lib.rs:7397`.

| Failure | Required behavior |
| --- | --- |
| Coordinator stops before a handover commits | Resume or cancel the attempt from committed intent and the group's actual state. |
| Source primary stops after commitment | Recover the same committed handover and its record. Do not reopen old-group admission. |
| Target crashes after reporting entry | Recover the promised state from disk. Storage loss removes its voting eligibility. |
| Coordinator stops after target confirmation | Reconcile confirmation and retained sources before publishing completion or authorizing deletion. |
| Old node reconnects after replacement | Reject its retired storage identity and queued old-link work. |
| Partition moves away and returns | Accept the new authorized copy and reject cleanup for its earlier local generation. |
| Required election participants are unavailable | Report the blocked group. Do not force a different configuration from an operation plan. |

### Coordinator, placement, and lifecycle operations

The metadata primary coordinates one scaling operation at a time. Persist the operation revision, batch progress and outstanding duties. Replay a batch after coordinator failure without starting a second handover. Bound transfers per node and work per shard tick. The current balancer visits replication reports in slices at `core/shard/src/primary_rebalance.rs:97`. A membership change cannot require a synchronous scan of every partition for each heartbeat, progress read or metadata commit.

For addition, change metadata membership before selected data placements. For removal, evacuate data and release all references before removing metadata membership. The initial design keeps every admitted data node in the metadata group. It does not quietly introduce a separate small controller quorum.

Use rack-aware placement and check the final and temporary layouts. Moving a primary within its current members can relieve request load. Moving a replica changes which machines carry the partition. Finish committed transitions first and suspend competing primary moves for those groups. Recheck disk headroom, recent lag, network load and rack placement before each batch.

Capture the placement revision and mark a leaving node ineligible for new assignments. Account for creates and adoptions already in flight. Reject conflicting lifecycle requests by resource and recheck a plan when its inputs change. Retention outside a pinned interval, session retirement and consumer cleanup must keep running. Expose any broader gate, its scope and how long it holds.

If a node fails during scale out, pause new handovers. The operator can request replacement as a new revision of the same operation. Replan work that can still be cancelled. A committed transition must recover and finish on its recorded members.

A healthy node can enter maintenance during the operation only if the revised plan passes every quorum and retained-source check. Otherwise return the blocking group and continue or pause the existing operation. Refuse a second independent scale operation.

### Administration and client routing

Expose bounded reads for membership, operations, progress, and maintenance assessment, plus mutations for admission, movement, maintenance, removal, cancellation, and activation. Use the existing server-management authorization.

Record the request identity, payload, expected version and target incarnation durably. Check for a matching request before rejecting its now-stale version. Keep a destructive request's result or retirement record for at least as long as its removed identity can be referenced. If detailed results expire, a retry must still return an expired or already-applied outcome. It cannot start a new action against a reused slot. This also applies after reconnect or a new login.

Report intended membership, the configuration each group actually committed, and recent observations separately. Show when the observation was made. Missing or stale evidence blocks a maintenance decision. The current roster reports healthy for every configured node at `core/server/src/cluster_meta.rs:208`. Keep its existing wire shape for compatible clients. Page detailed group reads and report the first actionable blocker. See [issue #4498](https://github.com/apache/iggy/issues/4498).

Exact command names, numeric allocations, HTTP paths, field layouts, and error representations are settled in the implementation pull requests. This RFC fixes their behavior, not their encoding.

Order partition routes by incarnation, configuration epoch and view. Keep the session metadata watermark as a separate freshness check. Apply the same order to incoming reports, SDK view floors, direct connections and HTTP forwarding. Today the report directory compares creation revision, view and commit at `core/metadata/src/stm/partition_directory.rs:121`. A delayed high view from the old group cannot replace view zero from the new one. Keep the partition incarnation across the move.

Existing clients decode a fixed-size partition route. The Rust decoder checks its length at `core/binary_protocol/src/responses/messages/partition_route.rs:77`. Use a separately identified route for clients that support configuration epochs. On a moved partition, refuse a client that lacks that support before serving or forwarding its request, even if it cached the old primary. Keep the existing route for static partitions.

Carry configuration and sender context through forwarded requests, parked polls, delayed acknowledgements, and cross-shard messages. Preserve producer retry identity, consumer ownership, and auto-commit acceptance during handover. A stable bootstrap address does not remove the need to update direct node routes.

### Wire, storage, and release compatibility

Replicas with the same build identity can link. Different stable releases need a direct entry in either release's compatibility row and matching client protocol, replica wire revision and storage marker. The shipping table has no pairs. One listed pair does not imply compatibility with a third release. See `core/server/src/release_compatibility.rs:20` and `core/message_bus/src/replica/handshake.rs:58`.

Keep release admission and behavior activation separate. First admit the binary pair under the existing table. Within an admitted pair, authenticated evidence can restrict what the cluster activates. A reported capability cannot authorize an unlisted pair. Keep each prepare's original identity through replay, retransmission and repair. See `core/binary_protocol/src/consensus/header.rs:1257`.

Inventory both partition logs, route and replica messages, snapshots, transfers, client receipts, store formats and recovery markers. Test both release directions with the actual binaries, including HTTP relay and peer-dependent settings. Pin a shared value for settings that affect peer links. Freeze published compatibility rows and format records, as required at `core/server/src/release_compatibility.rs:22`.

Read supported static state as the initial configuration, using the original ordered roster. Store bounded configuration roots and active transition state. Keep referenced historical configurations outside an unbounded superblock payload.

Initially keep configuration history without garbage collection. Publish the per-group limit in entries and bytes before enabling moves. Expose used, reserved and remaining capacity. Before starting, reserve enough for the handover, confirmation and recovery to finish. If capacity is insufficient, refuse before pausing writes. Size the limit against repeated moves and checkpoint cost. Future collection must account for logs, snapshots, transfers, retries and backups.

Migration identifies each source format and validates cluster and resource identity before writing. It stages translated state, makes it durable, publishes it atomically, and keeps the original until the new state opens successfully. Crash recovery must work at each publication step. Membership does not need a new message-segment layout unless the artifact list shows a concrete need.

A cluster-wide activation record expresses intent. Each affected group crosses an ordered barrier before it writes the new behavior. An old backup that cannot decode a new consumer kind can stop a partition from committing. Keep the barrier, its commit announcement and the repair path readable until each participant can cross. See [issue #4416](https://github.com/apache/iggy/issues/4416).

Activation needs fresh evidence from every required voter, retained source and authorized target. Serialize activation with membership and migration. A down node blocks activation until it returns or completes safe removal. Keep the decoder and recovery rules for old history that survives activation.

Before activation, rollback requires formats and semantics the old binary can still read. After activation, an incompatible old binary refuses the state. Quiet partitions, offline nodes, and backups can keep older artifacts across several releases, so keeping only the previous decoder is not automatically enough.

The first release with this feature requires a coordinated stop unless a tested bridge exists. Classify release pairs as rolling, rolling followed by activation, coordinated restart, or offline migration. Client protocol acceptance is decided separately. Two rolling-compatible servers can still share one client wire version.

A peer datacenter one release behind must still find and read the bucket keys and formats the origin writes. The peer reads the store directly and cannot take part in the origin cluster's activation.

### SDKs and implementation order

Rust, Node.js/TypeScript, Go, C#, Java, Swift, Python, C++, and PHP all get the new administration, routing, validation, defaults, errors, retries, and cancellation with the same meaning. Python, C++, and PHP wrap the Rust SDK, but each still exposes the operations in its own API and tests them in its own runtime.

Deployment tooling such as the Helm chart or a Kubernetes operator can start machines and call these operations. It cannot change group membership by counting reachable processes or editing configuration files, and it must not destroy a node's storage before Iggy reports the removal complete.

I plan to implement this in four pull requests:

1. Model single-group handover and two-group recovery. Add configuration-aware identity, sparse directory slots, learners, observed health and Rust support. Document bootstrap and the supported static migration.
2. Add handover, retained sources, bounded placement, scale out, scale in, maintenance and replacement. Test the public Rust operations on real nodes, including a node outside the bootstrap roster. Document stop, retry and recovery procedures.
3. Test release pairs, migration, activation and rollback in both directions. Document each supported path and its required settings.
4. Expose the same behavior in the eight other SDKs and publish their usage guides. Run the shared scenarios in every SDK. Use the YAML corpus from [RFC #4915](https://github.com/apache/iggy/pull/4915) as it becomes available. Until then, use the existing shared suite.

Tiered storage already serves retained data from object storage. During movement, keep the partition incarnation, tiered floor, chain, trim state and referenced objects. Keep upload, manifest and deletion duties with an authorized writer.

A node may delete store objects only after it has proved its local metadata current, including when it sweeps its own fresh objects after a restart.

A cancelled store request can still finish. Fence its effect or keep the required objects pinned until the new primary can recover without the old writer. Distinguish local cleanup from logical deletion. See `core/partitions/src/manifest_publish.rs:26` and `core/server/src/incarnation_deletes.rs:18`.

A geo origin and a local shadow partition use local replica groups. A peer datacenter supplies no local vote or placement slot. A local move must preserve origin identity, manifests, consumer positions and access to referenced bytes.

Replica 0 has a fixed store-claim duty. Preserve that duty or refuse its removal. Protect fresh objects that the moved partition still references. A late write from a reused slot must never overwrite its successor's positions. Recovery must order outstanding store claims correctly when a handover resets the view.

If a check fails, identify the affected group or node before committing the move. Other eligible local placements can proceed. See `core/metadata/src/impls/metadata.rs:4392`, `core/server/src/store_identity.rs:104`, `core/object_store/src/layout.rs:539` and `core/partitions/src/origin_recovery.rs:544`.

### Validation before release

Build a bounded Rust model. Call the production view-change merge, its quorum and recovery thresholds and the suffix encoder and decoder. Track committed operations and configuration authority independently. Report explored states and any unexplored frontier. For disjoint groups, count the union of identities separately from each group's size. See `core/consensus/src/impls.rs:5619` and `core/consensus/src/view_change_quorum.rs:172`.

Declare bounds for source size, target size, their union, logs, configurations, views, queued messages, duplicates, crashes and storage loss. Cover group sizes one through five and targeted seven-member cases, with both overlapping and disjoint membership. Disjoint five-member groups need ten physical identities. Test refusal when the old and new configurations together would require more than 32 slots before cutover. Record a timeout as an incomplete search.

Removing each safety guard must produce a counterexample. Cover unentered targets in elections, stale configuration history, entry before durable storage, and old-group proposals after handover. Add a two-group coordinator model for partial completion and retargeting.

Turn counterexamples into deterministic simulator regressions on production paths. Exercise stale links, delayed storage completions, primary changes, lost replies, retention, and delete and recreate races.

In real processes, admit a new node outside the initial roster, move a busy partition, remove a middle ID and restart the target group after deleting the source. Repeat with a full disk, a missing tiered prefix object, late store work and a returning old disk. Test power loss separately from killing a process. Exercise mixed releases with old and new executables. The integration tests can already switch a stopped node's executable at `core/integration/src/harness/handle/server.rs:854`.

Run the common cases through all nine installed SDKs. Check a lost mutation reply, a high old view followed by a low new view, a retired endpoint, and a move during a poll. Under sustained writes, measure catch-up rate, staging bytes, time with writes paused, and ordinary produce and poll tail latency. Publish baselines, release limits and completed model bounds before enabling the feature.

## Drawbacks

Dynamic membership adds persistent state and more recovery paths to the part of Iggy that must stay correct after failures. The cost is ongoing: every future wire or storage change must account for retained configuration history and supported upgrade pairs.

Copies consume disk, network, and CPU while the source still serves traffic. Conservative retirement holds old storage longer. A transition can stay blocked after commitment when the target loses the participants needed for an election. Safe refusal cannot manufacture availability.

With every admitted data node voting on metadata, five voters need three for an election, seven need five, sixteen need fourteen and thirty-two need thirty. Two unavailable voters exhaust the numerical margin in each case. A rack containing three of them can prevent an election. An intact numerical quorum can still need additional recovery evidence. A broad lifecycle gate can also delay unrelated administration. See `core/consensus/src/impls.rs:220`.

Complete SDK support and real mixed-binary testing add release work. The benefit is one defined operating contract instead of compatibility decisions made separately in every deployment.

## Rationale and alternatives

Editing the static roster and restarting is simpler to implement, but does not define how old and new configurations agree on history. It also leaves data placement and safe source deletion to the operator.

Leaving the whole process to an external orchestrator keeps placement policy outside Iggy, but the orchestrator still needs authoritative server operations. Process health cannot show that a configuration committed or that a copy is recoverable. The proposed design gives such tooling those operations.

Copying every partition to every added node increases redundancy instead of spreading a fixed replication factor. Every node still serves every partition, which is the limit described in the motivation.

Joint consensus is a valid alternative to the proposed ordered handover. It needs its own integration with Iggy's quorum functions, recovery, immutable history, and per-partition groups. The handover approach reuses the existing transfer paths, but that practical fit does not replace its proof obligations.

A smaller metadata voter group can improve the operating model of larger deployments. It also adds independent controller placement and failure policy. Keeping the directory separate from group configuration leaves room for that later work without including it here.

Same-binary scaling and rolling compatibility can land at different times. Keeping their contracts in one RFC exposes the shared identity, activation, and recovery decisions early. A release still advertises only the paths its tests establish.

## Prior art

[Viewstamped Replication Revisited](https://pages.cs.wisc.edu/~remzi/Classes/739/Papers/vr-revisited.pdf) describes reconfiguration through an ordered end to an old epoch and entry into a new one. That structure shapes the handover. Iggy's quorum formulas, durable restart, and many independent groups need their own safety argument.

[Kafka KIP-853](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217391519/KIP-853+KRaft+Controller+Membership+Changes) separates bootstrap discovery from committed voter membership and distinguishes replica identity from its storage incarnation. Those distinctions are useful here. Its Raft-specific transition rules do not establish correctness for Iggy.

[TigerBeetle's upgrade policy](https://docs.tigerbeetle.com/operating/upgrading/) names supported source releases and client versions explicitly. The lesson for this proposal is to test a concrete upgrade path and keep storage and client compatibility explicit. This RFC does not adopt TigerBeetle's migration guarantees or interruption times.

## Unresolved questions

The proposed defaults above give the implementation a starting point. The following cases still need evidence:

- Can recovery always preserve the last operation of the old group, including when the first primary of the new group fails? What evidence lets us delete the last old copy?
- Do authenticated admission, disk binding and retirement fencing still exclude the previous disk after slot reuse and restart? Dynamic joins require replica authentication.
- Do capable clients follow a lower view in the new epoch, and does every entry point refuse unsupported clients before an affected request takes effect?
- Which existing disk formats and release pairs can we support for migration, rolling upgrades and rollback?
- Do the proposed node and rack margins hold when the first target primary fails or a required store object becomes unavailable?
- How often does the one-second drain expire under load, and what copy and history limits let a busy cluster finish the move?

The simulator exercises message ordering, process failures and modeled storage faults within a fixed initial roster. Extend it to cover new identities and group transitions. Use real filesystems, installed SDKs and actual release binaries for the remaining checks. See `core/simulator/src/lib.rs:234` and `core/simulator/src/partition_wal.rs:82`.

Automatic scaling, automatic replacement based only on failure detection, force removal without the required quorum, whole-cluster atomic replacement, changing topic replication factors, standalone-to-cluster conversion, and a wider node-ID space are outside this RFC. They can build on the resulting lifecycle after their own contracts are agreed.
