# Apache Iggy Simulator

A deterministic harness that runs an Iggy cluster inside a single thread. The replicas are the real `shard::IggyShard`, running the real message pump, VSR consensus, metadata state machine and partitions. Only the environment under them is swapped: clock, journal storage, superblock, bus and network are in-memory doubles, and every task runs on a cooperative executor whose poll order is drawn from the run's seed.

For a fixed configuration, the seed determines the task order, dropped packets, crashes and prepare timestamps. To replay a failure, use the same command with `--seed <value>` from the failed run.

The crate is `publish = false`: a tool to run against the workspace, not a dependency.

## Quick start

```sh
# 10k ticks of partition-plane traffic, 3 replicas, perfect network
cargo run -p simulator --bin workload-fuzz

# metadata plane against a hostile network with crashes and restarts
cargo run -p simulator --bin workload-fuzz -- \
  --seed 48 --ticks 4000 --plane metadata --faults heavy \
  --crash-prob 0.02 --restart-prob 0.08 --crash-primary

# the properties below, pinned as regression tests
cargo test -p simulator

# scripted demo: send, create and delete a stream, crash a follower, poll
cargo run -p simulator --bin simulator-ui
```

Nothing here needs Docker, a server binary, or a network stack. `core/integration` is where real processes are spawned.

## Real code, simulated environment

| Layer | What runs |
| --- | --- |
| Shard runtime, router, dispatch | `shard::IggyShard`, one `run_message_pump` task per shard |
| Consensus | `consensus::VsrConsensus`, one group for the metadata plane and one per partition namespace |
| Metadata, partitions | the `metadata` STM, single writer on shard 0 with reader mirrors on the peers; `partitions` on the hash-owning shard |
| Client requests | real wire messages built by `SimClient`; with `--shell`, the server's `on_client_request` path including login and session binding |
| Clock | `SimClock` over executor virtual time, epoch pinned at 2026-01-01 |
| Journal, storage | `SimJournal<MemStorage>` for metadata. Each replica has a separate `SimStorage` for partition files. |
| Superblock | `SimSuperblock`; RAM has no torn writes, so it carries none of `PingPongSuperblock`'s framing or checksums |
| Bus and network | `SimOutbox` per replica, drained into `PacketSimulator` |
| Scheduling | `DetExecutor`, uniform seeded pick among ready tasks |
| Snapshots | `SnapshotCoordinator` writes metadata snapshot files on each replica's simulated disk when a checkpoint directory is supplied |

The simulator controls placement and runs partition construction and recovery on the replica executor. It uses `LocalPartitionBoot::open_wal` and `recover`. These share WAL verification and replay (`open_verified_wal` and `recover_copy`) with the server. The server handles revision markers and learner history separately. A copy can serve requests only after the shard publishes it.

## Determinism

`SimSeeds::derive(seed)` splits the run's seed into one PRNG stream per consumer:

| Stream | Drives | Why it is separate |
| --- | --- | --- |
| `network` | delays, drops, replays, partitions, clogs | a workload change must not move the packet trace |
| `workload` | which action, which entity, which argument | it shared a stream with `network` once, which is why children are drawn from a parent rather than salted off the seed |
| `executor` | task-poll and timer-fire order | shaking out order dependence must not perturb traffic |
| `entry_shard` | the shard draw of each inbound packet; a client connection under `--shell` keeps its first draw | one draw per delivered packet, the highest-rate stream |
| `faults` | crash and restart scheduling | both probabilities at zero draws nothing, so a fault-free run replays bit-identically |
| `swarm` | `--faults swarm`'s parameter draw | correlating the loss probability with the loss events would collapse the explored space to a diagonal |
| `storage_faults` | partition or metadata file loss on restart | loss decisions use a separate stream from crash and restart decisions |

Children are drawn from a parent PRNG in field order, so fields are appended to `SimSeeds`, never inserted: an insertion moves every child after it and re-locks every seeded baseline.

Time never flows on its own. `DetExecutor::advance_time` is the only thing that moves it, sleeps anchor their deadline at creation (matching `compio::time::sleep`, which the pump's re-arm relies on), and timers fire in `(deadline, seq)` order so equal deadlines resolve FIFO. `run_pumps` gives `run_until_stalled` a 100k poll budget; exhausting it means a task is spin-waking, and the panic names the seed and the schedule hash.

## One tick

`Simulator::step()` returns the client replies delivered during it, in four phases:

1. Fire the consensus tick timer (`CONSENSUS_TICK_INTERVAL`: view change, retransmits) and run every pump to quiescence.
2. Deliver ready packets into the shard routers. Each packet draws its receiving shard from the seed. That shard is usually not the owner, which makes the frame take the real router hop, as production does when the coordinator homes a peer connection on an arbitrary shard.
   Under `--shell` a client packet enters through `deliver_client_request` instead of raw `dispatch`, on the shard that the first packet of that client to the replica drew. The client keeps that shard until the replica stops. Its later packets still draw, so the shards of all other packets stay the same.
3. Run the pumps again over the delivered frames and their loopback follow-ups, then drain each replica's outbox into the network.
4. Advance network time.

Everything a step produces is on the wire before network time moves, so a reply cannot chain into another delivery inside the same tick.

## The workload driver

`workload::run_with_faults` is the loop the fuzzer and most tests share. Per tick it advances the workload clock, steps the fault injector, then resends timed-out requests and handshakes before sampling anything new, since a timed-out request still holds its client's slot. It then samples at most one request per idle client, steps the simulator, classifies the replies, recovers evicted clients, and asserts the per-tick invariants.

Each workload action has a module under `workload/ops/`, 23 of them, one per `Action` variant, exposing the same seven items: `Input`, `Outcome`, `OUTCOMES`, `sample`, `build_message`, `classify_reply`, `predicted_effect`. Dispatch runs through the `op_dispatch!` macro, so an action without a module is a compile error rather than a silently unsampled op. Variant order in `Action` is part of the determinism contract: append, never insert or reorder.

A resend reuses the original encoded message verbatim. Rebuilding it would draw a fresh request id, and the metadata client table dedups on that id: a renumbered retry commits a second time instead of returning the cached reply. Resends move to the next replica, so a client whose primary died finds the new one. Each client holds one request in flight (`CLIENT_REQUEST_QUEUE_MAX`).

## What gets checked

| Check | When | Catches |
| --- | --- | --- |
| `workload::invariants` | every tick | `commit_offset` or consensus `view` regressing on a live `(replica, namespace)`, in-flight requests over the per-client bound, stalled transfers with an available donor, a stalled metadata recovery barrier |
| `workload::state_checker` | every tick | two replicas holding different history at an op they both committed, both directions of `(commit_a == commit_b) == (checksum_a == checksum_b)`, and a break in the `parent == checksum` hash link |
| `Simulator::assert_inboxes_drained` | every executor quiescence | a frame sitting in an inbox nobody was woken for, which the next `advance_time` would otherwise drain silently |
| `workload::oracle` | after the drain | a live replica ahead of the leader, disagreement on any committed op two replicas share, a namespace in committed metadata with no host or more than one primary, and on a serial run a predicted `Shadow` that differs from the metadata committed on the leader |
| `workload::readback` | after the drain | missing or inconsistent messages, batches and consumer offsets in the applied prefix, including data installed by transfer |

During the workload, replicas can lag but must agree on every operation they both committed. After the drain, the fuzzer waits for all live copies of each tracked partition to reach the same commit position (`commit_min`). With metadata loss enabled or after any metadata install, all live metadata voters must also reach the same `commit_min` before the final comparison.

Readback checks the contents visible to a running replica. Local file reads include unsynced writes in the simulated page cache. To test durability, call `replica_crash` before the next sync, restart the replica and check the recovered copy.

The oracle reports what it actually compared (`ops_compared`, `replicas_compared`, `namespaces_checked`) because a check that ran against an empty chain passes silently.

## Using it from a test

This example runs as an integration test in `core/simulator/tests/`. Use the same `Invariants` instance throughout the run so the checker retains the commit history across phases.

```rust
use iggy_common::IggyByteSize;
use server_common::sharding::IggyNamespace;
use server_common::{MemoryPool, MemoryPoolSettings};
use simulator::Simulator;
use simulator::client::SimClient;
use simulator::packet::PacketSimulatorOptions;
use simulator::workload::actions::Action;
use simulator::workload::invariants::Invariants;
use simulator::workload::options::{ActionWeights, WorkloadOptions};
use simulator::workload::{self, Workload, oracle};

#[test]
fn given_a_mixed_workload_when_it_drains_should_converge() {
    MemoryPool::init_pool(&MemoryPoolSettings {
        enabled: false,
        size: IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let seed = 0xC0FF_EE00;
    let client_id = 1;
    let network = PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed,
        ..PacketSimulatorOptions::default()
    };
    let sim = &mut Simulator::new(3, std::iter::once(client_id), network);
    let clients = &[SimClient::new(client_id)];
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&clients[0]);

    let mut options = WorkloadOptions::new(seed, 3, vec![namespace]);
    options.weights = ActionWeights::new(&[
        (Action::CreateStream, 50),
        (Action::DeleteStream, 25),
        (Action::SendMessages, 25),
    ]);
    let workload = &mut Workload::new(options);
    let invariants = &mut Invariants::new();
    let replies = workload::run(sim, workload, clients, 2_000, u64::MAX, invariants);
    assert!(replies > 0);
    assert!(oracle::drive_to_quiesce(
        sim, workload, clients, 5_000, invariants
    ));
    assert!(oracle::settle_to_stable_view(
        sim, workload, 5_000, invariants
    ));
    let report = oracle::assert_converged(sim, workload);
    assert!(report.replicas_compared > 0);
}
```

For the dispatch path use `Simulator::with_shards_shell`, where `shell_login` and `seed_stream_topic_partition` replace `register_client_with_primary`. To assert what was injected rather than trusting the probabilities to have fired, pass a caller-owned `FaultInjector` to `run_with_faults`. `replica_crash` and `replica_restart` drive faults directly.

A restart comes back fenced as a server boot does: the metadata plane of a cluster above one replica and every reopened partition of a group above one member vote untrusted until fresh peers bound their view and a view supplies their log, so a restarted voter of three waits for both of its peers.

A fresh cluster boots unfenced with replica 0 leading view 0, the shape the suite is written against.

## workload-fuzz

```text
workload-fuzz: seed=1 ticks=500 clients=1 replicas=3 plane=Partition faults=None shell=false crash_prob=0 quiesce=true shards_per_replica=1 restart_loss=None
network: loss=0 replay=0 delay=1..3 partition=None/Symmetric p_partition=0 p_unpartition=0 stability=0/0 clog=0 clog_ticks=0 link_capacity=64
ran 500 ticks; 55 replies; crashes=0 restarts=0 still down: 0
coverage: replies_seen=55 replies_unknown=0 committed_rejections=0 samples_none=0 resends=0 denials=9 transients=0 evictions=0 redirects=0 fixture_replacements_started=0 fixture_replacements_settled=0
  SendMessages: 30 commits, 0 denied (last status 0), 0 transient (last code 0)
  StoreConsumerOffset: 12 commits, 7 denied (last status 5009), 0 transient (last code 0)
  DeleteConsumerOffset: 4 commits, 2 denied (last status 3021), 0 transient (last code 0)
quiesced and converged (leader-relative; entity oracle: held; evictions=0; ops_compared=1 partition_ops_compared=47 data_namespaces_compared=1 data_records_compared=74 deleted_partition_ops_compared=0 replicas_compared=2 change_records_compared=2 projection_items_compared=1 namespaces_checked=1 owners_compared=0 offsets_compared_with_shadow=0 stale_owner_stores=0 owner_fence_refusals=0)
coverage: replies_seen=56 replies_unknown=0 committed_rejections=0 samples_none=0 resends=0 denials=9 transients=0 evictions=0 redirects=0 fixture_replacements_started=0 fixture_replacements_settled=0
  SendMessages: 31 commits, 0 denied (last status 0), 0 transient (last code 0)
  StoreConsumerOffset: 12 commits, 7 denied (last status 5009), 0 transient (last code 0)
  DeleteConsumerOffset: 4 commits, 2 denied (last status 3021), 0 transient (last code 0)
transfers: partition_installed=0 partition_empty=0 metadata_installed=0 lossy_restarts=0
commands delivered: Request=57 Prepare=109 PrepareOk=80 Reply=57 Commit=61 RequestPrepares=4 RepairPrepare=18 RepairDone=4 PrimaryRebalance=36 CommitReply=61 PrepareProgress=26
commands never delivered: Ping Pong PingClient PongClient StartViewChange DoViewChange StartView Eviction ...
executor schedule: 0xfafe30b0d4532b5a
workload-fuzz: OK (seed=1)
```

Save the full command and the printed seed. The banner lists the cluster shape and network parameters, but omits storage overrides such as `--segment-size`. Two runs with identical banners can rotate segments at different offsets.

Before the drain, the fuzzer prints reply and resend totals plus commits, denials and transient errors per action. A failed drain leaves those counts in the log. The fuzzer prints updated statistics after the convergence checks and their coverage gates pass. Command delivery counts appear only after all coverage gates pass.
The `executor schedule` line is a rolling hash of every task poll and timer fire, so two runs that print the same line interleaved their tasks the same way.

Argument and configuration checks exit 2 on failure. For example, `--replicas` accepts 1 through 32. A run that falls short of a coverage gate exits 3. A panic prints `reproduce with --seed N` and exits 101.

### Flags

| Group | Flags |
| --- | --- |
| Shape | `--replicas` (3), `--shards-per-replica` (1), `--clients` (1), `--ticks` (10000), `--plane`, `--ack-quorum-ratio` (0.5), `--shell` |
| Faults | `--faults`, `--crash-prob`, `--restart-prob`, `--crash-primary`, `--min-survivors` (a commit quorum), `--partition-loss-prob`, `--metadata-loss-prob` |
| Network overrides | `--packet-loss-prob`, `--replay-prob`, `--one-way-delay-min`, `--one-way-delay-mean`, `--link-capacity`, `--partition-mode`, `--partition-symmetry`, `--partition-prob`, `--unpartition-prob`, `--partition-stability`, `--unpartition-stability`, `--clog-prob`, `--clog-duration-mean` |
| Checkpointing | `--journal-slots`, `--data-dir`, `--reuse-data-dir` |
| Quiesce | `--no-quiesce`, `--heal-before-quiesce` |
| Tick | `--visit-every-partition` |
| Gates | `--min-commits` (1), `--min-ops-compared` (1), `--min-data-records-compared` (1), `--min-transfers-installed` (0), `--min-metadata-transfers-installed` (0), `--require-entity-oracle`, `--require-faults` |

`--plane` picks the op mix: `partition` (writes and consumer offsets), `metadata` (replicated metadata mutations), `mixed` (stream creates over a write-heavy base), `uniform` (every action equally likely, the widest per-tick coverage), `consumer` (writes and offset polls as consumers and as the fixture group while clients join and leave it; requires `--shell`).

`--faults` picks a whole network profile and the individual network flags override single fields of it.
Severity costs progress, every lost frame paying a resend timeout: on one namespace with one client, a 3-replica cluster drains roughly 440 replies in 5000 ticks on a perfect network, 240 under `light`, 40 under `heavy`.
Budget ticks accordingly instead of reading a low reply count as a stall.
`--faults swarm` derives every network parameter from the seed, which is what a campaign wants: `none`, `light` and `heavy` are three fixed points, so a thousand seeds against `heavy` is the same network a thousand times.

The gates exist because a run that commits nothing compares empty against empty and reports success. `--min-commits` and `--min-ops-compared` default to 1 for that reason; `--require-entity-oracle` additionally fails a run whose entity oracle was disarmed by an eviction and never re-armed.
A prepare identity does not cover the batch bytes that the primary stamps after projection, such as the offsets.
The quiesce oracle therefore compares the applied batches of committed sends across replicas.
It reports `data_namespaces_compared` and `data_records_compared`.
`--min-data-records-compared` sets the minimum number of compared messages for a run that committed a send.
When a poll reply arrives, the fuzzer checks whether a live replica of the same partition incarnation committed the returned offsets. A crash or restart during the poll can defer this check. Once the live copies agree on `commit_min`, every copy that retains the offset must hold the same message. The fuzzer cannot compare reclaimed bytes or incarnations with no live hosts.
It reports `polls_compared`, `messages_compared_at_quiesce`, `messages_unverifiable_at_quiesce`, group polls and owner changes seen by group polls.
`--min-polls-compared` (1) sets the minimum number of served polls compared on arrival.

`--heal-before-quiesce` restarts every crashed replica and stops the network drawing faults before the drain. It is off by default: a drain that fails with a replica still down is how a wedge shows up, and healing first resolves the wedge instead of reporting it.

A shard tick visits only the partitions with due work, and the others sleep until their next timeout. `--visit-every-partition` makes every tick visit all of them. A sleeping partition has nothing to do, so a seed must print the same output with the flag and without it, the `executor schedule` line included. A difference means that a tick skipped a partition with work.

### State transfer

The partition WAL, segments, indexes, offsets and retry checkpoints use the simulated disk. `--partition-loss-prob` controls how often a restart during fault injection loses the fixture partition files. To lose the metadata journal, snapshots and superblock, use `--metadata-loss-prob` with `--journal-slots`. Select one storage plane per run.

When storage loss is enabled, `--min-survivors` counts ready voters in each affected group. A partition copy must match the current creation revision and configuration epoch. A process can run while it still needs a transfer to regain its history. The final healing pass injects no further losses. With `--require-faults`, a positive loss probability requires at least one lossy restart.

On restart, the metadata recovery barrier can cover prepared operations that still need a quorum to commit. The barrier timer resets while such operations are waiting for enough ready voters. An empty pipeline or a committed operation waiting for local application still counts toward the timeout.

`--min-transfers-installed N` counts only completed partition installs with a nonzero committed operation. The fuzzer reports empty partition installs separately. `--min-metadata-transfers-installed N` counts completed nonempty metadata installs. Each gate checks its own plane.

| What to exercise | Flags |
| --- | --- |
| Repair floor and memory pressure | `--evicted-ring-capacity`, `--evicted-ring-bytes-max`, `--journal-memory-node-bytes-max`, `--repair-chunk-max`, `--repair-memory-bytes-max` |
| Segment rotation and flush | `--segment-size`, `--messages-required-to-save`, `--size-of-messages-required-to-save`, `--direct-io` |
| Receiver admission | `--transfer-slots` |
| Free space for transfers and sends | `--transfer-space` |
| WAL checkpoint policy | `--checkpoint-idle-delay`, `--checkpoint-max-delay`, `--wal-reload-node-bytes-max` |

Use bytes or units such as `64KiB` for sizes and durations such as `100ms` for delays.

The journal checks the byte limit before the entry limit. When it releases a batch body already stored in a segment, it keeps the header in a separate queue of up to 16,384 entries. A donor can still repair the gap from the segment even with both ring limits set to one.

To evict the older entry after two workload batches, use `--messages-required-to-save 1 --evicted-ring-capacity 1 --evicted-ring-bytes-max 64KiB`. The byte budget fits both batches, so the entry limit takes effect first.

`--transfer-slots` limits receive permits shared by a replica's shards. Each replica admits at most four concurrent partition receives even with more permits.

`--transfer-space` sets the free bytes above each replica's disk reserve. A drain must fit each outstanding send frame, including its header. After reuse, a receiver reserves twice the size of the remaining artifacts to stage the files and rebuild indexes and checkpoints. The fuzzer exits 2 if either request exceeds the full budget. The receiver retries if other writes temporarily hold the space.

The nightly campaigns replay each passing seed and compare coverage, transfer counts, command counts, convergence and the executor schedule. The metadata campaign uses two shards per replica and an 80-slot journal. To run seeds 1 through 16 with four workers, use

```bash
cargo build --locked --profile fuzz -p simulator --bin workload-fuzz
scripts/simulator-transfer-campaign.sh 1 16 transfer-campaign 4
PLANE=metadata scripts/simulator-transfer-campaign.sh 1 16 metadata-campaign 4
```

The output directory holds `results.txt` and the logs of failed seeds. The campaign fails if a seed failed or if every seed missed a coverage gate.

### Checkpoints

A checkpoint is forced by the metadata WAL running low on slots, so `--journal-slots N` is what makes one happen. Without it the journal is unbounded and WAL drain, `snapshot_op` movement, `RangeEvicted` and metadata state transfer are all unreachable however hard the cluster is driven. `N` must exceed `SnapshotCoordinator::CHECKPOINT_MARGIN`, or every commit checkpoints and the run measures that rather than the workload.

Checkpointing runs print the host directory for system files. An existing `--data-dir` requires `--reuse-data-dir`. Each simulated disk holds metadata snapshots across replica restarts. A new process starts with fresh simulated disks even if it reuses the host directory.

## Reproducing and diagnosing

```sh
RUST_BACKTRACE=1 RUST_LOG=shard=debug,consensus=debug \
  cargo run -p simulator --bin workload-fuzz -- --seed 13 --plane metadata \
  --crash-prob 0.01 --restart-prob 0.05 --ticks 30000
```

Omitting `--seed` draws one and prints it on the banner, so an exploratory run stays replayable. The panic hook replaces the default one, so `RUST_BACKTRACE` is honoured explicitly and only when set; a campaign would otherwise be buried in backtraces. `RUST_LOG` selects the server's own tracing, which is the only record of a request dropped after logging, the shape that wedges a client's in-flight slot.

A failed drain prints every outstanding request with its action, target and attempt count, then one line per replica carrying its commit range, repair barrier, transfer state, primary claim and armed repair session, which usually names the failure without a debugger:

```text
replica 2: live | metadata ... commit=1407..1414 barrier=1359 transferring=false primary=false repair=..1407@0
```

## Tests

The suite lives in `src/tests/`, one file per topic, with the shared fixtures in `src/tests/fixtures.rs`. The other simulation tests sit in `src/*_tests.rs` files beside it, and unit tests sit next to the modules they cover. Names follow `given_X_when_Y_should_Z` where there is a meaningful given; older behavioural names remain where there is not. Every test that touches replies initialises `MemoryPool` first, as above.

What the suite pins, by example: `workload_replay_is_deterministic` and `multi_shard_replay_is_deterministic` (the seed contract), `committed_metadata_agrees_across_replicas`, `given_advanced_view_when_metadata_replica_restarts_should_recover_view_from_superblock`, `given_superblock_write_fails_when_primary_crashes_should_withhold_the_new_view_from_peers`, `checkpointing_cluster_serves_a_chunked_state_transfer`, `shell_detects_partition_borrow_held_across_await`.

Shell simulations run the production heartbeat verifier on every shard and the production consumer-group liveness loop on shard 0, using the virtual monotonic clock. Crash stops those tasks; restart rebuilds them. Silent or disconnected clients lose their lease through the same ordered cleanup as the server.
Each simulator owns a temporary system directory for liveness fences, retained across replica restarts and removed when the simulator drops. Checkpoint simulations reuse their configured directory without changing its lifetime.

`Simulator::new` creates one shard per replica. `with_shards` runs metadata consensus on shard 0 and assigns partitions by hash. `with_shards_shell` also enables dispatch handlers. `with_checkpoints` enables metadata checkpoints. The fuzzer accepts `--shards-per-replica` with both `--shell` and `--journal-slots`.

`Simulator::with_file_backed_partitions` accepts a `FileBackedConfig` to tune partition storage. Use `with_file_backed_storage` to combine these limits with the dispatch shell or metadata checkpoints.

`storage_faults(replica)` and `metadata_storage_faults(replica)` control the two disks independently. A test can fail an operation, pause it before its effect or completion, or crash after a chosen number of operations. `expect_partition_fault` names the replica, namespace, op and operation that may trigger a hard crash without draining the pump. Any other fatal fence fails the run.

## Not modelled

- Torn superblock writes. `SimSuperblock` supports injected write failures and delays but has no physical framing.
- Kernel direct I/O, device write caches and actual filesystem crash guarantees. The simulated disk models persistence barriers. Real-server crash tests cover physical durability.
- The server's initial buffered segment writer (`SegmentStorage::new` and `MessagesWriter::new`) for fresh partitions. The simulated disk uses WAL-owned message bodies from the first segment, even in buffered mode.
- Packet corruption. Packets are delayed, dropped, duplicated, partitioned and clogged, never mangled.
- Multiple metadata consensus groups. Shard 0 owns the only group and the other shards read its mirrors.
- Production shutdown and durable retirement after a permanent partition failure. Server tests cover that path.
- Kernel I/O scheduling, sockets and wall clock time.

## Layout

```text
src/
├── lib.rs              Simulator: cluster construction, step(), crash/restart, partition seeding
├── tests/              the simulation suite, one file per topic; more in the *_tests.rs files
├── executor/           DetExecutor (seeded cooperative scheduler) + virtual clock
├── packet.rs           PacketSimulator: delay, loss, replay, partitions, clogs, link capacity
├── network.rs          Network: passthrough over PacketSimulator, submit/step/heal
├── bus.rs              SimOutbox: per-replica staging that consensus sends into
├── replica.rs          Replica type alias and new_shard() wiring, mirroring server bootstrap
├── deps.rs             SimClock, MemStorage, SimJournal, SimSuperblock
├── client.rs           SimClient: builds real wire requests
├── seeds.rs            SimSeeds: one PRNG stream per consumer
├── ready_queue.rs      min-heap with reservoir-sampled random ready removal
├── workload/           driver, op modules, shadow, auditor, invariants, state checker, oracle
└── bin/
    ├── workload-fuzz.rs    the fuzzer
    └── simulator-ui.rs     scripted demo run
```

## CI

A change under `core/simulator/**` marks the `rust-simulator` component in `.github/config/components.yml`, which scopes the Rust test tasks to it. The component is split out of `rust-cluster` so simulator-only changes do not trigger the foreign SDK suites.

`tests/lifecycle_seeds.rs` runs fixed lifecycle and consumer seeds through the shell, replays partition and metadata transfers, and checks that a healthy run with no transfer exits with code 3 when an install is required. The nightly transfer workflow runs 256 seeds per plane and retains the results and failed logs.

Commits touching this crate take the `simulator` scope: `fix(simulator): ...`.
