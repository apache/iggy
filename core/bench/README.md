# Apache Iggy Bench CLI

The interactive Bench CLI allows you to perform various benchmarking on the Apache Iggy server.

Iggy Bench CLI can be installed with `cargo install iggy-bench` and then simply accessed by typing `iggy-bench` in your terminal.

![CLI](../../assets/bench.png)

The WebSocket transport command is `websocket`, with `ws` as a shorthand.

Producer and consumer counts default to six. Pinned workloads also default to six streams. Override the counts for the workload and available CPUs.

## Examples and topic options

Start Iggy before running benchmarks. The tool connects to an existing server. Run `iggy-bench examples` for all eight benchmark kinds, their aliases, all four transports, and topic-option combinations. Global options precede the benchmark kind, kind-specific options follow it, and the server address follows the transport.

Both `--durability` and `--consumer-offset-durability` independently default to `replicated`. The following runs use the same workload with different topic policies:

```bash
# Both policies replicated, the default.
iggy-bench balanced-producer-and-consumer-group tcp

# Persisted message acknowledgments with replicated offsets.
iggy-bench --durability persisted balanced-producer-and-consumer-group tcp

# Replicated message acknowledgments with persisted offsets.
iggy-bench --consumer-offset-durability persisted balanced-producer-and-consumer-group tcp

# Both policies persisted.
iggy-bench --durability persisted --consumer-offset-durability persisted balanced-producer-and-consumer-group tcp
```

These options apply when the benchmark creates topics. They do not change existing topics with `--reuse-streams`. Both policies normally write data to disk. `persisted` adds a stable-storage completion requirement. Consumer workloads using poll auto-commit still receive asynchronous poll responses, so this flag does not turn their poll latency into a measurement of acknowledged offset-store latency.

`--messages-required-to-save` controls a topic's segment-flush cadence independently of durability. `--max-topic-size` and `--message-expiry` are kind-specific topic options. Use the selected kind's `--help` to inspect supported flags. OS writeback settings do not replace these policies.

`--topic-type geo` creates geo topics, and `--tiered-storage` creates topics with tiered storage. Both need a server with an object store (`[tiered_storage]` in its configuration), and the two cannot be combined. The report records which one a run used as the topic storage: `local`, `tiered` or `geo`.

```bash
iggy-bench --topic-type geo pinned-producer tcp
iggy-bench --tiered-storage pinned-producer tcp
```

### Reading preloaded streams

The low-level pinned consumer (`pc`) reads partition 0 of `topic-1` in each existing bench stream.
It starts at offset zero and follows each reply's continuation by default.
If you specify fewer streams than consumers, the consumers share the streams in round-robin order.
These examples use one preloaded stream and request one message per poll.

```bash
./target/release/iggy-bench --messages-per-batch 1 --message-batches 1000 \
  pc -c 1 --start-offset 100 --offset-pattern sequential tcp
./target/release/iggy-bench --messages-per-batch 1 --message-batches 1000 \
  pc -c 1 --start-offset 1 --offset-pattern random --seed 42 tcp
```

Each random consumer reads one message at setup to find the first retained offset and the last committed offset.
It samples offsets uniformly with replacement from the later of `--start-offset` and the first retained offset
through the last committed offset. Use `--start-offset 1` to skip a readiness probe at zero. The first consumer
uses `--seed` (default zero) and each subsequent consumer adds one.
After warmup, the consumer restarts the same sequence, so the first measured polls can hit data that warmup cached.
Put `--rate-limit` before `pc` to cap aggregate throughput.

With explicit offset flags, an empty range, a probe-only topic or an empty measured poll after `--max-wait`
ends the run with `InvalidOffset`. Preload enough messages for a sequential run starting at the chosen offset.

## Host preparation

Use a dedicated server and a separate load generator where possible. If they share a host, assign disjoint CPU sets and leave CPU capacity for kernel and network work. Match the deployment's CPU topology, storage, replication-group size, and durability policies.

| Area | Starting point | What to check |
| --- | --- | --- |
| Build | From the repository root, build for the host CPU with `RUSTFLAGS="-C target-cpu=native" cargo build --release --bin iggy-server --bin iggy-bench`. Run the binaries in `target/release/` directly. | The binary under test is the one that was built with the flag. Never measure a dev build. |
| Runtime access | Permit the service to create `io_uring` instances. | Startup diagnostics, container syscall policy, and effective process limits. |
| File descriptors and locked memory | Size limits for connections, partitions, and runtime allocations. | `/proc/PID/limits`, not just the shell's `ulimit`. Set systemd service limits explicitly. |
| Swap | With enough RAM and disk-backed swap, compare `vm.swappiness=10` against the existing value. | Swap activity, memory pressure, and p99 latency. This does not disable swap. |
| Transparent huge pages | Start the server with `MIMALLOC_ALLOW_THP=0` in its environment, not in its `.env` file. | `THP_enabled: 0` in `/proc/PID/status` of the server, and `compact_stall` in `/proc/vmstat` before and after the run. |
| Huge pages | Start without an explicit reservation, then test a budgeted pool of whole GiB with a compatible allocator. | Actual page size, usage, NUMA placement, and memory left for page cache. |
| CPU placement | Use the server's `[sharding]` options within its allowed CPU set. Keep interrupts and other processes off the shard CPUs. | Per-core load, CPU steal time, cgroup throttling, and IRQ distribution. |
| Writeback | Test `vm.dirty_background_bytes` if percentage limits allow too much dirty data. | Sustained disk latency and dirty-page buildup. Look for bursts that short runs can miss. |
| Storage | Test `noatime` on a dedicated data mount. On storage that supports discard, trim after large deletions and outside the measurement window. | Mount options, I/O scheduler, free space, and device utilization. |
| Networking | Start with the OS defaults. | Receive drops, retransmissions, connection backlogs, and bandwidth-delay requirements before increasing limits. |

The [Linux tuning guide](https://iggy.apache.org/docs/server/linux-tuning) distinguishes measurements from experiments and covers cloud VMs. With transparent huge pages on, memory compaction stalled shard threads and raised p99.9 latency about ten times in a recorded run. [CPU placement](https://iggy.apache.org/docs/server/cpu-placement) covers interrupts and CPU sets.

Read the Linux tuning guide before reserving huge pages. `vm.nr_hugepages=2048` reserves 4 GiB only with 2 MiB pages. **`MIMALLOC_RESERVE_HUGE_OS_PAGES=2048` requests 2 TiB, even if mimalloc falls back to 2 MiB pages.** They are different controls. The guide explains allocator configuration, THP, service limits, permissions, and reboot persistence.

### Repeatable measurements

1. Record the server and benchmark revisions, build profile, kernel, VM type, CPU allocation, allocator, memory limits, filesystem, and provisioned disk/network capacity.
2. Keep workload shape, both durability policies, replication-group size, and topic options identical between compared runs. Use an explicit warmup and repeat runs.
3. Observe `vmstat 1`, `iostat -xz 1`, `mpstat -P ALL 1`, memory/I/O pressure, and network errors. Confirm the client has spare CPU and network capacity.
4. Run long enough to include segment flushes, checkpoints, and sustained device limits. Distinguish warm-cache tests, cold-cache tests, and storage throughput. Do not drop caches during a production workload.
5. Change one host setting at a time, retain its previous value, and compare throughput, p50/p99/p99.9 latency, memory, and errors. Record successful changes in provisioning and recheck after reboot.
6. Start every compared run from the same host state, and alternate the order of the two variants across repeated pairs.

The `output` subcommand records results and accepts context for the run:

```bash
iggy-bench --warmup-time 10s --total-data 10GiB balanced-producer tcp output --identifier baseline --remark replicated-defaults
```

Choose `--total-data` for the duration and storage behavior being tested. This example is not a universal sufficient data volume.
