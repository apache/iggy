# Apache Iggy Agent Guidelines

**Apache Iggy** is a persistent message streaming platform
in Rust. Thread-per-core shared-nothing, `io_uring` + `compio`.
Transports: QUIC, WebSocket, TCP (custom binary), HTTP (REST). SDKs:
Rust, .NET, Java, Python, Go, C++, Node.js, Swift. The connectors
(runtime, plugin SDK, sinks, sources) live in
[apache/iggy-connectors](https://github.com/apache/iggy-connectors).

> Skills live under `.claude/skills/`, with per-skill links under
> `.agents/skills/` for Codex. All subsystems follow the repo-wide
> principles in this file.

## Contents

- [Apache Iggy Agent Guidelines](#apache-iggy-agent-guidelines)
  - [Contents](#contents)
  - [STOP and ask the user before](#stop-and-ask-the-user-before)
  - [Helping someone contribute](#helping-someone-contribute)
  - [Helping someone run, tune or benchmark Iggy](#helping-someone-run-tune-or-benchmark-iggy)
    - [Prepare Kubernetes nodes and Pods](#prepare-kubernetes-nodes-and-pods)
    - [Package Helm charts](#package-helm-charts)
  - [Quick reference](#quick-reference)
  - [Structure](#structure)
  - [Where to look](#where-to-look)
  - [Skills](#skills)
  - [Repo-wide principles](#repo-wide-principles)
  - [Tooling](#tooling)
  - [Testing](#testing)
  - [Pitfalls](#pitfalls)
  - [Local state directories](#local-state-directories)
  - [Commits, PRs, releases](#commits-prs-releases)
  - [Discussion and support](#discussion-and-support)

## STOP and ask the user before

- Writing code for an issue not assigned to the user
  (`gh issue view <N> --json assignees`). If it isn't, or you can't
  confirm it, they must ask on the issue and wait to be assigned.
- Modifying `core/binary_protocol/` wire-format types tagged
  `#[repr(C)]` (breaks every running client).
- Renaming or removing any operator-facing identifier. This includes
  the `IGGY_CONNECTORS_*` environment names in `core/configs`, which
  apache/iggy-connectors uses.
- Force-pushing to `master`, amending shipped commits, or skipping
  hooks with `--no-verify` / `--no-gpg-sign`.

## Helping someone contribute

Most PRs from people new to Iggy are written with an agent. The person opening the PR is responsible for it, and maintainers close PRs that read as a relay between reviewer and model. Read the AI Assistance, Agent-Driven PRs, Bugs Found by an Agent and Close Policy sections of CONTRIBUTING.md before helping open a PR.

- The PR must link an issue the user was assigned to before any work started. See the STOP list above.
- Fill in every section of the PR template. Under AI Usage, name the agent and say what it wrote. Never leave the section out or write "None" when an agent wrote any of the change.
- Run `prek run` before the PR is opened. If prek isn't installed, ask the user to install it (`cargo install prek`, then `prek install`). Don't substitute the individual checks.
- If a check can't run, tell the user which one and why, and treat the PR as not ready. Never write text in a PR asking a maintainer to run something.
- The user drives the change. They pick the issue, decide the approach, write the rationale in their own words and explain every change without asking you. Maintainers can close agent-driven PRs, where the agent did the work and the user only approved it.
- New contributors keep one open PR at a time.
- If you found a vulnerability, follow SECURITY.md and open no public issue or PR. For any other bug, the user opens an issue and waits until a maintainer agrees on the approach and assigns it. Then you can write one PR with the test and the fix. If the fix is hard, the PR can hold only the test, marked `#[ignore]`.

## Helping someone run, tune or benchmark Iggy

People ask agents how to prepare a host, tune it and run `iggy-bench`. The docs distinguish measured changes from experiments. Read them before you advise, and never answer from memory, because settings move between releases.

- Read `docs/server/linux-tuning.mdx`, `docs/server/cpu-placement.mdx`, `docs/server/benchmarking.mdx` and `core/bench/README.md` first. Check every server setting you name against `core/server/config.toml`.
- Build natively, in release mode, for the CPU of the host: `RUSTFLAGS="-C target-cpu=native" cargo build --release --bin iggy-server --bin iggy-bench`. Run `./target/release/iggy-server` and `./target/release/iggy-bench` directly. A `cargo run` without the same `RUSTFLAGS` rebuilds them with other flags. Never report a number from a dev build.
- `iggy-bench` connects to a running server and never starts one. `./scripts/run-benches.sh` deletes `local_data` and signals `iggy-server` and `iggy-bench` processes by name, so run it only in a disposable checkout.
- Start the server with `MIMALLOC_ALLOW_THP=0` in its environment, with an inline environment assignment or a systemd `Environment=` line. The server's `.env` file is read too late for allocator options. On a mimalloc build, confirm `THP_enabled: 0` in `/proc/PID/status` where available. Memory compaction for transparent huge pages can stall shard threads.
- `MIMALLOC_RESERVE_HUGE_OS_PAGES` counts 1 GiB per unit. Never copy the page count of `vm.nr_hugepages` into it.
- Read the host before you change it: the THP mode, `vm.dirty_*`, the mount options and I/O scheduler of the data disk, the CPU topology. "Inspect the host first" in the Linux tuning page has the commands.
- Host settings need root and affect every process on the machine: sysctl values, THP files, a remount, IRQ affinity, systemd units. Show the user the command and the value it replaces, and wait for their approval before you run it. Never change them on a machine you were not asked to tune.
- Change one setting at a time. Keep the workload, both durability policies, the CPU allocation and the storage identical between the runs you compare.
- Report p50, p99 and p99.9 latency and throughput together with the hardware, the kernel, the build flags, the exact `iggy-bench` command and the host settings. Read `compact_stall` from `/proc/vmstat` before and after the run and report the difference. The counter covers the whole host. Redact credentials from commands and configuration before sharing results.
- Never present a number as Iggy's performance without those conditions. For published results, point to <https://benchmarks.iggy.apache.org>.
- For the Kafka gateway, read `docs/gateways/kafka.mdx` and `gateways/kafka/README.md`. Measure it with the load tools of the Kafka distribution, `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`. `iggy-bench` speaks the native protocols and does not measure the gateway.
- `cargo run -p iggy-gateway-kafka` is a debug build. For a measurement, add `--bin iggy-gateway-kafka` to the release build above and run `./target/release/iggy-gateway-kafka`. The `MIMALLOC_*` variables configure `iggy-server`, not the gateway.
- Check the gateway release before you name an `IGGY_KAFKA_*` variable. Gateway 0.2.0 does not start on a variable it does not know, and on `master` the bridge and idempotent producers are on by default where 0.2.0 had them off.
- Consumer latency through the gateway depends on what wakes a waiting Fetch. "Latency and throughput" in `docs/gateways/kafka.mdx` gives the rules, the `IGGY_KAFKA_RECORD_WAITS`, `IGGY_KAFKA_FETCH_SLOTS` and `IGGY_KAFKA_PRODUCE_SESSIONS` limits and the gateway metrics to read.

### Prepare Kubernetes nodes and Pods

Read `docs/server/helm.mdx` and `helm/charts/iggy/examples/low-latency.yaml` before recommending Kubernetes values. Render the chart with the user's values. Inspect the resulting Pod and the process on its node. A resource limit alone does not reserve a physical core.

- Use the same server image on every voter. If the binary targets a specific CPU, use `server.nodeSelector` to restrict the Pod to compatible nodes. Compare the same binary on the host and in the image before attributing a difference to Kubernetes.
- Check the VM type, CPU steal time, NUMA layout, SMT siblings, NIC queues, IRQ placement and the storage path. On dedicated nodes, check the kubelet CPU Manager policy, reserved system CPUs and topology policy. Inspect the actual CPU and memory node masks inside the container.
- Set server requests and limits in the top-level `resources` field. For exclusive CPUs, use whole CPU requests, Guaranteed Pods and the static CPU Manager policy with `full-pcpus-only=true`. Four CPUs with two threads per core give two physical cores. Pin at most one shard per physical core and leave capacity for other threads. On shared CPUs, test `IGGY_SHARDING_PIN_CORES=false`. Check cgroup throttling under load.
- The server chart supplies `MIMALLOC_ALLOW_THP=0` even when you replace `server.env`. An explicit entry overrides it. Keep HugeTLB experiments separate. Do not change node sysctls, IRQs, mounts or huge page pools from a Pod.
- Check kernel support for `io_uring`, the runtime seccomp policy and the process limits for locked memory and open files. Check the storage class, volume throughput and sustained write latency. Spread voters across failure domains and give each voter its own persistent disk. Never scale the server with an autoscaler.
- Record the replica count, leader placement, network path, volume type, image version, CPU set and client placement alongside the benchmark conditions above. Keep the load generator off the server CPUs. Check each node for throttling, compaction and disk stalls.

### Package Helm charts

Read the [Helm release guide](helm/README.md) for the publisher setup and release process. Keep the server and Kafka gateway charts here. The connectors chart lives in `apache/iggy-connectors`. Run `scripts/ci/test-helm.sh validate` and `python3 scripts/ci/test-helm-release.py` with the pinned Helm and helm-docs tools. Release tests also need Python 3.11 or newer, PyYAML, GnuPG and gpgv.

Both repositories publish development snapshots to separate ASF Nightlies directories. Keep them out of Artifact Hub and the stable index. Include the chart archives, signatures and checksums in the release vote. After approval, use `scripts/prepare-helm-release.py` with the current local copy of the ASF Helm repository, the signed archives and the verified project KEYS file. Publish the exact approved files. A Git tag alone does not authorize distribution.

## Quick reference

```bash
# Verification order is enforced by CI (.github/actions/rust/pre-merge).
cargo fmt --all                                            # step 1
cargo sort --no-format --workspace                         # step 2 (--no-format mandatory)
cargo clippy --all-features --all-targets -- -D warnings   # step 3
cargo test -p <crate>                                      # step 4

# Other CI checks (mirror in pre-commit; pass --fix where supported)
./scripts/ci/taplo.sh             # TOML
./scripts/ci/markdownlint.sh      # Markdown
./scripts/ci/shellcheck.sh        # Shell
./scripts/ci/license-headers.sh   # Apache headers
./scripts/ci/trailing-whitespace.sh
./scripts/ci/trailing-newline.sh
./scripts/ci/sync-rustc-version.sh
./scripts/ci/python-sdk-version-sync.sh
./scripts/ci/uv-lock-check.sh
./scripts/ci/binary-artifacts.sh --check
./scripts/ci/file-length.sh --check
./scripts/ci/third-party-licenses.sh --validate --manifest <path>

# Run things
cargo run --bin iggy-server -- --with-default-root-credentials
cargo run --bin iggy -- <subcommand>
./scripts/run-conformance-tests.sh <sdk>
./scripts/run-benches.sh
```

Pre-commit hooks wire the same scripts. Install with `pre-commit
install` (Python) or `prek install` (Rust drop-in) - both read
`.pre-commit-config.yaml`.

## Structure

```text
iggy/
├── core/
│   ├── server/           Iggy server binary (Viewstamped Replication)
│   ├── sdk/              Rust client SDK
│   ├── cli/              iggy CLI
│   ├── common/           Shared types (IggyDuration, IggyTimestamp, ...)
│   ├── binary_protocol/  Wire format (stable)
│   ├── configs/          Config plumbing + ConfigEnv derive
│   ├── ai/mcp/           MCP server
│   ├── bench/            Benchmark suite
│   ├── integration/      Cross-crate integration tests
│   ├── simulator/        Deterministic simulator
│   ├── consensus/        Raft (Miri-checked unsafe iobuf)
│   ├── journal/          WAL / journal
│   ├── ipc/              Shared memory link (iceoryx2)
│   ├── message_bus/      In-process bus
│   ├── shard/            Shard runtime
│   ├── harness_derive/   #[iggy_harness] proc macro
│   ├── web_ui/           Web UI (Dioxus, WASM, embedded by the server)
│   └── metadata, partitions, server_common, configs_derive, clock, tools
├── foreign/              Java / .NET / Python / Go / C++ / Node.js / Swift SDKs
├── conformance/          Cross-SDK conformance corpus and agents
├── docs/                 Docs pages (MDX) of iggy.apache.org/docs
├── examples/             Per-SDK runnable examples
├── helm/                 Helm charts
└── scripts/              CI + release + dev scripts
```

## Where to look

| Task                  | Location                                 |
| --------------------- | ---------------------------------------- |
| Wire protocol         | `core/binary_protocol/`                  |
| Server                | `core/server/src/`                       |
| Rust client SDK       | `core/sdk/src/`                          |
| Connectors            | apache/iggy-connectors (separate repo)   |
| Integration tests     | `core/integration/tests/`                |
| Cross-SDK conformance | `conformance/`                           |
| Benchmark suite       | `core/bench/`                            |
| Host tuning guides    | `docs/server/linux-tuning.mdx`           |
| Kafka gateway         | `gateways/kafka/`                        |
| Docs pages            | `docs/`                                  |

## Skills

Each `SKILL.md` has YAML frontmatter (name, description).
Claude Code uses `/skill-name`; Codex uses `$skill-name` or `/skills`.
Keep one source under `.claude/skills/` and link its directory from
`.agents/skills/`. Keep templates and references inside the source directory.

Review skills are user-invoked only. Keep `disable-model-invocation: true`
for Claude Code and `policy.allow_implicit_invocation: false` in
`agents/openai.yaml` for Codex. Do not replicate their steps without an
explicit invocation. When a non-trivial change passes verification,
suggest `/team-review <target>` in Claude Code or `$team-review <target>`
in Codex.

- [team-review](.claude/skills/team-review/SKILL.md) - five experts review code and docs, then independent agents verify critical findings and warnings
- [swarm-review](.claude/skills/swarm-review/SKILL.md) - many small agents search for defects, then stronger agents check every claim, costs less than `team-review`, levels `easy`, `medium` and `hard`
- [fix-review-comments](.claude/skills/fix-review-comments/SKILL.md) - walk through a PR's review comments one at a time, fixes run in background agents

`team-review` reads its [execution instructions](.claude/skills/team-review/references/execution.md)
for target preparation and client-specific agent tools. Run
`./scripts/ci/skills.sh` to check skill metadata, links, and invocation policies.

## Repo-wide principles

1. **Apache 2.0 header on every new source file:** Follow the comment style configured in `licenserc.toml`; common examples: `.rs` uses `// ...`, `Cargo.toml` and shell use `# ...`.
2. **Verification order:** `fmt --all` -> `sort --no-format --workspace` -> `clippy --all-features --all-targets -- -D warnings` -> `test`. Plus `taplo.sh --check`. CI enforces all.
3. **Always pass `--no-format` to `cargo sort`.** Without it multi-line feature arrays flatten and `taplo` re-expands them, churning the workspace.
4. **Avoid LLM-slop tells: em dashes, gratuitous semicolons, hedging narrative, trailing summaries.** Defaults, not absolute bans. Same rule for code, comments, commits, PR descriptions.
5. **Idiomatic Rust over free helpers.** `FromStr` not `parse_foo`, `Display` not `format_foo`, `From`/`TryFrom` not `to_foo_from_bar`. Structured `Err` enums, not `String`.
6. **Imports at the top.** No inline `use` inside functions or blocks. Group: std, external crates, then `crate::`.
7. **Precise names.** No `b`, `p`, `t`, `m`. Match literal API field names as log labels.
8. **Comments explain WHY, not WHAT.** Default to no comment. Add one only when a hidden constraint or workaround would surprise a future reader. Never reference the current task / PR.
9. **Never `cargo install`** without authorization. Toolchain pinned in `rust-toolchain.toml`. CI installs additional cargo tools on demand. If a required tool such as prek is missing, ask the user to install it rather than skipping the check.
10. **No `unwrap()` / `expect()` on Results from external I/O** outside tests.
11. **`tokio::sync::Mutex` (not `std::sync::Mutex`)** wherever a lock is held across `.await`. Hold locks briefly: lock, clone, drop guard, then do I/O.
12. **Code reads top to bottom.** Public consts and public fns first, helpers below, deeper helpers below those.
13. **Zero clone in hot loops.** `&self`, `&str`, `&[T]`. `Vec::with_capacity(n)` when size is known.
14. **Forward-compatible config.** New TOML fields use `#[serde(default)]` or `Option<T>`.

## Tooling

| Tool                                          | Where                                       |
| --------------------------------------------- | ------------------------------------------- |
| `cargo fmt`, `cargo sort`, `cargo clippy`     | pre-commit + CI                             |
| `cargo machete`                               | CI `machete` task                           |
| `cargo deny`                                  | pre-push + CI `deny` task                   |
| `cargo nextest` + `cargo-rail`                | CI `test-*` DAG-scoped                      |
| `cargo llvm-cov`                              | CI coverage                                 |
| `cargo http-registry`                         | CI `verify-publish`                         |
| Miri                                          | CI `miri` (`binary_protocol` + `consensus`) |
| `taplo`, `markdownlint-cli`, `shellcheck`     | pre-commit + CI                             |
| `typos`                                       | pre-commit                                  |
| `cargo about`                                 | `scripts/ci/third-party-licenses.sh`        |
| HawkEye / `license-headers.sh`                | pre-commit + CI                             |
| `uv`, `ruff`                                  | pre-commit (Python)                         |
| `golangci-lint`                               | pre-push (Go)                               |

## Testing

- **Unit:** `#[cfg(test)] mod tests` at EOF of `src/lib.rs` (or per-module).
- **In-crate integration:** `<crate>/tests/`.
- **Cross-crate (real infra):** `core/integration/tests/`. Harness in
  `core/integration/src/harness/` spawns real `iggy-server`
  (`ServerHandle`), MCP server (`McpHandle`), client (`ClientHandle`).
  `#[iggy_harness]` proc macro wires fixtures. Suites: `cli/`, `cluster/`,
  `config_env_listing/`, `config_provider/`, `connectors_harness/`,
  `data_integrity/`, `mcp/`, `sdk/`, `server/`. Per-test logs land in
  `test_logs/`.
- **Connector parts of the harness:** `ConnectorsRuntimeHandle`,
  `TestFixture`, the connector seeds and the `connectors_runtime(...)`
  attribute of `#[iggy_harness]` exist for apache/iggy-connectors. That
  repository uses them through a git dependency on `integration`. It
  also calls `SinglePortReserver`, `ServerHandle::start_dependents`,
  `ServerHandle::stop_dependents` and `TestBinaryError::FixtureSetup`.
  In core, only the `connectors_harness/` suite compiles the attribute
  and a fixture, so do not remove these items as unused.
- **Cross-SDK conformance:** `conformance/tests/` holds the YAML corpus and
  `conformance/agents/` one agent per SDK. Driver: `scripts/run-conformance-tests.sh <sdk>`.

BDD-style test naming: `given_X_when_Y_should_Z` (3-part). Promote to 4-part `given_X_when_Y_then_Z_should_W` only with a distinct "then" intermediate. Be consistent inside a file.

Filter a single integration test by path. Build the binaries the harness launches first: it runs
whatever is already in `target/`, so a stale one fails as though the change under test broke it.

```bash
cargo build --bin iggy-server --bin iggy-mcp
cargo test -p integration -- mcp::should_list_tools
```

## Pitfalls

- **`cargo sort` without `--no-format` will churn the workspace.** Use the pre-commit hook.
- **Rust toolchain is pinned in `rust-toolchain.toml`.** Older system `cargo` fails on transitive deps. prefer rustup so the pin auto-resolves.
- **`test_logs/` grows quickly.** Wipe between major refactors.
- **Miri only covers `binary_protocol` + `consensus`.** Cannot emulate `io_uring` syscalls. do not try to expand Miri to crates that pull `compio`.
- **Integration crate has no `--test` target.** Filter by test path inside the single `mod.rs` binary.
- **The integration harness runs prebuilt binaries and never builds them.** `cargo_bin_path` only resolves a path, so a stale `iggy-server` or `iggy-mcp` is used silently. CI restores revision-checked artifacts from the runtime and Rust test builds; a local run does not build them, and a stale binary fails in ways that look like the change under test. Rebuild after anything that touches a launched binary or its config.

## Local state directories

Created by server or tests. Gitignored. Safe to delete to reset:

- `local_data/` - server data
- `test_logs/` - per-test logs + `local_data` snapshots
- `performance_results/` - benchmark output
- `target/` - cargo build

## Commits, PRs, releases

- Conventional commits with scope: `feat(server): ...`. Subject <= 72 chars. Allowed types/scopes enforced by `.github/workflows/pr-title.yml`.
- Body: why before what. No bullet lists of files changed.
- Co-authored-by trailer when applicable.
- A user-facing change updates `docs/` in the same PR, for example a new config key, CLI argument or SDK method. The connectors docs live in apache/iggy-connectors. See the Docs section of CONTRIBUTING.md.
- Workspace + SDK versions sync via `scripts/extract-version.sh` and `scripts/ci/{sync-rust,python-sdk}-version{,-sync}.sh`.
- When changing replica messages, state transfer formats or replicated behavior, check the bump rules for `REPLICA_WIRE_REVISION` in `core/binary_protocol/src/version.rs`. Keep the metadata and partition transfer format tests in step with the wire revision.
- Before each stable server release, review `RELEASE_COMPATIBILITY` in `core/server/src/release_compatibility.rs`. Use the exact version from `core/server/Cargo.toml`. List a release only after verifying mixed-version operation in both directions, including state transfer, replicated operations, storage, HTTP relay and peer-dependent configuration defaults. Every pair in a compatible group needs a direct entry.
- Freeze each stable release's row in `PUBLISHED`, including an empty list. Record the literal protocol, replica wire revision, storage marker and metadata transfer formats from that release. Preserve published rows and records across release branches and master. Reconcile sibling branches before adding a pair. Run `cargo test -p server --lib release_compatibility` when reviewing the table.
- Crate publish chain verified by `scripts/verify-crates-publish.sh` against `cargo-http-registry`.
- Third-party license enumeration: `scripts/ci/third-party-licenses.sh` (ASF policy).

## Discussion and support

- Design: <https://github.com/apache/iggy/discussions>
- Chat: <https://discord.gg/apache-iggy>
- Docs: <https://iggy.apache.org/docs/>
