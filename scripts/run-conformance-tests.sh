#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Runs the conformance corpus against the agent of one SDK. The script starts
# a single node, a node that cannot reach quorum and a two-node cluster on
# fixed ports of one loopback address, and stops them at its end. Each server
# gets a new data directory and the root password of the run, so it belongs
# to the run, and the orchestrator cleans it fully before each test
# (--disposable). The server logs go to the reports directory.
#
# Usage: scripts/run-conformance-tests.sh <sdk> [extra arguments of iggy-conformance run]
#   sdk: rust | go | python | csharp | java | swift | node | cpp | php, or any name with CONFORMANCE_AGENT set
#
# Environment:
#   IGGY_SERVER_PATH        the iggy-server binary (default target/debug/iggy-server)
#   IGGY_CLI_PATH           the iggy binary, for the readiness ping (default target/debug/iggy)
#   IGGY_CONFORMANCE_PATH   the iggy-conformance binary (default target/debug/iggy-conformance)
#   IGGY_ROOT_PASSWORD      the root password of the servers (default a random one per run)
#   REPORTS_DIR             where the reports and the server logs go (default reports)
#   IGGY_SHARDING_CPU_ALLOCATION   the shards of each server (default 2). The shards are not
#                           pinned, because four servers share the cores of one machine.
#   CONFORMANCE_HOST        the loopback address of every server (default 127.0.0.1). The ports
#                           are fixed, so two runs on one machine need two addresses, such as
#                           127.0.0.2.
#   CONFORMANCE_AGENT       a command that starts an agent, instead of the built one of <sdk>
#   CONFORMANCE_GO_BUILD_FLAGS  flags of the go build of the Go agent, such as -race in CI
#   PHP, PHP_CONFIG         the php and the php-config of the PHP that runs the PHP agent (default
#                           php and php-config)
#   CONFORMANCE_CLUSTER_PROXY_HOST  the host that the cluster advertises, where the
#                           orchestrator proxies each node (default 127.0.1.<last octet of the host>).
#                           Linux routes all of 127.0.0.0/8 to loopback. macOS needs an alias
#                           first, such as: sudo ifconfig lo0 alias 127.0.1.1
#   CARGO_TARGET_DIR        where cargo builds the C++ bridge (default a directory of the run).
#                           CI points it at target/, which its Rust cache restores. Two runs
#                           at once need two directories.

set -Eeuo pipefail

SDK="${1:-}"
if [[ $# -gt 0 ]]; then
  shift
fi

SERVER="${IGGY_SERVER_PATH:-target/debug/iggy-server}"
CLI="${IGGY_CLI_PATH:-target/debug/iggy}"
CONFORMANCE="${IGGY_CONFORMANCE_PATH:-target/debug/iggy-conformance}"
REPORTS_DIR="${REPORTS_DIR:-reports}"
ROOT_USERNAME="${IGGY_ROOT_USERNAME:-iggy}"
# A random root password keeps every other client off the servers of the run.
ROOT_PASSWORD="${IGGY_ROOT_PASSWORD:-$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')}"

HOST="${CONFORMANCE_HOST:-127.0.0.1}"
SINGLE_ADDRESS="$HOST:18090"
NO_QUORUM_ADDRESS="$HOST:18093"
LEADER_ADDRESS="$HOST:18091"
FOLLOWER_ADDRESS="$HOST:18092"
# The cluster advertises this host, where the orchestrator proxies each node.
# The default moves the last octet of the host to 127.0.1.0/24.
PROXY_HOST="${CONFORMANCE_CLUSTER_PROXY_HOST:-127.0.1.${HOST##*.}}"
# Four debug servers share the cores of one runner, so their shards stay
# unpinned, as in the integration harness.
CPU_ALLOCATION="${IGGY_SHARDING_CPU_ALLOCATION:-2}"

usage() {
  echo "Usage: $0 <rust|go|python|csharp|java|swift|node|cpp|php> [extra arguments of iggy-conformance run]"
  echo "       CONFORMANCE_AGENT='<command>' $0 <sdk name> [extra arguments]"
}

SDKS=" rust go python csharp java swift node cpp php "
if [[ -z "$SDK" || ( -z "${CONFORMANCE_AGENT:-}" && "$SDKS" != *" $SDK "* ) ]]; then
  usage
  exit 2
fi

for binary in "$SERVER" "$CLI" "$CONFORMANCE"; do
  if [[ ! -x "$binary" ]]; then
    echo "Missing binary: $binary. Build it with: cargo build --bin iggy-server --bin iggy --bin iggy-conformance"
    exit 1
  fi
done
# The servers start in a work directory, so their binary needs an absolute path.
SERVER="$(cd "$(dirname "$SERVER")" && pwd)/$(basename "$SERVER")"

WORK_DIR=$(mktemp -d)
SERVER_PIDS=()

# The logs of every server outlive the work directory, so a failure of any
# node can be read from the reports. Bash before 4.4 calls an empty array
# unbound under set -u, hence the ${array[@]+...} form.
# shellcheck disable=SC2329 # The EXIT trap below calls it.
cleanup() {
  for pid in ${SERVER_PIDS[@]+"${SERVER_PIDS[@]}"}; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in ${SERVER_PIDS[@]+"${SERVER_PIDS[@]}"}; do
    wait "$pid" 2>/dev/null || true
  done
  mkdir -p "$REPORTS_DIR"
  for log in "$WORK_DIR"/*.log; do
    if [[ -f "$log" ]]; then
      cp "$log" "$REPORTS_DIR/conformance-$SDK-server-$(basename "$log")"
    fi
  done
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

# The settings that every server of the run shares.
SHARED_ENV=(
  IGGY_ROOT_USERNAME="$ROOT_USERNAME"
  IGGY_ROOT_PASSWORD="$ROOT_PASSWORD"
  IGGY_SHARDING_CPU_ALLOCATION="$CPU_ALLOCATION"
  IGGY_SHARDING_PIN_CORES=false
)

start_single() {
  (
    cd "$WORK_DIR"
    # The server refuses IGGY_ variables that it does not know, so the paths
    # that this script reads stay out of its environment. Encryption is on
    # because the corpus checks server-generated stream keys,
    # and the small change log lets a test expire a metadata change cursor.
    exec env -u IGGY_SERVER_PATH -u IGGY_CLI_PATH -u IGGY_CONFORMANCE_PATH \
      "${SHARED_ENV[@]}" \
      IGGY_PATH="$WORK_DIR/single" \
      IGGY_TCP_ADDRESS="$SINGLE_ADDRESS" \
      IGGY_HTTP_ADDRESS="$HOST":13000 \
      IGGY_QUIC_ADDRESS="$HOST":18080 \
      IGGY_WEBSOCKET_ADDRESS="$HOST":18070 \
      IGGY_ENCRYPTION_ENABLED=true \
      IGGY_ENCRYPTION_KEY=/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE= \
      IGGY_METADATA_CHANGE_LOG_RESOURCE_CAPACITY=64 \
      "$SERVER"
  ) > "$WORK_DIR/single.log" 2>&1 &
  SERVER_PIDS+=("$!")
}

# The node names a second replica that never starts, so it never reaches quorum.
start_no_quorum() {
  (
    cd "$WORK_DIR"
    exec env -u IGGY_SERVER_PATH -u IGGY_CLI_PATH -u IGGY_CONFORMANCE_PATH \
      "${SHARED_ENV[@]}" \
      IGGY_PATH="$WORK_DIR/no-quorum" \
      IGGY_CLUSTER_ENABLED=true \
      IGGY_CLUSTER_NAME=conformance-no-quorum \
      IGGY_CLUSTER_NODES_0_NAME=no-quorum-node \
      IGGY_CLUSTER_NODES_0_IP="$HOST" \
      IGGY_CLUSTER_NODES_0_REPLICA_ID=0 \
      IGGY_CLUSTER_NODES_0_PORTS_TCP=18093 \
      IGGY_CLUSTER_NODES_0_PORTS_QUIC=18083 \
      IGGY_CLUSTER_NODES_0_PORTS_HTTP=13003 \
      IGGY_CLUSTER_NODES_0_PORTS_WEBSOCKET=18073 \
      IGGY_CLUSTER_NODES_0_PORTS_TCP_REPLICA=18193 \
      IGGY_CLUSTER_NODES_1_NAME=absent-node \
      IGGY_CLUSTER_NODES_1_IP="$HOST" \
      IGGY_CLUSTER_NODES_1_REPLICA_ID=1 \
      IGGY_CLUSTER_NODES_1_PORTS_TCP=18094 \
      IGGY_CLUSTER_NODES_1_PORTS_QUIC=18084 \
      IGGY_CLUSTER_NODES_1_PORTS_HTTP=13004 \
      IGGY_CLUSTER_NODES_1_PORTS_WEBSOCKET=18074 \
      IGGY_CLUSTER_NODES_1_PORTS_TCP_REPLICA=18194 \
      IGGY_CLUSTER_AUTH_ENABLED=true \
      IGGY_CLUSTER_AUTH_SHARED_SECRET=conformance-no-quorum-shared-secret-0123456789 \
      IGGY_TCP_ADDRESS="$NO_QUORUM_ADDRESS" \
      IGGY_HTTP_ADDRESS="$HOST":13003 \
      IGGY_QUIC_ADDRESS="$HOST":18083 \
      IGGY_WEBSOCKET_ADDRESS="$HOST":18073 \
      "$SERVER" --replica-id 0
  ) > "$WORK_DIR/no-quorum.log" 2>&1 &
  SERVER_PIDS+=("$!")
}

# Replica 0 leads the cluster in its first view, and the orchestrator waits
# until it does before the first test. Each node has a rack of its own, which
# the rack tests read from. Each node advertises the proxy host
# only to clients from the proxy host. The orchestrator dials the nodes from
# that host, so every SDK client stays behind the proxy, and its own admin
# client gets the real address.
start_cluster_node() {
  local replica="$1"
  (
    cd "$WORK_DIR"
    exec env -u IGGY_SERVER_PATH -u IGGY_CLI_PATH -u IGGY_CONFORMANCE_PATH \
      "${SHARED_ENV[@]}" \
      IGGY_PATH="$WORK_DIR/cluster-$replica" \
      IGGY_CLUSTER_ENABLED=true \
      IGGY_CLUSTER_NAME=conformance-cluster \
      IGGY_CLUSTER_COMMIT_BUSY_HEARTBEAT_TIMEOUT=30s \
      IGGY_CLUSTER_NODES_0_NAME=leader-node \
      IGGY_CLUSTER_NODES_0_IP="$HOST" \
      IGGY_CLUSTER_NODES_0_REPLICA_ID=0 \
      IGGY_CLUSTER_NODES_0_PORTS_TCP=18091 \
      IGGY_CLUSTER_NODES_0_PORTS_QUIC=18081 \
      IGGY_CLUSTER_NODES_0_PORTS_HTTP=13001 \
      IGGY_CLUSTER_NODES_0_PORTS_WEBSOCKET=18071 \
      IGGY_CLUSTER_NODES_0_PORTS_TCP_REPLICA=18191 \
      IGGY_CLUSTER_NODES_0_ADVERTISED_ADDRESSES_0_CLIENT_CIDR="$PROXY_HOST/32" \
      IGGY_CLUSTER_NODES_0_ADVERTISED_ADDRESSES_0_ADDRESS="$PROXY_HOST" \
      IGGY_CLUSTER_NODES_0_RACK=zone-leader \
      IGGY_CLUSTER_NODES_1_NAME=follower-node \
      IGGY_CLUSTER_NODES_1_IP="$HOST" \
      IGGY_CLUSTER_NODES_1_REPLICA_ID=1 \
      IGGY_CLUSTER_NODES_1_PORTS_TCP=18092 \
      IGGY_CLUSTER_NODES_1_PORTS_QUIC=18082 \
      IGGY_CLUSTER_NODES_1_PORTS_HTTP=13002 \
      IGGY_CLUSTER_NODES_1_PORTS_WEBSOCKET=18072 \
      IGGY_CLUSTER_NODES_1_PORTS_TCP_REPLICA=18192 \
      IGGY_CLUSTER_NODES_1_ADVERTISED_ADDRESSES_0_CLIENT_CIDR="$PROXY_HOST/32" \
      IGGY_CLUSTER_NODES_1_ADVERTISED_ADDRESSES_0_ADDRESS="$PROXY_HOST" \
      IGGY_CLUSTER_NODES_1_RACK=zone-follower \
      IGGY_CLUSTER_AUTH_ENABLED=true \
      IGGY_CLUSTER_AUTH_SHARED_SECRET=conformance-cluster-shared-secret-0123456789 \
      IGGY_TCP_ADDRESS="$HOST":"$((18091 + replica))" \
      IGGY_HTTP_ADDRESS="$HOST":"$((13001 + replica))" \
      IGGY_QUIC_ADDRESS="$HOST":"$((18081 + replica))" \
      IGGY_WEBSOCKET_ADDRESS="$HOST":"$((18071 + replica))" \
      "$SERVER" --replica-id "$replica"
  ) > "$WORK_DIR/cluster-$replica.log" 2>&1 &
  SERVER_PIDS+=("$!")
}

# The loop stops when the server process exits, and each ping tries once
# instead of the ten reconnects of the CLI.
wait_for() {
  local address="$1" log="$2" pid="$3"
  for _ in $(seq 1 60); do
    if ! kill -0 "$pid" 2>/dev/null; then
      break
    fi
    if "$CLI" --tcp-server-address "$address" --tcp-reconnection-max-retries 0 ping \
      > /dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "The server at $address did not start. Its log:"
  tail -n 50 "$log"
  return 1
}

# Every deployment starts, because a test without its deployment skips
# without a skip-list entry.
start_single
SINGLE_PID=$!
start_no_quorum
NO_QUORUM_PID=$!
start_cluster_node 0
LEADER_PID=$!
start_cluster_node 1
FOLLOWER_PID=$!
wait_for "$SINGLE_ADDRESS" "$WORK_DIR/single.log" "$SINGLE_PID"
wait_for "$NO_QUORUM_ADDRESS" "$WORK_DIR/no-quorum.log" "$NO_QUORUM_PID"
wait_for "$LEADER_ADDRESS" "$WORK_DIR/cluster-0.log" "$LEADER_PID"
wait_for "$FOLLOWER_ADDRESS" "$WORK_DIR/cluster-1.log" "$FOLLOWER_PID"

# The orchestrator starts the agent with sh -c, so each path in the command is
# quoted, for a TMPDIR or a checkout whose path holds a space.
shell_quote() {
  printf "'%s'" "${1//\'/\'\\\'\'}"
}

if [[ -n "${CONFORMANCE_AGENT:-}" ]]; then
  AGENT="$CONFORMANCE_AGENT"
else
  case "$SDK" in
    rust)
      AGENT=rust ;;
    go)
      # shellcheck disable=SC2086 # The flags are separate words.
      (cd conformance/agents/go && go build ${CONFORMANCE_GO_BUILD_FLAGS:-} -o "$WORK_DIR/iggy-agent-go" .)
      AGENT=$(shell_quote "$WORK_DIR/iggy-agent-go") ;;
    python)
      # The first sync builds the SDK from foreign/python, which takes minutes.
      uv sync --quiet --project conformance/agents/python
      # uv run finds the environment of the sync, also one that UV_PROJECT_ENVIRONMENT moved.
      AGENT="uv run --no-sync --project conformance/agents/python python conformance/agents/python/main.py" ;;
    csharp)
      # The artifacts path keeps the SDK's bin and obj out of foreign/csharp.
      dotnet build conformance/agents/csharp/IggyAgent.csproj -c Release --nologo -v quiet \
        --artifacts-path "$WORK_DIR/csharp-agent"
      AGENT="dotnet $(shell_quote "$WORK_DIR/csharp-agent/bin/IggyAgent/release/iggy-agent.dll")" ;;
    java)
      (cd conformance/agents/java && ./gradlew --no-daemon -q installDist)
      AGENT="conformance/agents/java/build/install/iggy-conformance-agent/bin/iggy-conformance-agent" ;;
    swift)
      # Without a local Swift, the agent builds and runs in the Swift image of the Linux CI lanes.
      if command -v swift > /dev/null; then
        swift build --package-path conformance/agents/swift/agent -Xswiftc -warnings-as-errors
        AGENT="conformance/agents/swift/agent/.build/debug/iggy-agent"
      else
        # The image ID of this build, because a parallel run can move the tag.
        image=$(docker build --quiet -f conformance/agents/swift/Dockerfile -t iggy-conformance-swift .)
        AGENT="docker run -i --rm --network host $image"
      fi ;;
    node)
      # The agent imports the SDK from foreign/node/dist, so the SDK builds first.
      # Each run builds both in its own copy, because the npm ci of a parallel
      # run would empty the node_modules that this run uses. The SDK build
      # checks its protocol tables against core/binary_protocol.
      node_dir="$WORK_DIR/node"
      mkdir -p "$node_dir"
      tar -cf - --exclude=node_modules --exclude=dist \
        foreign/node conformance/agents/node core/binary_protocol/src | tar -xf - -C "$node_dir"
      (cd "$node_dir/foreign/node" && npm ci --silent && npm run --silent build)
      (cd "$node_dir/conformance/agents/node" && npm ci --silent && npm run --silent build)
      AGENT="node $(shell_quote "$node_dir/conformance/agents/node/dist/main.js")" ;;
    cpp)
      # Each run configures its own build tree, because the configure of a
      # parallel run would rewrite the bridge manifest that this build reads.
      # The debug profile of the bridge matches the dependencies of the Rust cache.
      cmake -S conformance/agents/cpp -B "$WORK_DIR/cpp-agent" -DCMAKE_BUILD_TYPE=Debug > /dev/null
      cmake --build "$WORK_DIR/cpp-agent" -j > /dev/null
      AGENT=$(shell_quote "$WORK_DIR/cpp-agent/iggy-agent") ;;
    php)
      # The extension builds for one version of PHP. Without the PHP headers, it builds in Docker,
      # and the agent runs there with PHP 8.3, the lowest PHP that the SDK supports.
      if command -v "${PHP_CONFIG:-php-config}" > /dev/null; then
        # The configuration of the extension holds its macOS linker flags.
        cargo build --manifest-path foreign/php/Cargo.toml --config foreign/php/.cargo/config.toml
        extension=$(find "${CARGO_TARGET_DIR:-foreign/php/target}/debug" -maxdepth 1 \
          \( -name libiggy_php.so -o -name libiggy_php.dylib \) -print -quit)
        AGENT="$(shell_quote "${PHP:-php}") -d extension=$(shell_quote "$extension") conformance/agents/php/agent.php"
      else
        # The image ID of this build, because a parallel run can move the tag.
        image=$(docker build --quiet -f conformance/agents/php/Dockerfile -t iggy-conformance-php .)
        AGENT="docker run -i --rm --init --network host $image"
      fi ;;
  esac
fi

no_quorum_client="$NO_QUORUM_ADDRESS"
previous=""
for argument in "$@"; do
  if [[ "$previous" == "--transport" || "$argument" == --transport=* ]]; then
    case "${argument#--transport=}" in
      http) no_quorum_client="$HOST:13003" ;;
      quic) no_quorum_client="$HOST:18083" ;;
      websocket) no_quorum_client="$HOST:18073" ;;
    esac
  fi
  previous="$argument"
done

mkdir -p "$REPORTS_DIR"
status=0
"$CONFORMANCE" run \
  --tests conformance/tests \
  --server "$SINGLE_ADDRESS" \
  --no-quorum "$no_quorum_client" \
  --leader "$LEADER_ADDRESS" \
  --follower "$FOLLOWER_ADDRESS" \
  --cluster-proxy-host "$PROXY_HOST" \
  --username "$ROOT_USERNAME" \
  --password "$ROOT_PASSWORD" \
  --agent "$AGENT" \
  --disposable \
  --skips conformance/skips.toml \
  --junit "$REPORTS_DIR/conformance-$SDK.xml" \
  --json "$REPORTS_DIR/conformance-$SDK.json" \
  "$@" || status=$?

if [[ $status -ne 0 ]]; then
  for log in "$WORK_DIR"/*.log; do
    echo "The last lines of $(basename "$log"), whose whole log is in $REPORTS_DIR:"
    tail -n 20 "$log"
  done
fi
exit "$status"
