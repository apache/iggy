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

set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Pin one activation-level-1 baseline for storage/activation compatibility and
# the latest published server tag for upgrade checks against the candidate.
# Pre-0.11 development edge snapshots are not supported upgrade paths and are
# intentionally excluded to keep CI fast and focused.
revision_13=e2c6cb2a1c7e64f6db5988f3a68459b56e17ada5  # PR 5296 (level 1 baseline)
revision_35="server-0.10.1-edge.20"

partition=${SCALING_COMPAT_PARTITION:-all}
case "$partition" in
  all | storage | upgrade) ;;
  *)
    echo "Unknown scaling compatibility partition: $partition" >&2
    exit 2
    ;;
esac

scratch="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/iggy-scaling-compat.XXXXXX")"
pending=()
cleanup() {
  trap '' INT TERM HUP
  local pid attempt
  for pid in "${pending[@]}"; do
    kill -TERM -- "-$pid" 2>/dev/null || true
  done
  for pid in "${pending[@]}"; do
    for ((attempt = 0; attempt < 50; attempt++)); do
      kill -0 -- "-$pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL -- "-$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  rm -rf -- "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TERM_COLOR=never
export IGGY_TEST_LOGS_DIR="$scratch/test_logs"
export IGGY_LOGGING_LEVEL=info
unset RUST_LOG

catalog_test() {
  awk -v name="$1" '
    $0 ~ ("const " name ": &str =") {
      if (!index($0, "\"")) getline
      split($0, parts, "\"")
      if (parts[2] ~ /^[a-zA-Z0-9_:]+$/) {
        print parts[2]
        found++
      }
    }
    END { exit found != 1 }
  ' "$repo/core/upgrade/src/catalog.rs"
}

storage=data_integrity::storage_compat
preflight="$storage::given_a_stopped_current_replica_when_preflighting_should_detect_damage_and_preserve_its_files"
links=cluster::release_compatibility::given_authenticated_replica_links_when_revisions_differ_should_reject_both_slot_assignments
retired=cluster::metadata_membership::given_a_removed_voter_disk_when_returning_after_a_release_restart_should_be_refused
cut=cluster::partition_move::given_a_committed_partition_cut_when_restarting_on_another_build_should_complete_the_original_move
fixed_geo=cluster::partition_move_storage::audit_fixed_count_origin_move
first_geo=server::geo_grow_partitions_fs::audit_old_shadow_first_adopts_after_growth
growth_geo=server::geo_grow_partitions_fs::given_an_existing_shadow_with_growth_support_when_its_origin_grows_should_serve_every_new_partition
activation=cluster::release_activation
stopped_voters=$(catalog_test STOPPED_VOTERS_EVIDENCE)

build_server() (
  cd "$1"
  CARGO_TARGET_DIR="$2" cargo build "${cargo_options[@]}" -p server --bin iggy-server
  test -x "$2/debug/iggy-server"
)

build_tests() (
  cd "$1"
  local executable
  executable="$(CARGO_TARGET_DIR="$2" cargo test "${cargo_options[@]}" -p integration --test mod \
    --no-run --message-format=json-render-diagnostics |
    jq -er 'select(.reason == "compiler-artifact" and .target.name == "mod" and .executable) | .executable')"
  cp "$executable" "$3"
)

build_historical() {
  local revision="$1" ref="$2" key="${3:-$1}"
  local tree="$scratch/$key" output="$history/$key" target="$scratch/history-target" version
  mkdir -p "$tree" "$output"
  if [[ ! -x "$output/iggy-server" ]]; then
    git -C "$repo" archive "$ref" | tar -xm -C "$tree"
    build_server "$tree" "$target"
    cp "$target/debug/iggy-server" "$output/iggy-server"
  else
    git -C "$repo" archive "$ref" core/server/config.toml core/binary_protocol/src/version.rs | tar -x -C "$tree"
    mkdir -p "$tree/core/integration"
  fi
  grep -Fxq "pub const REPLICA_WIRE_REVISION: u32 = $revision;" "$tree/core/binary_protocol/src/version.rs"
  version="$("$output/iggy-server" --version)"
  report "Replica wire revision $revision: $version"
}

build_rolling_pair() {
  local tree="$scratch/rolling" target="$scratch/rolling-target" version
  mkdir "$tree"
  python3 - "$repo" "$tree" <<'COPY'
from pathlib import Path
import shutil
import subprocess
import sys
repo, tree = map(Path, sys.argv[1:])
files = subprocess.check_output(["git", "-C", str(repo), "ls-files", "-co", "--exclude-standard", "-z"])
for raw in files.split(b"\0"):
    if not raw:
        continue
    path = Path(raw.decode())
    source = repo / path
    if source.is_file() or source.is_symlink():
        (tree / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, tree / path, follow_symlinks=False)
COPY
  for version in 1.2.0 1.2.1; do
    python3 - "$repo" "$tree" "$version" <<'PAIR'
from pathlib import Path
import re
import sys
repo, tree = map(Path, sys.argv[1:3])
version = sys.argv[3]
for name in ["core/server/Cargo.toml", "Cargo.lock"]:
    original = (repo / name).read_text()
    edited, count = re.subn(r'(?m)^name = "server"\nversion = "[^"]+"$', f'name = "server"\nversion = "{version}"', original)
    if count != 1:
        raise SystemExit(f"cannot identify server version in {name}")
    (tree / name).write_text(edited)
name = "core/server/src/release_compatibility.rs"
original = (repo / name).read_text()
anchor = "pub const RELEASE_COMPATIBILITY: ReleaseCompatibilityTable = ReleaseCompatibilityTable(&[]);"
if original.count(anchor) != 1:
    raise SystemExit("cannot identify the isolated compatibility fixture")
row = 'ReleaseCompatibility { release: "1.2.1", compatible_with: &["1.2.0"] }'
(tree / name).write_text(original.replace(anchor, anchor.replace("&[]", f"&[{row}]")))
PAIR
    build_server "$tree" "$target"
    cp "$target/debug/iggy-server" "$candidate_target/rolling-$version"
    "$candidate_target/rolling-$version" --build-identity | jq -e --arg version "$version" '.server == $version' >/dev/null
  done
  rm -rf -- "$target"
  export AUDIT_OLD_SERVER="$candidate_target/rolling-1.2.0"
  export AUDIT_NEW_SERVER="$candidate_target/rolling-1.2.1"
}

report() {
  echo "$1"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf -- '- %s\n' "$1" >>"$GITHUB_STEP_SUMMARY"
  fi
}

cache_key="$(
  {
    rustc -vV
    if [[ "$partition" == storage ]]; then
      declare -p revision_13
    elif [[ "$partition" == upgrade ]]; then
      declare -p revision_35
    else
      declare -p revision_13 revision_35
    fi
    declare -f build_server build_historical
  } | sha256sum | cut -d' ' -f1
)"
if [[ "$#" == 1 && "$1" == "--cache-key" ]]; then
  echo "$cache_key"
  exit 0
fi

cargo_options=(--locked)
if [[ "${1:-}" == "--offline" ]]; then
  cargo_options+=(--offline)
  shift
fi
if [[ $# != 0 ]]; then
  echo "Usage: $0 [--offline | --cache-key]" >&2
  exit 2
fi

history="${SCALING_COMPAT_CACHE:-$scratch/history}/$cache_key"
passed_cases=0
evidence_cases=0
pending_kinds=()

max_parallel=4
if command -v nproc >/dev/null 2>&1; then
  cpus="$(nproc)"
  if (( cpus < max_parallel )); then
    max_parallel="$cpus"
  fi
fi
if (( max_parallel < 1 )); then
  max_parallel=1
fi

run_case() {
  local description="$1" tree="$2" target="$3" selector="$4"
  local log="$scratch/case-$BASHPID.log" status=0 start=$SECONDS
  local test_mode="${5:-ignored}" test_binary="${6:-integration}"
  local executable="$target/iggy-server" crate=core/integration
  local test_options=(--exact --nocapture)
  if [[ "$test_mode" == ignored ]]; then
    test_options+=(--ignored)
  fi
  (
    cd "$tree/$crate" || exit 1
    env "CARGO_MANIFEST_DIR=$PWD" "CARGO_BIN_EXE_iggy-server=$executable" \
      "$target/$test_binary" "$selector" "${test_options[@]}"
  ) >"$log" 2>&1 || status=$?

  local expected_result='test result: ok. 1 passed; 0 failed; 0 ignored;'
  if [[ "$status" != 0 || "$(grep -c '^running 1 test$' "$log")" != 1 ]] ||
    ! grep -Fq "$expected_result" "$log"; then
    cat "$log" >&2
    echo "$description failed (test status $status)" >&2
    exit 1
  fi
  report "$description: 1 passed in $((SECONDS - start))s"
  local link_endpoints=0
  while IFS= read -r observation; do
    report "$observation"
    if [[ "$observation" == "revision slots "* ]]; then
      link_endpoints=$((link_endpoints + 1))
    fi
  done < <(sed -nE 's/^test [^[:space:]]+ \.\.\. //; /^(revision slots|three entry nodes|reopened cluster|voters and learner)/p' "$log")
  if [[ "$selector" == "$links" && $link_endpoints != 8 ]]; then
    echo "$description reported $link_endpoints of 8 replica-link endpoints" >&2
    exit 1
  fi
  if [[ "$selector" == "$stopped_voters" ]]; then
    require_lines "$description" "$log" 1 'three entry nodes recovered the WAL tail'
    require_lines "$description" "$log" 1 'reopened cluster accepted offset 20'
  fi
}

require_lines() {
  local description="$1" log="$2" expected="$3" line="$4" found
  found="$(grep -Fc -- "$line" "$log" || true)"
  if [[ "$found" != "$expected" ]]; then
    cat "$log" >&2
    echo "$description printed '$line' $found times, expected $expected" >&2
    exit 1
  fi
}

serial_case() {
  run_case "$@"
  passed_cases=$((passed_cases + 1))
}

wait_for_case() {
  if ! wait "${pending[0]}"; then
    exit 1
  fi
  if [[ "${pending_kinds[0]}" == evidence ]]; then
    evidence_cases=$((evidence_cases + 1))
  else
    passed_cases=$((passed_cases + 1))
  fi
  pending=("${pending[@]:1}")
  pending_kinds=("${pending_kinds[@]:1}")
}

wait_for_cases() {
  while (( ${#pending[@]} )); do
    wait_for_case
  done
}

candidate_case() {
  if (( ${#pending[@]} >= max_parallel )); then
    wait_for_case
  fi
  set -m
  (set +m; run_case "$1" "$repo" "$candidate_target" "$2" "${3:-ignored}" "${5:-integration}") &
  pending+=("$!")
  pending_kinds+=("${4:-matrix}")
  set +m
}

if [[ "$partition" != upgrade ]]; then
  build_historical 13 "$revision_13"
fi
if [[ "$partition" != storage ]]; then
  build_historical 35 "$revision_35"
fi

rm -rf -- "$scratch/history-target"
candidate_build="$(realpath -m "${CARGO_TARGET_DIR:-$scratch/candidate-target}")"
candidate_target="$scratch/candidate"
mkdir "$candidate_target"
build_server "$repo" "$candidate_build"
cp "$candidate_build/debug/iggy-server" "$candidate_target/iggy-server"
# A second path lets the candidate restart onto itself past the distinct-executable check.
cp "$candidate_target/iggy-server" "$candidate_target/iggy-server-copy"
build_tests "$repo" "$candidate_build" "$candidate_target/integration"
candidate_version="$("$candidate_target/iggy-server" --version)"
candidate_wire="$(sed -n 's/^pub const REPLICA_WIRE_REVISION: u32 = \([0-9][0-9]*\);$/\1/p' "$repo/core/binary_protocol/src/version.rs")"
test -n "$candidate_wire"
report "Candidate: $candidate_version, replica wire revision $candidate_wire"

# Every case names both builds, so reordering cases cannot change a pair.
select_build() {
  local side="$1" build="$2" server config revision
  if [[ "$build" == candidate || "$build" == candidate-copy ]]; then
    server="$candidate_target/iggy-server"
    if [[ "$build" == candidate-copy ]]; then
      server="$candidate_target/iggy-server-copy"
    fi
    config="$repo/core/server/config.toml"
    revision="$candidate_wire"
  else
    server="$history/$build/iggy-server"
    config="$scratch/$build/core/server/config.toml"
    revision="${3:-$build}"
  fi
  export "AUDIT_${side}_SERVER=$server" "AUDIT_${side}_CONFIG=$config" "AUDIT_${side}_REVISION=$revision"
}

use_pair() {
  select_build OLD "$1"
  select_build NEW "$2"
}

if [[ "$partition" != upgrade ]]; then
  candidate_case 'Read-only storage preflight' "$preflight" active
  use_pair 13 candidate
  candidate_case 'Revision 13 and candidate authenticated replica links' "$links"
  candidate_case 'Candidate preflight and restart of stopped revision 13 voters' "$stopped_voters"
  candidate_case 'Revision 13 to candidate interrupted partition move' "$cut"
  candidate_case 'Revision 13 to candidate returning retired disk' "$retired"
  candidate_case 'Revision 13 shadow follows candidate origin growth' "$growth_geo"
  candidate_case 'Candidate origin move with revision 13 shadow' "$fixed_geo"
  candidate_case 'Revision 13 shadow first adopting a grown candidate topic' "$first_geo"
  wait_for_cases

  use_pair 13 candidate
  serial_case 'Revision 13 reopens candidate source-level writes' "$repo" "$candidate_target" \
    "$activation::given_candidate_source_level_writes_when_the_previous_build_reopens_should_keep_the_acknowledged_history"
  use_pair 13 candidate
  serial_case 'Revision 13 refuses the activated candidate snapshot floor' "$repo" "$candidate_target" \
    "$activation::given_an_activated_candidate_checkpoint_when_the_previous_build_reopens_should_refuse_the_snapshot_floor"
  use_pair 13 candidate
  for case in \
    given_stale_readiness_from_a_previous_boot_when_a_voter_returns_should_require_its_new_reply \
    given_a_revoked_manager_when_retrying_the_original_activation_should_refuse_status_and_retry \
    given_an_offline_required_voter_when_the_coordinator_dies_before_dispatch_should_cancel \
    given_an_authorized_dispatch_when_the_coordinator_dies_before_receipt_should_refuse_cancellation_and_resume \
    given_a_quiet_partition_with_a_held_barrier_when_the_coordinator_dies_should_keep_partial_crossing \
    given_a_published_activation_when_every_voter_restarts_should_report_completion_to_an_original_retry \
    given_a_published_activation_when_unpublished_wal_tails_are_lost_should_recover_completion; do
    candidate_case "$case" "$activation::$case" active
  done

  wait_for_cases

  if [[ $passed_cases != 17 ]]; then
    echo "Incomplete storage matrix: $passed_cases of 17 passed" >&2
    exit 1
  fi
  report 'Storage compatibility passed (17 focused candidate test executions).'
fi

if [[ "$partition" == storage ]]; then
  exit 0
fi

use_pair 35 candidate
candidate_case 'Baseline wire 35 and candidate authenticated replica links' "$links" ignored evidence
candidate_case 'Candidate preflight and restart of stopped wire 35 voters' "$stopped_voters" ignored evidence
use_pair candidate candidate-copy
candidate_case 'Candidate preflight and restart of its own stopped voters' "$stopped_voters" ignored evidence
wait_for_cases

build_rolling_pair
candidate_case 'Isolated two-build rolling restart and rollback' 'cluster::rolling::given_two_compatible_test_builds_when_rolling_every_order_should_preserve_each_ledger' ignored evidence
wait_for_cases

if [[ $evidence_cases != 4 ]]; then
  echo "Incomplete upgrade compatibility matrix: $evidence_cases of 4 passed" >&2
  exit 1
fi
report 'Upgrade compatibility passed (4 focused candidate test executions including baseline restart, same-build restart, cross-revision link rejection and isolated two-build rolling upgrade/rollback).'
