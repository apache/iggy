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

# Pin server builds independently of SDK release tags and commit subject matches.
revision_8=7a873b5f02129595b59425d7dbe366305b6f2cf2   # PR 5116
revision_10=85a0c6cdc4158c7f223081757bf1eb69ec19d779  # PR 4404
revision_12=0d9cce8920d2925d745ffe59d8aee3f0987db7b7  # PR 5181
revision_13=e2c6cb2a1c7e64f6db5988f3a68459b56e17ada5  # PR 5296
revision_14=d0a4133384f64ec927153c770a03d2d0b5e9566e  # PR 5301
revision_15=9832a45bddd3c33a05fe774729686fe7b149134a  # PR 5330
revision_16=970b9de1b45312860afe7a09b432ddedcccc7a48  # PR 5327
revision_17=ed6e492e7cc5b1029e6dfa60d7c86b08f76a8be1  # PR 5251
revision_edge_9="server-0.10.1-edge.9"
revision_edge_10="server-0.10.1-edge.10"

partition=${SCALING_COMPAT_PARTITION:-all}
case "$partition" in
  all | storage | upgrade) ;;
  *)
    echo "Unknown scaling compatibility partition: $partition" >&2
    exit 2
    ;;
esac

# Pin the source tree, which stays identical when a squash changes only history.
# Once tagged, use the published tree even if the development commit is gone.
if [[ "$partition" != storage ]]; then
  # The edge.16 release tag is wire 22; pin a known wire 23 build separately.
  revision_23=1b88e7db8b912c089a05e2ee7632ab8eccb13738
  # PR 5514 qualifies the restart from published edge.16/22 to edge.17/28.
  revision_28=8b65ad304f91b8b042f989be73288abc284fdd7e
  revision_edge_11=3d9ba6185679b4a397f06766ff64a4f77d7d7459
  revision_edge_12=c697aabeccc6374d49b39c7afd02d7cac741fc27
  revision_edge_13=96cac3ac56f15bd6c19ac15a1f1b13e8e33f4a82
  revision_edge_14=787383138138317c2b5e7537185d75ca6f46a849
  revision_edge_15=9d555553255a02dcf71cb7871c9f54550afb1eba
  revision_edge_16=00424b3f0cfe1ebfa627d75fc170325dfc63a8ee
  for edge in 11 12 13 14 15 16; do
    tag="refs/tags/server-0.10.1-edge.$edge"
    pin="revision_edge_$edge"
    if git -C "$repo" show-ref --verify --quiet "$tag"; then
      tree=$(git -C "$repo" rev-parse "$tag^{tree}")
      printf -v "$pin" '%s' "$tree"
    fi
    if ! git -C "$repo" cat-file -e "${!pin}^{tree}" 2>/dev/null; then
      echo "Missing the pinned server 0.10.1-edge.$edge source tree. Fetch the release tag or the complete stack history." >&2
      exit 1
    fi
  done
fi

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
seed="$storage::given_baseline_server_when_seeding_data_directory_should_record_what_it_serves"
readback="$storage::given_baseline_data_directory_when_booted_by_build_under_test_should_read_back_the_record"
marker="$storage::given_a_tiered_data_directory_when_a_baseline_with_another_storage_format_boots_on_it_should_refuse_it_unchanged"
preflight="$storage::given_a_stopped_storage_fixture_when_preflighting_should_report_damage_without_mutation"
links=cluster::release_compatibility::given_authenticated_replica_links_when_revisions_differ_should_reject_both_slot_assignments
voters=$(catalog_test STOPPED_REVISION_10_EVIDENCE)
learner=cluster::membership_admin::audit_bound_learner_across_release_restart
checkpointed_learner=cluster::membership_admin::given_a_checkpointed_learner_binding_when_restarting_on_another_build_should_keep_the_same_disk
refused_grants=cluster::membership_admin::given_cancelled_and_expired_grants_when_restarting_on_another_build_should_refuse_both_joiners
retired=cluster::metadata_membership::given_a_removed_voter_disk_when_returning_after_a_release_restart_should_be_refused
cut=cluster::partition_move::given_a_committed_partition_cut_when_restarting_on_another_build_should_complete_the_original_move
fixed_geo=cluster::partition_move_storage::audit_fixed_count_origin_move
first_geo=server::geo_grow_partitions_fs::audit_old_shadow_first_adopts_after_growth
existing_geo=server::geo_grow_partitions_fs::given_an_existing_revision_eight_shadow_when_its_origin_grows_should_keep_its_original_partitions
growth_geo=server::geo_grow_partitions_fs::given_an_existing_shadow_with_growth_support_when_its_origin_grows_should_serve_every_new_partition
activation=cluster::release_activation
stopped_voters=$(catalog_test STOPPED_VOTERS_EVIDENCE)
chain=$(catalog_test STOPPED_CHAIN_EVIDENCE)
candidate_chain=cluster::release_chain::given_one_history_through_revision_17_when_restarting_on_the_candidate_should_keep_every_record
coordinated_restore=$(catalog_test COORDINATED_RESTORE_EVIDENCE)
coordinated_restore=${coordinated_restore##*::}
protocol_restart=$(catalog_test PROTOCOL_RESTART_EVIDENCE)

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

build_restart_tests() (
  cd "$1"
  local executable
  executable="$(CARGO_TARGET_DIR="$2" cargo test "${cargo_options[@]}" -p upgrade --test restart \
    --no-run --message-format=json-render-diagnostics |
    jq -er 'select(.reason == "compiler-artifact" and .target.name == "restart" and .executable) | .executable')"
  cp "$executable" "$3"
)

build_historical() {
  local revision="$1" ref="$2" key="${3:-$1}"
  local tree="$scratch/$key" output="$history/$key" target="$scratch/history-target" version
  mkdir -p "$tree" "$output"
  if [[ ! -x "$output/iggy-server" ]] ||
    { [[ "$revision" == 10 || "$revision" == 12 ]] && [[ ! -x "$output/integration" ]]; }; then
    git -C "$repo" archive "$ref" | tar -xm -C "$tree"
    build_server "$tree" "$target"
    if [[ "$revision" == 10 || "$revision" == 12 ]]; then
      settle_source_segments "$revision"
      build_tests "$tree" "$target" "$output/integration"
    fi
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
  local tree="$scratch/rolling" target="$scratch/history-target" version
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
  export AUDIT_OLD_SERVER="$candidate_target/rolling-1.2.0"
  export AUDIT_NEW_SERVER="$candidate_target/rolling-1.2.1"
}

report() {
  echo "$1"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf -- '- %s\n' "$1" >>"$GITHUB_STEP_SUMMARY"
  fi
}

use_baseline() {
  local tree="$scratch/$1"
  export COMPAT_BASELINE_SERVER="$history/$1/iggy-server"
  export COMPAT_BASELINE_CONFIG="$tree/core/server/config.toml"
  export COMPAT_BASELINE_DATA="$scratch/$2"
}

settle_source_segments() {
  local test_source="$scratch/$1/core/integration/tests/data_integrity/storage_compat.rs"
  local anchor='    let before_delete = segment_logs(&partition);'
  if [[ "$(grep -Fxc "$anchor" "$test_source")" != 1 ]]; then
    echo "Expected exactly one pre-delete anchor in the revision $1 fixture" >&2
    exit 1
  fi
  sed -i '/^    let before_delete = segment_logs(&partition);$/a\
    drop(client);\n    harness.restart_cluster().await.unwrap();\n    let client = harness.tcp_root_client().await.unwrap();' "$test_source"
}

cache_key="$(
  {
    rustc -vV
    declare -p "${!revision_@}"
    declare -f build_server build_tests build_historical settle_source_segments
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
refused_cases=0
evidence_cases=0
pending_kinds=()

run_case() {
  local description="$1" tree="$2" target="$3" selector="$4"
  local log="$scratch/case-$BASHPID.log" status=0 start=$SECONDS
  local expected_refusal="${5:-}" test_mode="${6:-ignored}" test_binary="${7:-integration}"
  local executable="$target/iggy-server" crate=core/integration
  local test_env=()
  local test_options=(--exact --nocapture)
  if [[ "$test_mode" == ignored ]]; then
    test_options+=(--ignored)
  fi
  if [[ "$selector" == "$learner" || "$selector" == "$checkpointed_learner" ]]; then
    executable="$launcher"
  fi
  if [[ "$selector" == "$seed" ]]; then
    test_env+=("IGGY_SHARDING_CPU_ALLOCATION=1")
  fi
  if [[ "$test_binary" == upgrade-restart ]]; then
    crate=core/upgrade
  fi
  (
    cd "$tree/$crate" || exit 1
    env "CARGO_MANIFEST_DIR=$PWD" "CARGO_BIN_EXE_iggy-server=$executable" "${test_env[@]}" \
      "$target/$test_binary" "$selector" "${test_options[@]}"
  ) >"$log" 2>&1 || status=$?

  local expected_status=0 expected_result='test result: ok. 1 passed; 0 failed; 0 ignored;'
  if [[ -n "$expected_refusal" ]]; then
    expected_status=101
    expected_result='test result: FAILED. 0 passed; 1 failed; 0 ignored;'
  fi
  if [[ "$status" != "$expected_status" || "$(grep -c '^running 1 test$' "$log")" != 1 ]] ||
    ! grep -Fq "$expected_result" "$log" ||
    { [[ -n "$expected_refusal" ]] && ! grep -Fq "$expected_refusal" "$log"; }; then
    cat "$log" >&2
    echo "$description failed (test status $status)" >&2
    exit 1
  fi
  if [[ -n "$expected_refusal" ]]; then
    report "$description: the old server reported $expected_refusal"
  else
    report "$description: 1 passed in $((SECONDS - start))s"
    local link_endpoints=0
    while IFS= read -r observation; do
      report "$observation"
      if [[ "$observation" == "revision slots "* ]]; then
        link_endpoints=$((link_endpoints + 1))
      fi
    done < <(sed -nE 's/^test [^[:space:]]+ \.\.\. //; /^(revision slots|three entry nodes|reopened cluster|voters and learner|chain )/p' "$log")
    if [[ "$selector" == "$links" && $link_endpoints != 8 ]]; then
      echo "$description reported $link_endpoints of 8 replica-link endpoints" >&2
      exit 1
    fi
    if [[ "$selector" == "$stopped_voters" || "$selector" == "$protocol_restart" || "$selector" == cluster::partition_move_storage::given_edge_*_wire_*_when_restarting_on_edge_*_wire_*_should_reopen_all_three_disks ]]; then
      require_lines "$description" "$log" 1 'three entry nodes recovered the WAL tail'
      require_lines "$description" "$log" 1 'reopened cluster accepted offset 20'
    fi
    case "$selector" in
      "$chain") check_chain_evidence "$description" "$log" 23 ;;
      "$candidate_chain") check_chain_evidence "$description" "$log" CANDIDATE ;;
    esac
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

# Each boot line names the executable and configuration every slot ran, so a pass from other builds fails.
check_chain_evidence() {
  local description="$1" log="$2" destination="$3" boot=0 release label wire slot server config
  for release in 14 15 16 17 "$destination" "$destination" 15; do
    server="AUDIT_CHAIN_${release}_SERVER"
    config="AUDIT_CHAIN_${release}_CONFIG"
    label="revision $release"
    wire="$release"
    if [[ "$release" == CANDIDATE ]]; then
      label=candidate
      wire="$candidate_wire"
    fi
    for slot in 0 1 2; do
      require_lines "$description" "$log" 1 \
        "chain boot $boot on $label: slot $slot ran ${!server} with ${!config}, replica wire revision $wire, cluster uid "
    done
    boot=$((boot + 1))
  done
  require_lines "$description" "$log" 6 'refused the target-only roster by the superblock replica count check and passed on every slot'
  require_lines "$description" "$log" 4 'chain wrong launch: '
  require_lines "$description" "$log" 1 'chain divergence: the restored branch wrote offsets '
}

serial_case() {
  run_case "$@"
  if [[ -n "${5:-}" ]]; then
    refused_cases=$((refused_cases + 1))
  else
    passed_cases=$((passed_cases + 1))
  fi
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
  if (( ${#pending[@]} >= 3 )); then
    wait_for_case
  fi
  set -m
  (set +m; run_case "$1" "$repo" "$candidate_target" "$2" "" "${3:-ignored}" "${5:-integration}") &
  pending+=("$!")
  pending_kinds+=("${4:-matrix}")
  set +m
}

build_historical 10 "$revision_10"
build_historical 12 "$revision_12"
if [[ "$partition" != upgrade ]]; then
  build_historical 13 "$revision_13"
  use_baseline 10 seed-10
  serial_case 'Revision 10 seed' "$scratch/10" "$history/10" "$seed"
  test -s "$COMPAT_BASELINE_DATA.json"
  serial_case 'Revision 10 backup readback' "$scratch/10" "$history/10" "$readback"
  serial_case 'Revision 10 to 12 forward readback' "$scratch/12" "$history/12" "$readback"

  use_baseline 12 seed-12
  serial_case 'Revision 12 seed' "$scratch/12" "$history/12" "$seed"
  test -s "$COMPAT_BASELINE_DATA.json"
  serial_case 'Revision 12 same-build readback' "$scratch/12" "$history/12" "$readback"
  cmp "$scratch/seed-10/storage-format" "$scratch/seed-12/storage-format"
  serial_case 'Revision 12 to 10 shared-marker downgrade' "$scratch/10" "$history/10" "$readback" \
    'recovery snapshot error: snapshot format version 24 is incompatible with this build, which reads version 23'

  build_historical 8 "$revision_8"
  use_baseline 8 seed-12
  serial_case 'Revision 12 to 8 tiered marker refusal and regular-file comparison' "$scratch/12" "$history/12" "$marker"
fi

if [[ "$partition" != storage ]]; then
  build_historical 14 "$revision_14"
  build_historical 15 "$revision_15"
  build_historical 16 "$revision_16"
  build_historical 17 "$revision_17"
  build_historical 17 "$revision_edge_9" edge9
  build_historical 17 "$revision_edge_10" edge10
  grep -Fqw 0.10.1-edge.9 <<<"$("$history/edge9/iggy-server" --version)"
  grep -Fqw 0.10.1-edge.10 <<<"$("$history/edge10/iggy-server" --version)"
  build_historical 18 "$revision_edge_11" edge11
  build_historical 18 "$revision_edge_12" edge12
  build_historical 19 "$revision_edge_13" edge13
  build_historical 20 "$revision_edge_14" edge14
  build_historical 21 "$revision_edge_15" edge15
  build_historical 22 "$revision_edge_16" edge16
  build_historical 23 "$revision_23"
  build_historical 28 "$revision_28"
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
if [[ "$partition" != storage ]]; then
  build_restart_tests "$repo" "$candidate_build" "$candidate_target/upgrade-restart"
fi
candidate_version="$("$candidate_target/iggy-server" --version)"
candidate_wire="$(sed -n 's/^pub const REPLICA_WIRE_REVISION: u32 = \([0-9][0-9]*\);$/\1/p' "$repo/core/binary_protocol/src/version.rs")"
test -n "$candidate_wire"
report "Candidate: $candidate_version, replica wire revision $candidate_wire"

launcher="$scratch/old-server"
cat >"$launcher" <<'LAUNCHER'
#!/bin/sh
export IGGY_CONFIG_PATH="$AUDIT_OLD_CONFIG"
exec "$AUDIT_OLD_SERVER" "$@"
LAUNCHER
chmod +x "$launcher"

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
    if [[ "$build" == edge9 || "$build" == edge10 ]]; then
      revision=17
    fi
  fi
  export "AUDIT_${side}_SERVER=$server" "AUDIT_${side}_CONFIG=$config" "AUDIT_${side}_REVISION=$revision"
}

use_pair() {
  select_build OLD "$1"
  select_build NEW "$2"
}

use_chain() {
  local build
  for build in 14 15 16 17 23 candidate; do
    select_build "CHAIN_${build^^}" "$build"
  done
}

if [[ "$partition" != upgrade ]]; then
  use_pair 10 12
  candidate_case 'Revision 10 and 12 authenticated replica links' "$links"
  use_pair 10 12
  candidate_case 'Revision 10 to 12 three-voter restart' "$voters"
  use_pair 8 12
  candidate_case 'Revision 8 to 12 bound-learner restart' "$learner"

  use_baseline 10 seed-10
  use_pair 10 candidate
  candidate_case 'Revision 10 to candidate forward readback' "$readback"
  candidate_case 'Read-only storage preflight' "$preflight"
  use_pair 8 candidate
  candidate_case 'Revision 8 to candidate bound-learner restart' "$learner"
  use_pair 8 candidate
  candidate_case 'Revision 8 to candidate checkpointed learner restart' "$checkpointed_learner"
  use_pair 8 candidate
  candidate_case 'Revision 8 to candidate cancelled and expired grants' "$refused_grants"
  use_pair 8 12
  candidate_case 'Revision 12 origin move with revision 8 shadow' "$fixed_geo"
  use_pair 8 12
  candidate_case 'Revision 8 shadow first adopting a grown revision 12 topic' "$first_geo"
  use_pair 8 12
  candidate_case 'Revision 8 existing shadow staying at its original partition count' "$existing_geo"
  use_pair 10 candidate
  candidate_case 'Revision 10 to candidate three-voter restart' "$voters"

  use_pair 12 candidate
  candidate_case 'Candidate preflight and restart of stopped revision 12 voters' \
    "$stopped_voters"
  use_pair 12 candidate
  candidate_case 'Revision 12 to candidate interrupted partition move' "$cut"
  use_pair 12 candidate
  candidate_case 'Revision 12 to candidate returning retired disk' "$retired"
  use_pair 12 12
  candidate_case 'Revision 12 same-build interrupted partition move' "$cut"
  use_pair candidate 12
  candidate_case 'Candidate shadow follows revision 12 origin growth' "$growth_geo"

  use_pair 12 candidate
  candidate_case 'Revision 12 and candidate authenticated replica links' "$links"
  use_pair 13 candidate
  candidate_case 'Revision 13 shadow follows candidate origin growth' "$growth_geo"
  use_pair 13 candidate
  candidate_case 'Candidate origin move with revision 13 shadow' "$fixed_geo"
  use_pair 13 candidate
  candidate_case 'Revision 13 shadow first adopting a grown candidate topic' "$first_geo"
  use_pair 13 candidate
  candidate_case 'Revision 13 and candidate authenticated replica links' "$links"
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

  if [[ $passed_cases != 37 || $refused_cases != 1 ]]; then
    echo "Incomplete storage matrix: $passed_cases passed, $refused_cases expected refusals" >&2
    exit 1
  fi
  report 'Storage compatibility passed (38 exact test executions including one expected refusal).'
fi

if [[ "$partition" == storage ]]; then
  exit 0
fi

use_pair 15 candidate
candidate_case 'Revision 15 and candidate authenticated replica links' "$links"
use_pair 14 candidate
candidate_case 'Revision 14 and candidate authenticated replica links' "$links"
wait_for_cases
expected=2
if [[ "$partition" == all ]]; then
  expected=39
fi
if [[ $passed_cases != "$expected" ]]; then
  echo "Incomplete scaling compatibility matrix: $passed_cases of $expected passed" >&2
  exit 1
fi
report 'Revision 14 and 15 authenticated replica-link assignments passed.'
if [[ "$partition" == all ]]; then
  report 'Scaling compatibility matrix passed (40 exact test executions, including one expected refusal and twenty replica-link assignments).'
fi


select_build OLD edge11 18
select_build NEW edge12 18
candidate_case 'Wire 18 edge.11 to edge.12 protocol restart' "$protocol_restart" ignored evidence
use_chain
candidate_case 'One history through revisions 14, 15, 16, 17 and 23 with a revision 15 restore' "$chain" ignored evidence
candidate_case 'One history through revisions 14, 15, 16, 17 and the candidate with a revision 15 restore' "$candidate_chain" ignored evidence
use_pair 14 15
candidate_case 'Revision 15 preflight and restart of stopped revision 14 voters' "$stopped_voters" ignored evidence
use_pair 15 16
candidate_case 'Revision 16 preflight and restart of stopped revision 15 voters' "$stopped_voters" ignored evidence
use_pair 16 17
candidate_case 'Revision 17 preflight and restart of stopped revision 16 voters' "$stopped_voters" ignored evidence
use_pair 10 23
candidate_case 'Revision 10 to wire 23 stopped voter restart' "$voters" ignored evidence
use_pair 12 23
candidate_case 'Wire 23 preflight and restart of stopped revision 12 voters' "$stopped_voters" ignored evidence
for edge in 4 11 12 13 14 15; do
  case "$edge" in
    4) select_build OLD 17 ;;
    11) select_build OLD edge11 18 ;;
    12) select_build OLD edge12 18 ;;
    13) select_build OLD edge13 19 ;;
    14) select_build OLD edge14 20 ;;
    15) select_build OLD edge15 21 ;;
  esac
  select_build NEW 23
  restart=$(catalog_test "EDGE_${edge}_RESTART_EVIDENCE")
  candidate_case "Edge.$edge to wire 23 edge.16 stopped restart" "$restart" ignored evidence
done
for edge in 4 11 12 13 14 15 16; do
  case "$edge" in
    4) select_build OLD 17 ;;
    11) select_build OLD edge11 18 ;;
    12) select_build OLD edge12 18 ;;
    13) select_build OLD edge13 19 ;;
    14) select_build OLD edge14 20 ;;
    15) select_build OLD edge15 21 ;;
    16) select_build OLD edge16 22 ;;
  esac
  select_build NEW candidate
  restart=$(catalog_test "EDGE_${edge}_TO_EDGE_20_EVIDENCE")
  candidate_case "Edge.$edge to wire 35 edge.20 stopped restart" "$restart" ignored evidence
done
use_pair edge9 23
candidate_case 'Wire 23 preflight and restart of stopped server 0.10.1-edge.9 voters' "$stopped_voters" ignored evidence
use_pair edge10 23
candidate_case 'Wire 23 preflight and restart of stopped server 0.10.1-edge.10 voters' "$stopped_voters" ignored evidence
use_pair edge9 candidate
candidate_case 'Candidate preflight and restart of stopped server 0.10.1-edge.9 voters' "$stopped_voters" ignored evidence
use_pair edge10 candidate
candidate_case 'Candidate preflight and restart of stopped server 0.10.1-edge.10 voters' "$stopped_voters" ignored evidence
select_build OLD edge16 22
select_build NEW 28
candidate_case 'Edge.16 wire 22 to edge.17 wire 28 stopped restart' "$(catalog_test EDGE_16_RESTART_EVIDENCE)" ignored evidence
# The regular Rust CI runs SAME_BUILD_RESTART_EVIDENCE through the upgrade supervisor.
use_pair candidate candidate-copy
candidate_case 'Candidate preflight and restart of its own stopped voters' "$stopped_voters" ignored evidence
use_chain
candidate_case 'Coordinated restart of revision 15 voters onto 16 and restore of the 15 backup' "$coordinated_restore" ignored evidence upgrade-restart

wait_for_cases

build_rolling_pair
candidate_case 'Isolated two-build rolling restart and rollback' 'cluster::rolling::given_two_compatible_test_builds_when_rolling_every_order_should_preserve_each_ledger' ignored evidence
wait_for_cases

if [[ $evidence_cases != 29 ]]; then
  echo "Incomplete upgrade evidence: $evidence_cases of 29 cases passed" >&2
  exit 1
fi
report 'Upgrade evidence passed (29 exact test executions including ten stopped builds restarting on wire 23, published edge.16 restarting on wire 28, nine stopped builds restarting on wire 35 edge.20 and separate release chains to wire 23 and the candidate).'
