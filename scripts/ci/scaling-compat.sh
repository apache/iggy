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

cargo_options=(--locked)
if [[ "${1:-}" == "--offline" ]]; then
  cargo_options+=(--offline)
  shift
fi
if [[ $# != 0 ]]; then
  echo "Usage: $0 [--offline]" >&2
  exit 2
fi

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
scratch="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/iggy-scaling-compat.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TERM_COLOR=never
export IGGY_LOGGING_LEVEL=info
unset RUST_LOG

storage=data_integrity::storage_compat
seed="$storage::given_baseline_server_when_seeding_data_directory_should_record_what_it_serves"
readback="$storage::given_baseline_data_directory_when_booted_by_build_under_test_should_read_back_the_record"
marker="$storage::given_a_tiered_data_directory_when_a_baseline_with_another_storage_format_boots_on_it_should_refuse_it_unchanged"
preflight="$storage::given_a_stopped_storage_fixture_when_preflighting_should_report_damage_without_mutation"
links=cluster::release_compatibility::given_authenticated_replica_links_when_revisions_differ_should_reject_both_slot_assignments
voters=cluster::partition_move_storage::audit_stopped_three_voter_cluster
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

build_server() (
  cd "$1"
  CARGO_TARGET_DIR="$2" cargo build "${cargo_options[@]}" -p server --bin iggy-server
  test -x "$2/debug/iggy-server"
)

build_historical() {
  local revision="$1" ref="$2" tree="$scratch/$1"
  local version
  mkdir "$tree"
  git -C "$repo" archive "$ref" | tar -xf - -C "$tree"
  grep -Fxq "pub const REPLICA_WIRE_REVISION: u32 = $revision;" "$tree/core/binary_protocol/src/version.rs"
  build_server "$tree" "$tree/target"
  version="$("$tree/target/debug/iggy-server" --version)"
  report "Replica wire revision $revision: $version"
}

report() {
  echo "$1"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf -- '- %s\n' "$1" >>"$GITHUB_STEP_SUMMARY"
  fi
}

use_baseline() {
  local tree="$scratch/$1"
  export COMPAT_BASELINE_SERVER="$tree/target/debug/iggy-server"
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

passed_cases=0
refused_cases=0

run_case() {
  local description="$1" tree="$2" target="$3" selector="$4"
  local log="$scratch/case.log" status=0
  local expected_refusal="${5:-}" test_mode="${6:-ignored}"
  local executable="$target/debug/iggy-server"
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
  (
    cd "$tree" || exit 1
    env "CARGO_TARGET_DIR=$target" "CARGO_BIN_EXE_iggy-server=$executable" "${test_env[@]}" \
      cargo test "${cargo_options[@]}" -p integration "$selector" -- "${test_options[@]}"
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
    echo "$description failed (cargo status $status)" >&2
    exit 1
  fi
  if [[ -n "$expected_refusal" ]]; then
    refused_cases=$((refused_cases + 1))
    report "$description: the old server reported $expected_refusal"
  else
    passed_cases=$((passed_cases + 1))
    report "$description: 1 passed"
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
  fi
}

build_historical 10 'v0.2.1-edge.4^'
build_historical 12 v0.2.1-edge.4
build_historical 13 ':/^feat[(]partitions[)]: stop a deposed primary from overwriting a manifest'
settle_source_segments 10
settle_source_segments 12
use_baseline 10 seed-10
run_case 'Revision 10 seed' "$scratch/10" "$scratch/10/target" "$seed"
test -s "$COMPAT_BASELINE_DATA.json"
run_case 'Revision 10 backup readback' "$scratch/10" "$scratch/10/target" "$readback"
run_case 'Revision 10 to 12 forward readback' "$scratch/12" "$scratch/12/target" "$readback"

use_baseline 12 seed-12
run_case 'Revision 12 seed' "$scratch/12" "$scratch/12/target" "$seed"
test -s "$COMPAT_BASELINE_DATA.json"
run_case 'Revision 12 same-build readback' "$scratch/12" "$scratch/12/target" "$readback"
cmp "$scratch/seed-10/storage-format" "$scratch/seed-12/storage-format"
run_case 'Revision 12 to 10 shared-marker downgrade' "$scratch/10" "$scratch/10/target" "$readback" \
  'recovery snapshot error: snapshot format version 24 is incompatible with this build, which reads version 23'

build_historical 8 v0.2.1-edge.3
use_baseline 8 seed-12
run_case 'Revision 12 to 8 tiered marker refusal and regular-file comparison' "$scratch/12" "$scratch/12/target" "$marker"

candidate_target="$scratch/candidate-target"
build_server "$repo" "$candidate_target"
candidate_version="$("$candidate_target/debug/iggy-server" --version)"
candidate_wire="$(sed -n 's/^pub const REPLICA_WIRE_REVISION: u32 = \([0-9][0-9]*\);$/\1/p' "$repo/core/binary_protocol/src/version.rs")"
test -n "$candidate_wire"
report "Candidate: $candidate_version, replica wire revision $candidate_wire"

export AUDIT_OLD_SERVER="$scratch/10/target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$scratch/10/core/server/config.toml"
export AUDIT_NEW_SERVER="$scratch/12/target/debug/iggy-server"
export AUDIT_NEW_CONFIG="$scratch/12/core/server/config.toml"
run_case 'Authenticated historical replica links' "$repo" "$candidate_target" "$links"
run_case 'Revision 10 to 12 three-voter restart' "$repo" "$candidate_target" "$voters"

launcher="$scratch/old-server"
cat >"$launcher" <<'LAUNCHER'
#!/bin/sh
export IGGY_CONFIG_PATH="$AUDIT_OLD_CONFIG"
exec "$AUDIT_OLD_SERVER" "$@"
LAUNCHER
chmod +x "$launcher"

export AUDIT_OLD_SERVER="$scratch/8/target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$scratch/8/core/server/config.toml"
run_case 'Revision 8 to 12 bound-learner restart' "$repo" "$candidate_target" "$learner"

use_baseline 10 seed-10
run_case 'Revision 10 to candidate forward readback' "$repo" "$candidate_target" "$readback"
run_case 'Read-only storage preflight' "$repo" "$candidate_target" "$preflight"
export AUDIT_NEW_SERVER="$candidate_target/debug/iggy-server"
export AUDIT_NEW_CONFIG="$repo/core/server/config.toml"
run_case 'Revision 8 to candidate bound-learner restart' "$repo" "$candidate_target" "$learner"
run_case 'Revision 8 to candidate checkpointed learner restart' "$repo" "$candidate_target" "$checkpointed_learner"
run_case 'Revision 8 to candidate cancelled and expired grants' "$repo" "$candidate_target" "$refused_grants"
export AUDIT_NEW_SERVER="$scratch/12/target/debug/iggy-server"
export AUDIT_NEW_CONFIG="$scratch/12/core/server/config.toml"
run_case 'Revision 12 origin move with revision 8 shadow' "$repo" "$candidate_target" "$fixed_geo"
run_case 'Revision 8 shadow first adopting a grown revision 12 topic' "$repo" "$candidate_target" "$first_geo"
run_case 'Revision 8 existing shadow staying at its original partition count' "$repo" "$candidate_target" "$existing_geo"
export AUDIT_NEW_SERVER="$candidate_target/debug/iggy-server"
export AUDIT_NEW_CONFIG="$repo/core/server/config.toml"
export AUDIT_OLD_SERVER="$scratch/10/target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$scratch/10/core/server/config.toml"
run_case 'Revision 10 to candidate three-voter restart' "$repo" "$candidate_target" "$voters"

export AUDIT_OLD_SERVER="$scratch/12/target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$scratch/12/core/server/config.toml"
run_case 'Candidate preflight and restart of stopped revision 12 voters' "$repo" "$candidate_target" \
  'cluster::partition_move_storage::given_stopped_revision_12_voters_when_preflighting_should_reopen_all_three_disks'
run_case 'Revision 12 to candidate interrupted partition move' "$repo" "$candidate_target" "$cut"
run_case 'Revision 12 to candidate returning retired disk' "$repo" "$candidate_target" "$retired"
export AUDIT_NEW_SERVER="$AUDIT_OLD_SERVER"
export AUDIT_NEW_CONFIG="$AUDIT_OLD_CONFIG"
run_case 'Revision 12 same-build interrupted partition move' "$repo" "$candidate_target" "$cut"
export AUDIT_OLD_SERVER="$candidate_target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$repo/core/server/config.toml"
run_case 'Candidate shadow follows revision 12 origin growth' "$repo" "$candidate_target" "$growth_geo"

export AUDIT_OLD_SERVER="$scratch/12/target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$scratch/12/core/server/config.toml"
export AUDIT_NEW_SERVER="$candidate_target/debug/iggy-server"
export AUDIT_NEW_CONFIG="$repo/core/server/config.toml"
AUDIT_OLD_REVISION=12 AUDIT_NEW_REVISION="$candidate_wire" \
  run_case 'Authenticated revision 12 and candidate replica links' "$repo" "$candidate_target" "$links"
export AUDIT_OLD_SERVER="$scratch/13/target/debug/iggy-server"
export AUDIT_OLD_CONFIG="$scratch/13/core/server/config.toml"
run_case 'Revision 13 shadow follows candidate origin growth' "$repo" "$candidate_target" "$growth_geo"
run_case 'Candidate origin move with revision 13 shadow' "$repo" "$candidate_target" "$fixed_geo"
run_case 'Revision 13 shadow first adopting a grown candidate topic' "$repo" "$candidate_target" "$first_geo"
AUDIT_OLD_REVISION=13 AUDIT_NEW_REVISION="$candidate_wire" \
  run_case 'Authenticated previous-release and candidate replica links' "$repo" "$candidate_target" "$links"
run_case 'Revision 13 reopens candidate source-level writes' "$repo" "$candidate_target" \
  "$activation::given_candidate_source_level_writes_when_the_previous_build_reopens_should_keep_the_acknowledged_history"
run_case 'Revision 13 refuses the activated candidate snapshot floor' "$repo" "$candidate_target" \
  "$activation::given_an_activated_candidate_checkpoint_when_the_previous_build_reopens_should_refuse_the_snapshot_floor"
for case in \
  given_stale_readiness_from_a_previous_boot_when_a_voter_returns_should_require_its_new_reply \
  given_a_revoked_manager_when_retrying_the_original_activation_should_refuse_status_and_retry \
  given_an_offline_required_voter_when_the_coordinator_dies_before_dispatch_should_cancel \
  given_an_authorized_dispatch_when_the_coordinator_dies_before_receipt_should_refuse_cancellation_and_resume \
  given_a_quiet_partition_with_a_held_barrier_when_the_coordinator_dies_should_keep_partial_crossing \
  given_a_published_activation_when_every_voter_restarts_should_report_completion_to_an_original_retry \
  given_a_published_activation_when_unpublished_wal_tails_are_lost_should_recover_completion; do
  run_case "$case" "$repo" "$candidate_target" "$activation::$case" "" active
done

if [[ $passed_cases != 37 || $refused_cases != 1 ]]; then
  echo "Incomplete scaling compatibility matrix: $passed_cases passed, $refused_cases expected refusals" >&2
  exit 1
fi
report 'Scaling compatibility matrix passed (38 exact test executions, including one expected refusal and twelve replica-link assignments).'
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  echo 'passed' >"$RUNNER_TEMP/scaling-compat-result"
fi
