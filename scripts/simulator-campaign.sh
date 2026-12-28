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

# Sourced by the simulator campaigns after they define run_once and REPLAY_FIELDS.
set -euo pipefail

if [[ $# -lt 3 || $# -gt 4 ]]; then
    echo "usage: $0 FIRST LAST OUT_DIR [JOBS]" >&2
    exit 2
fi

FIRST=$1
LAST=$2
OUT_DIR=$3
JOBS=${4:-$(nproc)}

export BIN=${BIN:-target/fuzz/workload-fuzz}
export REPLICAS=${REPLICAS:-3}
export REPLAY=${REPLAY:-0}
export OUT_DIR REPLAY_FIELDS
export -f run_once

if [[ ! -x $BIN ]]; then
    echo "no workload-fuzz binary at $BIN; build it with" >&2
    echo "  cargo build --profile fuzz -p simulator --bin workload-fuzz" >&2
    exit 2
fi
mkdir -p "$OUT_DIR"

run_seed() {
    local seed=$1
    local log="$OUT_DIR/$seed.log"
    local code=0
    run_once "$seed" >"$log" 2>&1 || code=$?
    if [[ $code -eq 0 && $REPLAY -eq 1 ]]; then
        local replay_log="$OUT_DIR/$seed.replay.log"
        if ! run_once "$seed" >"$replay_log" 2>&1 ||
            ! grep -Eq "$REPLAY_FIELDS" "$log" ||
            ! cmp -s <(grep -E "$REPLAY_FIELDS" "$log") <(grep -E "$REPLAY_FIELDS" "$replay_log"); then
            echo "$seed FAIL replay"
            return
        fi
        rm -f "$replay_log"
    fi
    case $code in
        0)
            echo "$seed PASS"
            rm -f "$log"
            ;;
        3)
            echo "$seed VACUOUS"
            rm -f "$log"
            ;;
        *)
            echo "$seed FAIL $code"
            ;;
    esac
}
export -f run_seed

# The child shell expands "$1", which is the seed that xargs hands it.
# shellcheck disable=SC2016
seq "$FIRST" "$LAST" |
    xargs -P "$JOBS" -I{} bash -c 'run_seed "$1"' _ {} |
    sort -n >"$OUT_DIR/results.txt"

passed=$(grep -c ' PASS$' "$OUT_DIR/results.txt" || true)
vacuous=$(grep -c ' VACUOUS$' "$OUT_DIR/results.txt" || true)
failed=$(grep -c ' FAIL ' "$OUT_DIR/results.txt" || true)
echo "seeds $FIRST..$LAST: $passed passed, $vacuous vacuous, $failed failed"

while read -r seed _ code; do
    if [[ $code == replay ]]; then
        reason="two runs of the seed reported different results"
    else
        reason=$(grep -m1 -A1 'panicked at' "$OUT_DIR/$seed.log" | tail -n1 || true)
    fi
    echo "  seed $seed ($code): $reason"
done < <(grep ' FAIL ' "$OUT_DIR/results.txt" || true)

if [[ $passed -eq 0 ]]; then
    echo "no seed passed, so the campaign compared nothing" >&2
    exit 1
fi
[[ $failed -eq 0 ]]
