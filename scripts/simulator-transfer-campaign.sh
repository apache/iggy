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

# Usage: scripts/simulator-transfer-campaign.sh FIRST LAST OUT_DIR [JOBS]
# A passing seed installed nonempty state on PLANE (partition or metadata)
# and checked convergence. Metadata runs use two shards per replica.
# A vacuous seed did not exercise the requested faults or coverage floors.
# The shared runner keeps results.txt and failed seeds' logs in OUT_DIR.
# BIN defaults to target/fuzz/workload-fuzz. REPLAY=0 skips the second run.

set -euo pipefail

export FAULTS=${FAULTS:-none}
export TICKS=${TICKS:-2000}
export CLIENTS=${CLIENTS:-1}
export CRASH_PROB=${CRASH_PROB:-0.002}
export RESTART_PROB=${RESTART_PROB:-0.05}
export PARTITION_LOSS_PROB=${PARTITION_LOSS_PROB:-1}
export METADATA_LOSS_PROB=${METADATA_LOSS_PROB:-1}
export REPLAY=${REPLAY:-1}
export PLANE=${PLANE:-partition}
REPLAY_FIELDS='^(coverage:|quiesced and converged|transfers:|commands delivered:|executor schedule:)'
if [[ $PLANE != partition && $PLANE != metadata ]]; then
    echo "PLANE must be partition or metadata" >&2
    exit 2
fi

run_once() {
    local options state code=0
    if [[ $PLANE == metadata ]]; then
        state=$(mktemp -d -- "$OUT_DIR/$1.XXXXXXXX") || return 2
        options=(--shards-per-replica 2 --journal-slots 80 --data-dir "$state/checkpoints"
            --metadata-loss-prob "$METADATA_LOSS_PROB" --min-metadata-transfers-installed 1)
    else
        options=(--partition-loss-prob "$PARTITION_LOSS_PROB" --messages-required-to-save 1
            --evicted-ring-capacity 1 --segment-size 64KiB --min-transfers-installed 1)
    fi
    "$BIN" --seed "$1" --ticks "$TICKS" --replicas "$REPLICAS" --clients "$CLIENTS" \
        --plane "$PLANE" --faults "$FAULTS" \
        --crash-prob "$CRASH_PROB" --restart-prob "$RESTART_PROB" \
        --heal-before-quiesce --require-faults "${options[@]}" || code=$?
    if [[ $PLANE == metadata && ($code == 0 || $code == 3) ]]; then
        rm -rf -- "$state"
    fi
    return "$code"
}

# shellcheck source=scripts/simulator-campaign.sh
source "$(dirname "$0")/simulator-campaign.sh"
