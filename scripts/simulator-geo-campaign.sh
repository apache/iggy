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

# Run `workload-fuzz --geo` for every seed from FIRST to LAST and sort the
# runs into passed, vacuous and failed.
#
# Usage: scripts/simulator-geo-campaign.sh FIRST LAST OUT_DIR [JOBS]
#
# The log of a failed run stays in OUT_DIR as SEED.log. The logs of the other
# runs are removed. OUT_DIR/results.txt has one line per seed, and the script
# prints a summary with the first panic of each failed run. It exits with 1
# when a run failed, or when no run passed: a campaign of vacuous runs
# compared nothing.
#
# Environment:
#   BIN         the workload-fuzz binary (target/fuzz/workload-fuzz)
#   FAULTS      the --faults profile (swarm)
#   TICKS       steps of each run before the faults heal (8000)
#   CLIENTS     clients of each cluster (2)
#   REPLICAS    replicas of each cluster (3)
#   PARTITIONS  partitions of each geo topic (2)
#   REPLAY      when 1, run each seed twice and fail a seed whose two runs
#               report different results, as a run that does not replay its
#               seed (0)

set -euo pipefail

export FAULTS=${FAULTS:-swarm}
export TICKS=${TICKS:-8000}
export CLIENTS=${CLIENTS:-2}
export PARTITIONS=${PARTITIONS:-2}
export REPLAY=${REPLAY:-0}
REPLAY_FIELDS='^geo report'

run_once() {
    "$BIN" --geo --seed "$1" --faults "$FAULTS" --ticks "$TICKS" \
        --clients "$CLIENTS" --replicas "$REPLICAS" \
        --geo-partitions "$PARTITIONS"
}

# shellcheck source=scripts/simulator-campaign.sh
source "$(dirname "$0")/simulator-campaign.sh"
