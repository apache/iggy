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

# Refuses a change that edits an SDK and also edits what judges it: an existing
# conformance test file, the skip list (an added entry), the orchestrator, the
# run script, the conformance CI action or this guard. A coding agent that
# ports an SDK change then cannot weaken the suite in the same pull request.
# The Rust agent in core/conformance/src/agent stays editable, because it moves
# with the Rust SDK. A new test file and a shorter skip list stay allowed. A
# test added to an existing file, and the skip-list entries of a new test, land
# in a pull request of their own before the SDK change.
#
# Usage: scripts/ci/conformance-guard.sh [base ref]
#   The base defaults to the commit under the pull request in GitHub Actions,
#   and to origin/master otherwise. In a local stack, name the branch below.

set -euo pipefail

BASE="${1:-}"
if [[ -z "$BASE" ]]; then
  # HEAD of a pull_request run is the merge commit that GitHub built. Its first
  # parent is the tip of the base branch, or in a stack the layer below.
  # GITHUB_BASE_REF names the branch under the whole stack, so it would blame
  # each layer for the layers below. Two parents required, because the first
  # parent of a branch tip would hide the earlier commits of the branch.
  if [[ "${GITHUB_REF:-}" =~ ^refs/pull/[0-9]+/merge$ ]] \
    && git rev-parse --verify --quiet "HEAD^2" >/dev/null; then
    BASE="HEAD^1"
  else
    BASE="origin/master"
  fi
fi
FORK_POINT=$(git merge-base "$BASE" HEAD)

# The SDKs, with the types and the wire format that the Rust SDK shares. The
# Gherkin step code inside two SDK trees is test code, not SDK code.
SDK_CHANGES=$(git diff --name-only "$FORK_POINT" HEAD -- core/sdk core/common core/binary_protocol \
  foreign ':(exclude)foreign/csharp/Iggy_SDK.Tests.BDD' ':(exclude)foreign/node/src/bdd')
if [[ -z "$SDK_CHANGES" ]]; then
  echo "The change edits no SDK, so the conformance suite may change."
  exit 0
fi

TEST_EDITS=$(git diff --name-only --diff-filter=MDRT "$FORK_POINT" HEAD -- conformance/tests)
JUDGE_EDITS=$(git diff --name-only "$FORK_POINT" HEAD -- core/conformance \
  ':(exclude)core/conformance/src/agent' scripts/run-conformance-tests.sh \
  scripts/ci/conformance-guard.sh .github/actions/conformance)
SKIP_ADDITIONS=$(git diff --unified=0 "$FORK_POINT" HEAD -- conformance/skips.toml \
  | grep -E '^\+' | grep -v -E '^\+\+\+ |^\+[[:space:]]*(#.*)?$' || true)

indent() {
  while IFS= read -r line; do
    printf '  %s\n' "$line"
  done <<< "$1"
}

if [[ -z "$TEST_EDITS" && -z "$JUDGE_EDITS" && -z "$SKIP_ADDITIONS" ]]; then
  echo "The change edits an SDK and leaves the conformance tests, the skip list and the judge as they are."
  exit 0
fi

echo "The change edits an SDK and also edits what the conformance suite asserts or how it judges."
echo "Land the test, skip-list or orchestrator change first, in a pull request of its own that a"
echo "maintainer reviews. A new test file can come with the SDK change."
echo
echo "SDK files:"
indent "$(head -n 20 <<< "$SDK_CHANGES")"
if [[ -n "$TEST_EDITS" ]]; then
  echo "Existing test files that changed:"
  indent "$TEST_EDITS"
fi
if [[ -n "$JUDGE_EDITS" ]]; then
  echo "Orchestrator, run script, CI action or guard files that changed:"
  indent "$JUDGE_EDITS"
fi
if [[ -n "$SKIP_ADDITIONS" ]]; then
  echo "Lines added to conformance/skips.toml:"
  indent "$SKIP_ADDITIONS"
fi
exit 1
