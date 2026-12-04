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
# In a stack, an SDK change counts for its own layer and for each layer above it.
# CI tests a layer in the middle only together with the layers above it, where a
# new skip-list entry would hide the test that the SDK change breaks.
#
# Usage: scripts/ci/conformance-guard.sh [base ref]
#   The base defaults to the commit under the pull request in GitHub Actions,
#   and to origin/master otherwise. In a local stack, name the branch below.

set -euo pipefail

BASE="${1:-}"
if [[ -z "$BASE" ]]; then
  # HEAD of a pull_request run is the merge commit that GitHub built. Its first
  # parent is the tip of the base branch, or in a stack the layer below. Two
  # parents required, because the first parent of a branch tip would hide the
  # earlier commits of the branch.
  if [[ "${GITHUB_REF:-}" =~ ^refs/pull/[0-9]+/merge$ ]] \
    && git rev-parse --verify --quiet "HEAD^2" >/dev/null; then
    BASE="HEAD^1"
  else
    BASE="origin/master"
  fi
fi
LAYER_BASE=$(git merge-base "$BASE" HEAD)
# In every layer of a stack, GITHUB_BASE_REF names the branch under the whole
# stack. Without a stack, this commit is the same as LAYER_BASE.
STACK_BASE=$(git merge-base "origin/${GITHUB_BASE_REF:-master}" HEAD)

# The SDKs, with the types and the wire format that the Rust SDK shares. Their
# test directories hold no SDK code.
SDK_PATHS=(
  core/sdk core/common core/binary_protocol foreign
  ':(exclude,glob)core/*/tests/**'
  ':(exclude,glob)foreign/*/[Tt]ests/**'
  ':(exclude,glob)foreign/csharp/*Tests*/**'
  ':(exclude,glob)foreign/java/**/src/test/**'
  ':(exclude)foreign/node/src/bdd'
  ':(exclude)foreign/node/src/e2e'
)
SDK_CHANGES=$(git diff --name-only "$STACK_BASE" HEAD -- "${SDK_PATHS[@]}")
if [[ -z "$SDK_CHANGES" ]]; then
  echo "No SDK changed here or in a layer below, so the conformance suite may change."
  exit 0
fi

TEST_EDITS=$(git diff --name-only --diff-filter=MDRT "$LAYER_BASE" HEAD -- conformance/tests)
JUDGE_EDITS=$(git diff --name-only "$LAYER_BASE" HEAD -- core/conformance \
  ':(exclude)core/conformance/src/agent' scripts/run-conformance-tests.sh \
  scripts/ci/conformance-guard.sh .github/actions/conformance)
SKIP_ADDITIONS=$(git diff --unified=0 "$LAYER_BASE" HEAD -- conformance/skips.toml \
  | grep -E '^\+' | grep -v -E '^\+\+\+ |^\+[[:space:]]*(#.*)?$' || true)

indent() {
  while IFS= read -r line; do
    printf '  %s\n' "$line"
  done <<< "$1"
}

if [[ -z "$TEST_EDITS" && -z "$JUDGE_EDITS" && -z "$SKIP_ADDITIONS" ]]; then
  echo "The change leaves the conformance tests, the skip list and the judge as they are."
  exit 0
fi

echo "The change edits what the conformance suite asserts or how it judges. It also edits an SDK, or a"
echo "layer below it in the stack does. Land the test, skip-list or orchestrator change first, in a pull"
echo "request of its own that a maintainer reviews. In a stack, put it below the SDK change. A new test"
echo "file can come with the SDK change."
echo
echo "SDK files that changed here or in a layer below:"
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
