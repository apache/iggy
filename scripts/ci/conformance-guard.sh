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

# Refuses a change that edits an SDK and also edits an existing conformance
# test or adds to the skip list. A coding agent that ports an SDK change then
# cannot weaken a test in the same pull request. A new test and a shorter skip
# list stay allowed.
#
# Usage: scripts/ci/conformance-guard.sh [base ref]
#   The base defaults to the pull request base in GitHub Actions, and to
#   origin/master otherwise.

set -euo pipefail

BASE="${1:-}"
if [[ -z "$BASE" ]]; then
  if [[ -n "${GITHUB_BASE_REF:-}" ]]; then
    git fetch --no-tags --quiet origin "${GITHUB_BASE_REF}:${GITHUB_BASE_REF}" 2>/dev/null || true
    BASE="$GITHUB_BASE_REF"
  else
    BASE="origin/master"
  fi
fi
FORK_POINT=$(git merge-base "$BASE" HEAD)

# The Gherkin step code inside two SDK trees is test code, not SDK code.
SDK_CHANGES=$(git diff --name-only "$FORK_POINT" HEAD -- core/sdk foreign \
  ':(exclude)foreign/csharp/Iggy_SDK.Tests.BDD' ':(exclude)foreign/node/src/bdd')
if [[ -z "$SDK_CHANGES" ]]; then
  echo "The change edits no SDK, so the conformance tests and the skip list may change."
  exit 0
fi

TEST_EDITS=$(git diff --name-only --diff-filter=MDRT "$FORK_POINT" HEAD -- conformance/tests)
SKIP_ADDITIONS=$(git diff --unified=0 "$FORK_POINT" HEAD -- conformance/skips.toml \
  | grep -E '^\+' | grep -v -E '^\+\+\+ |^\+[[:space:]]*(#.*)?$' || true)

indent() {
  while IFS= read -r line; do
    printf '  %s\n' "$line"
  done <<< "$1"
}

if [[ -z "$TEST_EDITS" && -z "$SKIP_ADDITIONS" ]]; then
  echo "The change edits an SDK and leaves the existing conformance tests and the skip list as they are."
  exit 0
fi

echo "The change edits an SDK and also weakens what the conformance suite asserts."
echo "Move the test or skip-list change to a pull request of its own, which a maintainer reviews."
echo
echo "SDK files:"
indent "$(head -n 20 <<< "$SDK_CHANGES")"
if [[ -n "$TEST_EDITS" ]]; then
  echo "Existing tests that changed:"
  indent "$TEST_EDITS"
fi
if [[ -n "$SKIP_ADDITIONS" ]]; then
  echo "Lines added to conformance/skips.toml:"
  indent "$SKIP_ADDITIONS"
fi
exit 1
