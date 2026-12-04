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
shopt -s nullglob

# Replay pull request coverage on master. A squash merge usually commits the
# tree that the last Pre-merge run of the pull request tested. The coverage
# baseline then uploads the coverage of that run again instead of testing the
# same tree a second time.
#
# Usage: coverage-replay.sh bundle <dir> <flag> <parts> <complete> <files>
#   Stage one Codecov upload of a pull request run in <dir>: the
#   comma-separated <files> and a manifest. The manifest records the flag, the
#   git tree that the run tested, the number of bundles that hold the coverage
#   of the flag, and whether the run tested all the code that the master
#   baseline tests for the flag.
#
# Usage: coverage-replay.sh plan <out-dir> <gates>
#   Find the pull request merged as GITHUB_SHA and the last successful
#   Pre-merge run of its head. Replay a flag when its gate in the <gates> JSON
#   object is "true" and all its bundles arrived complete from the tree of
#   GITHUB_SHA. Copy the coverage files of each replayed flag to
#   <out-dir>/<flag>/ and append flags=<JSON array> to GITHUB_OUTPUT.
#
# Pull request runs write the bundles, so plan validates every manifest value
# and copies regular files only.

readonly PRE_MERGE_WORKFLOW=pre-merge.yml
# Keep in step with the artifact name in .github/actions/utils/codecov-upload.
readonly BUNDLE_PREFIX=codecov-
readonly MANIFEST=manifest

main() {
  case "${1:-}" in
    bundle) bundle "${@:2}" ;;
    plan) plan "${@:2}" ;;
    *)
      echo "usage: $0 bundle <dir> <flag> <parts> <complete> <files>" >&2
      echo "       $0 plan <out-dir> <gates>" >&2
      exit 2
      ;;
  esac
}

bundle() {
  local dir=$1 flag=$2 parts=$3 complete=$4 files=$5
  local -a paths
  local file index=0
  rm -rf "$dir"
  mkdir -p "$dir"
  IFS=, read -r -a paths <<< "$files"
  for file in "${paths[@]}"; do
    index=$((index + 1))
    if [[ -f "$file" ]]; then
      mkdir "$dir/$index"
      cp "$file" "$dir/$index/"
    else
      echo "::warning::Coverage file $file is missing, so master will not replay the $flag flag"
      complete=false
    fi
  done
  printf 'flag=%s\ntree=%s\nparts=%s\ncomplete=%s\n' \
    "$flag" "$(git rev-parse 'HEAD^{tree}')" "$parts" "$complete" > "$dir/$MANIFEST"
}

plan() {
  local out=$1 gates=$2
  local tree head run bundles bundle fields flag bundle_tree bundle_parts complete
  local file target copied gate reason
  local -A count=() expected=() rejected=()
  local -a replayed=()

  if ! jq -e 'any(.[]; . == "true")' <<< "$gates" > /dev/null; then
    skip "No coverage gate is open"
  fi
  tree=$(git rev-parse "$GITHUB_SHA^{tree}")
  head=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA/pulls" |
    jq -r --arg sha "$GITHUB_SHA" 'map(select(.merge_commit_sha == $sha)) | first | .head.sha // empty')
  [[ -n "$head" ]] || skip "No pull request was merged as $GITHUB_SHA"
  run=$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/$PRE_MERGE_WORKFLOW/runs?event=pull_request&status=success&head_sha=$head&per_page=1" \
    --jq '.workflow_runs[0].id // empty')
  [[ -n "$run" ]] || skip "No successful Pre-merge run tested pull request head $head"
  bundles=$(mktemp -d)
  gh run download "$run" --repo "$GITHUB_REPOSITORY" --pattern "$BUNDLE_PREFIX*" --dir "$bundles" ||
    skip "Pre-merge run $run has no coverage bundles"

  for bundle in "$bundles/$BUNDLE_PREFIX"*/; do
    bundle=${bundle%/}
    if ! fields=$(read_manifest "$bundle/$MANIFEST"); then
      echo "::warning::Ignoring bundle ${bundle##*/}: its manifest is not valid"
      continue
    fi
    read -r flag bundle_tree bundle_parts complete <<< "$fields"
    count[$flag]=$((${count[$flag]:-0} + 1))
    if [[ "${expected[$flag]:-$bundle_parts}" != "$bundle_parts" ]]; then
      rejected[$flag]="its bundles disagree on the number of parts"
    fi
    expected[$flag]=$bundle_parts
    if [[ "$bundle_tree" != "$tree" ]]; then
      rejected[$flag]="bundle ${bundle##*/} tested tree $bundle_tree, not $tree"
    elif [[ "$complete" != true ]]; then
      rejected[$flag]="bundle ${bundle##*/} did not test all the code"
    fi
    copied=0
    while IFS= read -r -d '' file; do
      target="$out/$flag/${file#"$bundles"/}"
      mkdir -p "${target%/*}"
      cp "$file" "$target"
      copied=$((copied + 1))
    done < <(find "$bundle" -mindepth 2 -maxdepth 2 -type f -print0)
    if ((copied == 0)); then
      rejected[$flag]="bundle ${bundle##*/} has no coverage files"
    fi
  done

  for flag in $(printf '%s\n' "${!count[@]}" | sort); do
    if ! gate=$(gate_of "$flag"); then
      reason="no coverage baseline gate covers it"
    elif [[ "$(jq -r --arg gate "$gate" '.[$gate]' <<< "$gates")" != true ]]; then
      rm -rf "${out:?}/$flag"
      continue
    elif [[ -n "${rejected[$flag]:-}" ]]; then
      reason=${rejected[$flag]}
    elif [[ "${count[$flag]}" != "${expected[$flag]}" ]]; then
      reason="${count[$flag]} of its ${expected[$flag]} bundles arrived"
    else
      replayed+=("$flag")
      continue
    fi
    echo "::notice::Not replaying $flag: $reason"
    rm -rf "${out:?}/$flag"
  done
  echo "flags=$(jq -nc '$ARGS.positional' --args "${replayed[@]}")" >> "$GITHUB_OUTPUT"
  echo "Replaying [${replayed[*]}] from Pre-merge run $run"
}

# Ends the plan without a replay, so every gated coverage job runs.
skip() {
  echo "::notice::$1. Every gated coverage job runs."
  echo 'flags=[]' >> "$GITHUB_OUTPUT"
  exit 0
}

# Prints the manifest values as "flag tree parts complete". Fails on an
# unknown, repeated, missing or malformed key.
read_manifest() {
  local -A manifest=()
  local key value
  [[ -f "$1" && ! -L "$1" ]] || return 1
  while IFS='=' read -r key value; do
    case "$key" in
      flag | tree | parts | complete) [[ -z "${manifest[$key]+set}" ]] || return 1 ;;
      *) return 1 ;;
    esac
    manifest[$key]=$value
  done < "$1"
  [[ "${manifest[flag]:-}" =~ ^[a-z][a-z0-9-]*$ &&
    "${manifest[tree]:-}" =~ ^[0-9a-f]{40}$ &&
    "${manifest[parts]:-}" =~ ^[1-9][0-9]?$ &&
    "${manifest[complete]:-}" =~ ^(true|false)$ ]] || return 1
  echo "${manifest[flag]} ${manifest[tree]} ${manifest[parts]} ${manifest[complete]}"
}

# Prints the gate of scripts/ci/coverage-baseline-affected.sh whose master
# jobs upload the flag.
gate_of() {
  case "$1" in
    rust | rust-bdd) echo rust ;;
    node | node-e2e) echo node ;;
    java | csharp | python | php | go | cpp) echo "$1" ;;
    *) return 1 ;;
  esac
}

main "$@"
