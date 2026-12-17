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

temp=$(mktemp -d)
trap 'rm -rf "$temp"' EXIT
export GIT_ALLOW_PROTOCOL=file
export GIT_AUTHOR_NAME=Test GIT_AUTHOR_EMAIL=test@example.org
export GIT_COMMITTER_NAME=$GIT_AUTHOR_NAME GIT_COMMITTER_EMAIL=$GIT_AUTHOR_EMAIL

workflow="$PWD/.github/sdk-mirror.yml"
publish="$PWD/.github/swift-publish.yml"
yq -er '.jobs.mirror.steps[] | select(.id == "refs") | .run' "$workflow" > "$temp/refs.sh"
yq -er '.jobs.mirror.steps[] | select(.name == "Mirror SDK commits and release tags") | .run' "$workflow" > "$temp/mirror.sh"
yq -er '.jobs.verify.steps[] | select(.name == "Check approved source") | .run' "$publish" > "$temp/verify.sh"
git init -q -b master "$temp/iggy"
cd "$temp/iggy"
git config uploadpack.allowFilter true
git commit -qm initial --allow-empty
start=$(git rev-parse HEAD)

sync_sdk() (
    local sdk=$1 checkout
    export GITHUB_REPOSITORY="apache/iggy-$sdk-sdk"
    checkout=$(mktemp -d "$temp/run.XXXXXX")
    git clone -q "$temp/$sdk.git" "$checkout"
    cd "$checkout"
    git config url."file://$temp/iggy".insteadOf https://github.com/apache/iggy.git
    RUNNER_TEMP="$checkout" GITHUB_OUTPUT="$temp/$sdk.keys" bash -eo pipefail "$temp/refs.sh"
    bash "$temp/mirror.sh"
)

for sdk in php swift; do
    (
        git init -q -b main "$temp/$sdk"
        cd "$temp/$sdk"
        mkdir -p .github/workflows
        printf 'github:\n  description: "%s SDK mirror"\n' "$sdk" > .asf.yaml
        git add .asf.yaml
        git commit -qm "Initial snapshot" -m "Iggy-Commit: $start"
        cp "$workflow" .github/workflows/mirror.yml
        if [[ "$sdk" == swift ]]; then
            cp "$publish" .github/workflows/publish.yml
        fi
        git add .
        git commit -qm "Install workflows"
        git clone -q --bare . "$temp/$sdk.git"
    )
done

mkdir -p foreign/php foreign/swift/Sources/Iggy
cat > foreign/php/Cargo.toml <<'EOF'
[package]
version = "1.2.3"
[dependencies]
iggy = { path = "../../core/sdk" }
iggy_common = { path = "../../core/common" }
iggy_binary_protocol = { path = "../../core/binary_protocol" }
EOF
echo 'public static let sdkVersion = "1.2.3-edge.1"' > foreign/swift/Sources/Iggy/Iggy.swift
for file in Package.swift Package.resolved LICENSE NOTICE; do
    echo original > "foreign/swift/$file"
done
touch foreign/php/obsolete unrelated
git add .
git commit -qm "SDK changes"
swift_source=$(git rev-parse HEAD)
git tag swift-sdk-9.9.9
git tag php-sdk-1.2.3-edge.1
git tag v1.2.3
git commit -qm "Core-only release commit" --allow-empty
php_source=$(git rev-parse HEAD)
git tag -a php-sdk-1.2.3 -m release
git rm -q foreign/php/obsolete
echo changed > foreign/swift/Package.swift
git commit -qam "Advance both SDKs"
latest=$(git rev-parse HEAD)

for sdk in php swift; do
    sync_sdk "$sdk"
    (
        cd "$temp/$sdk.git"
        [[ $(git rev-list --count main) == 4 ]]
        [[ $(git log -1 --format='%(trailers:key=Iggy-Commit,valueonly)' main) == "$latest" ]]
        git show main:.asf.yaml | cmp - "$temp/$sdk/.asf.yaml"
        git show main:.github/workflows/mirror.yml | cmp - "$workflow"
        if git cat-file -e main:unrelated 2>/dev/null || git cat-file -e main:foreign 2>/dev/null; then
            echo "Unexpected monorepo content in $sdk mirror" >&2
            exit 1
        fi
        if [[ "$sdk" == php ]]; then
            [[ $(git tag) == v1.2.3 ]]
            [[ $(git show v1.2.3:Cargo.toml | grep -c "rev = \"$php_source\"") == 3 ]]
            [[ $(git show main:Cargo.toml | grep -c "rev = \"$latest\"") == 3 ]]
            git cat-file -e v1.2.3:obsolete
            [[ -z $(git ls-tree main obsolete) ]]
        else
            [[ $(git tag) == v1.2.3-edge.1 ]]
            git show main:.github/workflows/publish.yml | cmp - "$publish"
            [[ $(git rev-parse v1.2.3-edge.1:Package.swift) == $(git --git-dir="$temp/iggy/.git" rev-parse "$swift_source:foreign/swift/Package.swift") ]]
            [[ $(git show main:Package.swift) == changed ]]
        fi
        git show-ref > "$temp/$sdk.refs"
    )
    sync_sdk "$sdk"
    git --git-dir="$temp/$sdk.git" show-ref | diff "$temp/$sdk.refs" -
    [[ $(sort -u "$temp/$sdk.keys" | wc -l) == 2 ]]
done

git tag -f php-sdk-1.2.3 "$latest"
sync_sdk php > "$temp/conflict" 2>&1
grep -q '::warning::.*refs/tags/v1.2.3' "$temp/conflict"
[[ $(sort -u "$temp/php.keys" | wc -l) == 3 ]]
git --git-dir="$temp/php.git" show-ref | diff "$temp/php.refs" -

sed 's/^version = .*/version = "1.2.4"/' foreign/php/Cargo.toml > "$temp/next.toml"
mv "$temp/next.toml" foreign/php/Cargo.toml
git commit -qam 'Release the PHP correction while the old tag still conflicts'
git tag php-sdk-1.2.4
sync_sdk php
(
    cd "$temp/php.git"
    [[ $(git rev-parse v1.2.3) == $(awk '$2 == "refs/tags/v1.2.3" {print $1}' "$temp/php.refs") ]]
    [[ $(git rev-parse v1.2.4) == $(git rev-parse main) ]]
    git grep -q '^version = "1\.2\.4"$' main -- Cargo.toml
)

echo 'public static let sdkVersion = "1.2.3"' > foreign/swift/Sources/Iggy/Iggy.swift
git commit -qam 'Prepare the Swift vote'
stable=$(git rev-parse HEAD)
git commit -qm 'Approved source archive' --allow-empty
approved=$(git rev-parse HEAD)
git tag -a approved -m 'Approved source archive'
echo 'public static let sdkVersion = "1.02.4-edge.01"' > foreign/swift/Sources/Iggy/Iggy.swift
git commit -qam 'Malformed Swift version'
echo 'public static let sdkVersion = "1.2.4-edge.1"' > foreign/swift/Sources/Iggy/Iggy.swift
git commit -qam 'Next Swift snapshot'
sync_sdk swift
swift_git="$temp/swift.git"
[[ $(git --git-dir="$swift_git" tag) == $'v1.2.3-edge.1\nv1.2.4-edge.1' ]]
main=$(git --git-dir="$swift_git" rev-parse main)

git clone -q . "$temp/verify"
(
    cd "$temp/verify"
    if COMMIT=$(git rev-parse refs/tags/approved) VERSION=1.2.3 bash "$temp/verify.sh" > "$temp/rejected" 2>&1; then
        echo "Unexpectedly accepted a tag object as the approved commit" >&2
        exit 1
    fi
    grep -q 'Provide a full commit SHA' "$temp/rejected"
    for version in 1.2.3-edge.1 1.2.4; do
        if COMMIT="$swift_source" VERSION="$version" bash "$temp/verify.sh" > "$temp/rejected" 2>&1; then
            echo "Unexpectedly accepted Swift version $version" >&2
            exit 1
        fi
    done
    COMMIT="$approved" VERSION=1.2.3 bash "$temp/verify.sh"
)

APPROVED_COMMIT="$approved" APPROVED_VERSION=1.2.3 sync_sdk swift
[[ $(git --git-dir="$swift_git" rev-parse main) == "$main" ]]
[[ $(git --git-dir="$swift_git" log -1 --format='%(trailers:key=Iggy-Commit,valueonly)' v1.2.3) == "$approved" ]]
git --git-dir="$swift_git" show-ref > "$temp/swift.refs"
APPROVED_COMMIT="$approved" APPROVED_VERSION=1.2.3 sync_sdk swift
for version in 1.2.3 2.0.0; do
    if APPROVED_COMMIT="$stable" APPROVED_VERSION="$version" sync_sdk swift > "$temp/rejected" 2>&1; then
        echo "Unexpectedly accepted a conflicting Swift release $version" >&2
        exit 1
    fi
    if [[ "$version" == 1.2.3 ]]; then
        grep -q 'Refusing to move refs/tags/v1.2.3' "$temp/rejected"
    else
        grep -q 'declares 1.2.3, expected 2.0.0' "$temp/rejected"
    fi
done
git --git-dir="$swift_git" show-ref | diff "$temp/swift.refs" -
