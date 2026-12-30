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

# shellcheck source-path=SCRIPTDIR
source "$(dirname "${BASH_SOURCE[0]}")/lib/init.sh"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Default mode
MODE=""

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --check)
            MODE="check"
            shift
            ;;
        --fix)
            MODE="fix"
            shift
            ;;
        --help|-h)
            echo "Usage: $0 [--check|--fix]"
            echo ""
            echo "Sync Rust version from rust-toolchain.toml to all Dockerfiles"
            echo ""
            echo "Options:"
            echo "  --check    Check if all Dockerfiles have the correct Rust version"
            echo "  --fix      Update all Dockerfiles to use the correct Rust version"
            echo "  --help     Show this help message"
            exit 0
            ;;
        *)
            echo -e "${RED}Error: Unknown option $1${NC}"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# Require mode to be specified
if [ -z "$MODE" ]; then
    echo -e "${RED}Error: Please specify either --check or --fix${NC}"
    echo "Use --help for usage information"
    exit 1
fi

# Get the repository root (two levels up from scripts/ci/)
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

# Extract Rust version from rust-toolchain.toml
RUST_VERSION=$(grep 'channel' rust-toolchain.toml | sed 's/.*"\(.*\)".*/\1/')

if [ -z "$RUST_VERSION" ]; then
    echo -e "${RED}Error: Could not extract Rust version from rust-toolchain.toml${NC}"
    exit 1
fi

# Strip trailing ".0" -> e.g., 1.89.0 -> 1.89 (no change if it doesn't end in .0)
RUST_VERSION_SHORT=$(echo "$RUST_VERSION" | sed -E 's/^([0-9]+)\.([0-9]+)\.0$/\1.\2/')
RUST_IMAGE_VARIANT="slim-trixie"
RUST_IMAGE_PATTERN="FROM[[:space:]]+(.*[^[:alnum:]_])?rust:"
RUST_IMAGE_TAG_PATTERN="(rust:[^-[:space:]]+)"

echo "Rust version from rust-toolchain.toml: ${GREEN}$RUST_VERSION${NC} (using ${GREEN}$RUST_VERSION_SHORT${NC} for Dockerfiles)"
echo ""

# Find all Dockerfiles
DOCKERFILES=$(find . -name "Dockerfile*" -type f | grep -v node_modules | grep -v target | sort)

# Track misaligned files
MISALIGNED_FILES=()
TOTAL_FILES=0
FIXED_FILES=0

for dockerfile in $DOCKERFILES; do
    SOURCE=""
    CURRENT_VERSION=""
    EXPECTED_VERSION=""
    RUST_IMAGE_MISMATCH="false"

    # Two ways a Dockerfile pins the toolchain:
    #   1. `ARG RUST_VERSION=1.96`  (+ `FROM rust:${RUST_VERSION}...`)
    #   2. hardcoded `FROM rust:1.96-slim` / `FROM rust:1.96.0-alpine`
    # Both must stay in sync; a Dockerfile that pins neither is skipped.
    if grep -q "^ARG RUST_VERSION=" "$dockerfile" 2>/dev/null; then
        SOURCE="arg"
        CURRENT_VERSION=$(grep "^ARG RUST_VERSION=" "$dockerfile" | head -1 | sed 's/^ARG RUST_VERSION=//')
        EXPECTED_VERSION="$RUST_VERSION_SHORT"
    elif grep -qE "${RUST_IMAGE_PATTERN}[0-9]" "$dockerfile" 2>/dev/null; then
        SOURCE="from"
        CURRENT_VERSION=$(grep -E "${RUST_IMAGE_PATTERN}[0-9]" "$dockerfile" | head -1 | sed -nE 's/.*rust:([0-9]+\.[0-9]+(\.[0-9]+)?).*/\1/p')
        # Preserve the file's precision: full patch (1.96.0) or short (1.96).
        if [[ "$CURRENT_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
            EXPECTED_VERSION="$RUST_VERSION"
        else
            EXPECTED_VERSION="$RUST_VERSION_SHORT"
        fi
    fi

    # Only the two Zig builders use Alpine. The server's web UI still needs glibc.
    ALPINE_BUILDER_PATTERN='^$'
    case "$dockerfile" in
        ./core/server/Dockerfile|./core/ai/mcp/Dockerfile)
            ALPINE_BUILDER_PATTERN='[[:space:]]rust:\$\{RUST_VERSION\}-alpine\$\{ALPINE_VERSION\} AS rust-alpine$'
            ;;
    esac
    DEBIAN_IMAGES=$(grep -E "$RUST_IMAGE_PATTERN" "$dockerfile" | grep -vE "$ALPINE_BUILDER_PATTERN" || true)
    if [ -z "$SOURCE" ] && [ -z "$DEBIAN_IMAGES" ]; then
        continue
    fi

    TOTAL_FILES=$((TOTAL_FILES + 1))
    STATUS_DETAILS="$CURRENT_VERSION"
    if [ -n "$DEBIAN_IMAGES" ]; then
        STATUS_DETAILS="${STATUS_DETAILS:+$STATUS_DETAILS, }$RUST_IMAGE_VARIANT"
        if grep -qvE -- "-$RUST_IMAGE_VARIANT([[:space:]]|$)" <<< "$DEBIAN_IMAGES"; then
            RUST_IMAGE_MISMATCH="true"
        fi
    fi

    if [ "$MODE" = "check" ]; then
        if { [ -n "$SOURCE" ] && [ "$CURRENT_VERSION" != "$EXPECTED_VERSION" ]; } || [ "$RUST_IMAGE_MISMATCH" = "true" ]; then
            MISALIGNED_FILES+=("$dockerfile")
            MESSAGE=""
            if [ -n "$SOURCE" ] && [ "$CURRENT_VERSION" != "$EXPECTED_VERSION" ]; then
                MESSAGE="Rust version ${RED}$CURRENT_VERSION${NC} (expected: ${GREEN}$EXPECTED_VERSION${NC})"
            fi
            if [ "$RUST_IMAGE_MISMATCH" = "true" ]; then
                if [ -n "$MESSAGE" ]; then
                    MESSAGE="$MESSAGE; "
                fi
                MESSAGE="${MESSAGE}Rust base image must use ${GREEN}$RUST_IMAGE_VARIANT${NC}"
            fi
            echo -e "${RED}✗${NC} $dockerfile: $MESSAGE"
        else
            echo -e "${GREEN}✓${NC} $dockerfile${STATUS_DETAILS:+: $STATUS_DETAILS}"
        fi
    elif [ "$MODE" = "fix" ]; then
        if { [ -n "$SOURCE" ] && [ "$CURRENT_VERSION" != "$EXPECTED_VERSION" ]; } || [ "$RUST_IMAGE_MISMATCH" = "true" ]; then
            if [ -n "$SOURCE" ] && [ "$CURRENT_VERSION" != "$EXPECTED_VERSION" ] && [ "$SOURCE" = "arg" ]; then
                sed -i.bak "s/^ARG RUST_VERSION=.*/ARG RUST_VERSION=$EXPECTED_VERSION/" "$dockerfile"
                rm -f "$dockerfile.bak"
            elif [ -n "$SOURCE" ] && [ "$CURRENT_VERSION" != "$EXPECTED_VERSION" ]; then
                sed -i.bak -E "/${RUST_IMAGE_PATTERN}[0-9]/ s#(rust:)[0-9]+\\.[0-9]+(\\.[0-9]+)?#\\1$EXPECTED_VERSION#g" "$dockerfile"
                rm -f "$dockerfile.bak"
            fi
            if [ "$RUST_IMAGE_MISMATCH" = "true" ]; then
                sed -i.bak -E "
                    /$ALPINE_BUILDER_PATTERN/b
                    /$RUST_IMAGE_PATTERN/ {
                        s#$RUST_IMAGE_TAG_PATTERN-[^[:space:]]+#\\1-$RUST_IMAGE_VARIANT#g
                        /-$RUST_IMAGE_VARIANT([[:space:]]|$)/! s#$RUST_IMAGE_TAG_PATTERN([[:space:]]|$)#\\1-$RUST_IMAGE_VARIANT\\2#g
                    }
                " "$dockerfile"
                rm -f "$dockerfile.bak"
            fi
            FIXED_FILES=$((FIXED_FILES + 1))
            MESSAGE=""
            if [ -n "$SOURCE" ] && [ "$CURRENT_VERSION" != "$EXPECTED_VERSION" ]; then
                MESSAGE="Rust version ${RED}$CURRENT_VERSION${NC} -> ${GREEN}$EXPECTED_VERSION${NC}"
            fi
            if [ "$RUST_IMAGE_MISMATCH" = "true" ]; then
                if [ -n "$MESSAGE" ]; then
                    MESSAGE="$MESSAGE; "
                fi
                MESSAGE="${MESSAGE}Rust base image -> ${GREEN}$RUST_IMAGE_VARIANT${NC}"
            fi
            echo -e "${GREEN}Fixed${NC} $dockerfile: $MESSAGE"
        else
            echo -e "${GREEN}✓${NC} $dockerfile${STATUS_DETAILS:+: already correct ($STATUS_DETAILS)}"
        fi
    fi
done

# ── devcontainer.json ──────────────────────────────────────────────
#
# devcontainer.json's `build.args` key is passed by VS Code as
# `docker build --build-arg` and overrides the default value of
# `ARG RUST_VERSION=1.96` in `.devcontainer/Dockerfile`.  When the key
# is absent the Dockerfile's ARG default wins and no sync is needed.
# When present it must match rust-toolchain.toml, otherwise the
# devcontainer image can silently drift from the pinned toolchain.
DEVCONTAINER_JSON=".devcontainer/devcontainer.json"

check_devcontainer_json() {
    if [ ! -f "$DEVCONTAINER_JSON" ]; then
        return 0
    fi

    local current_version
    current_version=$(jq -r '(.build.args.RUST_VERSION // .build.args.rust_version // "")' "$DEVCONTAINER_JSON" 2>/dev/null || true)
    if [ -z "$current_version" ] || [ "$current_version" = "null" ]; then
        return 0
    fi

    TOTAL_FILES=$((TOTAL_FILES + 1))

    if [ "$MODE" = "check" ]; then
        if [ "$current_version" != "$RUST_VERSION_SHORT" ]; then
            MISALIGNED_FILES+=("$DEVCONTAINER_JSON")
            echo -e "${RED}✗${NC} $DEVCONTAINER_JSON: build.args.RUST_VERSION ${RED}$current_version${NC} (expected: ${GREEN}$RUST_VERSION_SHORT${NC})"
        else
            echo -e "${GREEN}✓${NC} $DEVCONTAINER_JSON: build.args.RUST_VERSION ${GREEN}$RUST_VERSION_SHORT${NC}"
        fi
    elif [ "$MODE" = "fix" ]; then
        if [ "$current_version" != "$RUST_VERSION_SHORT" ]; then
            local tmp_file
            tmp_file=$(mktemp)
            jq --arg v "$RUST_VERSION_SHORT" '.build.args.RUST_VERSION = $v' "$DEVCONTAINER_JSON" > "$tmp_file"
            mv "$tmp_file" "$DEVCONTAINER_JSON"
            FIXED_FILES=$((FIXED_FILES + 1))
            echo -e "${GREEN}Fixed${NC} $DEVCONTAINER_JSON: build.args.RUST_VERSION ${RED}$current_version${NC} -> ${GREEN}$RUST_VERSION_SHORT${NC}"
        else
            echo -e "${GREEN}✓${NC} $DEVCONTAINER_JSON: build.args.RUST_VERSION already correct (${GREEN}$RUST_VERSION_SHORT${NC})"
        fi
    fi
}

check_devcontainer_json

# Bazel's Rust shim profiles must match the LLVM tools from rust-toolchain.toml.
CPP_BAZEL_MODULE="foreign/cpp/MODULE.bazel"
BAZEL_RUST_VERSION=$(sed -n '/rust_host_tools\.host_tools(/,/^)/ s/^[[:space:]]*version = "\([^"]*\)",/\1/p' "$CPP_BAZEL_MODULE")
if [ -z "$BAZEL_RUST_VERSION" ]; then
    echo -e "${RED}Error: Could not extract host_tools version from $CPP_BAZEL_MODULE${NC}"
    exit 1
fi

TOTAL_FILES=$((TOTAL_FILES + 1))
if [ "$BAZEL_RUST_VERSION" = "$RUST_VERSION" ]; then
    echo -e "${GREEN}✓${NC} $CPP_BAZEL_MODULE: host_tools version ${GREEN}$RUST_VERSION${NC}"
elif [ "$MODE" = "check" ]; then
    MISALIGNED_FILES+=("$CPP_BAZEL_MODULE")
    echo -e "${RED}✗${NC} $CPP_BAZEL_MODULE: host_tools version ${RED}$BAZEL_RUST_VERSION${NC} (expected: ${GREEN}$RUST_VERSION${NC})"
else
    sed -i.bak -E "/rust_host_tools\.host_tools\(/,/^\)/ s/(version = \")[^\"]+(\",)/\1$RUST_VERSION\2/" "$CPP_BAZEL_MODULE"
    rm -f "$CPP_BAZEL_MODULE.bak"
    FIXED_FILES=$((FIXED_FILES + 1))
    echo -e "${GREEN}Fixed${NC} $CPP_BAZEL_MODULE: host_tools version ${RED}$BAZEL_RUST_VERSION${NC} -> ${GREEN}$RUST_VERSION${NC}"
fi

echo ""
echo "────────────────────────────────────────────────"

if [ "$MODE" = "check" ]; then
    if [ ${#MISALIGNED_FILES[@]} -eq 0 ]; then
        echo -e "${GREEN}✓ All $TOTAL_FILES files are aligned with Rust version $RUST_VERSION_SHORT${NC}"
        exit 0
    else
        echo -e "${RED}✗ Found ${#MISALIGNED_FILES[@]} misaligned file(s) out of $TOTAL_FILES:${NC}"
        for file in "${MISALIGNED_FILES[@]}"; do
            echo -e "  ${RED}• $file${NC}"
        done
        echo ""
        echo -e "${YELLOW}Run '$0 --fix' to fix these files${NC}"
        exit 1
    fi
elif [ "$MODE" = "fix" ]; then
    if [ $FIXED_FILES -eq 0 ]; then
        echo -e "${GREEN}✓ All $TOTAL_FILES files were already aligned with Rust version $RUST_VERSION_SHORT${NC}"
    else
        echo -e "${GREEN}✓ Fixed $FIXED_FILES out of $TOTAL_FILES files to use Rust version $RUST_VERSION_SHORT${NC}"
    fi
    exit 0
fi
