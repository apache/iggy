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

# Runs the end-to-end tests of the Flink connector: two Iggy servers built from
# this checkout and a Flink cluster from the Apache binary distribution, all as
# processes on this host.
#
# Environment:
#   IGGY_SERVER_BINARY  use this server binary instead of building one
#   FLINK_HOME          use this Flink distribution instead of downloading one
#   IGGY_E2E_JAVA_HOME  the Java that runs Flink, the Gradle test JVM's by default
#   IGGY_E2E_CACHE      where the Flink download goes, ~/.cache/iggy-flink-e2e
#   FLINK_MIRROR        where the tarball comes from, https://dlcdn.apache.org/flink

set -euo pipefail

FLINK_VERSION="2.3.0"
FLINK_ARCHIVE="flink-${FLINK_VERSION}-bin-scala_2.12.tgz"
# The checksum always comes from the Apache archive, whichever mirror served the tarball.
CHECKSUM_URL="https://archive.apache.org/dist/flink/flink-${FLINK_VERSION}/${FLINK_ARCHIVE}.sha512"
FLINK_MIRROR="${FLINK_MIRROR:-https://dlcdn.apache.org/flink}"
FALLBACK_MIRROR="https://archive.apache.org/dist/flink"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JAVA_DIR="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
REPO_ROOT="$(cd "${JAVA_DIR}/../.." && pwd)"
CACHE_DIR="${IGGY_E2E_CACHE:-${HOME}/.cache/iggy-flink-e2e}"

build_server() {
  if [[ -n "${IGGY_SERVER_BINARY:-}" ]]; then
    echo "Using the server binary ${IGGY_SERVER_BINARY}"
    return
  fi
  echo "Building iggy-server (release)"
  (cd "${REPO_ROOT}" && cargo build --release --bin iggy-server)
  IGGY_SERVER_BINARY="${REPO_ROOT}/target/release/iggy-server"
}

download_flink() {
  if [[ -n "${FLINK_HOME:-}" ]]; then
    echo "Using the Flink distribution ${FLINK_HOME}"
    return
  fi
  FLINK_HOME="${CACHE_DIR}/flink-${FLINK_VERSION}"
  if [[ -x "${FLINK_HOME}/bin/flink" ]]; then
    echo "Using the cached Flink ${FLINK_VERSION} in ${FLINK_HOME}"
    return
  fi
  mkdir -p "${CACHE_DIR}"
  local tarball="${CACHE_DIR}/${FLINK_ARCHIVE}"
  echo "Downloading ${FLINK_ARCHIVE}"
  curl -fsSL -o "${tarball}.sha512" "${CHECKSUM_URL}"
  if ! curl -fsSL -o "${tarball}" "${FLINK_MIRROR}/flink-${FLINK_VERSION}/${FLINK_ARCHIVE}"; then
    echo "The mirror has no ${FLINK_ARCHIVE}, downloading it from the Apache archive (slow)"
    curl -fsSL -o "${tarball}" "${FALLBACK_MIRROR}/flink-${FLINK_VERSION}/${FLINK_ARCHIVE}"
  fi
  (cd "${CACHE_DIR}" && sha512sum -c "${FLINK_ARCHIVE}.sha512")
  local staging="${CACHE_DIR}/extract.$$"
  rm -rf "${staging}"
  mkdir -p "${staging}"
  tar -xzf "${tarball}" -C "${staging}"
  mv "${staging}/flink-${FLINK_VERSION}" "${FLINK_HOME}"
  rmdir "${staging}"
}

build_server
download_flink

export IGGY_SERVER_BINARY FLINK_HOME
cd "${JAVA_DIR}"
./gradlew :iggy-connector-library:e2eTest "$@"
