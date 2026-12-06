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

# Generate or remove gitignored kafka-tool wire fixtures for CI.
# Run from the iggy workspace root. KAFKA_MESSAGE_GEN may name an already built
# kafka-message-gen binary to run instead of building one with `cargo run`.

set -euo pipefail

FIXTURES_DIR="gateways/kafka/tools/kafka-tool/kafka_messages"

# API keys requested by api_handler_tests, version_firewall_tests, and server_e2e_tests.
FIXTURE_API_KEYS=(0 1 2 8 9 10 11 12 13 14 15 16 19 20 22 32 33 35 37 42 44 47 60)

usage() {
  echo "Usage: $0 {generate|cleanup}" >&2
  exit 2
}

generate() {
  mkdir -p "$FIXTURES_DIR"
  # --api-key is repeatable (clap ArgAction::Append) - one invocation covers every key instead
  # of one `cargo run` per key, per partition job.
  local api_key_args=()
  for key in "${FIXTURE_API_KEYS[@]}"; do
    api_key_args+=(--api-key "$key")
  done
  local generator=(cargo run --locked -p kafka-message-gen --)
  if [[ -n "${KAFKA_MESSAGE_GEN:-}" ]]; then
    generator=("$KAFKA_MESSAGE_GEN")
  fi
  "${generator[@]}" generate \
    --output "$FIXTURES_DIR" \
    "${api_key_args[@]}"
  echo "Generated wire fixtures under ${FIXTURES_DIR}/"
}

cleanup() {
  rm -rf "$FIXTURES_DIR"
  echo "Removed ${FIXTURES_DIR}/"
}

case "${1:-}" in
  generate) generate ;;
  cleanup) cleanup ;;
  *) usage ;;
esac
