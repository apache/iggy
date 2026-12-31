#!/bin/sh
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

# Renders the nginx server block with PORT, and writes the UI's runtime
# config from PUBLIC_IGGY_API_URL, which the Helm chart sets. Unset or empty
# leaves the UI calling its own origin. PUBLIC_IGGY_METRICS_PATH and
# PUBLIC_IGGY_METRICS_ENABLED mirror the [http.metrics] section of the server
# and default to its defaults. Both files go under /tmp, which nginx already
# needs writable for its pid file, so the root filesystem can be read-only.

set -eu

dir=/tmp/iggy-web-ui
mkdir -p "$dir"

# Only PORT is substituted, so nginx variables such as $uri stay as they are.
# shellcheck disable=SC2016
envsubst '${PORT}' < /etc/iggy-web-ui/server.conf.template > "$dir/server.conf"
# nginx refuses to start on an IPv6 listen where the kernel has IPv6
# disabled.
if [ ! -f /proc/net/if_inet6 ]; then
  sed -i '/listen \[::\]/d' "$dir/server.conf"
  echo "iggy-web-ui: IPv6 is not available, listening on IPv4 only"
fi

# URLs and paths only need backslashes and quotes escaped to sit in a JSON
# string.
json_escape() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

api_url="${PUBLIC_IGGY_API_URL:-}"
metrics_path="${PUBLIC_IGGY_METRICS_PATH:-/metrics}"
metrics_enabled="${PUBLIC_IGGY_METRICS_ENABLED:-true}"
case "$metrics_enabled" in
  true | false) ;;
  *)
    echo "iggy-web-ui: PUBLIC_IGGY_METRICS_ENABLED must be true or false, got '$metrics_enabled'" >&2
    exit 1
    ;;
esac
case "$metrics_path" in
  /*) ;;
  *)
    echo "iggy-web-ui: PUBLIC_IGGY_METRICS_PATH must start with '/', got '$metrics_path'" >&2
    exit 1
    ;;
esac
printf '{"api_url":"%s","metrics_enabled":%s,"metrics_path":"%s"}\n' \
  "$(json_escape "$api_url")" "$metrics_enabled" "$(json_escape "$metrics_path")" \
  > "$dir/config.json"
echo "iggy-web-ui: API URL is ${api_url:-the serving origin}"
