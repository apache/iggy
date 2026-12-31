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

usage() {
  cat <<'EOF'
Usage: scripts/ci/test-helm.sh <validate|smoke|cleanup-smoke|collect-smoke-diagnostics> [--cleanup]

Commands:
  validate                  Run Helm lint and render validation scenarios.
  smoke                     Run the Helm runtime smoke scenario against the current Kubernetes context.
  cleanup-smoke             Remove the Helm smoke release namespace and any failed-install leftovers.
  collect-smoke-diagnostics Collect diagnostics for the Helm smoke namespace.

Notes:
  - validate requires Helm, Python 3 and PyYAML.
  - smoke requires helm, kubectl, curl, openssl, docker, and kind, plus the kind cluster HELM_SMOKE_KIND_NAME with Gateway API CRDs and Envoy Gateway installed (scripts/ci/setup-helm-smoke-cluster.sh).
  - smoke builds the Kafka gateway image from this checkout and loads it into kind. Set HELM_SMOKE_KAFKA_GATEWAY_IMAGE=name:tag to load that local image instead.
  - smoke builds the server and CLI from this checkout. Set HELM_SMOKE_SERVER_IMAGE=name:tag to load that local image instead.
  - the gateways use a separate server with the same image. Set HELM_SMOKE_KAFKA_GATEWAY_IGGY_TAG to test a specific published apache/iggy tag.
  - pass --cleanup with smoke to remove the Helm smoke namespace after a successful run.
  - cleanup-smoke requires kubectl and optionally helm.
  - collect-smoke-diagnostics is best-effort and does not fail on missing resources.
EOF
}

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

CHART_DIR="${CHART_DIR:-helm/charts/iggy}"
KAFKA_GATEWAY_CHART_DIR="${KAFKA_GATEWAY_CHART_DIR:-helm/charts/iggy-kafka-gateway}"
HELM_RENDER_DIR="${HELM_RENDER_DIR:-/tmp/helm-render}"
HELM_SMOKE_NAMESPACE="${HELM_SMOKE_NAMESPACE:-iggy-smoke}"
HELM_SMOKE_RELEASE="${HELM_SMOKE_RELEASE:-iggy-smoke}"
HELM_SMOKE_REPORT_DIR="${HELM_SMOKE_REPORT_DIR:-reports/helm-smoke}"
HELM_SMOKE_SERVER_HOST="${HELM_SMOKE_SERVER_HOST:-server.iggy.local}"
HELM_SMOKE_UI_HOST="${HELM_SMOKE_UI_HOST:-ui.iggy.local}"
HELM_SMOKE_TIMEOUT="${HELM_SMOKE_TIMEOUT:-5m}"
HELM_SMOKE_GATEWAY_NAMESPACE="${HELM_SMOKE_GATEWAY_NAMESPACE:-envoy-gateway-system}"
HELM_SMOKE_GATEWAY_NAME="${HELM_SMOKE_GATEWAY_NAME:-iggy-smoke-gateway}"
HELM_SMOKE_GATEWAY_PF_PORT="${HELM_SMOKE_GATEWAY_PF_PORT:-8080}"
HELM_SMOKE_KIND_NAME="${HELM_SMOKE_KIND_NAME:-iggy-helm-smoke}"
HELM_SMOKE_SERVER_CPU_ALLOCATION="${HELM_SMOKE_SERVER_CPU_ALLOCATION:-1}"
HELM_SMOKE_SERVER_IMAGE="${HELM_SMOKE_SERVER_IMAGE:-}"
# Named after the chart, so its Service links would match the gateway's IGGY_KAFKA_ env prefix.
HELM_SMOKE_KAFKA_GATEWAY_RELEASE="${HELM_SMOKE_KAFKA_GATEWAY_RELEASE:-iggy-kafka-gateway}"
HELM_SMOKE_KAFKA_GATEWAY_IMAGE="${HELM_SMOKE_KAFKA_GATEWAY_IMAGE:-}"
# Two or more run the coordinator log.
HELM_SMOKE_KAFKA_GATEWAY_REPLICAS="${HELM_SMOKE_KAFKA_GATEWAY_REPLICAS:-2}"
HELM_SMOKE_KAFKA_GATEWAY_PF_PORT="${HELM_SMOKE_KAFKA_GATEWAY_PF_PORT:-19096}"
HELM_SMOKE_KAFKA_GATEWAY_IGGY_RELEASE="${HELM_SMOKE_KAFKA_GATEWAY_IGGY_RELEASE:-${HELM_SMOKE_RELEASE}-kafka}"
# Must speak the protocol of the SDK in this checkout.
HELM_SMOKE_KAFKA_GATEWAY_IGGY_TAG="${HELM_SMOKE_KAFKA_GATEWAY_IGGY_TAG:-}"
# A well-formed 32-byte AES-256-GCM key, base64 encoded. Render-only: it never
# reaches a running server.
HELM_TEST_ENCRYPTION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
HELM_TEST_PREVIOUS_ENCRYPTION_KEY="ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8="
HELM_TEST_OLDER_ENCRYPTION_KEY="QEFCQ0RFRkdISUpLTE1OT1BRUlNUVVZXWFlaW1xdXl8="
HELM_TEST_OLDEST_ENCRYPTION_KEY="YGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9fn8="

# HELM_SMOKE_GATEWAY_NAMESPACE and HELM_SMOKE_GATEWAY_NAME must match the
# defaults in scripts/ci/setup-helm-smoke-cluster.sh - the HTTPRoute
# parentRef below targets the Gateway by ns + name and overriding one
# without the other silently breaks route attach.

require_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Error: required command '$1' not found" >&2
    exit 1
  fi
}

extract_chart_field() {
  local field="$1"
  local value

  value="$(
    awk -v field="$field" '
      $1 == field ":" {
        gsub(/"/, "", $2)
        print $2
        exit
      }
    ' "$CHART_DIR/Chart.yaml"
  )"

  if [ -z "$value" ]; then
    echo "Error: could not extract '$field' from $CHART_DIR/Chart.yaml" >&2
    exit 1
  fi

  printf '%s\n' "$value"
}

extract_values_tag() {
  local section="$1"
  local value

  value="$(
    awk -v section="$section" '
      $1 == section ":" {
        in_section = 1
        next
      }
      in_section && /^[^[:space:]]/ {
        in_section = 0
      }
      in_section && $1 == "tag:" {
        gsub(/"/, "", $2)
        print $2
        exit
      }
    ' "$CHART_DIR/values.yaml"
  )"

  if [ -z "$value" ]; then
    echo "Error: could not extract '$section.image.tag' from $CHART_DIR/values.yaml" >&2
    exit 1
  fi

  printf '%s\n' "$value"
}

prepare_render_dir() {
  if [ -z "$HELM_RENDER_DIR" ] || [ "$HELM_RENDER_DIR" = "/" ]; then
    echo "Error: HELM_RENDER_DIR must not be empty or /" >&2
    exit 1
  fi

  rm -rf "$HELM_RENDER_DIR"
  mkdir -p "$HELM_RENDER_DIR"
}

extract_kind_names() {
  local file="$1"
  local kind="$2"

  awk -v kind="$kind" '
    /^kind: / {
      current_kind = $2
      in_metadata = 0
      next
    }
    /^metadata:$/ {
      in_metadata = 1
      next
    }
    in_metadata && /^  name: / {
      if (current_kind == kind) {
        print $2
      }
      in_metadata = 0
    }
  ' "$file"
}

validate_yamllint() {
  if ! command -v yamllint >/dev/null 2>&1; then
    echo "Warning: yamllint not found, skipping YAML lint check" >&2
    return 0
  fi

  echo "Running yamllint on Helm chart..."
  yamllint -c "$CHART_DIR/.yamllint.yml" "$CHART_DIR"
}

validate_helmfmt() {
  if ! command -v helmfmt >/dev/null 2>&1; then
    echo "Warning: helmfmt not found, skipping Helm template format check" >&2
    return 0
  fi

  echo "Checking Helm template formatting..."
  if ! helmfmt --check "$CHART_DIR"; then
    echo "Error: Helm templates are not formatted. Run 'helmfmt $CHART_DIR' locally and commit the changes." >&2
    exit 1
  fi
}

validate_helm_docs() {
  if ! command -v helm-docs >/dev/null 2>&1; then
    echo "Warning: helm-docs not found, skipping README drift check" >&2
    return 0
  fi

  local readme_before
  local readme_after

  readme_before="$(cat "$CHART_DIR/README.md")"
  helm-docs --chart-search-root "$CHART_DIR" --template-files README.md.gotmpl
  readme_after="$(cat "$CHART_DIR/README.md")"

  if [ "$readme_before" != "$readme_after" ]; then
    echo "Error: README.md is out of sync with values.yaml. Run 'helm-docs' locally and commit the updated README." >&2
    exit 1
  fi
}

validate() {
  require_command helm
  require_command python3
  if ! python3 -c 'import yaml' 2>/dev/null; then
    echo "Error: Helm validation requires PyYAML for python3" >&2
    exit 1
  fi

  local chart_version
  local chart_app_version
  local ui_image_tag

  chart_version="$(extract_chart_field version)"
  chart_app_version="$(extract_chart_field appVersion)"
  ui_image_tag="$(extract_values_tag ui)"

  prepare_render_dir

  helm lint --strict "$CHART_DIR"

  helm template iggy "$CHART_DIR" > "$HELM_RENDER_DIR/default.yaml"
  test "$(grep -c '^kind: Deployment$' "$HELM_RENDER_DIR/default.yaml")" -eq 2
  test "$(grep -c '^kind: Service$' "$HELM_RENDER_DIR/default.yaml")" -eq 2
  test "$(grep -c '^kind: ServiceAccount$' "$HELM_RENDER_DIR/default.yaml")" -eq 1
  test "$(grep -c '^kind: Secret$' "$HELM_RENDER_DIR/default.yaml")" -eq 1
  grep -q "helm.sh/chart: iggy-${chart_version}" "$HELM_RENDER_DIR/default.yaml"
  grep -q "helm.sh/chart: iggy-ui-${chart_version}" "$HELM_RENDER_DIR/default.yaml"
  grep -q "app.kubernetes.io/version: \"${chart_app_version}\"" "$HELM_RENDER_DIR/default.yaml"
  grep -q "image: \"apache/iggy:${chart_app_version}\"" "$HELM_RENDER_DIR/default.yaml"
  grep -q "image: \"apache/iggy-web-ui:${ui_image_tag}\"" "$HELM_RENDER_DIR/default.yaml"

  helm template iggy "$CHART_DIR" \
    --set server.persistence.enabled=true \
    --set server.ingress.enabled=true \
    --set ui.ingress.enabled=true \
    --set server.serviceMonitor.enabled=true \
    > "$HELM_RENDER_DIR/all-features.yaml"
  grep -q '^kind: PersistentVolumeClaim$' "$HELM_RENDER_DIR/all-features.yaml"
  test "$(grep -c '^kind: Ingress$' "$HELM_RENDER_DIR/all-features.yaml")" -eq 2
  test "$(extract_kind_names "$HELM_RENDER_DIR/all-features.yaml" Ingress | sort -u | wc -l | tr -d ' ')" -eq 2
  grep -qx 'iggy' < <(extract_kind_names "$HELM_RENDER_DIR/all-features.yaml" Ingress)
  grep -qx 'iggy-ui' < <(extract_kind_names "$HELM_RENDER_DIR/all-features.yaml" Ingress)
  grep -q '^kind: ServiceMonitor$' "$HELM_RENDER_DIR/all-features.yaml"

  helm template iggy "$CHART_DIR" \
    --kube-version 1.18.0 \
    --api-versions networking.k8s.io/v1beta1 \
    --set server.ingress.enabled=true \
    --set ui.ingress.enabled=true \
    > "$HELM_RENDER_DIR/legacy-k8s-1.18.yaml"
  test "$(grep -c '^apiVersion: networking.k8s.io/v1beta1$' "$HELM_RENDER_DIR/legacy-k8s-1.18.yaml")" -eq 2

  helm template iggy "$CHART_DIR" --set ui.enabled=false > "$HELM_RENDER_DIR/server-only.yaml"
  test "$(grep -c '^kind: Deployment$' "$HELM_RENDER_DIR/server-only.yaml")" -eq 1
  test "$(grep -c '^kind: Service$' "$HELM_RENDER_DIR/server-only.yaml")" -eq 1

  helm template iggy "$CHART_DIR" --set server.enabled=false > "$HELM_RENDER_DIR/ui-only.yaml"
  test "$(grep -c '^kind: Deployment$' "$HELM_RENDER_DIR/ui-only.yaml")" -eq 1
  test "$(grep -c '^kind: Service$' "$HELM_RENDER_DIR/ui-only.yaml")" -eq 1

  helm template iggy "$CHART_DIR" \
    --set 'ui.env[0].name=PUBLIC_IGGY_METRICS_PATH,ui.env[0].value=/custom' \
    --set 'ui.env[1].name=PUBLIC_IGGY_METRICS_ENABLED' \
    --set-string 'ui.env[1].value=false' \
    > "$HELM_RENDER_DIR/ui-env.yaml"
  # At the indent of the variable that the chart sets itself.
  grep -q '^            - name: PUBLIC_IGGY_API_URL$' "$HELM_RENDER_DIR/ui-env.yaml"
  test "$(grep -A1 '^            - name: PUBLIC_IGGY_METRICS_PATH$' "$HELM_RENDER_DIR/ui-env.yaml" | tail -n 1)" = '              value: /custom'
  test "$(grep -A1 '^            - name: PUBLIC_IGGY_METRICS_ENABLED$' "$HELM_RENDER_DIR/ui-env.yaml" | tail -n 1)" = '              value: "false"'

  helm template iggy "$CHART_DIR" \
    --set server.users.root.createSecret=false \
    --set server.users.root.existingSecret.name=supersecret \
    > "$HELM_RENDER_DIR/existing-secret.yaml"
  if grep -q 'root-credentials' "$HELM_RENDER_DIR/existing-secret.yaml"; then
    echo "Error: existing-secret render must not include a root Secret created by the chart" >&2
    exit 1
  fi
  grep -q 'name: supersecret' "$HELM_RENDER_DIR/existing-secret.yaml"

  helm template iggy "$CHART_DIR" \
    --set server.users.root.createSecret=false \
    --set 'server.extraArgs={--with-default-root-credentials}' \
    > "$HELM_RENDER_DIR/default-root-credentials.yaml"
  grep -q -- '- "--with-default-root-credentials"' "$HELM_RENDER_DIR/default-root-credentials.yaml"

  helm template iggy "$CHART_DIR" \
    --set server.users.root.createSecret=false \
    --set 'server.env[0].name=IGGY_ROOT_USERNAME,server.env[0].value=iggy' \
    --set 'server.env[1].name=IGGY_ROOT_PASSWORD,server.env[1].value=test-password' \
    > "$HELM_RENDER_DIR/env-root-credentials.yaml"
  grep -q 'name: IGGY_ROOT_PASSWORD' "$HELM_RENDER_DIR/env-root-credentials.yaml"

  cat > "$HELM_RENDER_DIR/ca-bundle-values.yaml" <<'EOF'
server:
  initContainers:
    - name: ca-bundle
      image: alpine:3.23
      command: ["sh", "-c", "cat /etc/ssl/certs/ca-certificates.crt /private-ca/ca.crt > /ca-bundle/ca.crt"]
      volumeMounts:
        - name: private-ca
          mountPath: /private-ca
        - name: ca-bundle
          mountPath: /ca-bundle
  extraVolumes:
    - name: private-ca
      configMap:
        name: private-ca
    - name: ca-bundle
      emptyDir: {}
  extraVolumeMounts:
    - name: ca-bundle
      mountPath: /etc/iggy/ca
      readOnly: true
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/ca-bundle-values.yaml" \
    > "$HELM_RENDER_DIR/extra-volumes.yaml"
  grep -q '^      initContainers:$' "$HELM_RENDER_DIR/extra-volumes.yaml"
  grep -q '^          name: ca-bundle$' "$HELM_RENDER_DIR/extra-volumes.yaml"
  grep -q '^            - mountPath: /etc/iggy/ca$' "$HELM_RENDER_DIR/extra-volumes.yaml"
  grep -q '^        - configMap:$' "$HELM_RENDER_DIR/extra-volumes.yaml"
  grep -q '^        - emptyDir: {}$' "$HELM_RENDER_DIR/extra-volumes.yaml"
  if grep -q 'initContainers:' "$HELM_RENDER_DIR/default.yaml"; then
    echo "Error: the default render must not include initContainers" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    -f "$CHART_DIR/examples/cluster-3-node.yaml" \
    --set server.cluster.selfReplicaId=1 \
    > "$HELM_RENDER_DIR/cluster.yaml"
  grep -q 'name: IGGY_CLUSTER_ENABLED' "$HELM_RENDER_DIR/cluster.yaml"
  grep -q 'name: IGGY_CLUSTER_NODES_2_PORTS_TCP_REPLICA' "$HELM_RENDER_DIR/cluster.yaml"
  grep -q -- '- "--replica-id"' "$HELM_RENDER_DIR/cluster.yaml"
  grep -q '^      hostNetwork: true$' "$HELM_RENDER_DIR/cluster.yaml"
  grep -q 'name: tcp-replica' "$HELM_RENDER_DIR/cluster.yaml"

  grep -q 'name: IGGY_CLUSTER_AUTH_SHARED_SECRET' "$HELM_RENDER_DIR/cluster.yaml"
  grep -q 'name: IGGY_ENCRYPTION_KEY' "$HELM_RENDER_DIR/cluster.yaml"
  grep -q 'name: IGGY_HTTP_JWT_ENCODING_SECRET' "$HELM_RENDER_DIR/cluster.yaml"
  if grep -qE '^ +(encryptionKey|clusterSharedSecret|jwtEncodingSecret):' "$HELM_RENDER_DIR/cluster.yaml"; then
    echo "Error: cluster render inlined a secret value instead of referencing the existing Secret" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set server.persistence.enabled=true \
    > "$HELM_RENDER_DIR/persistence.yaml"
  grep -q '^    type: Recreate$' "$HELM_RENDER_DIR/persistence.yaml"
  if grep -q '^  strategy:$' "$HELM_RENDER_DIR/default.yaml"; then
    echo "Error: the default render without persistence set an update strategy" >&2
    exit 1
  fi
  helm template iggy "$CHART_DIR" \
    --set server.persistence.enabled=true \
    --set server.strategy.type=RollingUpdate \
    > "$HELM_RENDER_DIR/persistence-rolling.yaml"
  grep -q '^    type: RollingUpdate$' "$HELM_RENDER_DIR/persistence-rolling.yaml"

  cat > "$HELM_RENDER_DIR/extra-claim-values.yaml" <<'EOF'
server:
  extraVolumes:
    - name: data
      persistentVolumeClaim:
        claimName: iggy-data
  extraVolumeMounts:
    - name: data
      mountPath: /data
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/extra-claim-values.yaml" \
    > "$HELM_RENDER_DIR/extra-claim.yaml"
  grep -q '^    type: Recreate$' "$HELM_RENDER_DIR/extra-claim.yaml"

  cat > "$HELM_RENDER_DIR/extra-claim-read-only-values.yaml" <<'EOF'
server:
  extraVolumes:
    - name: data
      persistentVolumeClaim:
        claimName: iggy-data
  extraVolumeMounts:
    - name: data
      mountPath: /data
      readOnly: true
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/extra-claim-read-only-values.yaml" \
    > "$HELM_RENDER_DIR/extra-claim-read-only.yaml"
  if grep -q '^  strategy:$' "$HELM_RENDER_DIR/extra-claim-read-only.yaml"; then
    echo "Error: a read-only extra PVC mount set an update strategy" >&2
    exit 1
  fi

  cat > "$HELM_RENDER_DIR/extra-claim-init-values.yaml" <<'EOF'
server:
  initContainers:
    - name: seed
      image: alpine:3.23
      volumeMounts:
        - name: data
          mountPath: /data
  extraVolumes:
    - name: data
      persistentVolumeClaim:
        claimName: iggy-data
  extraVolumeMounts:
    - name: data
      mountPath: /data
      readOnly: true
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/extra-claim-init-values.yaml" \
    > "$HELM_RENDER_DIR/extra-claim-init.yaml"
  grep -q '^    type: Recreate$' "$HELM_RENDER_DIR/extra-claim-init.yaml"

  cat > "$HELM_RENDER_DIR/extra-nfs-values.yaml" <<'EOF'
server:
  extraVolumes:
    - name: data
      nfs:
        server: nfs.example.com
        path: /iggy
  extraVolumeMounts:
    - name: data
      mountPath: /data
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/extra-nfs-values.yaml" \
    > "$HELM_RENDER_DIR/extra-nfs.yaml"
  grep -q '^    type: Recreate$' "$HELM_RENDER_DIR/extra-nfs.yaml"

  cat > "$HELM_RENDER_DIR/extra-nfs-read-only-values.yaml" <<'EOF'
server:
  extraVolumes:
    - name: data
      nfs:
        server: nfs.example.com
        path: /iggy
  extraVolumeMounts:
    - name: data
      mountPath: /data
      readOnly: true
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/extra-nfs-read-only-values.yaml" \
    > "$HELM_RENDER_DIR/extra-nfs-read-only.yaml"
  if grep -q '^  strategy:$' "$HELM_RENDER_DIR/extra-nfs-read-only.yaml"; then
    echo "Error: a read-only extra NFS mount set an update strategy" >&2
    exit 1
  fi

  cat > "$HELM_RENDER_DIR/extra-host-path-values.yaml" <<'EOF'
server:
  extraVolumes:
    - name: data
      hostPath:
        path: /var/lib/iggy
        type: DirectoryOrCreate
  extraVolumeMounts:
    - name: data
      mountPath: /data
EOF
  helm template iggy "$CHART_DIR" \
    -f "$HELM_RENDER_DIR/extra-host-path-values.yaml" \
    > "$HELM_RENDER_DIR/extra-host-path.yaml"
  grep -q '^    type: Recreate$' "$HELM_RENDER_DIR/extra-host-path.yaml"

  if grep -q '^  strategy:$' "$HELM_RENDER_DIR/extra-volumes.yaml"; then
    echo "Error: the configMap and emptyDir CA bundle volumes set an update strategy" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set server.encryption.enabled=true \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    > "$HELM_RENDER_DIR/generated-secret.yaml"
  grep -q "^  encryptionKey: \"${HELM_TEST_ENCRYPTION_KEY}\"$" "$HELM_RENDER_DIR/generated-secret.yaml"
  grep -q '^  name: iggy-secrets$' "$HELM_RENDER_DIR/generated-secret.yaml"
  grep -q '^                  name: iggy-secrets$' "$HELM_RENDER_DIR/generated-secret.yaml"
  grep -q '^                  key: encryptionKey$' "$HELM_RENDER_DIR/generated-secret.yaml"
  test "$(grep -c '^kind: Secret$' "$HELM_RENDER_DIR/generated-secret.yaml")" -eq 2
  grep -q 'name: IGGY_ENCRYPTION_ENABLED' "$HELM_RENDER_DIR/generated-secret.yaml"
  grep -q 'name: IGGY_ENCRYPTION_KEY' "$HELM_RENDER_DIR/generated-secret.yaml"
  if grep -q 'name: IGGY_SYSTEM_ENCRYPTION_' "$HELM_RENDER_DIR/generated-secret.yaml"; then
    echo "Error: the pinned server image requires the flat encryption variables" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=0.9.0-edge.7 \
    --set server.encryption.enabled=true \
    --set server.encryption.existingSecret.name=shared-key \
    > "$HELM_RENDER_DIR/legacy-encryption.yaml"
  grep -q 'name: IGGY_SYSTEM_ENCRYPTION_KEY' "$HELM_RENDER_DIR/legacy-encryption.yaml"
  if grep -q 'PREVIOUS_KEYS' "$HELM_RENDER_DIR/legacy-encryption.yaml"; then
    echo "Error: the legacy encryption layout has no previous keys" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=0.9.0-edge.8 \
    --set server.encryption.enabled=true \
    --set server.encryption.existingSecret.name=shared-key \
    > "$HELM_RENDER_DIR/auto-flat-encryption.yaml"
  grep -q 'name: IGGY_ENCRYPTION_KEY' "$HELM_RENDER_DIR/auto-flat-encryption.yaml"
  if grep -q 'PREVIOUS_KEYS' "$HELM_RENDER_DIR/auto-flat-encryption.yaml"; then
    echo "Error: a flat image without key rotation was given IGGY_ENCRYPTION_PREVIOUS_KEYS" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=custom-flat \
    --set server.encryption.enabled=true \
    --set server.encryption.configVersion=flat \
    --set server.encryption.existingSecret.name=shared-key \
    > "$HELM_RENDER_DIR/flat-encryption.yaml"
  grep -q 'name: IGGY_ENCRYPTION_ENABLED' "$HELM_RENDER_DIR/flat-encryption.yaml"
  grep -q 'name: IGGY_ENCRYPTION_KEY' "$HELM_RENDER_DIR/flat-encryption.yaml"
  if grep -q 'name: IGGY_SYSTEM_ENCRYPTION_' "$HELM_RENDER_DIR/flat-encryption.yaml"; then
    echo "Error: a server with flat encryption config rejects legacy variables" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=custom-legacy \
    --set server.encryption.enabled=true \
    --set server.encryption.configVersion=legacy \
    --set server.encryption.existingSecret.name=shared-key \
    > "$HELM_RENDER_DIR/custom-legacy-encryption.yaml"
  grep -q 'name: IGGY_SYSTEM_ENCRYPTION_KEY' "$HELM_RENDER_DIR/custom-legacy-encryption.yaml"

  assert_render_rejected "encryption config layout unknown for custom-unknown" \
    --set-string server.image.tag=custom-unknown \
    --set server.encryption.enabled=true \
    --set server.encryption.existingSecret.name=shared-key
  assert_render_rejected "invalid encryption config layout" \
    --set server.encryption.enabled=true \
    --set server.encryption.configVersion=invalid \
    --set server.encryption.existingSecret.name=shared-key

  # given_disabled_default_with_key_when_rendering_should_supply_key_and_false_enabled
  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=custom-flat \
    --set server.encryption.configVersion=flat \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    > "$HELM_RENDER_DIR/disabled-with-key.yaml"
  grep -q "^  encryptionKey: \"${HELM_TEST_ENCRYPTION_KEY}\"$" "$HELM_RENDER_DIR/disabled-with-key.yaml"
  grep -q 'value: "false"' < <(grep -A1 'name: IGGY_ENCRYPTION_ENABLED' "$HELM_RENDER_DIR/disabled-with-key.yaml")
  grep -q 'name: IGGY_ENCRYPTION_KEY' "$HELM_RENDER_DIR/disabled-with-key.yaml"

  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=custom-flat \
    --set server.encryption.configVersion=flat \
    --set server.encryption.existingSecret.name=shared-key \
    > "$HELM_RENDER_DIR/disabled-with-secret.yaml"
  grep -q 'value: "false"' < <(grep -A1 'name: IGGY_ENCRYPTION_ENABLED' "$HELM_RENDER_DIR/disabled-with-secret.yaml")
  grep -q '^                  name: shared-key$' "$HELM_RENDER_DIR/disabled-with-secret.yaml"
  grep -q '^                  key: encryptionPreviousKeys$' \
    < <(grep -A5 'name: IGGY_ENCRYPTION_PREVIOUS_KEYS' "$HELM_RENDER_DIR/disabled-with-secret.yaml")
  grep -q '^                  optional: true$' \
    < <(grep -A5 'name: IGGY_ENCRYPTION_PREVIOUS_KEYS' "$HELM_RENDER_DIR/disabled-with-secret.yaml")
  if grep -qE '^ +encryptionKey:' "$HELM_RENDER_DIR/disabled-with-secret.yaml"; then
    echo "Error: an existing encryption Secret must not be inlined" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" \
    --set-string server.image.tag=custom-flat \
    --set server.encryption.configVersion=flat \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys[0]=$HELM_TEST_PREVIOUS_ENCRYPTION_KEY" \
    > "$HELM_RENDER_DIR/previous-keys.yaml"
  grep -qxF "  encryptionPreviousKeys: \"[\\\"${HELM_TEST_PREVIOUS_ENCRYPTION_KEY}\\\"]\"" "$HELM_RENDER_DIR/previous-keys.yaml"
  grep -q '^                  key: encryptionPreviousKeys$' \
    < <(grep -A5 'name: IGGY_ENCRYPTION_PREVIOUS_KEYS' "$HELM_RENDER_DIR/previous-keys.yaml")
  if [ "$(grep -cF "$HELM_TEST_PREVIOUS_ENCRYPTION_KEY" "$HELM_RENDER_DIR/previous-keys.yaml")" -ne 1 ]; then
    echo "Error: a previous encryption key must reach the server only through the Secret" >&2
    exit 1
  fi

  helm template iggy "$CHART_DIR" > "$HELM_RENDER_DIR/no-encryption.yaml"
  if grep -q 'ENCRYPTION_' "$HELM_RENDER_DIR/no-encryption.yaml"; then
    echo "Error: no encryption value set, yet encryption variables were rendered" >&2
    exit 1
  fi

  assert_render_rejected "server.replicaCount=3" --set server.replicaCount=3
  assert_render_rejected "a single node without root credentials" \
    --set server.users.root.createSecret=false
  assert_render_rejected "a cluster without root credentials" \
    -f "$CHART_DIR/examples/cluster-3-node.yaml" \
    --set server.users.root.createSecret=false \
    --set server.users.root.existingSecret.name=
  assert_render_rejected "encryption without a key" --set server.encryption.enabled=true
  assert_render_rejected "an encryption key that is not 32 bytes" \
    --set server.encryption.enabled=true \
    --set-string server.encryption.key=bm90LTMyLWJ5dGVz
  assert_render_rejected "a disabled encryption key that is not 32 bytes" \
    --set-string server.encryption.key=bm90LTMyLWJ5dGVz
  assert_render_rejected "previous encryption keys on the legacy layout" \
    --set-string server.image.tag=0.9.0-edge.7 \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys[0]=$HELM_TEST_PREVIOUS_ENCRYPTION_KEY"
  assert_render_rejected "previous encryption keys on an image without key rotation" \
    --set-string server.image.tag=0.9.0 \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys[0]=$HELM_TEST_PREVIOUS_ENCRYPTION_KEY"
  assert_render_rejected "previous encryption keys without a key" \
    --set server.encryption.configVersion=flat \
    --set-string "server.encryption.previousKeys[0]=$HELM_TEST_PREVIOUS_ENCRYPTION_KEY"
  assert_render_rejected "more than two previous encryption keys" \
    --set server.encryption.configVersion=flat \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys={${HELM_TEST_PREVIOUS_ENCRYPTION_KEY},${HELM_TEST_OLDER_ENCRYPTION_KEY},${HELM_TEST_OLDEST_ENCRYPTION_KEY}}"
  assert_render_rejected "a previous encryption key listed twice" \
    --set server.encryption.configVersion=flat \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys={${HELM_TEST_PREVIOUS_ENCRYPTION_KEY},${HELM_TEST_PREVIOUS_ENCRYPTION_KEY}}"
  assert_render_rejected "a previous encryption key equal to the key" \
    --set server.encryption.configVersion=flat \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys[0]=$HELM_TEST_ENCRYPTION_KEY"
  assert_render_rejected "a previous encryption key that is not 32 bytes" \
    --set server.encryption.configVersion=flat \
    --set-string server.encryption.key="$HELM_TEST_ENCRYPTION_KEY" \
    --set-string "server.encryption.previousKeys[0]=bm90LTMyLWJ5dGVz"
  assert_render_rejected "replica auth without a secret" \
    -f "$CHART_DIR/examples/cluster-3-node.yaml" \
    --set server.cluster.auth.existingSecret.name="" \
    --set server.cluster.selfReplicaId=0
  assert_render_rejected "a shared secret under 32 bytes" \
    -f "$CHART_DIR/examples/cluster-3-node.yaml" \
    --set server.cluster.auth.existingSecret.name="" \
    --set-string server.cluster.auth.sharedSecret=tooshort \
    --set server.cluster.selfReplicaId=0
  assert_render_rejected "cluster without a roster" --set server.cluster.enabled=true
  assert_render_rejected "selfReplicaId outside the roster" \
    -f "$CHART_DIR/examples/cluster-3-node.yaml" --set server.cluster.selfReplicaId=9

  validate_dns_cluster
  validate_stateful_set
  validate_yamllint
  validate_helmfmt
  validate_helm_docs

  validate_kafka_gateway
  python3 scripts/ci/test-helm-packages.py "$CHART_DIR" "$KAFKA_GATEWAY_CHART_DIR"
}

validate_dns_cluster() {
  local roster="$CHART_DIR/examples/cluster-dns.yaml"
  local join="$CHART_DIR/examples/cluster-join.yaml"
  local values="$HELM_RENDER_DIR/dns-values.yaml"
  local service="$HELM_RENDER_DIR/dns-service.yaml"
  local render="$HELM_RENDER_DIR/dns.yaml"
  local replica address
  sed 's/http: 3000$/http: 4343/' "$roster" > "$values"
  for replica in 0 1 2; do
    local options=("iggy-n$replica" "$CHART_DIR" --namespace antithesis -f "$values" --set "server.cluster.selfReplicaId=$replica")
    helm template "${options[@]}" > "$render"
    test "$(grep -c 'name: IGGY_CLUSTER_NODES_[0-9]_HOSTNAME$' "$render")" -eq 3
    test "$(grep -Ec 'name: IGGY_CLUSTER_NODES_[0-9]_IP$|hostNetwork: true' "$render")" -eq 0
    grep -A1 "name: IGGY_CLUSTER_NODES_${replica}_HOSTNAME$" "$render" | grep -F "iggy-n$replica.antithesis.svc.cluster.local" > /dev/null
    grep -A1 'name: IGGY_PATH$' "$render" | grep -F '"/app/local_data"' > /dev/null
    test "$(extract_kind_names "$render" PersistentVolumeClaim)" = "iggy-n$replica"
    grep -q "claimName: iggy-n$replica$" "$render"
    grep -A2 'name: iggy-server-data$' "$render" | grep 'mountPath: /app/local_data$' > /dev/null
    grep -q 'subPath: root$' "$render"
    grep -q '^    type: Recreate$' "$render"
    grep -q 'containerPort: 4343$' "$render"
    test "$(grep -c 'name: IGGY_HTTP_ADDRESS$' "$render")" -eq 1
    grep -A1 'name: IGGY_HTTP_ADDRESS$' "$render" | grep -F '0.0.0.0:4343' > /dev/null
    helm template "${options[@]}" --show-only templates/service.yaml > "$service"
    grep -A2 '^  selector:' "$service" | grep "instance: iggy-n$replica$" > /dev/null
    grep -A1 'port: 4343$' "$service" | grep 'targetPort: http$' > /dev/null
    grep -A1 'port: 9090$' "$service" | grep 'targetPort: tcp-replica$' > /dev/null
  done

  helm template iggy-n3 "$CHART_DIR" -f "$roster" -f "$join" \
    --set-string server.cluster.join.operationId=18446744073709551615 \
    --set-string server.cluster.join.endpoint=iggy-n3.antithesis.svc.cluster.local:9191 > "$render"
  grep -A1 'name: IGGY_CLUSTER_JOIN_SEEDS$' "$render" | grep -F '[\"iggy-n0.antithesis.svc.cluster.local:9090\",\"iggy-n1.antithesis.svc.cluster.local:9090\",\"iggy-n2.antithesis.svc.cluster.local:9090\"]' > /dev/null
  grep -A1 'name: IGGY_CLUSTER_JOIN_OPERATION_ID$' "$render" | grep '"18446744073709551615"' > /dev/null
  grep -A4 'name: IGGY_CLUSTER_JOIN_SECRET$' "$render" | grep 'name: "iggy-n3-join"' > /dev/null
  grep -A4 'name: IGGY_CLUSTER_JOIN_SECRET$' "$render" | grep 'key: "secret"' > /dev/null
  grep -A1 'port: 9191$' "$render" | grep 'targetPort: tcp-replica$' > /dev/null
  grep -q 'containerPort: 9191$' "$render"
  helm template iggy-n3 "$CHART_DIR" -f "$roster" -f "$join" \
    --set-string server.cluster.join.existingSecret.name="" > "$render"
  test "$(grep -c 'name: IGGY_CLUSTER_JOIN_SECRET$' "$render")" -eq 0
  grep -q 'name: IGGY_CLUSTER_JOIN_ENDPOINT$' "$render"

  helm template iggy-n0 "$CHART_DIR" -f "$roster" -f "$join" \
    --set-json 'server.cluster.nodes=[]' --set server.cluster.selfReplicaId=0 \
    --set server.cluster.join.existingSecret=null > "$render"
  grep -q '^    nodes = \[\]$' "$render"
  grep -A1 'name: IGGY_CONFIG_PATH$' "$render" | grep -F '/etc/iggy/discovery/config.toml' > /dev/null
  grep -A1 'configMap:$' "$render" | grep 'name: iggy-n0-discovery$' > /dev/null
  grep -q 'mountPath: /etc/iggy/discovery$' "$render"
  test "$(grep -c 'name: IGGY_CLUSTER_NODES_' "$render")" -eq 0
  assert_render_rejected "a roster override during empty discovery" -f "$roster" -f "$join" \
    --set-json 'server.cluster.nodes=[]' --set 'server.env[0].name=IGGY_CLUSTER_NODES_0_NAME,server.env[0].value=old'
  assert_render_rejected "an empty static roster" -f "$roster" --set-json 'server.cluster.nodes=[]'

  local join_options=(-f "$roster" -f "$join")
  assert_render_rejected "a DNS roster on a pre-DNS release" -f "$roster" --set server.image.tag=0.10.0
  assert_render_rejected "a DNS roster on a pre-DNS edge release" -f "$roster" \
    --set server.image.repository=docker.io/apache/iggy,server.image.tag=0.10.1-edge.2
  assert_render_rejected "a literal join on an old image" "${join_options[@]}" --set-json 'server.cluster.nodes=[]' \
    --set server.image.tag=0.10.0,server.cluster.requireHostNetwork=false \
    --set-string server.cluster.join.endpoint=10.1.1.4:9090 --set-json 'server.cluster.join.seeds=["10.1.1.1:9090"]'
  helm template iggy "$CHART_DIR" -f "$roster" --set server.image.repository=local/iggy,server.image.tag=0.10.0 > /dev/null
  helm template iggy "$CHART_DIR" -f "$roster" --set server.image.tag=0.10.0-custom > /dev/null
  assert_render_rejected "a voter on emptyDir" -f "$roster" --set server.persistence.enabled=false
  assert_render_rejected "a literal voter on emptyDir" -f "$CHART_DIR/examples/cluster-3-node.yaml" --set server.persistence.enabled=false
  assert_render_rejected "a voter outside the PVC" -f "$roster" --set 'server.env[0].name=IGGY_PATH,server.env[0].value=/tmp'
  helm template iggy "$CHART_DIR" -f "$roster" --set 'server.env[0].name=IGGY_PATH,server.env[0].value=local_data/node' > "$render"
  test "$(grep -c 'name: IGGY_PATH$' "$render")" -eq 1

  assert_render_rejected "a join without a cluster" "${join_options[@]}" --set server.cluster.enabled=false
  assert_render_rejected "a join in an occupied slot" "${join_options[@]}" --set server.cluster.selfReplicaId=2
  assert_render_rejected "a slot above 31" "${join_options[@]}" --set server.cluster.selfReplicaId=32
  assert_render_rejected "an unquoted operation ID" "${join_options[@]}" --set server.cluster.join.operationId=42
  assert_render_rejected "a zero operation ID" "${join_options[@]}" --set-string server.cluster.join.operationId=0
  assert_render_rejected "an operation ID above u64" "${join_options[@]}" --set-string server.cluster.join.operationId=18446744073709551616
  assert_render_rejected "a join Secret without a key" "${join_options[@]}" --set-string server.cluster.join.existingSecret.key=
  assert_render_rejected "a duplicate seed" "${join_options[@]}" --set-json 'server.cluster.join.seeds=["seed:9090","SEED:9090"]'
  for address in '10.1.1.4:9090' '[2001:db8::4]:9090'; do
    helm template iggy "$CHART_DIR" "${join_options[@]}" --set server.cluster.requireHostNetwork=false \
      --set-string "server.cluster.join.endpoint=$address" > "$render"
    grep -A1 'name: IGGY_CLUSTER_JOIN_ENDPOINT$' "$render" | grep -F "$address" > /dev/null
  done
  helm template iggy-n3 "$CHART_DIR" "${join_options[@]}" \
    --set 'server.env[0].name=IGGY_CONFIG_PATH,server.env[0].value=/etc/custom/config.toml' > "$render"
  grep -A1 'name: IGGY_CONFIG_PATH$' "$render" | grep -F '"/etc/custom/config.toml"' > /dev/null
  test "$(grep -c 'name: IGGY_PATH$' "$render")" -eq 1
  grep -A1 'name: IGGY_PATH$' "$render" | grep -F '"/app/local_data"' > /dev/null
  assert_render_rejected "an extra discovery volume" "${join_options[@]}" \
    --set-json 'server.cluster.nodes=[]' --set 'server.extraVolumes[0].name=discovery'
  assert_render_rejected "a joiner on emptyDir" "${join_options[@]}" --set server.persistence.enabled=false
  assert_render_rejected "a join record outside the PVC" "${join_options[@]}" \
    --set 'server.env[0].name=IGGY_PATH,server.env[0].value=/other'
  local volume_options=(--set server.persistence.enabled=false
    --set 'server.env[0].name=IGGY_PATH,server.env[0].value=/data'
    --set 'server.extraVolumeMounts[0].name=records,server.extraVolumeMounts[0].mountPath=/data'
    --set 'server.extraVolumes[0].name=records,server.extraVolumes[0].persistentVolumeClaim.claimName=join-data')
  helm template iggy-n3 "$CHART_DIR" "${join_options[@]}" "${volume_options[@]}" > "$render"
  grep -q 'claimName: join-data$' "$render"
  test "$(grep -c 'name: IGGY_PATH$' "$render")" -eq 1
  grep -A1 'name: IGGY_PATH$' "$render" | grep -F '"/data"' > /dev/null
  assert_render_rejected "a read-only join disk" "${join_options[@]}" "${volume_options[@]}" \
    --set 'server.extraVolumeMounts[0].readOnly=true'
  assert_render_rejected "an endpoint already in the roster but absent from the seeds" "${join_options[@]}" \
    --set-json 'server.cluster.join.seeds=["iggy-n0.antithesis.svc.cluster.local:9090"]' \
    --set-string server.cluster.join.endpoint=IGGY-N2.antithesis.svc.cluster.local:9090
  local long_label
  printf -v long_label '%063d' 0
  for address in '0.0.0.0:9090' '[::]:9090' 'iggy-n4:01000' 'iggy-n4:65536' 'bad_label:9090' \
    "$long_label.$long_label.$long_label.${long_label:1}a:9090"; do
    assert_render_rejected "invalid join endpoint $address" "${join_options[@]}" \
      --set-string "server.cluster.join.endpoint=$address" --set server.cluster.requireHostNetwork=false
    assert_render_rejected "invalid join seed $address" "${join_options[@]}" \
      --set-string "server.cluster.join.seeds[0]=$address"
  done
  local transport
  for transport in http tcp websocket; do
    assert_render_rejected "a joiner sharing the replica port with $transport" "${join_options[@]}" \
      --set "server.ports.$transport=9090"
  done
  helm template iggy-n3 "$CHART_DIR" "${join_options[@]}" --set server.ports.quic=9090 > /dev/null
  for transport in HTTP TCP WEBSOCKET QUIC; do
    assert_render_rejected "a mismatched $transport port on a joiner" "${join_options[@]}" \
      --set "server.env[0].name=IGGY_${transport}_ADDRESS,server.env[0].value=0.0.0.0:4343"
  done
  helm template iggy-n3 "$CHART_DIR" "${join_options[@]}" --set server.ports.http=4343 \
    --set 'server.env[0].name=IGGY_HTTP_ADDRESS,server.env[0].value=0.0.0.0:4343' > "$render"
  grep -q 'containerPort: 4343$' "$render"
  grep -A1 'name: IGGY_HTTP_ADDRESS$' "$render" | grep -F '0.0.0.0:4343' > /dev/null
  grep -A1 'port: 4343$' "$render" | grep 'targetPort: http$' > /dev/null
  for replica in 0 1 2; do
    grep -A1 "name: IGGY_CLUSTER_NODES_${replica}_PORTS_HTTP$" "$render" | grep -F 'value: "3000"' > /dev/null
  done
  local seeds=()
  for replica in {0..31}; do
    seeds+=(--set-string "server.cluster.join.seeds[$replica]=seed-$replica:9090")
  done
  helm template iggy-n3 "$CHART_DIR" "${join_options[@]}" "${seeds[@]}" > "$render"
  grep -q 'failureThreshold: 94$' "$render"
  assert_render_rejected "33 seeds" "${join_options[@]}" "${seeds[@]}" --set-string 'server.cluster.join.seeds[32]=seed-32:9090'
  assert_render_rejected "33 roster nodes" -f "$roster" --set 'server.cluster.nodes[32].name=extra'
  sed 's/tcpReplica: 9090/tcpReplica: 65536/' "$roster" > "$values"
  assert_render_rejected "a replica port above 65535" -f "$values"
  assert_render_rejected "a cluster-wide advertised address in server.env" -f "$roster" \
    --set 'server.env[0].name=IGGY_NODE_ADVERTISED_ADDRESS,server.env[0].value=outside.example.com'

  helm template iggy "$CHART_DIR" --set server.ports.http=4343,server.ingress.enabled=true > "$render"
  grep -A1 'port: 4343$' "$render" | grep 'targetPort: http$' > /dev/null
  grep -q 'number: 4343$' "$render"
  grep -q 'value: http://iggy:4343$' "$render"
  helm install iggy "$CHART_DIR" --dry-run=client --set server.ports.http=4343,server.service.type=LoadBalancer > "$render"
  grep -F "echo http://\$SERVICE_IP:4343" "$render" > /dev/null

  # Older releases reused on upgrade have no join map.
  helm template iggy "$CHART_DIR" --set server.cluster.join=null > /dev/null
  sed '/tcpReplica: 9090/a\          http: 4343' "$CHART_DIR/examples/cluster-3-node.yaml" > "$values"
  helm template iggy "$CHART_DIR" -f "$values" --set server.cluster.join=null \
    --set server.ingress.enabled=true --set ui.enabled=true > "$render"
  grep -q 'containerPort: 4343$' "$render"
  grep -A1 'port: 3000$' "$render" | grep 'targetPort: http$' > /dev/null
  grep -q 'value: http://iggy:3000$' "$render"
  grep -q 'number: 3000$' "$render"

  sed '/hostname:/a\        ip: 10.1.1.1' "$roster" > "$values"
  assert_render_rejected "both ip and hostname" -f "$values"
  sed '/hostname:/d' "$roster" > "$values"
  assert_render_rejected "neither ip nor hostname" -f "$values"
  sed 's/hostname:/ip:/' "$roster" > "$values"
  assert_render_rejected "DNS in ip" -f "$values" --set server.hostNetwork=true
  sed 's/hostname: .*/hostname: 10.0.0.1/' "$roster" > "$values"
  assert_render_rejected "an IP in hostname" -f "$values"
  sed 's/hostname: iggy-n0.*/ip: 10.1.1.1/' "$roster" > "$values"
  assert_render_rejected "an unowned local IP in a mixed roster" -f "$values"
  helm template iggy-n1 "$CHART_DIR" -f "$values" --set server.cluster.selfReplicaId=1 > "$render"
  grep -q 'name: IGGY_CLUSTER_NODES_0_IP$' "$render"
  grep -q 'name: IGGY_CLUSTER_NODES_1_HOSTNAME$' "$render"
  assert_render_rejected "a public replica port" -f "$roster" --set server.service.type=LoadBalancer
  assert_render_rejected "a joiner without auth" -f "$roster" -f "$join" --set server.cluster.auth.enabled=false
  assert_render_rejected "a joiner without seeds" -f "$roster" -f "$join" --set-json 'server.cluster.join.seeds=[]'
  assert_render_rejected "an inline join grant" -f "$roster" -f "$join" --set server.cluster.join.secret=inline
  assert_render_rejected "duplicate environment names" -f "$roster" \
    --set 'server.env[0].name=RUST_LOG,server.env[0].value=info,server.env[1].name=RUST_LOG,server.env[1].value=debug'
  assert_render_rejected "a roster address override" -f "$roster" \
    --set 'server.env[0].name=IGGY_CLUSTER_NODES_0_IP,server.env[0].value=10.1.1.1'
  assert_render_rejected "a cluster setting override" -f "$roster" \
    --set 'server.env[0].name=IGGY_CLUSTER_NAME,server.env[0].value=other'
  assert_render_rejected "a cluster auth override" -f "$roster" -f "$join" \
    --set 'server.env[0].name=IGGY_CLUSTER_AUTH_ENABLED,server.env[0].value=false'
  assert_render_rejected "a root credential override" -f "$roster" \
    --set 'server.env[0].name=IGGY_ROOT_USERNAME,server.env[0].value=other'
  assert_render_rejected "a join grant override" -f "$roster" -f "$join" \
    --set 'server.env[0].name=IGGY_CLUSTER_JOIN_SECRET,server.env[0].value=inline'
  helm template iggy-n0 "$CHART_DIR" -f "$roster" \
    --set 'server.env[0].name=IGGY_HTTP_ADDRESS,server.env[0].value=0.0.0.0:4343' > "$render"
  test "$(grep -c 'name: IGGY_HTTP_ADDRESS$' "$render")" -eq 1
  grep -A1 'name: IGGY_HTTP_ADDRESS$' "$render" | grep -F '0.0.0.0:4343' > /dev/null
}

validate_stateful_set() {
  local example="$CHART_DIR/examples/cluster-statefulset.yaml"
  local options=(-f "$example" --kube-version 1.32.0)
  local notes="$HELM_RENDER_DIR/statefulset-notes.txt"
  local install=(install iggy-test "$CHART_DIR" -n example --dry-run=client -f "$example")
  local value name label key
  helm template iggy "$CHART_DIR" --set server.statefulSet=null --is-upgrade | cmp - "$HELM_RENDER_DIR/default.yaml"
  helm lint --strict "$CHART_DIR" "${options[@]}"
  helm "${install[@]}" > "$notes"
  grep -Fq 'before quorum or partition recovery' "$notes"
  grep -Fq 'Verify every voter and its disk' "$notes"
  grep -Fq 'kubectl -n example get statefulset iggy-test' "$notes"
  grep -Fq 'Never use kubectl scale' "$notes"
  helm "${install[@]}" --set server.statefulSet.stopped=true > "$notes"
  grep -Fq 'Wait for every voter to exit' "$notes"
  grep -Fq 'run storage preflight' "$notes"
  test "$(grep -Ec 'before sending traffic|port-forward' "$notes")" -eq 0
  assert_helm_rejected "requires Kubernetes 1.32+" template iggy "$CHART_DIR" -f "$example" --set server.image.tag=local --kube-version 1.31.0
  assert_helm_rejected "predates replica DNS support" template iggy "$CHART_DIR" -f "$example" --set server.image.tag=0.10.0 --kube-version 1.32.0
  local render_args=(template iggy "$CHART_DIR" "${options[@]}")
  assert_helm_rejected "predates replica DNS support" "${render_args[@]}" --set server.image.tag=0.10.1-edge.3
  helm "${render_args[@]}" --set server.image.tag=0.10.1-edge.4 >/dev/null
  assert_helm_rejected "literal server.cluster.name" "${render_args[@]}" --set-string "server.cluster.name=iggy-\$(POD_INDEX)"
  for value in '   ' 2026 true FaLsE -42 +1.5 .5 1e3 -Inf Infinity NaN '[voter]'; do
    assert_helm_rejected "server.cluster.name" "${render_args[@]}" --set-string "server.cluster.name=$value"
  done
  helm "${render_args[@]}" --set-string server.cluster.name=iggy-2026 >/dev/null
  assert_helm_rejected "Unknown server.statefulSet.voter" "${render_args[@]}" --set server.statefulSet.voter=1
  assert_helm_rejected "Unknown server.statefulSet.enable" template iggy "$CHART_DIR" --set server.statefulSet.enable=true
  assert_helm_rejected "five distinct ports including QUIC" "${render_args[@]}" --set server.ports.quic=9191,server.ports.tcpReplica=9191
  for value in enabled=false cluster.enabled=false statefulSet.voters=0 statefulSet.voters=33 \
    statefulSet.voters=1.5 statefulSet.stopped=1 replicaCount=0 replicaCount=2 \
    statefulSet.startupProbeFailureThreshold=0 statefulSet.terminationGracePeriodSeconds=-1 \
    statefulSet.clusterDomain=bad_label statefulSet.clusterDomain= 'cluster.nodes[0].name=node' \
    cluster.selfReplicaId=1 cluster.join.enabled=true cluster.join.operationId=42 \
    cluster.auth.enabled=false cluster.auth.existingSecret.name= hostNetwork=true \
    service.type=LoadBalancer advertisedAddress=example.org strategy.type=Recreate \
    persistence.enabled=false persistence.existingClaim=shared persistence.subPath=../data \
    ports.http=8090 ports.tcpReplica=8092 ports.quic=0 ports.tcp=65536 ports.websocket=1.5 \
    'extraArgs[0]=-f' 'extraVolumes[0].name=iggy-server-data' \
    'extraVolumes[0].name=second,server.extraVolumes[0].persistentVolumeClaim.claimName=iggy-server-data-iggy-1' \
    'extraVolumeMounts[0].name=alias,server.extraVolumeMounts[0].mountPath=/app/local_data/streams' \
    'initContainers[0].volumeMounts[0].name=iggy-server-data,server.initContainers[0].volumeMounts[0].mountPath=/data'; do
    key="${value%%=*}"
    key="${key%%\[*}"
    case "$key" in
      cluster.join.*) key=cluster.join ;;
      strategy.type) key=strategy ;;
    esac
    assert_helm_rejected "server.$key" "${render_args[@]}" --set "server.$value"
  done
  for value in voters=3 enabled=false stopped=false; do
    assert_helm_rejected "server.statefulSet.${value%%=*}" "${render_args[@]}" --set-string "server.statefulSet.$value"
  done
  printf -v label 'a%051d' 0
  helm "${render_args[@]}" --set "fullnameOverride=$label" >/dev/null
  assert_helm_rejected "52 characters" "${render_args[@]}" --set "fullnameOverride=${label}a"
  printf -v label '%060d' 0
  assert_helm_rejected "at most 253 characters" "${render_args[@]}" --set "server.statefulSet.clusterDomain=$label.$label.$label.$label.local"
  for name in POD_INDEX IGGY_PATH IGGY_CONFIG_PATH IGGY_ROOT_USERNAME IGGY_HTTP_ADDRESS \
    IGGY_CLUSTER_NODES_31_REPLICA_ID IGGY_CLUSTER_JOIN_ENABLED IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER; do
    assert_helm_rejected "$name" "${render_args[@]}" --set "server.env[0].name=$name,server.env[0].value=1"
  done
}

validate_kafka_gateway() {
  local chart="$KAFKA_GATEWAY_CHART_DIR"
  local render="$HELM_RENDER_DIR/kafka-gateway"
  local required=(--set iggy.address=iggy.default.svc.cluster.local:8090 --set iggy.password=secret)
  local headless="kafka-iggy-kafka-gateway-headless.default.svc.cluster.local"
  local own_headless="iggy-kafka-gateway-headless.default.svc.cluster.local"
  local app_version
  local monitor_port
  local service_target
  mkdir -p "$render"

  echo "Validating the Kafka gateway chart..."
  helm lint --strict "$chart" "${required[@]}"

  app_version="$(CHART_DIR="$chart" extract_chart_field appVersion)"
  case "$app_version" in
    edge|latest)
      echo "Error: the Kafka gateway chart appVersion must pin a build, not '${app_version}'" >&2
      exit 1
      ;;
  esac

  helm template kafka "$chart" "${required[@]}" > "$render/default.yaml"
  test "$(grep -c '^kind: StatefulSet$' "$render/default.yaml")" -eq 1
  test "$(grep -c '^kind: Service$' "$render/default.yaml")" -eq 2
  test "$(grep -c '^kind: Secret$' "$render/default.yaml")" -eq 1
  test "$(grep -c '^kind: PodDisruptionBudget$' "$render/default.yaml")" -eq 1
  grep -q "image: \"apache/iggy-kafka-gateway:${app_version}\"" "$render/default.yaml"
  grep -q 'imagePullPolicy: IfNotPresent' "$render/default.yaml"
  grep -q "value: \"1@kafka-iggy-kafka-gateway-0.${headless}:9093,2@kafka-iggy-kafka-gateway-1.${headless}:9093,3@kafka-iggy-kafka-gateway-2.${headless}:9093\"" "$render/default.yaml"
  grep -q 'value: "true"' < <(grep -A1 'name: IGGY_KAFKA_COORDINATOR_LOG$' "$render/default.yaml")
  grep -q '^  unhealthyPodEvictionPolicy: AlwaysAllow$' "$render/default.yaml"
  grep -q '^      enableServiceLinks: false$' "$render/default.yaml"
  grep -q 'publishNotReadyAddresses: true' "$render/default.yaml"
  grep -q 'path: /ready' "$render/default.yaml"
  grep -q 'path: /live' "$render/default.yaml"
  grep -q 'runAsNonRoot: true' "$render/default.yaml"
  grep -q 'readOnlyRootFilesystem: true' "$render/default.yaml"
  if grep -q 'IGGY_KAFKA_IGGY_STREAM' "$render/default.yaml"; then
    echo "Error: an empty iggy.stream must keep the gateway's default stream" >&2
    exit 1
  fi

  # A release named after the chart gets a Service whose links match the gateway's env prefix.
  helm template iggy-kafka-gateway "$chart" "${required[@]}" \
    --set iggy.stream=orders \
    > "$render/chart-named-release.yaml"
  grep -q '^      enableServiceLinks: false$' "$render/chart-named-release.yaml"
  grep -q "value: \"1@iggy-kafka-gateway-0.${own_headless}:9093,2@iggy-kafka-gateway-1.${own_headless}:9093,3@iggy-kafka-gateway-2.${own_headless}:9093\"" "$render/chart-named-release.yaml"
  grep -q 'value: "orders"' < <(grep -A1 'name: IGGY_KAFKA_IGGY_STREAM$' "$render/chart-named-release.yaml")

  helm template kafka "$chart" "${required[@]}" \
    --set replicaCount=1 \
    --set serviceMonitor.enabled=true \
    --set kafka.sasl.enabled=true \
    --set iggy.tls.enabled=true \
    --set iggy.tls.caSecret=iggy-ca \
    --set 'extraEnv[0].name=IGGY_KAFKA_FETCH_SLOTS,extraEnv[0].value=8' \
    > "$render/all-features.yaml"
  grep -q '^kind: ServiceMonitor$' "$render/all-features.yaml"
  grep -q "value: \"1@kafka-iggy-kafka-gateway-0.${headless}:9093\"" "$render/all-features.yaml"
  grep -q 'name: IGGY_KAFKA_SASL_ENABLED' "$render/all-features.yaml"
  grep -q 'name: IGGY_KAFKA_IGGY_TLS_CA_FILE' "$render/all-features.yaml"
  grep -q 'secretName: iggy-ca' "$render/all-features.yaml"
  grep -q 'name: IGGY_KAFKA_FETCH_SLOTS' "$render/all-features.yaml"
  if grep -q 'IGGY_KAFKA_COORDINATOR_LOG' "$render/all-features.yaml"; then
    echo "Error: a single gateway must keep the gateway's default coordinator log mode" >&2
    exit 1
  fi

  # The ServiceMonitor must scrape the Service port that leads to the container's http.port.
  helm template kafka "$chart" "${required[@]}" \
    --set serviceMonitor.enabled=true \
    --set http.port=9196 \
    > "$render/service-monitor.yaml"
  monitor_port="$(awk '/^kind: ServiceMonitor$/ { sm = 1 } sm && /^    - port: / { print $3; exit }' "$render/service-monitor.yaml")"
  service_target="$(
    awk -v port="$monitor_port" '
      /^kind: / { service = ($2 == "Service") }
      service && /^    - name: / { name = $3 }
      service && /^      port: / { number = $2 }
      service && /^      targetPort: / && name == port { print number, $2; exit }
    ' "$render/service-monitor.yaml"
  )"
  test -n "$monitor_port"
  test "${service_target%% *}" = "9196"
  grep -qx 9196 < <(awk -v target="${service_target##* }" '
    /^            - name: / { name = $3 }
    /^              containerPort: / && name == target { print $2 }
  ' "$render/service-monitor.yaml")

  helm template kafka "$chart" \
    --set iggy.address=iggy.default.svc.cluster.local:8090 \
    --set iggy.existingSecret.name=iggy-credentials \
    > "$render/existing-secret.yaml"
  if grep -q '^kind: Secret$' "$render/existing-secret.yaml"; then
    echo "Error: the Kafka gateway chart created a Secret beside iggy.existingSecret.name" >&2
    exit 1
  fi
  grep -q 'name: iggy-credentials' "$render/existing-secret.yaml"

  # The gateway does not start when the two names of the partition count hold different counts,
  # so the chart sets only one of them. extraEnv may set neither, further down.
  helm template kafka "$chart" "${required[@]}" \
    --set kafka.autoCreateTopics.enabled=true \
    > "$render/auto-create.yaml"
  grep -q 'value: "1"' < <(grep -A1 'name: IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS$' "$render/auto-create.yaml")
  helm template kafka "$chart" "${required[@]}" \
    --set kafka.autoCreateTopics.enabled=true \
    --set kafka.topicPartitions=48 \
    > "$render/topic-partitions.yaml"
  grep -q 'value: "48"' < <(grep -A1 'name: IGGY_KAFKA_TOPIC_PARTITIONS$' "$render/topic-partitions.yaml")
  if grep -q 'IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS' "$render/topic-partitions.yaml"; then
    echo "Error: the Kafka gateway chart set both names of the partition count" >&2
    exit 1
  fi

  CHART_DIR="$chart" assert_render_rejected "a gateway without an Iggy address" \
    --set iggy.password=secret
  CHART_DIR="$chart" assert_render_rejected "a gateway without Iggy credentials" \
    --set iggy.address=iggy.default.svc.cluster.local:8090
  CHART_DIR="$chart" assert_render_rejected "no gateway" "${required[@]}" --set replicaCount=0
  CHART_DIR="$chart" assert_render_rejected "one port for Kafka and HTTP" "${required[@]}" \
    --set http.port=9093
  for env_name in IGGY_KAFKA_ADVERTISED_HOST IGGY_KAFKA_COORDINATOR_LOG IGGY_KAFKA_LISTENERS \
    IGGY_KAFKA_ADVERTISED_LISTENERS IGGY_KAFKA_TLS_CERT_FILE IGGY_KAFKA_TOPIC_PARTITIONS \
    IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS; do
    CHART_DIR="$chart" assert_render_rejected "extraEnv with ${env_name}" "${required[@]}" \
      --set "extraEnv[0].name=${env_name},extraEnv[0].value=x"
  done

  CHART_DIR="$chart" validate_yamllint
  CHART_DIR="$chart" validate_helmfmt
  CHART_DIR="$chart" validate_helm_docs
}

# Assert that `helm template` refuses a values combination the chart guards
# against. A guard that stops failing is a silent data-corruption regression,
# so the render succeeding is the error case here.
assert_render_rejected() {
  local description="$1"
  shift
  if helm template iggy "$CHART_DIR" "$@" > /dev/null 2>&1; then
    echo "Error: chart rendered ${description}, but that combination must be refused" >&2
    exit 1
  fi
}

# PID of the kubectl port-forward process started by smoke().
# Stored at script scope so the EXIT trap can kill it on any code path.
HELM_SMOKE_GW_PF_PID=""
# Temp values file that may need cleanup if smoke() aborts mid-flight.
HELM_SMOKE_VALUES_FILE=""
# PID of the kubectl port-forward to a Kafka gateway pod.
HELM_SMOKE_KAFKA_GATEWAY_PF_PID=""

cleanup_smoke_state() {
  if [ -n "${HELM_SMOKE_GW_PF_PID:-}" ]; then
    kill "$HELM_SMOKE_GW_PF_PID" 2>/dev/null || true
    HELM_SMOKE_GW_PF_PID=""
  fi
  stop_kafka_gateway_port_forward
  if [ -n "${HELM_SMOKE_VALUES_FILE:-}" ]; then
    rm -f "$HELM_SMOKE_VALUES_FILE"
    HELM_SMOKE_VALUES_FILE=""
  fi
}

# Look up the Service that fronts the Envoy Gateway. Retries briefly to
# tolerate the gap between Gateway "Programmed" and the owning Service
# appearing - kubectl jsonpath on an empty `items` array exits non-zero,
# so we also swallow stderr to avoid leaking "array index out of bounds".
find_gateway_service() {
  local svc_selector
  local svc_name
  local _

  svc_selector="gateway.envoyproxy.io/owning-gateway-name=${HELM_SMOKE_GATEWAY_NAME},gateway.envoyproxy.io/owning-gateway-namespace=${HELM_SMOKE_GATEWAY_NAMESPACE}"

  for _ in $(seq 1 15); do
    svc_name="$(kubectl get svc \
      --namespace "$HELM_SMOKE_GATEWAY_NAMESPACE" \
      --selector "$svc_selector" \
      -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
    if [ -n "$svc_name" ]; then
      printf '%s\n' "$svc_name"
      return 0
    fi
    sleep 1
  done

  echo "Error: could not find Envoy Gateway proxy service after 15 attempts" >&2
  return 1
}

# Start kubectl port-forward in the caller's shell (not a subshell) so the
# PID is visible to the EXIT trap. Waits up to ~45 s for the tunnel to
# accept connections (15 iterations * (curl --max-time 2 + sleep 1)).
# curl returns 0 on any HTTP response (even 4xx/5xx); non-zero means
# the tunnel isn't ready yet.
start_gateway_port_forward() {
  local svc_name="$1"
  local ready=false
  local _

  kubectl port-forward "svc/${svc_name}" "${HELM_SMOKE_GATEWAY_PF_PORT}:80" \
    --namespace "$HELM_SMOKE_GATEWAY_NAMESPACE" \
    >/dev/null 2>&1 &
  HELM_SMOKE_GW_PF_PID=$!

  for _ in $(seq 1 15); do
    if curl -s --connect-timeout 1 --max-time 2 \
        -o /dev/null "http://127.0.0.1:${HELM_SMOKE_GATEWAY_PF_PORT}" 2>/dev/null; then
      ready=true
      break
    fi
    if ! kill -0 "$HELM_SMOKE_GW_PF_PID" 2>/dev/null; then
      echo "Error: gateway port-forward process exited unexpectedly" >&2
      HELM_SMOKE_GW_PF_PID=""
      return 1
    fi
    sleep 1
  done

  if [ "$ready" = false ]; then
    echo "Error: gateway port-forward did not become ready within 45 s" >&2
    return 1
  fi
}

load_smoke_image() {
  local image="$1"
  case "${image##*:}" in
    "$image"|""|*/*)
      echo "Error: expected name:tag for smoke image '$image'" >&2
      exit 1
      ;;
  esac
  kind load docker-image "$image" --name "$HELM_SMOKE_KIND_NAME"
}

load_smoke_images() {
  if [ -z "$HELM_SMOKE_KAFKA_GATEWAY_IMAGE" ]; then
    HELM_SMOKE_KAFKA_GATEWAY_IMAGE="iggy-kafka-gateway:helm-smoke"
    docker build -f gateways/kafka/Dockerfile -t "$HELM_SMOKE_KAFKA_GATEWAY_IMAGE" .
  fi
  if [ -z "$HELM_SMOKE_SERVER_IMAGE" ]; then
    HELM_SMOKE_SERVER_IMAGE="iggy-server:helm-smoke"
    docker build -f core/server/Dockerfile --build-arg PROFILE=debug -t "$HELM_SMOKE_SERVER_IMAGE" .
  fi
  load_smoke_image "$HELM_SMOKE_KAFKA_GATEWAY_IMAGE"
  load_smoke_image "$HELM_SMOKE_SERVER_IMAGE"
}

start_kafka_gateway_port_forward() {
  local pod="$1"
  local _

  kubectl port-forward "pod/${pod}" "${HELM_SMOKE_KAFKA_GATEWAY_PF_PORT}:http" \
    --namespace "$HELM_SMOKE_NAMESPACE" \
    >/dev/null 2>&1 &
  HELM_SMOKE_KAFKA_GATEWAY_PF_PID=$!

  for _ in $(seq 1 15); do
    if curl -s --connect-timeout 1 --max-time 2 \
        -o /dev/null "http://127.0.0.1:${HELM_SMOKE_KAFKA_GATEWAY_PF_PORT}/live" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "$HELM_SMOKE_KAFKA_GATEWAY_PF_PID" 2>/dev/null; then
      echo "Error: port-forward to ${pod} exited unexpectedly" >&2
      HELM_SMOKE_KAFKA_GATEWAY_PF_PID=""
      return 1
    fi
    sleep 1
  done

  echo "Error: port-forward to ${pod} did not become ready within 45 s" >&2
  return 1
}

# Waits for the exit, so the next port-forward can bind the same local port.
stop_kafka_gateway_port_forward() {
  if [ -n "${HELM_SMOKE_KAFKA_GATEWAY_PF_PID:-}" ]; then
    kill "$HELM_SMOKE_KAFKA_GATEWAY_PF_PID" 2>/dev/null || true
    wait "$HELM_SMOKE_KAFKA_GATEWAY_PF_PID" 2>/dev/null || true
    HELM_SMOKE_KAFKA_GATEWAY_PF_PID=""
  fi
}

# Runs the gateways against their own Iggy release, signed in as its root user.
smoke_kafka_gateway() {
  local release="$HELM_SMOKE_KAFKA_GATEWAY_RELEASE"
  local iggy_release="$HELM_SMOKE_KAFKA_GATEWAY_IGGY_RELEASE"
  local image="$HELM_SMOKE_KAFKA_GATEWAY_IMAGE"
  local server_image="$HELM_SMOKE_SERVER_IMAGE"
  local pull_policy=Never
  if [ -n "$HELM_SMOKE_KAFKA_GATEWAY_IGGY_TAG" ]; then
    server_image="apache/iggy:$HELM_SMOKE_KAFKA_GATEWAY_IGGY_TAG"
    pull_policy=Always
  fi
  local base_url="http://127.0.0.1:${HELM_SMOKE_KAFKA_GATEWAY_PF_PORT}"
  local pods
  local pod
  local ready_status
  local _

  HELM_SMOKE_VALUES_FILE="$(mktemp "${TMPDIR:-/tmp}/iggy-helm-smoke-kafka-values.XXXXXX.yaml")"
  cat > "$HELM_SMOKE_VALUES_FILE" <<EOF
server:
  image:
    repository: "${server_image%:*}"
    tag: "${server_image##*:}"
    pullPolicy: "$pull_policy"
  env:
    - name: IGGY_HTTP_ADDRESS
      value: "0.0.0.0:3000"
    - name: IGGY_TCP_ADDRESS
      value: "0.0.0.0:8090"
    - name: IGGY_SHARDING_CPU_ALLOCATION
      value: "${HELM_SMOKE_SERVER_CPU_ALLOCATION}"
ui:
  enabled: false
EOF
  helm upgrade --install "$iggy_release" "$CHART_DIR" \
    --atomic \
    --namespace "$HELM_SMOKE_NAMESPACE" \
    --wait \
    --timeout "$HELM_SMOKE_TIMEOUT" \
    -f "$HELM_SMOKE_VALUES_FILE"
  rm -f "$HELM_SMOKE_VALUES_FILE"
  HELM_SMOKE_VALUES_FILE=""

  # No --atomic: a rollback would delete the pods whose logs the diagnostics need.
  helm upgrade --install "$release" "$KAFKA_GATEWAY_CHART_DIR" \
    --namespace "$HELM_SMOKE_NAMESPACE" \
    --wait \
    --timeout "$HELM_SMOKE_TIMEOUT" \
    --set replicaCount="$HELM_SMOKE_KAFKA_GATEWAY_REPLICAS" \
    --set image.repository="${image%:*}" \
    --set-string image.tag="${image##*:}" \
    --set image.pullPolicy=Never \
    --set iggy.address="${iggy_release}.${HELM_SMOKE_NAMESPACE}.svc.cluster.local:8090" \
    --set iggy.existingSecret.name="${iggy_release}-root-credentials"

  kubectl -n "$HELM_SMOKE_NAMESPACE" get statefulset,pods,svc,pdb \
    -l "app.kubernetes.io/instance=${release}" > "$HELM_SMOKE_REPORT_DIR/kafka-gateway-resources.txt"

  pods="$(kubectl -n "$HELM_SMOKE_NAMESPACE" get pods \
    -l "app.kubernetes.io/instance=${release}" -o jsonpath='{.items[*].metadata.name}')"
  test "$(wc -w <<< "$pods")" -eq "$HELM_SMOKE_KAFKA_GATEWAY_REPLICAS"

  for pod in $pods; do
    start_kafka_gateway_port_forward "$pod"

    for _ in $(seq 1 15); do
      ready_status="$(
        curl -sS -o "$HELM_SMOKE_REPORT_DIR/${pod}-ready.txt" -w '%{http_code}' \
          "${base_url}/ready" || true
      )"
      if [ "$ready_status" = "200" ]; then
        break
      fi
      sleep 2
    done
    test "$ready_status" = "200"

    curl -sSf -o "$HELM_SMOKE_REPORT_DIR/${pod}-metrics.txt" "${base_url}/metrics"
    grep -qE '^iggy_kafka_gateway_ready 1( |$)' "$HELM_SMOKE_REPORT_DIR/${pod}-metrics.txt"
    if [ "$HELM_SMOKE_KAFKA_GATEWAY_REPLICAS" -gt 1 ]; then
      grep -q '^iggy_kafka_gateway_coordinator_partitions_served ' \
        "$HELM_SMOKE_REPORT_DIR/${pod}-metrics.txt"
    fi

    stop_kafka_gateway_port_forward
  done
}

assert_helm_rejected() {
  local reason="$1" output
  shift
  if output="$(helm "$@" 2>&1 >/dev/null)" || [[ "$output" != *"$reason"* ]]; then
    echo "Expected Helm to reject $* with '$reason'. Got: $output" >&2
    exit 1
  fi
}

assert_layout_rejected() {
  assert_helm_rejected "$@" -n "$HELM_SMOKE_NAMESPACE" --dry-run=server
}

smoke_shared_release() (
  local release="${HELM_SMOKE_RELEASE}-combined" chart
  chart=$(mktemp -d)
  trap 'rm -rf "$chart"' EXIT
  mkdir "$chart/charts"
  printf 'apiVersion: v2\nname: combined\nversion: 0.1.0\n' > "$chart/Chart.yaml"
  helm package "$CHART_DIR" "$KAFKA_GATEWAY_CHART_DIR" --destination "$chart/charts"
  helm install "$release" "$chart" -n "$HELM_SMOKE_NAMESPACE" \
    --set iggy.server.replicaCount=0,iggy.server.persistence.enabled=false,iggy.ui.enabled=false \
    --set "iggy-kafka-gateway.iggy.address=$release:8090,iggy-kafka-gateway.iggy.existingSecret.name=$release" \
    --set iggy-kafka-gateway.nodeSelector.iggy-guard-test=unscheduled
  helm upgrade "$release" "$chart" -n "$HELM_SMOKE_NAMESPACE" --reuse-values
  helm uninstall "$release" -n "$HELM_SMOKE_NAMESPACE" --wait
)

smoke_stateful_set_guards() {
  local release="${HELM_SMOKE_RELEASE}-fixed"
  local stopped=(-f "$CHART_DIR/examples/cluster-statefulset.yaml" --set 'server.statefulSet.stopped=true,server.image.tag=local')
  local upgrade=(upgrade "$release" "$CHART_DIR" --reuse-values)
  local claim="iggy-server-data-$release" change volumes id
  local kube=(kubectl -n "$HELM_SMOKE_NAMESPACE")

  assert_layout_rejected "server.statefulSet.enabled=false" upgrade "$HELM_SMOKE_RELEASE" "$CHART_DIR" --reset-values "${stopped[@]}"
  assert_layout_rejected "server.statefulSet.enabled=false" upgrade "$HELM_SMOKE_RELEASE" "$CHART_DIR" --reset-values "${stopped[@]}" --set fullnameOverride=renamed
  # Keep the test Pods unscheduled and their claims unprovisioned.
  helm install "$release" "$CHART_DIR" -n "$HELM_SMOKE_NAMESPACE" "${stopped[@]}" \
    --set "fullnameOverride=$release,server.persistence.storageClass=$release-unprovisioned" \
    --set server.nodeSelector.iggy-guard-test=unscheduled,server.image.pullPolicy=Never \
    --set server.persistence.size=8192Mi,server.persistence.subPath=data
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set additionalLabels.team=ops
  assert_layout_rejected "server.statefulSet.enabled=true" "${upgrade[@]}" --set server.statefulSet.enabled=false
  assert_layout_rejected "server.statefulSet.enabled=true" "${upgrade[@]}" --set server.statefulSet.enabled=false,fullnameOverride=renamed
  assert_layout_rejected "fullnameOverride" "${upgrade[@]}" --set fullnameOverride=renamed
  assert_layout_rejected "nameOverride" "${upgrade[@]}" --set nameOverride=renamed
  assert_layout_rejected "server.persistence.annotations" "${upgrade[@]}" --set server.persistence.annotations.owner=other
  for change in statefulSet.voters=4 statefulSet.clusterDomain=other.local cluster.name=other ports.tcpReplica=9191 \
    persistence.size=9Gi persistence.storageClass=other persistence.accessMode=ReadWriteMany persistence.subPath=other; do
    assert_layout_rejected "server.${change%%=*}" "${upgrade[@]}" --set "server.$change"
  done
  # A controller can create a PVC before Helm requests the first start.
  "${kube[@]}" scale "statefulset/$release" --replicas=1
  "${kube[@]}" wait --for=create "pvc/$claim-0" --timeout=60s
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set server.statefulSet.stopped=true --dry-run=server >/dev/null
  # kubectl owns spec.replicas after scaling. Match the stop request before Helm 4 applies it.
  "${kube[@]}" scale "statefulset/$release" --replicas=0
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set server.statefulSet.stopped=true
  assert_layout_rejected "Retained PVC $claim-0" "${upgrade[@]}" --set server.statefulSet.stopped=false
  volumes=$("${kube[@]}" get pvc "$claim-0" -o jsonpath='{.spec.volumeName}')
  test -z "$volumes"
  "${kube[@]}" delete pvc "$claim-0"
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set server.statefulSet.stopped=false
  for id in 0 1 2; do
    "${kube[@]}" wait --for=create "pvc/$claim-$id" --timeout=60s
  done
  "${kube[@]}" patch statefulset "$release" --type=merge -p '{"spec":{"persistentVolumeClaimRetentionPolicy":{"whenScaled":"Delete"}}}'
  assert_layout_rejected "persistentVolumeClaimRetentionPolicy" "${upgrade[@]}" --set server.statefulSet.stopped=true
  "${kube[@]}" patch statefulset "$release" --type=merge -p '{"spec":{"persistentVolumeClaimRetentionPolicy":{"whenScaled":"Retain"}}}'
  "${kube[@]}" scale "statefulset/$release" --replicas=0
  assert_layout_rejected 'has 0 replicas. The last Helm count was 3' "${upgrade[@]}"
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set server.statefulSet.stopped=true
  "${kube[@]}" patch statefulset "$release" --type=merge -p '{"spec":{"ordinals":{"start":1}}}'
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set server.statefulSet.stopped=true --dry-run=server >/dev/null
  assert_layout_rejected "spec.ordinals.start" "${upgrade[@]}" --set server.statefulSet.stopped=false
  "${kube[@]}" patch statefulset "$release" --type=merge -p '{"spec":{"ordinals":{"start":0}}}'
  helm "${upgrade[@]}" -n "$HELM_SMOKE_NAMESPACE" --set server.statefulSet.stopped=false --dry-run=server >/dev/null
  volumes=$("${kube[@]}" get pvc "$claim-0" "$claim-1" "$claim-2" -o jsonpath='{.items[*].spec.volumeName}')
  test -z "$volumes"
  "${kube[@]}" delete pvc "$claim-0" "$claim-1"
  assert_layout_rejected "PVC $claim-0 is missing" "${upgrade[@]}" --set server.statefulSet.stopped=false
  helm uninstall "$release" -n "$HELM_SMOKE_NAMESPACE" --wait

  # A retained ordinal outside a smaller proposed roster still belongs to the old cluster.
  assert_layout_rejected "Retained PVC $claim-2" install "$release" "$CHART_DIR" "${stopped[@]}" \
    --set "fullnameOverride=$release,server.statefulSet.voters=1"
  "${kube[@]}" delete pvc "$claim-2"
}

smoke_stateful_set() {
  local release="${HELM_SMOKE_RELEASE}-voters" image="$HELM_SMOKE_SERVER_IMAGE"
  local kube=(kubectl -n "$HELM_SMOKE_NAMESPACE")
  local pods=("pod/$release-0" "pod/$release-1" "pod/$release-2")
  local password id members observed primary _
  password=$(openssl rand -hex 16)
  printf 'username=iggy\npassword=%s\nclusterSharedSecret=%s\n' "$password" "$(openssl rand -base64 32)" |
    "${kube[@]}" create secret generic "$release" --from-env-file=/dev/stdin
  helm install "$release" "$CHART_DIR" -n "$HELM_SMOKE_NAMESPACE" \
    -f "$CHART_DIR/examples/cluster-statefulset.yaml" --set "fullnameOverride=$release" \
    --set "server.users.root.existingSecret.name=$release,server.cluster.auth.existingSecret.name=$release" \
    --set "server.image.repository=${image%:*},server.image.pullPolicy=Never" --set-string "server.image.tag=${image##*:}" \
    --set-string "server.env[0].name=IGGY_SHARDING_CPU_ALLOCATION,server.env[0].value=$HELM_SMOKE_SERVER_CPU_ALLOCATION" \
    --set-string 'server.env[1].name=IGGY_SHARDING_PIN_CORES,server.env[1].value=false,server.env[2].name=IGGY_MEMORY_POOL_SIZE,server.env[2].value=512 MiB'
  for id in 0 1 2; do
    "${kube[@]}" wait --for=create "${pods[id]}" --timeout="$HELM_SMOKE_TIMEOUT"
  done
  "${kube[@]}" wait --for=condition=Ready "${pods[@]}" --timeout="$HELM_SMOKE_TIMEOUT"

  # A backup can report unknown reachability. Check all three voters on the primary.
  for _ in {1..30}; do
    observed=0
    primary=""
    for id in 0 1 2; do
      if members=$(printf '%s\n' "$password" | "${kube[@]}" exec --request-timeout=15s -i "${pods[id]}" -- iggy -u iggy cluster members --list-mode list) &&
        [[ "$members" == *"observed by node $id ("* ]]; then
        observed=$((observed + 1))
        if [[ "$members" == *"observed by node $id (primary)"* ]]; then
          primary=$members
        fi
      fi
    done
    if [ "$observed" = 3 ] && [ "$(grep -Fc '|voter|voter|reachable|true' <<< "$primary")" = 3 ]; then
      printf '%s\n' "$primary"
      return
    fi
    sleep 2
  done
  printf 'Expected three distinct, reachable voters. Last primary response:\n%s\n' "$primary" >&2
  return 1
}

smoke() {
  local cleanup_after_success="$1"
  require_command helm
  require_command kubectl
  require_command curl
  require_command docker
  require_command kind
  require_command openssl

  local ui_image_tag
  local server_ping_status
  local ui_healthz_status
  local release
  local leftover_resources
  local helm_status
  local gateway_svc
  local gateway_url

  trap cleanup_smoke_state EXIT

  mkdir -p "$HELM_SMOKE_REPORT_DIR"

  for release in "${HELM_SMOKE_RELEASE}-combined" "${HELM_SMOKE_RELEASE}-fixed" "${HELM_SMOKE_RELEASE}-voters"; do
    if helm status "$release" -n "$HELM_SMOKE_NAMESPACE" >/dev/null 2>&1 ||
      kubectl -n "$HELM_SMOKE_NAMESPACE" get secret "$release" >/dev/null 2>&1 ||
      [ -n "$(kubectl -n "$HELM_SMOKE_NAMESPACE" get sts,pvc -l "app.kubernetes.io/instance=$release" -o name 2>/dev/null)" ]; then
      echo "Found leftover resources for $release. Run 'scripts/ci/test-helm.sh cleanup-smoke' before retrying." >&2
      exit 1
    fi
  done
  if ! helm status "$HELM_SMOKE_RELEASE" -n "$HELM_SMOKE_NAMESPACE" >/dev/null 2>&1; then
    leftover_resources="$(
      kubectl -n "$HELM_SMOKE_NAMESPACE" get deployment,service,secret,serviceaccount \
        -l "app.kubernetes.io/instance=${HELM_SMOKE_RELEASE}" \
        -o name 2>/dev/null || true
    )"
    if [ -n "$leftover_resources" ]; then
      cat >&2 <<EOF
Found leftover resources for a failed Helm smoke install in namespace '${HELM_SMOKE_NAMESPACE}'.
Run 'scripts/ci/test-helm.sh cleanup-smoke' once, then rerun the smoke test.
EOF
      printf '%s\n' "$leftover_resources" >&2
      exit 1
    fi
  fi

  load_smoke_images

  ui_image_tag="$(extract_values_tag ui)"

  echo "$ui_image_tag" > "$HELM_SMOKE_REPORT_DIR/ui-image-tag.txt"

  HELM_SMOKE_VALUES_FILE="$(mktemp "${TMPDIR:-/tmp}/iggy-helm-smoke-values.XXXXXX.yaml")"

  cat > "$HELM_SMOKE_VALUES_FILE" <<EOF
server:
  image:
    repository: "${HELM_SMOKE_SERVER_IMAGE%:*}"
    tag: "${HELM_SMOKE_SERVER_IMAGE##*:}"
    pullPolicy: Never
  env:
    - name: RUST_LOG
      value: info
    - name: IGGY_HTTP_ADDRESS
      value: "0.0.0.0:3000"
    - name: IGGY_TCP_ADDRESS
      value: "0.0.0.0:8090"
    - name: IGGY_QUIC_ADDRESS
      value: "0.0.0.0:8080"
    - name: IGGY_WEBSOCKET_ADDRESS
      value: "0.0.0.0:8092"
    - name: IGGY_SHARDING_CPU_ALLOCATION
      value: "${HELM_SMOKE_SERVER_CPU_ALLOCATION}"
ui:
  image:
    tag: "${ui_image_tag}"
EOF

  helm_status=0
  if helm upgrade --install "$HELM_SMOKE_RELEASE" "$CHART_DIR" \
    --atomic \
    --namespace "$HELM_SMOKE_NAMESPACE" \
    --create-namespace \
    --wait \
    --timeout "$HELM_SMOKE_TIMEOUT" \
    -f "$HELM_SMOKE_VALUES_FILE"; then
    helm_status=0
  else
    helm_status=$?
  fi

  rm -f "$HELM_SMOKE_VALUES_FILE"
  HELM_SMOKE_VALUES_FILE=""

  if [ "$helm_status" -ne 0 ]; then
    return "$helm_status"
  fi

  kubectl apply -f - <<EOF
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: iggy-server
  namespace: ${HELM_SMOKE_NAMESPACE}
spec:
  parentRefs:
    - name: ${HELM_SMOKE_GATEWAY_NAME}
      namespace: ${HELM_SMOKE_GATEWAY_NAMESPACE}
  hostnames:
    - "${HELM_SMOKE_SERVER_HOST}"
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /
      backendRefs:
        - name: ${HELM_SMOKE_RELEASE}
          port: 3000
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: iggy-ui
  namespace: ${HELM_SMOKE_NAMESPACE}
spec:
  parentRefs:
    - name: ${HELM_SMOKE_GATEWAY_NAME}
      namespace: ${HELM_SMOKE_GATEWAY_NAMESPACE}
  hostnames:
    - "${HELM_SMOKE_UI_HOST}"
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /
      backendRefs:
        - name: ${HELM_SMOKE_RELEASE}-ui
          port: 3050
EOF

  gateway_svc="$(find_gateway_service)"
  start_gateway_port_forward "$gateway_svc"
  gateway_url="http://127.0.0.1:${HELM_SMOKE_GATEWAY_PF_PORT}"

  kubectl version --client=true > "$HELM_SMOKE_REPORT_DIR/kubectl-version.txt"
  kubectl -n "$HELM_SMOKE_NAMESPACE" get pods,svc,httproutes > "$HELM_SMOKE_REPORT_DIR/resources.txt"

  for _ in $(seq 1 30); do
    server_ping_status="$(
      curl -sS -o "$HELM_SMOKE_REPORT_DIR/ping.txt" -w '%{http_code}' \
        -H "Host: ${HELM_SMOKE_SERVER_HOST}" \
        "${gateway_url}/ping" || true
    )"
    if [ "$server_ping_status" = "200" ] && grep -qx 'pong' "$HELM_SMOKE_REPORT_DIR/ping.txt"; then
      break
    fi
    sleep 2
  done

  test "$server_ping_status" = "200"
  grep -qx 'pong' "$HELM_SMOKE_REPORT_DIR/ping.txt"

  for _ in $(seq 1 30); do
    ui_healthz_status="$(
      curl -sS -o "$HELM_SMOKE_REPORT_DIR/ui-healthz.txt" -w '%{http_code}' \
        -H "Host: ${HELM_SMOKE_UI_HOST}" \
        "${gateway_url}/healthz" || true
    )"
    if [ "$ui_healthz_status" = "200" ]; then
      break
    fi
    sleep 2
  done

  test "$ui_healthz_status" = "200"

  smoke_shared_release
  smoke_stateful_set_guards
  smoke_stateful_set
  smoke_kafka_gateway

  if [ "$cleanup_after_success" = true ]; then
    cleanup_smoke
  fi
}

cleanup_smoke() {
  require_command kubectl

  if command -v helm >/dev/null 2>&1; then
    helm uninstall "$HELM_SMOKE_KAFKA_GATEWAY_RELEASE" -n "$HELM_SMOKE_NAMESPACE" >/dev/null 2>&1 || true
    helm uninstall "$HELM_SMOKE_KAFKA_GATEWAY_IGGY_RELEASE" -n "$HELM_SMOKE_NAMESPACE" >/dev/null 2>&1 || true
    helm uninstall "$HELM_SMOKE_RELEASE" -n "$HELM_SMOKE_NAMESPACE" >/dev/null 2>&1 || true
  fi

  kubectl delete namespace "$HELM_SMOKE_NAMESPACE" --ignore-not-found=true --wait=true >/dev/null 2>&1 || true
}

collect_smoke_diagnostics() {
  set +e

  mkdir -p "$HELM_SMOKE_REPORT_DIR"

  helm list -A > "$HELM_SMOKE_REPORT_DIR/helm-list.txt" 2>&1 || true
  kubectl get namespaces > "$HELM_SMOKE_REPORT_DIR/namespaces.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_GATEWAY_NAMESPACE" get all > "$HELM_SMOKE_REPORT_DIR/envoy-gateway.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" get all > "$HELM_SMOKE_REPORT_DIR/get-all.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" get sts,pdb,pvc > "$HELM_SMOKE_REPORT_DIR/voter-storage.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" logs -l "app.kubernetes.io/instance=${HELM_SMOKE_RELEASE}-voters" \
    --prefix --tail=200 > "$HELM_SMOKE_REPORT_DIR/voters.log" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" get httproutes > "$HELM_SMOKE_REPORT_DIR/httproutes.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" describe "deployment/$HELM_SMOKE_RELEASE" > "$HELM_SMOKE_REPORT_DIR/describe-deployment.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" describe "deployment/${HELM_SMOKE_RELEASE}-ui" > "$HELM_SMOKE_REPORT_DIR/describe-ui-deployment.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" describe pods > "$HELM_SMOKE_REPORT_DIR/describe-pods.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" logs "deployment/$HELM_SMOKE_RELEASE" --all-containers=true > "$HELM_SMOKE_REPORT_DIR/server.log" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" logs "deployment/${HELM_SMOKE_RELEASE}-ui" --all-containers=true > "$HELM_SMOKE_REPORT_DIR/ui.log" 2>&1 || true
  kubectl -n "$HELM_SMOKE_GATEWAY_NAMESPACE" logs deployment/envoy-gateway --all-containers=true > "$HELM_SMOKE_REPORT_DIR/envoy-gateway.log" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" logs "deployment/${HELM_SMOKE_KAFKA_GATEWAY_IGGY_RELEASE}" --all-containers=true > "$HELM_SMOKE_REPORT_DIR/kafka-gateway-iggy.log" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" describe statefulset -l "app.kubernetes.io/instance=${HELM_SMOKE_KAFKA_GATEWAY_RELEASE}" > "$HELM_SMOKE_REPORT_DIR/describe-kafka-gateway.txt" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" logs -l "app.kubernetes.io/instance=${HELM_SMOKE_KAFKA_GATEWAY_RELEASE}" --all-containers=true --prefix --tail=-1 > "$HELM_SMOKE_REPORT_DIR/kafka-gateway.log" 2>&1 || true
  kubectl -n "$HELM_SMOKE_NAMESPACE" logs -l "app.kubernetes.io/instance=${HELM_SMOKE_KAFKA_GATEWAY_RELEASE}" --all-containers=true --prefix --tail=-1 --previous > "$HELM_SMOKE_REPORT_DIR/kafka-gateway-previous.log" 2>&1 || true

  if command -v kind >/dev/null 2>&1; then
    kind export logs "$HELM_SMOKE_REPORT_DIR/kind-logs" --name "$HELM_SMOKE_KIND_NAME" >/dev/null 2>&1 || true
  fi
}

main() {
  local command
  local smoke_cleanup=false

  if [ $# -lt 1 ]; then
    usage
    exit 1
  fi

  command="$1"
  shift

  while [ $# -gt 0 ]; do
    case "$1" in
      --cleanup)
        smoke_cleanup=true
        ;;
      --help|-h|help)
        usage
        exit 0
        ;;
      *)
        echo "Error: unknown option '$1'" >&2
        usage
        exit 1
        ;;
    esac
    shift
  done

  case "$command" in
    validate)
      if [ "$smoke_cleanup" = true ]; then
        echo "Error: --cleanup is only supported with the smoke command" >&2
        exit 1
      fi
      validate
      ;;
    smoke)
      smoke "$smoke_cleanup"
      ;;
    cleanup-smoke)
      if [ "$smoke_cleanup" = true ]; then
        echo "Error: --cleanup is only supported with the smoke command" >&2
        exit 1
      fi
      cleanup_smoke
      ;;
    collect-smoke-diagnostics)
      if [ "$smoke_cleanup" = true ]; then
        echo "Error: --cleanup is only supported with the smoke command" >&2
        exit 1
      fi
      collect_smoke_diagnostics
      ;;
    --help|-h|help)
      usage
      ;;
    *)
      echo "Error: unknown command '$command'" >&2
      usage
      exit 1
      ;;
  esac
}

main "$@"
