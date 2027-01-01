{{- /*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
*/ -}}

{{- define "iggy.headlessName" -}}
  {{- printf "%s-headless" (include "iggy.fullname" .) }}
{{- end }}

{{- define "iggy.voterClaimPattern" -}}
  {{- printf "^iggy-server-data-%s-[0-9]+$" (include "iggy.fullname" .) }}
{{- end }}

{{/* Only a release installed stopped may start without existing claims. */}}
{{- define "iggy.guardServerLayout" -}}
  {{- $statefulSet := .Values.server.statefulSet | default dict }}
  {{- range $key, $_ := $statefulSet }}
    {{- if not (has $key (list "enabled" "voters" "stopped" "clusterDomain" "startupProbeFailureThreshold" "terminationGracePeriodSeconds")) }}
      {{- fail (printf "Unknown server.statefulSet.%s. Check the spelling against values.yaml." $key) }}
    {{- end }}
  {{- end }}
  {{- if and (hasKey $statefulSet "enabled") (not (kindIs "bool" $statefulSet.enabled)) }}
    {{- fail "Set server.statefulSet.enabled to true or false." }}
  {{- end }}
  {{- if $statefulSet.enabled }}
    {{- include "iggy.validateStatefulSet" . }}
  {{- end }}
  {{- $firstStart := .Release.IsInstall }}
  {{- if .Release.IsUpgrade }}
    {{- /* The proposed name can change, even on an upgrade that disables the server. */}}
    {{- $sets := lookup "apps/v1" "StatefulSet" .Release.Namespace "" }}
    {{- $installed := dict }}
    {{- range $sets.items }}
      {{- $instance := get (.spec.selector.matchLabels | default dict) "app.kubernetes.io/instance" }}
      {{- $annotations := .metadata.annotations | default dict }}
      {{- $owned := and (eq (get $annotations "meta.helm.sh/release-name") $.Release.Name) (eq (get $annotations "meta.helm.sh/release-namespace") $.Release.Namespace) }}
      {{- $claim := first (.spec.volumeClaimTemplates | default list) }}
      {{- if and $owned (eq $instance $.Release.Name) $claim (eq $claim.metadata.name "iggy-server-data") }}
        {{- if not $statefulSet.enabled }}
          {{- fail "Keep server.statefulSet.enabled=true for this release. Use server.statefulSet.stopped=true to stop the voters." }}
        {{- end }}
        {{- if ne .metadata.name (include "iggy.fullname" $) }}
          {{- fail (printf "Restore the installed nameOverride and fullnameOverride. The StatefulSet name is fixed at %s." .metadata.name) }}
        {{- end }}
        {{- $installed = . }}
      {{- end }}
    {{- end }}
    {{- if $installed }}
      {{- include "iggy.checkInstalledVoters" (dict "root" . "installed" $installed) }}
      {{- $firstStart = eq (index $installed.metadata.annotations "iggy.apache.org/awaiting-first-start") "true" }}
    {{- else if and $statefulSet.enabled (hasKey $sets "items") }}
      {{- fail "No installed server StatefulSet for this release. Keep server.statefulSet.enabled=false for Deployments. For a missing StatefulSet, preserve the claims and restore the original workload." }}
    {{- end }}
  {{- else if and $statefulSet.enabled (lookup "apps/v1" "Deployment" .Release.Namespace (include "iggy.fullname" .)) }}
    {{- fail "Keep server.statefulSet.enabled=false for a Deployment release. Install a new cluster under a different name." }}
  {{- end }}
  {{- if and $statefulSet.enabled (or .Release.IsInstall (not $statefulSet.stopped)) }}
    {{- include "iggy.checkVoterClaims" (dict "root" . "firstStart" $firstStart) }}
  {{- end }}
  {{- if and $statefulSet.enabled $statefulSet.stopped $firstStart }}true{{ end }}
{{- end }}

{{- define "iggy.validateStatefulSet" -}}
  {{- $server := .Values.server }}
  {{- $statefulSet := $server.statefulSet }}
  {{- $cluster := $server.cluster }}
  {{- $join := $cluster.join | default dict }}
  {{- $grant := $join.existingSecret | default dict }}
  {{- if not (semverCompare ">=1.32-0" .Capabilities.KubeVersion.GitVersion) }}
    {{- fail "server.statefulSet.enabled requires Kubernetes 1.32+ for the Pod index label. Set --kube-version when rendering offline." }}
  {{- end }}
  {{- if or (ne (toJson $server.enabled) "true") (ne (toJson $cluster.enabled) "true") }}
    {{- fail "Set server.enabled=true and server.cluster.enabled=true for a StatefulSet." }}
  {{- end }}
  {{- if not (and (kindIs "string" $cluster.name) (trim $cluster.name)) }}
    {{- fail "Set server.cluster.name to a nonempty string before installing a StatefulSet." }}
  {{- end }}
  {{- /* Older servers infer the type of IGGY_CLUSTER_NAME even for quoted Helm strings. */}}
  {{- $number := `(?i)^[+-]?(([0-9]+[.]?[0-9]*|[.][0-9]+)(e[+-]?[0-9]+)?|inf(inity)?|nan)$` }}
  {{- if or (has (lower $cluster.name) (list "true" "false")) (regexMatch $number $cluster.name) (and (hasPrefix "[" $cluster.name) (hasSuffix "]" $cluster.name)) }}
    {{- fail "Use a server.cluster.name such as iggy-2026. Older servers parse booleans, numbers and bracketed lists as non-string values." }}
  {{- end }}
  {{- if contains "$(" $cluster.name }}
    {{- fail "Use a literal server.cluster.name without variable references. All voters must share one cluster ID." }}
  {{- end }}
  {{- if or (not (regexMatch "^[1-9][0-9]?$" (toJson $statefulSet.voters))) (gt (int $statefulSet.voters) 32) }}
    {{- fail "Set server.statefulSet.voters to an integer from 1 to 32 at install." }}
  {{- end }}
  {{- if not (kindIs "bool" $statefulSet.stopped) }}
    {{- fail "Set server.statefulSet.stopped to true or false." }}
  {{- end }}
  {{- if ne (toJson $server.replicaCount) "1" }}
    {{- fail "Keep server.replicaCount=1. Use server.statefulSet.stopped=true for downtime." }}
  {{- end }}
  {{- if or $cluster.nodes (ne (toJson $cluster.selfReplicaId) "0") }}
    {{- fail "Leave server.cluster.nodes empty and server.cluster.selfReplicaId at 0. Pod ordinals supply the roster and IDs." }}
  {{- end }}
  {{- if or $join.enabled $join.seeds $join.endpoint $join.operationId $grant.name (and $grant.key (ne $grant.key "secret")) (hasKey $join "secret") }}
    {{- fail "Remove server.cluster.join settings. Admission requires a separate Deployment per member." }}
  {{- end }}
  {{- if $server.extraArgs }}
    {{- fail "Clear server.extraArgs. Every StatefulSet voter shares the same arguments." }}
  {{- end }}
  {{- if or (ne (toJson $cluster.auth.enabled) "true") (not $cluster.auth.existingSecret.name) }}
    {{- fail "Set server.cluster.auth.enabled=true and server.cluster.auth.existingSecret.name to the shared Secret." }}
  {{- end }}
  {{- if or $server.hostNetwork (ne $server.service.type "ClusterIP") $server.advertisedAddress }}
    {{- fail "Set server.hostNetwork=false, server.service.type=ClusterIP and leave server.advertisedAddress empty. Each voter advertises its Pod DNS name." }}
  {{- end }}
  {{- if $server.strategy }}
    {{- fail "Clear server.strategy. StatefulSet updates use OnDelete." }}
  {{- end }}
  {{- if or (ne (toJson $server.persistence.enabled) "true") $server.persistence.existingClaim }}
    {{- fail "Set server.persistence.enabled=true and clear server.persistence.existingClaim. Each voter needs its own claim." }}
  {{- end }}
  {{- $subPath := $server.persistence.subPath }}
  {{- if or (not (kindIs "string" $subPath)) (and $subPath (or (isAbs $subPath) (ne (clean $subPath) $subPath) (has ".." (splitList "/" $subPath)))) }}
    {{- fail "Set server.persistence.subPath to a relative directory without traversal or leave it empty." }}
  {{- end }}
  {{- if not (regexMatch "^[a-z]([-a-z0-9]*[a-z0-9])?$" (include "iggy.fullname" .)) }}
    {{- fail "Use a lowercase DNS label starting with a letter for the release name or fullnameOverride." }}
  {{- end }}
  {{- /* The controller-revision-hash Pod label appends a hyphen and up to ten decimal digits. */}}
  {{- if gt (len (include "iggy.fullname" .)) 52 }}
    {{- fail "Shorten the release name or fullnameOverride to keep the StatefulSet name within 52 characters." }}
  {{- end }}
  {{- if not (and (kindIs "string" $statefulSet.clusterDomain) $statefulSet.clusterDomain) }}
    {{- fail "Set server.statefulSet.clusterDomain to the Kubernetes DNS suffix, for example cluster.local." }}
  {{- end }}
  {{- $maxInt32 := 2147483647 }}
  {{- range $key := list "startupProbeFailureThreshold" "terminationGracePeriodSeconds" }}
    {{- $value := get $statefulSet $key | toJson }}
    {{- if or (not (regexMatch "^[1-9][0-9]*$" $value)) (gt (int64 $value) $maxInt32) }}
      {{- fail (printf "Set server.statefulSet.%s to a positive integer up to %d." $key $maxInt32) }}
    {{- end }}
  {{- end }}
  {{- $ports := dict }}
  {{- range $key := list "http" "tcp" "websocket" "tcpReplica" "quic" }}
    {{- $port := get $server.ports $key | toJson }}
    {{- if or (not (regexMatch "^[1-9][0-9]{0,4}$" $port)) (gt (int $port) 65535) }}
      {{- fail (printf "Set server.ports.%s to an integer from 1 to 65535." $key) }}
    {{- end }}
    {{- if hasKey $ports $port }}
      {{- fail (printf "Set server.ports.%s and server.ports.%s to different ports. The roster requires five distinct ports including QUIC." $key (get $ports $port)) }}
    {{- end }}
    {{- $_ := set $ports $port $key }}
  {{- end }}
  {{- include "iggy.validateReplicaImage" . }}
  {{- include "iggy.validateStatefulSetOverrides" . }}
{{- end }}

{{- define "iggy.validateStatefulSetOverrides" -}}
  {{- $server := .Values.server }}
  {{- range $key := list "apps.kubernetes.io/pod-index" "app.kubernetes.io/name" "app.kubernetes.io/instance" }}
    {{- if hasKey $.Values.additionalLabels $key }}
      {{- fail (printf "Remove %s from additionalLabels. The StatefulSet manages Pod identity." $key) }}
    {{- end }}
  {{- end }}
  {{- $reserved := list "POD_INDEX" "IGGY_PATH" "IGGY_CONFIG_PATH" "IGGY_ENV_PATH" "IGGY_REPLICA_ID" "IGGY_NODE_ADVERTISED_ADDRESS" "IGGY_NODE_ADVERTISED_ADDRESSES" }}
  {{- range $server.env }}
    {{- $listener := regexMatch "^IGGY_(HTTP|TCP|QUIC|WEBSOCKET)_(ADDRESS|ENABLED)$" .name }}
    {{- $credential := regexMatch "^IGGY_(ROOT_|HTTP_JWT_.*SECRET|ENCRYPTION_(KEY|PREVIOUS_KEYS))" .name }}
    {{- if or (has .name $reserved) $listener $credential (regexMatch "^IGGY_CLUSTER_(NODES|JOIN|AUTH)(_|$)" .name) }}
      {{- fail (printf "Remove %s from server.env. The StatefulSet manages this setting." .name) }}
    {{- end }}
  {{- end }}
  {{- $volumes := dict "iggy-server-data" true }}
  {{- $claims := include "iggy.voterClaimPattern" . }}
  {{- range $server.extraVolumes }}
    {{- if hasKey $volumes .name }}
      {{- fail (printf "Choose a unique server.extraVolumes name. %s is already in use." .name) }}
    {{- end }}
    {{- $_ := set $volumes .name true }}
    {{- if and .persistentVolumeClaim (regexMatch $claims .persistentVolumeClaim.claimName) }}
      {{- fail "Remove voter claims from server.extraVolumes. Only the owning Pod may mount each claim." }}
    {{- end }}
  {{- end }}
  {{- $mounts := $server.extraVolumeMounts | default list }}
  {{- range $server.initContainers }}
    {{- $mounts = concat $mounts (.volumeMounts | default list) (.volumeDevices | default list) }}
  {{- end }}
  {{- range $mounts }}
    {{- $path := clean (coalesce .mountPath .devicePath ".") }}
    {{- $parent := printf "%s/" $path }}
    {{- if or (eq .name "iggy-server-data") (not (isAbs $path)) (eq $path "/") (hasPrefix $parent "/app/core/server/config.toml/") (hasPrefix "/app/local_data/" $parent) (has $path (list "/.env" "/app/.env")) }}
      {{- fail (printf "Invalid mount %q at %q in server.extraVolumeMounts or server.initContainers. Use an absolute path and avoid iggy-server-data, server configuration and /app/local_data." .name $path) }}
    {{- end }}
  {{- end }}
{{- end }}

{{- define "iggy.checkVoterClaims" -}}
  {{- $claims := lookup "v1" "PersistentVolumeClaim" .root.Release.Namespace "" }}
  {{- $name := include "iggy.fullname" .root }}
  {{- $pattern := include "iggy.voterClaimPattern" .root }}
  {{- $present := dict }}
  {{- range $claims.items }}
    {{- if or (eq .metadata.name $name) (regexMatch $pattern .metadata.name) }}
      {{- if $.firstStart }}
        {{- fail (printf "Retained PVC %s conflicts with a new StatefulSet. Preserve the claims and follow the retained claim recovery procedure in the Helm guide." .metadata.name) }}
      {{- end }}
      {{- if not .metadata.deletionTimestamp }}
        {{- $_ := set $present .metadata.name true }}
      {{- end }}
    {{- end }}
  {{- end }}
  {{- if and (not .firstStart) (hasKey $claims "items") }}
    {{- range $id := until (int .root.Values.server.statefulSet.voters) }}
      {{- $claim := printf "iggy-server-data-%s-%d" $name $id }}
      {{- if not (hasKey $present $claim) }}
        {{- fail (printf "PVC %s is missing or terminating. Stop the voters and recover the original disk or a consistent backup before starting." $claim) }}
      {{- end }}
    {{- end }}
  {{- end }}
{{- end }}

{{- define "iggy.checkInstalledVoters" -}}
  {{- $server := .root.Values.server }}
  {{- $spec := .installed.spec }}
  {{- $container := first $spec.template.spec.containers }}
  {{- if not (deepEqual $spec.selector.matchLabels (include "iggy.selectorLabels" .root | fromYaml)) }}
    {{- fail "Restore the installed nameOverride. The server selector is fixed." }}
  {{- end }}
  {{- $retention := $spec.persistentVolumeClaimRetentionPolicy | default dict }}
  {{- if or (ne ($retention.whenScaled | default "Retain") "Retain") (ne ($retention.whenDeleted | default "Retain") "Retain") }}
    {{- fail "Restore persistentVolumeClaimRetentionPolicy.whenScaled and whenDeleted to Retain before changing the StatefulSet." }}
  {{- end }}
  {{- $env := dict }}
  {{- $voters := 0 }}
  {{- range $container.env }}
    {{- $_ := set $env .name .value }}
    {{- if regexMatch "^IGGY_CLUSTER_NODES_[0-9]+_REPLICA_ID$" .name }}
      {{- $voters = add1 $voters }}
    {{- end }}
  {{- end }}
  {{- if ne (int $server.statefulSet.voters) (int $voters) }}
    {{- fail (printf "server.statefulSet.voters is fixed at %d for this release. Restore %d to upgrade." $voters $voters) }}
  {{- end }}
  {{- /* A direct scale changes spec.replicas without updating the last Helm request. Keep a corrective stop available. */}}
  {{- $annotations := .installed.metadata.annotations | default dict }}
  {{- $expectedReplicas := get $annotations "iggy.apache.org/desired-replicas" | default "unknown" }}
  {{- if and (not $server.statefulSet.stopped) (ne (toString $spec.replicas) $expectedReplicas) }}
    {{- fail (printf "StatefulSet %s has %v replicas. The last Helm count was %s. Check external scaling and voter disks before starting Pods. Use server.statefulSet.stopped=true for a coordinated stop." .installed.metadata.name $spec.replicas $expectedReplicas) }}
  {{- end }}
  {{- $ordinals := $spec.ordinals | default dict }}
  {{- if and (not $server.statefulSet.stopped) (ne (int $ordinals.start) 0) }}
    {{- fail "Restore spec.ordinals.start to 0 and verify the voter disks before starting Pods. Use server.statefulSet.stopped=true for a coordinated stop." }}
  {{- end }}
  {{- if ne $server.cluster.name $env.IGGY_CLUSTER_NAME }}
    {{- fail (printf "Restore server.cluster.name to %q. It identifies the cluster on disk." $env.IGGY_CLUSTER_NAME) }}
  {{- end }}
  {{- range include "iggy.clusterEnv" .root | fromYamlArray }}
    {{- $fixed := or (hasPrefix "IGGY_CLUSTER_NODES_" .name) (eq .name "IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER") }}
    {{- if and $fixed (ne (get $env .name) .value) }}
      {{- if contains "_PORTS_" .name }}
        {{- $port := last (splitList "_PORTS_" .name) | lower | replace "tcp_replica" "tcpReplica" }}
        {{- fail (printf "Restore server.ports.%s to %s for the installed voters." $port (get $env .name)) }}
      {{- end }}
      {{- fail (printf "Restore server.statefulSet.clusterDomain and the original roster. %s is fixed at %q." .name (get $env .name)) }}
    {{- end }}
  {{- end }}
  {{- $claim := first $spec.volumeClaimTemplates }}
  {{- if not (deepEqual ($claim.metadata.annotations | default dict) ($server.persistence.annotations | default dict)) }}
    {{- fail "Restore the installed server.persistence.annotations. The claim template is immutable." }}
  {{- end }}
  {{- $size := get $annotations "iggy.apache.org/claim-size" | default $claim.spec.resources.requests.storage }}
  {{- $expected := include "iggy.pvcSpec" .root | fromYaml }}
  {{- if ne $size $expected.resources.requests.storage }}
    {{- fail (printf "Restore server.persistence.size to %s. Expand individual PVCs separately." $size) }}
  {{- end }}
  {{- if ne $claim.spec.storageClassName $expected.storageClassName }}
    {{- fail "Restore the installed server.persistence.storageClass. The claim template is immutable." }}
  {{- end }}
  {{- if not (deepEqual $claim.spec.accessModes $expected.accessModes) }}
    {{- fail "Restore the installed server.persistence.accessMode. The claim template is immutable." }}
  {{- end }}
  {{- $mounted := false }}
  {{- range $container.volumeMounts }}
    {{- if eq .name "iggy-server-data" }}
      {{- $mounted = and (eq .mountPath "/app/local_data") (eq .subPath (include "iggy.dataSubPath" $.root)) }}
    {{- end }}
  {{- end }}
  {{- if or (not $mounted) (ne $env.IGGY_PATH "/app/local_data") }}
    {{- fail "Restore server.persistence.subPath and the original data mount for this release." }}
  {{- end }}
{{- end }}
