# iggy

Run the Apache Iggy server and optional Web UI on Kubernetes

![Version: 0.9.0](https://img.shields.io/badge/Version-0.9.0-informational?style=flat-square) ![Type: application](https://img.shields.io/badge/Type-application-informational?style=flat-square) ![AppVersion: 0.10.1-edge.20](https://img.shields.io/badge/AppVersion-0.10.1--edge.20-informational?style=flat-square)

## Prerequisites

* Kubernetes 1.19+ for the default Deployment with `seccompProfile` or 1.32+ for a server StatefulSet. The chart also renders legacy Ingress resources for Kubernetes 1.18.
* Helm 3.2.0+ for Deployments and 3.13+ for StatefulSet server dry runs
* Permission to list StatefulSets in the namespace for every connected
  upgrade, including Deployment and UI-only upgrades. StatefulSet installs
  also need to get Deployments and list PVCs. Running upgrades list PVCs.
* PV provisioner support in the underlying infrastructure (if persistence is enabled)
* Prometheus Operator CRDs if `server.serviceMonitor.enabled=true`

### io_uring Requirements

Iggy server uses `io_uring` for high-performance async I/O. This requires:

1. **Linux kernel 5.19 or newer on the node**

   * Shard rings require `IORING_SETUP_COOP_TASKRUN` and `IORING_SETUP_TASKRUN_FLAG`.
   * Compio's asynchronous socket creation requires `IORING_OP_SOCKET`.
   * Mainline Linux provides these features starting in 5.19.
   * Older kernels fail during shard startup. The node kernel matters, not the container image.

2. **IPC_LOCK capability** - For locking memory required by io_uring
3. **Unconfined seccomp profile** - To allow io_uring syscalls

These are configured by default for the Iggy server via the chart's root-level
`securityContext` and `podSecurityContext`. The web UI uses `ui.securityContext`
and `ui.podSecurityContext`, which default to empty.

Some local or container-based Kubernetes environments may still fail during Iggy runtime
initialization if the node/kernel does not provide the `io_uring` support required by the
server runtime.

## Quick Start

**Before the first stable release, run the examples from the root of an [Apache Iggy checkout](https://github.com/apache/iggy).**

**For a published release**, pull the server chart into an empty working directory. Add `--version X.Y.Z` to select a specific release.

```bash
helm pull iggy --repo https://downloads.apache.org/iggy/helm-chart --untar --untardir helm/charts
```

From either directory, install the server and Web UI in a disposable namespace. The defaults use temporary storage and the credentials `iggy` and `changeit`.

```bash
helm install iggy ./helm/charts/iggy --wait
```

## Installation

This chart defaults to `apache/iggy:0.10.1-edge.20`. Use `helm show values ./helm/charts/iggy` to inspect the settings before installing. Choose one installation per namespace for the following examples.

### With Persistence

Before the first start, create a Secret named `iggy-credentials` with the keys `username` and `password` in the release namespace.

```bash
helm install iggy ./helm/charts/iggy --set server.persistence.enabled=true,server.persistence.size=50Gi,server.users.root.existingSecret.name=iggy-credentials --wait
```

With persistence on, the chart uses the `Recreate` strategy. A rolling update
starts the replacement server while the outgoing one is still running on the
same volume, which loses messages. Charts before 0.8.0 used a rolling update
here, so an existing release moves from `RollingUpdate` to `Recreate` on its
first upgrade. On Helm 4, run that one upgrade with
`helm upgrade --server-side=false`, as described under [Upgrades](#upgrades).

### With Custom Values File

```bash
helm install iggy ./helm/charts/iggy -f custom-values.yaml
```

If Prometheus Operator is installed and you want monitoring, set
`server.serviceMonitor.enabled=true` in `custom-values.yaml` or pass it on the
command line with `--set server.serviceMonitor.enabled=true`.

### Low Latency on a Dedicated Node

Create the [credentials Secret](#with-persistence) before the first start.

```bash
helm install iggy ./helm/charts/iggy -f helm/charts/iggy/examples/low-latency.yaml --set server.users.root.existingSecret.name=iggy-credentials --wait
```

The example requests and limits the server to 4 CPUs and 4 GiB of memory. It uses a 50 GiB volume and disables the separate Web UI. Size the volume for your write rate and retention. Use the static CPU Manager policy with `full-pcpus-only=true`. With two threads per core, `numa:auto` pins two shards on two physical cores and leaves the other siblings available to background threads. Check the CPU assignments in the server log.

The chart defaults to `MIMALLOC_ALLOW_THP=0` for the server. Set it explicitly in `server.env` to override the default. The [Helm tuning guide](https://iggy.apache.org/docs/server/helm#tune-a-server-for-low-latency) covers node placement, CPU-specific images and latency measurements.

### With a Private CA

The server image trusts the public CAs of its `ca-certificates` package. To
reach an object store behind a private CA, such as MinIO, put the CA in a
ConfigMap, mount it with `server.extraVolumes` and `server.extraVolumeMounts`,
and point `SSL_CERT_FILE` at it in `server.env`.

Use a server image with both the CA bundle and the object store client. Create the ConfigMap in the release namespace.

```bash
kubectl create configmap private-ca --from-file=ca.crt=./ca.crt
```

```yaml
server:
  extraVolumes:
    - name: private-ca
      configMap:
        name: private-ca
  extraVolumeMounts:
    - name: private-ca
      mountPath: /etc/iggy/ca
      readOnly: true
  env:
    - name: RUST_LOG
      value: info
    - name: SSL_CERT_FILE
      value: /etc/iggy/ca/ca.crt
```

`SSL_CERT_FILE` replaces the system bundle, so the server then trusts only
that file. To trust the public CAs as well, build a bundle of both in a
`server.initContainers` entry that writes to an `emptyDir` volume, and mount
that volume instead.

## Cluster Mode

The default Deployment uses one release and one persistent volume per replica. Choose it for clusters that need to add or remove members. For a new cluster with a fixed roster, use [one StatefulSet](#fixed-statefulset). The chart passes `--replica-id` and sets the `IGGY_CLUSTER_*` variables from `server.cluster`.

Use the [same chart directory](#quick-start) and server image for each replica.

Create the [shared Secret](#secrets) in the release namespace first. The [Helm guide](https://iggy.apache.org/docs/server/helm) covers installation, adding and removing members, and coordinated upgrades.

**Never use `kubectl scale` or an autoscaler on the server.** The scale API
bypasses Helm. Two Deployment Pods can write to the same claim on one node
even with `ReadWriteOnce`. Scaling a StatefulSet can strand a voter or start
a Pod outside the roster. Neither operation changes membership.

### Fixed StatefulSet

Use Kubernetes 1.32 or newer with IPv4 Pod networking. Create the shared Secret in the `antithesis` namespace. The server image must support replica DNS and HTTP `/ready`.

```bash
chart=./helm/charts/iggy
helm install iggy "$chart" -n antithesis \
  -f "$chart/examples/cluster-statefulset.yaml" \
  --set-string 'server.env[0].name=IGGY_SHARDING_CPU_ALLOCATION,server.env[0].value=1' \
  --set-string 'server.env[1].name=IGGY_SHARDING_PIN_CORES,server.env[1].value=false'
for pod in iggy-{0..2}; do
  kubectl -n antithesis wait --for=create "pod/$pod" --timeout=10m
done
kubectl -n antithesis wait --for=condition=Ready pod/iggy-{0..2} --timeout=10m
```

Choose `server.statefulSet.voters` (1 to 32, default 3) and
`server.statefulSet.clusterDomain` at install. Keep `server.replicaCount=1`.
Use a literal `server.cluster.name` such as `iggy-2026`. Avoid blank names,
numbers, booleans and bracketed lists, even when quoted.
Leave the roster empty and `selfReplicaId` at zero. Each Pod takes its ID from
the Pod index label. Keep the StatefulSet name within 52 characters and
all five ports distinct, including QUIC. The chart fixes one replica
connection per peer. Omit that variable from `server.env`. Use
`--kube-version 1.32.0` or your target version for offline rendering.
Use `server.affinity` to spread production voters across nodes. The
example uses one unpinned shard per voter for single-node kind.

Clients bootstrap through `iggy`. Voter 0 uses
`iggy-0.iggy-headless.antithesis.svc.cluster.local:9090` and the retained
claim `iggy-server-data-iggy-0`. Peers and redirected clients must resolve
and reach all Pod names. External clients without that access need
Deployments with reachable advertised endpoints. Include the Pod names
in the DNS SANs for CA-backed replica TLS.

The headless Service publishes Pod DNS records even before readiness so
peers can reconnect during recovery. The client Service routes traffic
only to ready Pods. Startup and liveness use `/ping`. Readiness uses `/ready`
to check local storage and metadata recovery. [Verify recovery](https://iggy.apache.org/docs/server/helm#verify-recovery)
on every voter before sending traffic or stopping another voter.

Keep the controller, names, ports, cluster identity and disk mapping fixed.
Connected Helm operations use `lookup` to check workloads and retained
claims. A running upgrade requires `spec.ordinals.start` to be zero or
unset. The live replica count must match the
last Helm request in `iggy.apache.org/desired-replicas`. An explicit stop
remains available. [Check for external scaling](https://iggy.apache.org/docs/server/helm#check-for-external-scaling)
even when the count matches. A Helm `--dry-run=server` can miss a field
ownership conflict. Offline renders, direct changes and rollbacks can
bypass the guards. The chart refuses StatefulSet renames, a live
`Delete` retention policy and missing claims after the first start.
Follow [retained claim recovery](https://iggy.apache.org/docs/server/helm#recover-retained-claims)
after an uninstall. A fresh install cannot adopt these claims.

Updates use `OnDelete`. Follow the [replacement and recovery checks](https://iggy.apache.org/docs/server/helm#replace-one-voter)
before deleting any Pod. The disruption budget counts Pods that pass `/ready`.
For downtime use `server.statefulSet.stopped=true` to stop all voters
without changing membership. Follow the [full restart procedure](https://iggy.apache.org/docs/server/helm#stop-and-restart-all-voters)
before resuming. If a claim disappears, stop replacement writers and
recover the original disk or a consistent backup. A new disk can boot
with a different identity.

### DNS on the Pod network

`examples/cluster-dns.yaml` uses three ClusterIP Services in the `antithesis` namespace. All three Pods can share one Kubernetes node and port 9090. Use the same server image on every Pod. The chart rejects known incompatible `apache/iggy` releases for DNS rosters and join mode.

For a custom image, make sure that the binary supports replica DNS and live admission. For encryption with a custom tag, set `server.encryption.configVersion` to `flat`.

Install the voters with their respective replica IDs.

```bash
for i in 0 1 2; do
  helm upgrade --install "iggy-n$i" ./helm/charts/iggy -n antithesis \
    -f ./helm/charts/iggy/examples/cluster-dns.yaml \
    --set "server.cluster.selfReplicaId=$i"
done
```

Each `hostname` must resolve to **one replica**. Match the release names,
namespace and cluster domain to the Service names in the roster. A replica
binds its wildcard interface and dials peers by name on every reconnect.
Keep the Service internal. The chart exposes `tcp-replica` on the local DNS
member's ClusterIP only. When using replica TLS, include the hostname in the
certificate's DNS SANs. Set `advertisedAddress` for clients outside the DNS
domain. Clients must also be able to reach promoted members by their admitted
addresses.

The Service routes both client and replica traffic to Ready Pods. The HTTP
`/ping` check works before quorum. Startup and readiness probes can delay
the first replica connection. A failing readiness probe also prevents new
connections until the Pod is Ready again.

### Adding an admitted replica

With cluster authentication enabled, first run the CLI against the running
cluster as an authorized operator. Match the client ports to `server.ports`.

```bash
iggy cluster admit iggy-n3 iggy-n3.antithesis.svc.cluster.local 9090 \
  --slot 3 --tcp-port 8090 --quic-port 8080 --websocket-port 8092 --http-port 3000
```

The grant expires in one hour by default. Set `--ttl` on `admit` to change it.
Store the returned grant in the `secret` key of a separate Kubernetes Secret
named `iggy-n3-join` in `antithesis`. Keep it out of Helm values and shell
history. Set `OPERATION_ID` to the returned decimal operation ID. The overlay
references the Secret with `secretKeyRef` and keeps slot 3 out of the roster.

Use a different replica port from the joiner's TCP, HTTP and WebSocket ports.
Listener overrides in `server.env` must use the ports in `server.ports`.
Set each voter's client ports explicitly as in the DNS example. Omitted
ports inherit `server.ports` from the joiner's release.
The startup probe allows two passes over the seeds at the default ten-second
handshake timeout, plus five minutes for startup.

```bash
helm upgrade --install iggy-n3 ./helm/charts/iggy -n antithesis \
  -f ./helm/charts/iggy/examples/cluster-dns.yaml \
  -f ./helm/charts/iggy/examples/cluster-join.yaml \
  --set-string "server.cluster.join.operationId=$OPERATION_ID"
```

List all current voters as seeds so the joiner can reach the primary for its
first binding. To replace a released slot such as 0 after reconfiguration,
set `server.cluster.nodes: []` and supply the reserved ID and current seeds.
For empty discovery the chart mounts a minimal config with `nodes = []`
through `IGGY_CONFIG_PATH` to clear the embedded roster.

A bound learner can appear in `iggy cluster members` before it saves
`join.record`. Wait for the new Pod to become Ready before removing the
Secret reference. Promotion is a separate management operation.

```bash
kubectl rollout status deployment/iggy-n3 -n antithesis
```

After the rollout succeeds, repeat the upgrade with
`--set-string server.cluster.join.existingSecret.name=""`. Keep the same PVC,
slot, seeds, endpoint, operation ID and shared authentication Secret.
When retiring a release, follow the [scale-in steps](https://iggy.apache.org/docs/server/helm#scale-in)
to remove the external join Secret and handle the retained disk.

### Literal IPs

`examples/cluster-3-node.yaml` uses `hostNetwork: true`. Set each `ip` to
the address owned by the matching node and pin the release to it.

```bash
for i in 0 1 2; do
  helm upgrade --install "iggy-n$i" ./helm/charts/iggy \
    -f ./helm/charts/iggy/examples/cluster-3-node.yaml \
    --set "server.cluster.selfReplicaId=$i" \
    --set "server.nodeSelector.kubernetes\.io/hostname=node-$i"
done
```

A literal replica listener binds that IP directly. Only disable
`server.cluster.requireHostNetwork` when the Pod itself owns the address.

### Roster rules

These settings apply to Deployment members.

* The initial voters share the same `server.cluster.nodes` list and set
  `selfReplicaId` per release. A joiner may use an empty discovery list.
* `replicaId` values are unique and cover `0..N-1` for an `N`-node roster.
* Each roster entry requires `ports.tcpReplica`. The chart fills other
  missing ports from `server.ports`. A joiner takes its replica port from
  `server.cluster.join.endpoint`. Use decimal ports without leading zeros.
* `server.cluster.name` is hashed into the on-disk cluster id on first boot.
  Changing it later makes the server refuse to start against existing data.
* Set exactly one of `ip` (literal) or `hostname` (bare DNS name) per node.
  Both types can appear in the same roster. A DNS name in `ip` is invalid.

### Secrets

Use one Secret for initial root credentials and the shared cluster keys. Set `IGGY_ROOT_PASSWORD` to the chosen root password. The DNS and StatefulSet examples use the `antithesis` namespace. Create that namespace first. For the literal IP example, replace `antithesis` with the namespace of the releases.

```bash
JWT="$(head -c 32 /dev/urandom | base64)"
kubectl -n antithesis create secret generic iggy-cluster-secrets \
  --from-literal=username=iggy \
  --from-literal=password="${IGGY_ROOT_PASSWORD:?set IGGY_ROOT_PASSWORD}" \
  --from-literal=clusterSharedSecret="$(head -c 32 /dev/urandom | base64)" \
  --from-literal=jwtEncodingSecret="$JWT" \
  --from-literal=jwtDecodingSecret="$JWT" \
  --from-literal=encryptionKey="$(head -c 32 /dev/urandom | base64)"
```

`examples/cluster-3-node.yaml` points `server.users.root`, `server.encryption`,
`server.jwt` and `server.cluster.auth` at that one Secret. All four also accept
an inline value, which the chart turns into a Secret of its own:
`<release>-root-credentials` for the root username and password,
`<release>-secrets` for the other three. That is convenient for a single node
and a poor fit for a cluster, since the value then lives in every release's
stored values.

* **`server.users.root`** must use the same Secret on every node. Older images create the root account independently on each replica. Images with journaled root initialization replicate the first leader's account and recover it on restart. Supply the same initial credentials to every replica so that any node can initialize root after a promotion.
* **`server.cluster.auth`** makes every replica connection complete an
  authenticated handshake or be rejected. The key is at least 32 bytes of
  CSPRNG output. Turning it on or off is a coordinated restart of the whole
  cluster: a node that authenticates cannot talk to one that does not.
* **`server.encryption`** encrypts data at rest with AES-256-GCM under a
  32-byte base64 key that every node must hold. A node holding a different key
  cannot read what its peers wrote. The chart selects the legacy
  `[system.encryption]` configuration for versioned images through
  `0.9.0-edge.7`, and the flat `[encryption]` configuration for later ones,
  including its pinned image. Custom tags require an explicit `flat` or
  `legacy` layout. Both layouts encrypt message payloads and state commands
  under that key and leave data unencrypted with `enabled` false. Server
  builds from `0.9.1-edge.2`, with the flat layout, give every encrypted
  stream its own key, stored wrapped under a key derived from the configured
  one. With `enabled` true, streams created without their own key get a
  generated one. With `enabled` false and a key set, only streams created with
  their own key are encrypted. A stream created unencrypted stays unencrypted.
  A standalone node that cannot open a stored stream key refuses to boot, while
  a cluster node starts and serves that stream once a wrap it can open has
  committed. To rotate the server key on such a build, set the new key, put
  the retiring ones in `server.encryption.previousKeys` (or under
  `existingSecret.previousKeysKey` in the existing Secret), and follow the
  procedure in the [server README](https://github.com/apache/iggy/blob/master/core/server/README.md#stream-encryption).
  The retiring keys reach the server through the Secret, like the key itself.
  Phase 2 empties `previousKeys` and sets
  `IGGY_ENCRYPTION_RETIRED_KEK_FINGERPRINTS` to the old key's fingerprint as a
  JSON array through `server.env`. Once every stream has dropped the old wrap,
  clear `IGGY_ENCRYPTION_RETIRED_KEK_FINGERPRINTS` from `server.env` on every
  node. A stream holds at most three wraps, so retire an old fingerprint before
  adding a fourth key. Fingerprints are not secret, so that entry is a plain
  value.
* **`server.jwt`** makes HTTP bearer tokens valid on every node and survive a
  restart. With `cluster.auth` enabled the server already derives a cluster-wide
  key from the replica PSK, so setting the JWT secrets is an alternative to that
  rather than an addition; setting them anyway keeps tokens working if auth is
  later turned off.

None of the encryption, JWT and replica-auth values is written to the data
directory, and each is masked as `******` in the startup log.

### Storage

For Deployments, give each replica a dedicated PVC with `server.persistence.enabled=true`
or mount writable persistent storage at `IGGY_PATH` through `server.extraVolumes`
and `server.extraVolumeMounts`. For Deployment members the chart sets
`IGGY_PATH=/app/local_data` unless you specify a path in `server.env`.
This overrides the data path in a custom config file.

A DNS replica can move to another node if its volume can move with it.
For `hostPath`, pin the release to the node holding the directory with
`server.nodeSelector`. The same path on another node can be empty. A literal
host IP also requires matching node placement. Standalone development
installs can still use ephemeral storage.

### What the chart refuses

`server.replicaCount > 1` fails at render time. Scaling the server Deployment
produces N independent servers behind one Service, all writing the same PVC
subpath with no lock between them, which corrupts the data directory while
`helm --wait` still reports success. The chart ships no HorizontalPodAutoscaler
for the same reason. To expand a running cluster, admit a new replica and install
its own release.

## Upgrades

Remove `IGGY_MEMORY_POOL_*` and `IGGY_SYSTEM_MEMORY_POOL_*` from `server.env`
and any injected environment before upgrading. The server rejects these
settings even if the old pool was disabled. No replacement is needed.

### Moving from source chart 0.9.0 to a stable package

Stable chart versions follow the server version. The server and Web UI default to `IfNotPresent` instead of `Always`, and the Web UI uses a stable tag instead of `edge`. Review your image overrides before upgrading.

The new `MIMALLOC_ALLOW_THP=0` default changes the Pod template even with a pinned image. Back up your data first. A Deployment replaces its Pod, which deletes the default `emptyDir` data and causes downtime with `Recreate`. A StatefulSet uses `OnDelete`, so existing Pods keep their settings until you replace them. Follow the [cluster upgrade guide](https://iggy.apache.org/docs/server/helm#upgrade-a-cluster-to-replica-wire-revision-17) for incompatible server versions.

Allow time for recovery before the startup probe restarts the server. Set `server.startupProbeFailureThreshold` for Deployments or `server.statefulSet.startupProbeFailureThreshold` for StatefulSets. Both default to 30 attempts at 10-second intervals. A joining Deployment adds two attempts per seed.

### Check environment variables

Remove duplicate names from `server.env` before upgrading. Rendering also
fails if an entry overrides generated root credentials, Secret-backed
settings, the cluster name, enabled flag, roster or active join settings.
For Deployments, configure the roster in `server.cluster.nodes` and reference the join grant through
`server.cluster.join.existingSecret`. The chart supplies wildcard addresses
for listeners omitted from `server.env`. You can still override a listener
address once, for example with `IGGY_HTTP_ADDRESS`.

### Cluster upgrades

Every cluster member now needs persistent storage at `IGGY_PATH`.
Move any ephemeral data to persistent storage before replacing a Pod.
Check the [storage settings](#storage) and preserve the original data path.
Literal-IP replicas keep the Service ports in `server.ports`. Named targets
route to the Pod's roster ports. DNS replicas expose their roster ports
directly so that other replicas can dial the Service by name.

Replica wire revision 15 requires a [coordinated restart](https://iggy.apache.org/docs/server/helm#upgrade-a-cluster-to-replica-wire-revision-15)
from revision 14. Stop every replica and back up all volumes together.
The new server reads v1 records,
but older servers cannot read v2 join, bootstrap and DNS formation records.
Restore the backups for a rollback. A change to a DNS answer requires no
configuration change. Changing a bound name or rewriting the formation
through Helm values is unsupported.

Clustered Deployments use `Recreate` to avoid overlapping Pods with the same
replica identity. For compatible releases upgrade one at a time and wait
for quorum to recover. Switching from `RollingUpdate` to `Recreate` can fail
on Helm 4 if server-side apply preserves the old `rollingUpdate` block.

On Helm 4, run that one upgrade with `helm upgrade --server-side=false`, which
replaces the strategy in place. Helm 3 has no such flag, since it does not use
server-side apply. Set `server.strategy` explicitly if you want a different
strategy.

## Upgrading from chart 0.7

Chart 0.8 moves the default image from `0.9.0-edge.6` to the `0.10.0` release.

* **Data does not carry over.** `0.10.0` refuses to start on a data directory
  written by an earlier server, including `0.9.0` and its edge builds, with
  `storage at local_data does not match this build's storage format; startup
  refused without modifying data. No in-place upgrade is supported`. A release
  with persistence on needs a new, empty volume for `0.10.0`, so install
  `0.10.0` as a new release with its own volume. Move the
  streams, topics, users and consumer offsets you need across by recreating
  them and replaying the messages, and give topics that used
  `enforce_fsync=true` explicit durability when you recreate them. If an
  upgrade is attempted on the old volume, the server leaves it unchanged, so
  `helm rollback` to the previous revision brings the release back with its
  data.
* **`IGGY_SYSTEM_*` variables in `server.env`.** `0.10.0` refuses to start on
  variables from the old config layout. Rename `IGGY_SYSTEM_PATH`,
  `IGGY_SYSTEM_RUNTIME_*`, `IGGY_SYSTEM_LOGGING_*`,
  `IGGY_SYSTEM_ENCRYPTION_*`, `IGGY_SYSTEM_PARTITION_*` and
  `IGGY_SYSTEM_SHARDING_*` by dropping `SYSTEM_`, for example
  `IGGY_SYSTEM_SHARDING_CPU_ALLOCATION` to
  `IGGY_SHARDING_CPU_ALLOCATION`. Remove any other `IGGY_SYSTEM_*`,
  `IGGY_STREAM_*`, `IGGY_TOPIC_*`, `IGGY_EXTRA_*` and `IGGY_PARTITION_PATH`
  variables. `IGGY_PARTITION_CONSUMER_OFFSET_ENFORCE_FSYNC` is replaced by the
  `consumer_offset_durability` topic option, and
  `IGGY_CONSUMER_GROUP_SESSION_TIMEOUT` by 1.2 times
  `IGGY_HEARTBEAT_INTERVAL`.
* **Update strategy.** With persistence on, the Deployment moves from
  `RollingUpdate` to `Recreate`. On Helm 4, run the upgrade or rollback that
  changes it with `--server-side=false`, as described under
  [Upgrades](#upgrades).
* **Encryption key rotation.** `server.encryption.previousKeys` and
  `existingSecret.previousKeysKey` need server `0.9.1-edge.2` or later. The
  chart rejects inline previous keys on an older image and leaves
  `IGGY_ENCRYPTION_PREVIOUS_KEYS` out of its environment.

## Upgrading from chart 0.6

Chart 0.7 acts on `server.encryption.key` and `server.encryption.existingSecret.name` even when `server.encryption.enabled` is false, because a server build with per-stream keys needs the configured key to accept client stream keys and to open the stream keys it already stored. A key left in the values with `enabled` false now creates the `<release>-secrets` Secret and reaches the server, and a key that does not decode to 32 bytes fails the render instead of being ignored. Remove a leftover key before upgrading if the release should run without one. A `server.encryption.existingSecret.name` left set with `enabled` false now renders a required reference to the `server.encryption.existingSecret.key` entry of that Secret, so the server container fails to start when the Secret lacks the entry. Add the entry or remove the name before upgrading.

## Uninstallation

```bash
helm uninstall iggy
```

## Testing

The chart CI paths are also available locally from the repository root.

### Render Validation

Validation requires Helm, Python 3 and PyYAML.

```bash
scripts/ci/test-helm.sh validate
```

If you want the pinned Linux CI tool version instead:

```bash
scripts/ci/setup-helm-tools.sh
scripts/ci/test-helm.sh validate
```

This runs `helm lint --strict` plus the CI render scenarios, including:

* default chart output
* all-features render
* legacy Kubernetes 1.18 API coverage
* server-only render
* UI-only render
* existing-secret render
* fixed StatefulSet rosters, stop and restart settings, and install notes
* versioned pulls of both packaged charts from a temporary loopback repository

### Runtime Smoke Test

The smoke path requires `helm`, `kind`, `kubectl`, `docker`, `curl` and
`openssl`. It tests upgrade guards with unprovisioned claims, then
starts three voters on real volumes and verifies their IDs and the
primary's membership report. It builds the server and CLI from this
checkout. To load an existing local build, set
`HELM_SMOKE_SERVER_IMAGE=name:tag`.

Before running the local smoke path, keep these common gotchas in mind:

* the Iggy server requires working `io_uring` support from the Kubernetes node/kernel/runtime
* the server also needs enough available memory and locked-memory headroom during startup
* `scripts/ci/test-helm.sh cleanup-smoke` removes the Helm release and smoke namespace, but it does not delete the reusable kind cluster created by `scripts/ci/setup-helm-smoke-cluster.sh`

If `helm` and `kind` are already installed:

```bash
scripts/ci/setup-helm-smoke-cluster.sh
scripts/ci/test-helm.sh smoke --cleanup
```

If you want the pinned Linux CI tool versions:

```bash
scripts/ci/setup-helm-tools.sh --install-kind
scripts/ci/setup-helm-smoke-cluster.sh
scripts/ci/test-helm.sh smoke --cleanup
```

If a previous local smoke install failed and left resources behind, reset the smoke namespace with:

```bash
scripts/ci/test-helm.sh cleanup-smoke
```

On Apple Silicon hosts, the released `arm64` server image may still fail during the runtime smoke path in kind. If your Docker setup supports amd64 emulation well enough, you can try recreating the dedicated smoke cluster with:

```bash
HELM_SMOKE_KIND_PLATFORM=linux/amd64 scripts/ci/setup-helm-smoke-cluster.sh
```

The smoke script defaults `IGGY_SHARDING_CPU_ALLOCATION=1` for the server pod so the local kind path avoids the chart's `numa:auto` default and keeps the local runtime to a single shard, which has been more reliable on containerized local nodes. If you need a different local override, set `HELM_SMOKE_SERVER_CPU_ALLOCATION` before running `scripts/ci/test-helm.sh smoke`. Pass `--cleanup` to remove the smoke namespace after a successful run; omit it if you want to inspect the deployed resources.

On smoke-test failures you can collect the same diagnostics as CI with:

```bash
scripts/ci/test-helm.sh collect-smoke-diagnostics
```

> **Note:** `scripts/ci/setup-helm-tools.sh` currently supports Linux `x86_64` only.
> On other local platforms, install equivalent `helm` and `kind` binaries yourself and then use the same scripts above.
> The runtime smoke test may still fail on some local/containerized clusters if the node/kernel does not provide the `io_uring` support required by the server runtime even after the local sharding override, or if the local environment does not provide enough memory for the server to initialize cleanly.

## Troubleshooting

### Pod CrashLoopBackOff with "Out of memory" error

If you see:

```text
Cannot create runtime: Out of memory (os error 12)
```

This means io_uring cannot lock sufficient memory. Ensure:

1. `securityContext.capabilities.add` includes `IPC_LOCK`
2. `podSecurityContext.seccompProfile.type` is `Unconfined`

These server settings are set by default but may be overridden.

### Pod CrashLoopBackOff with "Invalid argument" during server startup

If the Iggy server exits with a panic similar to:

```text
called `Result::unwrap()` on an `Err` value: Os { code: 22, kind: InvalidInput, message: "Invalid argument" }
```

the Kubernetes node may not support the `io_uring` runtime configuration required by the server.
This has been observed on local/container-based clusters even when `IPC_LOCK` and
`podSecurityContext.seccompProfile.type=Unconfined` are set.

### ServiceMonitor CRD not found

If you see:

```text
no matches for kind "ServiceMonitor" in version "monitoring.coreos.com/v1"
```

Either install Prometheus Operator or disable ServiceMonitor:

```bash
helm install iggy ./helm/charts/iggy --set server.serviceMonitor.enabled=false
```

### Server not accessible from other pods

Ensure the server binds to `0.0.0.0` instead of `127.0.0.1`. This is configured by default via environment variables:

* `IGGY_HTTP_ADDRESS=0.0.0.0:3000`
* `IGGY_TCP_ADDRESS=0.0.0.0:8090`
* `IGGY_QUIC_ADDRESS=0.0.0.0:8080`

A wildcard bind says which interfaces accept connections, not where clients
reach the pod, so the server also needs the address to publish in cluster
metadata, and refuses to start without it. The chart sets
`IGGY_NODE_ADVERTISED_ADDRESS` to the in-cluster Service DNS name; override it
with `server.advertisedAddress` when clients arrive through a LoadBalancer or an
Ingress.

In cluster mode the server ignores the variable altogether and publishes each
node's roster `hostname` or `ip`, or its `advertisedAddress` when the entry carries one, so
the chart leaves the variable out there and refuses a render that sets
`server.advertisedAddress` alongside `server.cluster.enabled`.

Declaring `IGGY_NODE_ADVERTISED_ADDRESS` in `server.env` yourself works too:
the chart then leaves its own default out, so the variable is declared once.
Give that entry a non-empty value; an empty one suppresses the chart default
and reaches the server as unset, so the render fails instead.
Setting it in `server.env` and in `server.advertisedAddress` at the same time
is refused at render time rather than resolved silently, since only the
`server.env` entry would take effect.

## Accessing the Server

### Port Forward

The UI sends requests from the browser. Set `ui.server.endpoint` to the
forwarded API URL in your Helm values and run each forward in its own terminal.

```yaml
ui:
  server:
    endpoint: http://localhost:3000
```

```bash
# HTTP API
kubectl port-forward svc/iggy 3000:3000

# Web UI
kubectl port-forward svc/iggy-ui 3050:3050
```

### Using Ingress

Use the public API origin for `ui.server.endpoint`. Set `className` and
annotations for your Ingress controller. Use `https://iggy.example.com`
when the API Ingress terminates TLS.

```yaml
server:
  ingress:
    enabled: true
    className: "<your-ingress-class>"
    annotations: {}
    hosts:
      - host: iggy.example.com
        paths:
          - path: /
            pathType: Prefix
    tls: []

ui:
  server:
    endpoint: http://iggy.example.com
  ingress:
    enabled: true
    className: "<your-ingress-class>"
    annotations: {}
    hosts:
      - host: iggy-ui.example.com
        paths:
          - path: /
            pathType: Prefix
    tls: []
```

The chart is controller-neutral and works with any Ingress controller (nginx, Traefik, HAProxy, Contour, etc.).

## Requirements

Kubernetes: `>=1.18.0-0`

## Development

### Formatting and Linting

This chart uses automated tools to maintain code quality:

| Tool | Purpose | Files |
|------|---------|-------|
| [helm-docs](https://github.com/norwoodj/helm-docs) | Auto-generate this README | `values.yaml` → `README.md` |
| [yamllint](https://github.com/adrienverge/yamllint) | YAML formatting | `values.yaml`, `Chart.yaml` |
| [helmfmt](https://github.com/digitalstudium/helmfmt) | Helm template formatting | `templates/*.yaml`, `*.tpl` |

### Local Development

```bash
# Install tools (macOS)
brew install norwoodj/tap/helm-docs
pip install "yamllint==1.38.0"
go install github.com/digitalstudium/helmfmt@latest

# Format templates
helmfmt helm/charts/iggy/

# Lint YAML files
yamllint -c helm/charts/iggy/.yamllint.yml helm/charts/iggy/

# Regenerate README after changing values.yaml
cd helm/charts/iggy && helm-docs

# Run all validations
scripts/ci/test-helm.sh validate
```

### Pre-commit Hooks

These tools are integrated with pre-commit. Install hooks with:

```bash
pre-commit install
```

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| additionalLabels | object | `{}` | Additional labels for all resources |
| fullnameOverride | string | `""` | Override full release name |
| imagePullSecrets | list | `[]` | Image pull secrets for private registries |
| nameOverride | string | `""` | Override chart name |
| podAnnotations | object | `{}` | Pod annotations |
| podSecurityContext | object | `{"seccompProfile":{"type":"Unconfined"}}` | Pod security context (server uses io_uring, requires unconfined seccomp) |
| resources | object | `{}` | Resource limits and requests for server |
| securityContext | object | `{"capabilities":{"add":["IPC_LOCK"]}}` | Container security context (server requires IPC_LOCK for io_uring) |
| server | object | `{"advertisedAddress":"","affinity":{},"cluster":{"auth":{"enabled":false,"existingSecret":{"name":"","previousSharedSecretKey":"clusterPreviousSharedSecret","sharedSecretKey":"clusterSharedSecret"},"previousSharedSecret":"","sharedSecret":""},"enabled":false,"join":{"enabled":false,"endpoint":"","existingSecret":{"key":"secret","name":""},"operationId":"","seeds":[]},"name":"iggy-cluster","nodes":[],"requireHostNetwork":true,"selfReplicaId":0},"enabled":true,"encryption":{"configVersion":"auto","enabled":false,"existingSecret":{"key":"encryptionKey","name":"","previousKeysKey":"encryptionPreviousKeys"},"key":"","previousKeys":[]},"env":[{"name":"RUST_LOG","value":"info"}],"extraArgs":[],"extraVolumeMounts":[],"extraVolumes":[],"hostNetwork":false,"image":{"pullPolicy":"Always","repository":"apache/iggy","tag":""},"ingress":{"annotations":{},"className":"","enabled":false,"hosts":[{"host":"chart-example.local","paths":[{"path":"/","pathType":"ImplementationSpecific"}]}],"tls":[]},"initContainers":[],"jwt":{"decodingSecret":"","encodingSecret":"","existingSecret":{"decodingSecretKey":"jwtDecodingSecret","encodingSecretKey":"jwtEncodingSecret","name":""}},"nodeSelector":{},"persistence":{"accessMode":"ReadWriteOnce","annotations":{},"enabled":false,"existingClaim":"","size":"8Gi","storageClass":"","subPath":""},"ports":{"http":3000,"quic":8080,"tcp":8090,"tcpReplica":9090,"websocket":8092},"replicaCount":1,"service":{"port":3000,"type":"ClusterIP"},"serviceMonitor":{"additionalLabels":{},"authorization":{},"enabled":false,"honorLabels":false,"interval":"30s","namespace":"","path":"/metrics","scrapeTimeout":"10s"},"startupProbeFailureThreshold":30,"statefulSet":{"clusterDomain":"cluster.local","enabled":false,"startupProbeFailureThreshold":30,"stopped":false,"terminationGracePeriodSeconds":60,"voters":3},"strategy":{},"tolerations":[],"users":{"root":{"createSecret":true,"existingSecret":{"name":"","passwordKey":"password","usernameKey":"username"},"password":"changeit","username":"iggy"}}}` | Iggy server configuration |
| server.advertisedAddress | string | `""` | Client-facing address published in cluster metadata. Declaring `IGGY_NODE_ADVERTISED_ADDRESS` in `server.env` instead also works, but setting both is refused at render time. Empty falls back to the in-cluster Service DNS name. Ignored in cluster mode, where the address comes from the node's roster entry, so setting both is refused there too. |
| server.affinity | object | `{}` | Affinity rules for server pods |
| server.cluster.auth | object | `{"enabled":false,"existingSecret":{"name":"","previousSharedSecretKey":"clusterPreviousSharedSecret","sharedSecretKey":"clusterSharedSecret"},"previousSharedSecret":"","sharedSecret":""}` | Replica-to-replica authentication on the consensus port. When enabled every peer must complete an authenticated handshake or be rejected, and a shared secret becomes mandatory. Enabling it on a running cluster is a coordinated-restart change, not a rolling one. |
| server.cluster.auth.enabled | bool | `false` | Require the authenticated replica handshake |
| server.cluster.auth.existingSecret.name | string | `""` | Name of an existing Secret holding the pre-shared keys |
| server.cluster.auth.existingSecret.previousSharedSecretKey | string | `"clusterPreviousSharedSecret"` | Key inside that Secret holding the retiring shared secret |
| server.cluster.auth.existingSecret.sharedSecretKey | string | `"clusterSharedSecret"` | Key inside that Secret holding the active shared secret |
| server.cluster.auth.previousSharedSecret | string | `""` | Retiring key, accepted for verification only while a rotation is in flight. Leave empty outside a rotation. |
| server.cluster.auth.sharedSecret | string | `""` | Cluster-wide pre-shared key, at least 32 bytes of CSPRNG output, byte-identical on every node. Ignored when `existingSecret.name` is set. |
| server.cluster.enabled | bool | `false` | Enable cluster (VSR consensus) mode. Deployment voters share a `nodes` roster and override only `selfReplicaId`. StatefulSet voters derive both. See the Cluster Mode section of the chart README. |
| server.cluster.join.enabled | bool | `false` | Run an already admitted replica outside the discovery roster. Set nodes to [] when rejoining a released slot through reconfigured voters. |
| server.cluster.join.endpoint | string | `""` | Admitted host:port or [IPv6]:port. |
| server.cluster.join.existingSecret.key | string | `"secret"` | Key holding the admission secret. |
| server.cluster.join.existingSecret.name | string | `""` | Secret for first binding. Omit only after the joiner is Ready on a retained PVC. |
| server.cluster.join.operationId | string | `""` | Admission operation ID as a quoted decimal string. |
| server.cluster.join.seeds | list | `[]` | Replica endpoints of the seeds in connection order. |
| server.cluster.name | string | `"iggy-cluster"` | Cluster name, byte-identical on every node. Hashed into the on-disk cluster id on first boot, so changing it later means starting from an empty data directory. |
| server.cluster.nodes | list | `[]` | Shared cluster roster. Each entry sets either a literal ip or a DNS hostname. tcpReplica is required. Other ports default to server.ports. |
| server.cluster.requireHostNetwork | bool | `true` | Require host networking for a local IP literal. Disable only when the Pod owns that IP. DNS members use the Pod network by default. |
| server.cluster.selfReplicaId | int | `0` | ID in the shared roster or the reserved ID of a joining replica. |
| server.enabled | bool | `true` | Enable the Iggy server |
| server.encryption | object | `{"configVersion":"auto","enabled":false,"existingSecret":{"key":"encryptionKey","name":"","previousKeysKey":"encryptionPreviousKeys"},"key":"","previousKeys":[]}` | Server-side encryption of message data at rest, using AES-256-GCM. Server builds from 0.9.1-edge.2 give every encrypted stream its own key, stored wrapped under a key derived from this one. Every node of a cluster must hold the identical key, or it cannot read data another node wrote. |
| server.encryption.configVersion | string | `"auto"` | Encryption config layout: `auto` selects `legacy` for released image versions through 0.9.0-edge.7 and `flat` for later ones. Set `flat` or `legacy` explicitly for custom tags. |
| server.encryption.enabled | bool | `false` | Enable encryption at rest. On server builds with per-stream keys, streams created without their own key get a generated one, and a key set while this is false still accepts streams created with their own key. |
| server.encryption.existingSecret.key | string | `"encryptionKey"` | Key inside that Secret |
| server.encryption.existingSecret.name | string | `""` | Name of an existing Secret holding the encryption key |
| server.encryption.existingSecret.previousKeysKey | string | `"encryptionPreviousKeys"` | Optional key inside that Secret holding the retiring keys, one bare key or a JSON array of at most two. Read with the `flat` layout only. |
| server.encryption.key | string | `""` | 32-byte key, base64 encoded. Ignored when `existingSecret.name` is set. Prefer `existingSecret` outside development: a value here is stored in the Helm release and readable by anyone who can read it. |
| server.encryption.previousKeys | list | `[]` | Retiring keys, at most two, base64 encoded, that still unwrap stream keys while a rotation is in flight. Needs a server build from 0.9.1-edge.2 and the `flat` layout. Stored in the generated Secret. Ignored when `existingSecret.name` is set. Leave empty outside a rotation. |
| server.env | list | `[{"name":"RUST_LOG","value":"info"}]` | Extra environment variables. Listener addresses default to a wildcard on the effective port. `MIMALLOC_ALLOW_THP` defaults to `"0"` unless declared here. |
| server.extraArgs | list | `[]` | Extra command-line arguments appended to the server entrypoint, e.g. `["--with-default-root-credentials"]` for a throwaway development install. `--replica-id` is not one of them: the chart passes it already whenever `cluster.enabled` is set. |
| server.extraVolumeMounts | list | `[]` | Extra volume mounts for the server container, as Kubernetes `VolumeMount` objects. Each one names a volume from `extraVolumes`. |
| server.extraVolumes | list | `[]` | Extra volumes for the server pod, as Kubernetes `Volume` objects, for example a ConfigMap or Secret that holds a CA bundle. To trust a private CA, mount the bundle with `extraVolumeMounts` and point `SSL_CERT_FILE` in `env` at it. |
| server.hostNetwork | bool | `false` | Share the host network for a roster that binds node IPs directly. |
| server.image.pullPolicy | string | `"Always"` | Image pull policy |
| server.image.repository | string | `"apache/iggy"` | Server image repository |
| server.image.tag | string | `""` | Server image tag. Empty uses the chart appVersion. |
| server.ingress.annotations | object | `{}` | Ingress annotations (controller-specific) |
| server.ingress.className | string | `""` | Ingress class name (controller-neutral) |
| server.ingress.enabled | bool | `false` | Enable ingress for the server |
| server.ingress.hosts | list | `[{"host":"chart-example.local","paths":[{"path":"/","pathType":"ImplementationSpecific"}]}]` | Ingress hosts configuration |
| server.ingress.tls | list | `[]` | Ingress TLS configuration |
| server.initContainers | list | `[]` | Init containers for the server pod, as Kubernetes `Container` objects. They run to completion before the server starts and can mount `extraVolumes`, for example to build a CA bundle. |
| server.jwt | object | `{"decodingSecret":"","encodingSecret":"","existingSecret":{"decodingSecretKey":"jwtDecodingSecret","encodingSecretKey":"jwtEncodingSecret","name":""}}` | Secrets used to sign and validate HTTP bearer tokens. Left unset, each node generates a random secret on every start, which invalidates tokens across restarts and keeps them node-local. Setting the identical secret on every node makes bearers valid cluster-wide and activates follower to primary HTTP forwarding; `cluster.auth.enabled` derives the same thing from the replica PSK, so it is an alternative rather than an addition. |
| server.jwt.decodingSecret | string | `""` | Decoding secret. Ignored when `existingSecret.name` is set. |
| server.jwt.encodingSecret | string | `""` | Encoding secret. Ignored when `existingSecret.name` is set. |
| server.jwt.existingSecret.decodingSecretKey | string | `"jwtDecodingSecret"` | Key inside that Secret holding the decoding secret |
| server.jwt.existingSecret.encodingSecretKey | string | `"jwtEncodingSecret"` | Key inside that Secret holding the encoding secret |
| server.jwt.existingSecret.name | string | `""` | Name of an existing Secret holding the JWT secrets |
| server.nodeSelector | object | `{}` | Node selector for server pods |
| server.persistence.accessMode | string | `"ReadWriteOnce"` | PVC access mode |
| server.persistence.annotations | object | `{}` | PVC annotations |
| server.persistence.enabled | bool | `false` | Enable persistence using PVC |
| server.persistence.existingClaim | string | `""` | Use existing PVC (requires persistence.enabled: true) |
| server.persistence.size | string | `"8Gi"` | PVC storage size |
| server.persistence.storageClass | string | `""` | Storage class for PVC (empty uses default provisioner) |
| server.persistence.subPath | string | `""` | Optional directory prefix inside the volume. The server mounts `root` or `<subPath>/root`. |
| server.ports.http | int | `3000` | HTTP API port |
| server.ports.quic | int | `8080` | QUIC protocol port (UDP) |
| server.ports.tcp | int | `8090` | TCP protocol port |
| server.ports.tcpReplica | int | `9090` | Replica port for StatefulSet voters. Deployment members use the roster or join endpoint. |
| server.ports.websocket | int | `8092` | WebSocket protocol port |
| server.replicaCount | int | `1` | Deployment only. Set to 0 to stop this member or 1 to run it. |
| server.service.port | int | `3000` | Legacy value. Configure the HTTP Service port with server.ports.http. |
| server.service.type | string | `"ClusterIP"` | Service type for the server |
| server.serviceMonitor.additionalLabels | object | `{}` | Additional labels for the ServiceMonitor |
| server.serviceMonitor.authorization | object | `{}` | Authorization for the scrape request. The metrics endpoint requires a bearer credential (e.g. a personal access token stored in a Secret): authorization:   credentials:     name: iggy-metrics-token     key: token |
| server.serviceMonitor.enabled | bool | `false` | Enable ServiceMonitor for Prometheus Operator |
| server.serviceMonitor.honorLabels | bool | `false` | Honor labels from the target |
| server.serviceMonitor.interval | string | `"30s"` | Scrape interval (fallback to Prometheus default) |
| server.serviceMonitor.namespace | string | `""` | Namespace to deploy the ServiceMonitor |
| server.serviceMonitor.path | string | `"/metrics"` | Path to scrape metrics from |
| server.serviceMonitor.scrapeTimeout | string | `"10s"` | Timeout for scrape metrics request |
| server.startupProbeFailureThreshold | int | `30` | Deployment startup attempts at 10-second intervals. Joining adds two attempts per seed. |
| server.statefulSet.clusterDomain | string | `"cluster.local"` | Kubernetes DNS suffix used in every voter hostname. Fixed at install. |
| server.statefulSet.enabled | bool | `false` | Run a new, fixed cluster in one release. Requires Kubernetes 1.32+, cluster auth and persistence. |
| server.statefulSet.startupProbeFailureThreshold | int | `30` | Startup attempts at 10-second intervals. Allow enough time for local recovery. |
| server.statefulSet.stopped | bool | `false` | Stop all Pods without changing the roster or deleting their claims. |
| server.statefulSet.terminationGracePeriodSeconds | int | `60` | Allow time for primary handoff and shard shutdown before Kubernetes kills a voter. |
| server.statefulSet.voters | int | `3` | Founding voters (1 to 32). Fixed at install, including while stopped. |
| server.strategy | object | `{}` | Deployment update strategy. Cluster members default to Recreate. Otherwise the chart chooses `Recreate` when `hostNetwork` is set, because a rolling update would wait forever for a replacement pod that cannot bind host ports the outgoing pod still holds; `Recreate` when persistence is enabled, because a rolling update starts the replacement server while the outgoing one is still running on the volume; `Recreate` when a volume from `extraVolumes` is mounted writable by the server or an init container, for the same reason, since `IGGY_PATH` can put the data directory there. Every volume source counts except `configMap`, `secret`, `downwardAPI`, `projected`, `image`, `emptyDir`, `ephemeral` and `gitRepo`, which cannot carry data from one pod to the next, and a source or mount with `readOnly: true` does not count. The Kubernetes default applies otherwise. |
| server.tolerations | list | `[]` | Tolerations for server pods |
| server.users.root.createSecret | bool | `true` | Create a secret for the root user credentials |
| server.users.root.existingSecret.name | string | `""` | Name of existing secret for root credentials |
| server.users.root.existingSecret.passwordKey | string | `"password"` | Key in secret for password |
| server.users.root.existingSecret.usernameKey | string | `"username"` | Key in secret for username |
| server.users.root.password | string | `"changeit"` | Root password |
| server.users.root.username | string | `"iggy"` | Root username |
| serviceAccount.annotations | object | `{}` | Service account annotations |
| serviceAccount.create | bool | `true` | Create a service account |
| serviceAccount.name | string | `""` | Service account name (generated if not set) |
| ui | object | `{"affinity":{},"enabled":true,"env":[],"image":{"pullPolicy":"Always","repository":"apache/iggy-web-ui","tag":"edge"},"ingress":{"annotations":{},"className":"","enabled":false,"hosts":[{"host":"chart-example.local","paths":[{"path":"/","pathType":"ImplementationSpecific"}]}],"tls":[]},"nodeSelector":{},"podSecurityContext":{},"ports":{"http":3050},"replicaCount":1,"resources":{},"securityContext":{},"server":{"endpoint":""},"service":{"port":3050,"type":"ClusterIP"},"tolerations":[]}` | Iggy web UI configuration |
| ui.affinity | object | `{}` | Affinity rules for UI pods |
| ui.enabled | bool | `true` | Enable the web UI deployment |
| ui.env | list | `[]` | Extra environment variables for UI container, a list of `name` and `value` like `server.env` |
| ui.image.pullPolicy | string | `"Always"` | UI image pull policy |
| ui.image.repository | string | `"apache/iggy-web-ui"` | UI image repository |
| ui.image.tag | string | `"edge"` | UI image tag (overrides chart appVersion) |
| ui.ingress.annotations | object | `{}` | Ingress annotations (controller-specific) |
| ui.ingress.className | string | `""` | Ingress class name (controller-neutral) |
| ui.ingress.enabled | bool | `false` | Enable ingress for the UI |
| ui.ingress.hosts | list | `[{"host":"chart-example.local","paths":[{"path":"/","pathType":"ImplementationSpecific"}]}]` | Ingress hosts configuration |
| ui.ingress.tls | list | `[]` | Ingress TLS configuration |
| ui.nodeSelector | object | `{}` | Node selector for UI pods |
| ui.podSecurityContext | object | `{}` | Pod security context for UI pods |
| ui.ports.http | int | `3050` | HTTP port for web UI |
| ui.replicaCount | int | `1` | Number of UI replicas |
| ui.resources | object | `{}` | Resource limits and requests for UI |
| ui.securityContext | object | `{}` | Container security context for UI |
| ui.server.endpoint | string | `""` | Browser-accessible API URL. Blank uses the internal Service URL. |
| ui.service.port | int | `3050` | Service port for the UI |
| ui.service.type | string | `"ClusterIP"` | Service type for the UI |
| ui.tolerations | list | `[]` | Tolerations for UI pods |

----------------------------------------------
Autogenerated from chart metadata using [helm-docs v1.15.1](https://github.com/norwoodj/helm-docs/releases/v1.15.1)
