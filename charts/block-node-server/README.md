# Helm Chart

Installs the Hiero Block Node on a Kubernetes cluster.

## Prerequisites

* [Helm 3+](https://helm.sh/docs/intro/install/)
* [Kubernetes 1.29+](https://kubernetes.io/releases/)

## Development and Test Environment Setup

For development and test environments, it is recommended to use [minikube](https://minikube.sigs.k8s.io/docs/start/).

### Basic minikube setup

```bash
minikube delete && minikube start --kubernetes-version=v1.29.0
```

### minikube setup with monitoring support

If you want to deploy the `kube-prometheus-stack` for metrics visualization:

```bash
minikube delete && minikube start \
  --kubernetes-version=v1.29.0 \
  --memory=8g \
  --bootstrapper=kubeadm \
  --extra-config=kubelet.authentication-token-webhook=true \
  --extra-config=kubelet.authorization-mode=Webhook \
  --extra-config=scheduler.bind-address=0.0.0.0 \
  --extra-config=controller-manager.bind-address=0.0.0.0
```

## Configuration

Set environment variables that will be used throughout this guide. Replace the values with appropriate values for your environment:

```bash
export RELEASE="bn-release"  # bn-release is short for block-node-release
export VERSION="0.49.0-SNAPSHOT"
```

## Installation Options

### Option 1: Template (without installing)

To generate Kubernetes manifest files without installing the chart:

1. Clone this repository
2. Navigate to the `/charts` folder
3. Run the following command:

```bash
helm template --name-template bn-release block-node-server/ --dry-run --output-dir out
```

### Option 2: Install using a published chart

#### Pull the packaged chart

```bash
helm pull oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server --version "${VERSION}"
```

#### Install with default values

```bash
helm install "${RELEASE}" block-node-server-$VERSION.tgz
```

#### Install with custom values

```bash
helm install "${RELEASE}" block-node-server-$VERSION.tgz -f <path-to-custom-values-file>
```

### Option 3: Install directly from cloned repository

*Note:* There is no need to add the repo, If using the chart directly after cloning the GitHub repository. Assuming you are at the root folder of the repository:

1. Build dependencies:

```bash
helm dependency build charts/block-node-server
```

2. Install the chart:

```bash
helm install "${RELEASE}" charts/block-node-server -f <path-to-custom-values-file>
```

## Custom Configuration

There are several ways to configure the Hiero Block Node. The following is the most common and recommended way to configure the Hiero Block Node.

1. Create an override values file, `values.yaml`:
2. Add the necessary environment configuration variables to the following section:

```yaml
blockNode:
  config:
    # Add any additional env configuration here
    # key: value
    BLOCKNODE_STORAGE_ROOT_PATH: "/opt/hiero/block-node/storage"

```

3. Secrets should be set at the following structure:

   ```yaml
   blockNode:
     secret:
       PRIVATE_KEY: "<Secret>"
   ```

or passed at the command line:

```bash
helm install "${RELEASE}" hiero-block-node/block-node-server --set blockNode.secret.PRIVATE_KEY="<Secret>"
```

### Plugin Configuration

The Block Node uses a plugin architecture where functionality is loaded dynamically at deployment time. The OCI image is published without plugins, and the Helm chart downloads the required plugins during pod initialization.

#### Available Plugins

|          Plugin          |                                           Description                                           |
|--------------------------|-------------------------------------------------------------------------------------------------|
| `facility-app-state`     | Application state facility: TSS data, address books, block ranges (required)                    |
| `facility-messaging`     | Core messaging facility for inter-plugin communication (required)                               |
| `health`                 | Health check endpoints (`/healthz/livez`, `/healthz/readyz`)                                    |
| `server-status`          | Server status API and metrics                                                                   |
| `block-access-service`   | gRPC API for block queries                                                                      |
| `stream-publisher`       | Publishes blocks to downstream subscribers                                                      |
| `stream-subscriber`      | Subscribes to upstream block streams                                                            |
| `block-verification`     | Cryptographic verification of blocks                                                            |
| `blocks-file-recent`     | Local storage for recent/live blocks                                                            |
| `blocks-file-historic`   | Local storage for historical blocks                                                             |
| `backfill`               | Fetches missing historical blocks from other nodes                                              |
| `cloud-storage-archive`  | Archives blocks to S3-compatible storage, grouped into tar files                                |
| `cloud-storage-download` | Recovers missing blocks from the bucket the Consensus Nodes upload blocks to                    |
| `cloud-storage-expanded` | Uploads blocks to S3-compatible storage, one object per block                                   |
| `roster-bootstrap-rsa`   | Loads the RSA address-book history at startup, fetching it from a peer or Mirror Node if absent |
| `roster-bootstrap-tss`   | Obtains the latest TSS data (ledger ID, WRAPS verification key) and publishes it to the node    |

#### Plugin Profile Selector (`plugins.profile`)

`plugins.profile` lets a deployer request a named plugin set with a single, stable value instead
of copying the full `plugins.names` list. It is a stable, versioned part of this chart's values
API: the value set is a public contract, while the underlying plugin lists (in the
`values-overrides/plugin-profile-<name>.yaml` files) may change from release to release. The chart
owns the plugin set, so a release that changes a profile is picked up by deployers with no change
on their side beyond pulling the new chart.

```bash
# Request the remote-file-history plugin set — no file paths, no copied name list:
helm install "${RELEASE}" charts/block-node-server --set plugins.profile=rfh
```

| Profile |                                     Plugin set                                      |
|---------|-------------------------------------------------------------------------------------|
| `lfh`   | Local Full History (the chart default set)                                          |
| `rfh`   | Remote Full History — cloud archiving, no local block storage                       |
| `all`   | Every plugin                                                                        |
| `""`    | Selector not used (default); `plugins.names` applies if set, else the `lfh` profile |

**Precedence** (first match wins):

1. an explicit non-empty `plugins.names` is used as-is. An explicit empty (`""`) `plugins.names`
   also wins and keeps its meaning (plugins baked into the image, no Maven resolution); a profile
   never overrides an intentional empty.
2. otherwise a non-empty `plugins.profile` expands to the `plugins.names` from the matching
   `values-overrides/plugin-profile-<profile>.yaml` file (read at render time via `.Files.Get`);
3. otherwise the `lfh` profile applies (`plugins.names` defaults to `null`, i.e. unset).

An unrecognized `plugins.profile` fails templating with a clear message listing the available
profiles — it never silently resolves to an empty or partial plugin set.

**Single source of truth.** The `values-overrides/plugin-profile-<name>.yaml` files are the
canonical definition of each plugin set. A non-empty `plugins.profile` is expanded by reading the
matching file at render time (via `.Files.Get`), so the selector and the `-f` override files can
never drift. Adding a new `values-overrides/plugin-profile-<name>.yaml` makes
`plugins.profile=<name>` selectable automatically, with no edit to `values.yaml` or the templates.

#### Pre-defined Profiles

The chart includes pre-defined value override files in `values-overrides/`. The
`plugin-profile-*.yaml` files each define a plugin set (and back the `plugins.profile` selector
above):

##### solo-dev.yaml

Installs the solo-dev docker image that contains all the plugins.

##### full.yaml

Installs the `hiero-block-node-full` image with `plugins.source: image`. Combine it with a profile below. See [Prebuilt Plugins (Full Image)](#prebuilt-plugins-full-image).

##### plugin-profile-all.yaml

Full functionality for development and testing.
* `backfill`
* `block-access-service`
* `block-verification`
* `blocks-file-historic`
* `blocks-file-recent`
* `cloud-storage-archive`
* `cloud-storage-download`
* `cloud-storage-expanded`
* `facility-app-state`
* `facility-messaging`
* `health`
* `roster-bootstrap-rsa`
* `roster-bootstrap-tss`
* `server-status`
* `stream-publisher`
* `stream-subscriber`

##### plugin-profile-minimal.yaml

Minimal functional node for development and testing.
* `facility-app-state`
* `facility-messaging`
* `block-access-service`
* `health`
* `server-status`

##### plugin-profile-lfh.yaml

Local File History - stores all blocks on local persistent volumes (same as default).
* `backfill`
* `block-access-service`
* `block-verification`
* `blocks-file-historic`
* `blocks-file-recent`
* `facility-app-state`
* `facility-messaging`
* `health`
* `roster-bootstrap-rsa`
* `roster-bootstrap-tss`
* `server-status`
* `stream-publisher`
* `stream-subscriber`

##### plugin-profile-rfh.yaml

Remote File History - stores blocks in S3-compatible storage. No local block-storage plugins,
and no `block-access-service`, `stream-publisher` or `stream-subscriber`.
* `backfill`
* `block-verification`
* `cloud-storage-archive`
* `cloud-storage-expanded`
* `facility-app-state`
* `facility-messaging`
* `health`
* `roster-bootstrap-rsa`
* `roster-bootstrap-tss`
* `server-status`

##### plugin-profile-cloud.yaml

Cloud storage archiving only. No local block-storage plugins, and no
`stream-publisher`/`stream-subscriber`: such a node takes no live stream from a Consensus Node
and serves no downstream client, so blocks arrive solely via backfill.
* `facility-app-state`
* `facility-messaging`
* `health`
* `server-status`
* `block-verification`
* `backfill`
* `cloud-storage-archive`
* `cloud-storage-expanded`

Deploy with a profile:

```bash
helm install "${RELEASE}" charts/block-node-server \
  -f charts/block-node-server/values-overrides/solo-dev.yaml
```

#### Custom Plugin Selection

Create your own values file to select specific plugins:

```yaml
plugins:
  # Comma-separated list of plugin names (defaults to Chart.AppVersion)
  # Append :<version> to override the version for a specific plugin
  names: "facility-app-state,facility-messaging,health,server-status,block-access-service:0.27.0,stream-publisher,block-verification,blocks-file-recent"
```

**Note:** `facility-app-state` and `facility-messaging` are required for the application to start. The `health` plugin is recommended for Kubernetes liveness/readiness probes.

#### Prebuilt Plugins (Full Image)

`plugins.source` selects where plugin jars come from:

| Source  |                                                                                                 Behavior                                                                                                 |
|---------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `maven` | Default. Init containers resolve `plugins.names` from Maven into the plugins PVC at pod start.                                                                                                           |
| `image` | Requires the `hiero-block-node-full` image. The chart sets `BN_PLUGINS` from `plugins.names`, and the image copies those plugins from its prebuilt `plugin-catalog/` directory into `plugins/` at start. |

With `source: image`, the pod starts without init containers, Maven or network access, and changing `plugins.names` rolls the pod:

```bash
helm install "${RELEASE}" charts/block-node-server \
  -f charts/block-node-server/values-overrides/full.yaml \
  -f charts/block-node-server/values-overrides/plugin-profile-lfh.yaml
```

- `plugins.names: ""` with the full image loads every catalog plugin.
- An unknown plugin name makes the pod exit with the list of available plugins.
- Pinned versions (`name:version`) and `plugins.thirdParty` require `source: maven`. Third-party jars can still be provided in `plugins/` via `blockNode.persistence.plugins.existingClaim`, which is mounted read-write with `source: image` because the selected plugins are copied into it. Jars copied from the catalog are listed in `plugins/.catalog-jars` and removed on the next start. Do not reuse a claim that holds Maven-resolved jars, because they would load in addition to the selected plugins.
- The container's root filesystem must be writable (`securityContext.readOnlyRootFilesystem` unset) unless `existingClaim` provides a writable `plugins/`.
- The plugins PVC is still created when `plugins.names` is set, but it is not mounted, so switching `source` on an existing release keeps `helm upgrade` working.

#### Per-Plugin Port Configuration

By default all plugins share a single port (`service.port`, default `40840`). Use `blockNode.ports` to assign each plugin its own dedicated port:

```yaml
blockNode:
  ports:
    # gRPC port for block producers (env: PRODUCER_PORT). hostPorts key: publisher
    publisher: 40984
    # gRPC port for block subscribers (env: SUBSCRIBER_PORT). hostPorts key: subscriber
    subscriber: 40980
    # gRPC/HTTP port for block access/query API (env: BLOCK_ACCESS_PORT). hostPorts key: block-access
    blockAccess: 40981
    # HTTP port for /healthz endpoints (env: HEALTH_PORT). hostPorts key: health
    # When set, liveness and readiness probes automatically redirect to this port.
    health: 40983
    # HTTP port for server-status endpoint (env: SERVER_STATUS_PORT). hostPorts key: server-status
    serverStatus: 40982
```

Setting a port here automatically:
- Declares it as a named `containerPort` in the StatefulSet
- Adds it to the ClusterIP Service
- Injects the corresponding environment variable into the pod

> **Do not** also set `PRODUCER_PORT`, `SUBSCRIBER_PORT`, etc. in `blockNode.config` when using `blockNode.ports`. Use `blockNode.ports` as the single source of truth for per-plugin ports to avoid duplicate or conflicting env var values.
>
> **Health probe note:** If you set `blockNode.ports.health`, the liveness and readiness probes are automatically redirected to that port. If you set `HEALTH_PORT` in `blockNode.config` instead, the probes will still target the default `service.port` and **will fail** if the two values differ. Prefer `blockNode.ports.health`.

Named ports created by `blockNode.ports` can also be bound to host ports:

```yaml
blockNode:
  hostPorts:
    publisher: 40984
    subscriber: 40980
```

##### LoadBalancer and Per-Plugin Ports

The `loadBalancer` Service supports three ways to expose ports externally:

**1. Single port (default)** — expose one port, pointing at any target port:

```yaml
loadBalancer:
  enabled: true
  portName: grpc
  port: 40841
  targetPort: publisher   # matches the containerPort name set by blockNode.ports.publisher
```

**2. All plugin ports via `includePluginPorts`** — when `true`, every non-null entry in `blockNode.ports` is added to the LB Service automatically, alongside the primary port:

```yaml
loadBalancer:
  enabled: true
  includePluginPorts: true   # adds health/publisher/subscriber/blockAccess/serverStatus
```

**3. Explicit extra ports via `extraPorts`** — add individual ports not covered by `blockNode.ports`:

```yaml
loadBalancer:
  enabled: true
  includePluginPorts: true
  extraPorts:
    - name: my-extra
      port: 40845
      targetPort: 40845   # defaults to port value if omitted
      protocol: TCP        # defaults to TCP if omitted
```

> **Constraint:** All ports on the LB Service must have unique port numbers. Ensure `loadBalancer.port`, each `blockNode.ports.*` value, and each `extraPorts[].port` are distinct.

#### Disabling Plugins

To deploy without any plugins (bare image), set `plugins.names` to an empty string:

```yaml
plugins:
  names: ""
```

> **Upgrade note:** `plugins.names` now defaults to `null`, and a `null` value means "unset", so the `lfh`
> profile applies and the Maven `resolve-plugins` init container is rendered. Values files that set
> `names:` (null) to use plugins baked into the image must switch to `names: ""`, which works on both old and
> new chart versions.

### Enable Prometheus + Grafana Stack

The chart includes an optional prometheus + grafana + node-exporter stack, which also adds provisioned dashboards (see [dashboards/README.md](dashboards/README.md)):
- **Block-Node dashboards:** to monitor the Hiero Block Node metrics: an overview, full-history and performance views, and one dashboard per plugin.
- **Node Exporter Full:** to monitor the node-exporter metrics, system metrics at the K8 cluster/node level.
- **Kubernetes View Pods:** to monitor the kubernetes pods metrics, system metrics at the container level.

The stack is off by default. Turn it on with [`values-overrides/enable-observability.yaml`](values-overrides/enable-observability.yaml), which also turns on Loki and Promtail, or set:

```yaml
kubepromstack:
  enabled: true
```

For the operator steps, see [Monitoring with the Block Node Grafana Dashboards](../../docs/block-node/operations/monitoring-with-grafana-dashboards.md).

### Enable Loki + Promtail

The chart includes optional dependencies for a loki + promtail stack, to collect logs from the Hiero Block Node and the K8 cluster.
They are off by default. `values-overrides/enable-observability.yaml` turns them on, or set:

```yaml
loki:
  enabled: true

promtail:
  enabled: true
```

### Expose via LoadBalancer

Expose gRPC traffic through a dedicated `LoadBalancer` Service by enabling:

```yaml
loadBalancer:
  enabled: true
  # replace <public-ip> with your static IP
  loadBalancerIP: "<public-ip>"
  annotations: {}
  loadBalancerSourceRanges:
    # Restrict access to the LoadBalancer; omit to allow all
    - <your-client-ip-address-ranges>
    - <another-client-ip-address-range>
    # - 35.191.0.0/16   # GCP health check (example)
    # - 130.211.0.0/22  # GCP health check (example)
```

The Service defaults to `grpc` on the main application port/`http` target port and a name of `<release>-block-node-server-external`; override these with `loadBalancer.portName`, `loadBalancer.port`, `loadBalancer.targetPort`, or `loadBalancer.nameOverride` as needed.

### Use Host Networking or Host Ports

To place pods directly on the node network, enable `hostNetwork`. The chart defaults the DNS policy to `ClusterFirstWithHostNet` when it is enabled.

```yaml
hostNetwork: true
dnsPolicy: ClusterFirstWithHostNet  # override if you need a different policy
```

To bind container ports to host ports, set `blockNode.hostPorts` using the container port names:

```yaml
blockNode:
  hostPorts:
    http: 40840     # binds the http container port to the host
    metrics: 16007  # binds the metrics container port to the host
```

### Use Pre-Provisioned Host Storage (hostPath / local)

Set `pv.path` on a volume (`archive`, `live`, `logging`, `applicationState` or `plugins`) to have the chart render a `PersistentVolume` and a bound `PersistentVolumeClaim` instead of a `volumeClaimTemplate`:

```yaml
blockNode:
  persistence:
    live:
      size: 6Ti
      pv:
        type: hostPath  # hostPath | local (local requires nodeAffinity)
        path: /mnt/fast-storage/block-node/live
```

See `values.yaml` for all `pv` options. Notes:
- The volume's `subPath` (`archive-data`, `live-data` by default) still applies, so data lands under `<path>/<subPath>`. Set `subPath: ""` to use `path` directly.
- `hostPath` volumes are not tied to a node unless you set `pv.nodeAffinity` (or a pod `nodeSelector`). On multi-node clusters, set one, otherwise a rescheduled pod gets an empty directory.
- Switching an existing release between `volumeClaimTemplates` and `pv.path` changes the StatefulSet `volumeClaimTemplates`, which Kubernetes does not allow in place. Uninstall and reinstall the release (data on the host path is kept, `reclaimPolicy` defaults to `Retain`).

### Read-only Root Filesystem

The chart leaves `securityContext` empty. If you set `readOnlyRootFilesystem: true`, keep the directory named by the
`java.io.tmpdir` system property (`/tmp` by default) writable and executable: the TSS library of the
`block-verification` plugin extracts its native libraries (a few MB) there at start, and the Block Node shuts down when
it cannot load them. The chart does not mount a volume at `/tmp`, so add a writable `emptyDir` there (not mounted
`noexec`), or point `-Djava.io.tmpdir=<dir>` in `blockNode.config.JAVA_OPTS` at a writable directory that allows
execution.

## Post-Installation

Follow the `NOTES` instructions after installing the chart to perform `port-forward` to the Hiero Block Node and be able to use it.

## Upgrade

### Upgrade using a published chart (OCI registry)

To upgrade the chart to a new version from the OCI registry:

1. Set the new version:

```bash
export VERSION="0.49.0-SNAPSHOT"
```

2. Save your current configuration:

```bash
helm get values "${RELEASE}" > user-values.yaml
```

3. Upgrade the release directly from OCI registry:

```bash
helm upgrade "${RELEASE}" oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server --version "${VERSION}" -f user-values.yaml
```

### Upgrade using a local chart

To upgrade the chart from a local `.tgz` file or cloned repository:

1. If using a downloaded `.tgz` file, ensure you have the new version locally. If using a cloned repository, pull the latest changes:

```bash
git pull origin main
helm dependency build charts/block-node-server
```

2. Save your current configuration:

```bash
helm get values "${RELEASE}" > user-values.yaml
```

3. Upgrade the release from local chart:

```bash
# If using a .tgz file:
helm upgrade "${RELEASE}" block-node-server-$VERSION.tgz -f user-values.yaml
# If using cloned repository:
helm upgrade "${RELEASE}" charts/block-node-server -f user-values.yaml
```

## Uninstall

To uninstall the chart:

```bash
helm uninstall "${RELEASE}"
```

This will remove all Kubernetes resources associated with the release.

## Troubleshooting

This section covers common issues you may encounter when working with the Hiero Block Node Helm chart.

### Chart Dependencies Missing

**When running:**

```bash
helm template --name-template bn-release block-node-server/ --dry-run --output-dir out
```

**Error:**

```
Error: An error occurred while checking for chart dependencies. You may need to run `helm dependency build` to fetch missing dependencies: found in Chart.yaml, but missing in charts/ directory: kube-prometheus-stack, loki, promtail
Error: Chart.yaml file is missing
```

**Solution:**

Before running the template command, build the chart dependencies:

```bash
helm dependency build charts/block-node-server
```

This will download all required chart dependencies to the `charts/` directory.

---

### Chart Version Not Found in Registry

**When running:**

```bash
helm pull oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-helm-chart --version "${VERSION}"
```

**Error:**

```
Error: failed to perform "fetchReference" on source: ghcr.io/hiero-ledger/hiero-block-node/block-node-helm-chart:0.22.8-SNAPSHOT: not found
```

or

```
Error: failed to perform "fetchReference" on source: ghcr.io/hiero-ledger/hiero-block-node/block-node-helm-chart:0.21.2: not found
```

**Cause:**

The specified chart version or name does not exist in the registry, or the OCI registry path has changed.

**Solution:**

1. Use the correct OCI registry path:

```bash
helm pull oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server --version "${VERSION}"
```

2. Verify the chart version exists by checking the [releases page](https://github.com/hiero-ledger/hiero-block-node/releases)

3. Confirm your `VERSION` environment variable is set to a valid release:

```bash
echo $VERSION
```
