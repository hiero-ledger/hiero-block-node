# Monitoring with the Block Node Grafana Dashboards

## Overview

The Block Node Helm chart includes Grafana dashboards for the Block Node, and an optional monitoring stack that runs Prometheus and Grafana next to the Block Node with those dashboards already loaded. This guide shows how to turn the stack on, open the dashboards, and import them into a Grafana you already run.

Which part to follow depends on how you run your Block Node:

- You install the Helm chart yourself, as in [Bare Metal Single Node Kubernetes Deployment](./single-node-k8s-deployment.md): follow Steps 1 to 4. Step 4, alerts, is optional.
- You already run Prometheus and Grafana: see [Use your own Grafana](#use-your-own-grafana).
- Solo Provisioner manages your Block Node: see [Use your own Grafana](#use-your-own-grafana), or change Helm values with Solo Provisioner instead of `helm`. See the [Solo Provisioner block node commands](https://github.com/hashgraph/solo-weaver/blob/main/docs/commands/block-node.md).
- You are a council operator: your metrics and logs are sent with Grafana Alloy. See [Configure Alloy Telemetry](./production-guide/configure-alloy-telemetry.md).
- You want to try the dashboards on your own computer without Kubernetes: see [Docker Compose Local Quickstart](../docker-compose-quickstart.md).

![Block-Node: Overview dashboard showing node status, the newest block, connected publishers, and the block pipeline rate](../../assets/block-node-grafana-overview-dashboard.png)

*The **Block-Node: Overview** dashboard while a publisher streams blocks: the node is running, the newest block advances, and blocks are received, verified, and persisted at a steady rate.*

## What the monitoring stack installs

The stack is off by default. When you turn it on, the chart installs these components in the Block Node's namespace:

|              Component               |                                                                                                  What it does                                                                                                   | Storage |
|--------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------|
| Prometheus                           | Scrapes the Block Node metrics port (`16007`) every 15 seconds and keeps 90 days of data                                                                                                                        | 20 Gi   |
| Grafana                              | Shows the Block Node dashboards, with Prometheus and Loki already set up as data sources                                                                                                                        | 10 Gi   |
| Loki and Promtail                    | Collect the logs of the pods in the cluster, including the Block Node, so you can read them in Grafana                                                                                                          | 20 Gi   |
| Alertmanager                         | Handles alerts from Prometheus. It comes with Kubernetes alert rules only, not Block Node rules, and sends no notifications until you add a receiver. See [Step 4](#step-4-add-block-node-alert-rules-optional) | -       |
| Node exporter and kube-state-metrics | Report host and Kubernetes metrics for the infrastructure dashboards                                                                                                                                            | -       |

The stack is the [kube-prometheus-stack](https://github.com/prometheus-community/helm-charts/tree/main/charts/kube-prometheus-stack) chart, which also installs the Prometheus Operator and its custom resource definitions for the whole cluster. If your cluster already runs the Prometheus Operator or your own Grafana, leave the stack off and [use your own Grafana](#use-your-own-grafana) instead.

## Prerequisites

- A running Kubernetes cluster with `kubectl` and `helm`, and a Block Node installed with the Helm chart or ready to install.
- Your Block Node's Helm release name, namespace, and chart version. The commands use `<release>`, `<namespace>`, and `<version>` for them. If you followed the Bare Metal guide, these are `RELEASE`, `NAMESPACE`, and `VERSION` in your `.env` file. For a Block Node that is already installed, run:

  ```bash
  helm list -A
  ```

  The **NAME** and **NAMESPACE** columns show the release and namespace. The chart version is the number at the end of the **CHART** column, for example `0.47.0` in `block-node-server-0.47.0`.

- A default storage class. Prometheus, Grafana, and Loki each request a volume (50 Gi in total) from the cluster's default storage class. Check that one is marked `(default)`:

  ```bash
  kubectl get storageclass
  ```

  Without a default storage class, the volumes stay `Pending` and the monitoring pods do not start. A cluster set up with the [Bare Metal Single Node Kubernetes Deployment](./single-node-k8s-deployment.md) guide may have none, because the Block Node there uses host-path volumes that you create yourself. To add one, install the [local-path provisioner](https://github.com/rancher/local-path-provisioner) and make it the default:

  ```bash
  kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.37/deploy/local-path-storage.yaml
  kubectl patch storageclass local-path -p '{"metadata": {"annotations": {"storageclass.kubernetes.io/is-default-class": "true"}}}'
  ```

  It stores each volume in a directory under `/opt/local-path-provisioner` on the host, so that disk needs 50 Gi free. Run `kubectl get storageclass` again and check that `local-path` is marked `(default)`.

## Step 1: Create the monitoring values file

Create a values file named `monitoring-values.yaml` that turns on the stack and sets a Grafana admin password of your own. The chart's default password is `admin`.

```yaml
kubepromstack:
  enabled: true
  grafana:
    adminPassword: "<grafana-admin-password>"
    initChownData:
      enabled: false
loki:
  enabled: true
promtail:
  enabled: true
```

The three `enabled` settings turn on the stack, the same as the chart's [`enable-observability.yaml`](https://github.com/hiero-ledger/hiero-block-node/blob/main/charts/block-node-server/values-overrides/enable-observability.yaml) override.

`initChownData.enabled: false` turns off a Grafana start-up step that changes the owner of Grafana's data volume. With that step on, Grafana fails to start again after its first run on host-path storage, for example after an upgrade or a pod restart.

## Step 2: Install or upgrade the Block Node

For a new installation, add the file after your other values files:

```bash
helm install <release> oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server \
  --version <version> -n <namespace> --create-namespace \
  -f <your-values>.yaml -f monitoring-values.yaml
```

For a Block Node that is already installed, first install the Prometheus Operator custom resource definitions. `helm upgrade` does not install them, only `helm install` does:

```bash
helm show crds oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server --version <version> \
  | kubectl apply --server-side -f -
```

Then upgrade the release, keeping its current values and chart version, and add the file:

```bash
helm upgrade <release> oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server \
  --version <version> -n <namespace> --reuse-values \
  -f monitoring-values.yaml
```

> **Note:** Keep `monitoring-values.yaml` and pass `-f monitoring-values.yaml` on every later upgrade, or add its settings to the values file you upgrade with. A `helm upgrade` without `--reuse-values`, such as `task helm-upgrade` in [Resetting and Upgrading the Block Node](./resetting-and-upgrading-the-block-node.md), uses only the files you pass and turns the stack off.

Wait until every pod in the namespace is ready. The monitoring pods usually take a few minutes on first start:

```bash
kubectl get pods -n <namespace>
```

A pod is ready when both numbers in the **READY** column match, for example `2/2`, and **STATUS** is `Running`. Besides the Block Node pod, the list includes pods for Prometheus, Alertmanager, Grafana, Loki, Promtail, node exporter, kube-state-metrics, and the Prometheus Operator.

## Step 3: Open Grafana

Grafana is not exposed outside the cluster. Forward its port and leave this running in a separate terminal:

```bash
kubectl port-forward -n <namespace> svc/<release>-grafana 3000:80
```

The port-forward listens only on `localhost` of the machine where you run it. If you run `kubectl` on a remote server, also open an SSH tunnel from your own computer, then use your local browser:

```bash
ssh -L 3000:localhost:3000 <user>@<server>
```

Open [http://localhost:3000](http://localhost:3000) and log in as `admin` with the password from `monitoring-values.yaml`. Start with the **Block-Node: Overview** dashboard at [http://localhost:3000/d/blocknode-overview](http://localhost:3000/d/blocknode-overview), or open **Dashboards** to see all of them. See [Dashboards](#dashboards) for what each dashboard shows.

Most panels show data once the Block Node receives blocks. To check the Block Node before any Consensus Node streams to it, publish test blocks with the simulator. See [Testing a Deployed Block Node Using the Simulator](./testing-a-deployed-block-node-using-the-simulator.md).

To read the Block Node logs, open **Explore**, select the **Loki** data source, and run this query, using the Block Node pod name from `kubectl get pods`:

```text
{namespace="<namespace>", pod="<release>-block-node-server-0"}
```

## Step 4: Add Block Node alert rules (optional)

The stack's Alertmanager comes with Kubernetes alert rules only. To be alerted about the Block Node itself, write rules based on the [alerting recommendations](../metrics.md#alerting-recommendations).

To add rules to the stack's Prometheus, create a `PrometheusRule` resource in the Block Node's namespace. Prometheus loads only rules that carry the `release: <release>` label. This example follows the recommendation to alert when the node status is not `RUNNING`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: block-node-alerts
  namespace: <namespace>
  labels:
    release: <release>
spec:
  groups:
    - name: block-node
      rules:
        - alert: BlockNodeNotRunning
          expr: blocknode_app_state_status != 1
          for: 5m
          labels:
            severity: warning
        - alert: BlockNodeMetricsMissing
          expr: absent(blocknode_app_state_status)
          for: 5m
          labels:
            severity: warning
```

`BlockNodeNotRunning` fires when the Block Node reports a status other than running (`app_state_status` is `1` while it runs). If the Block Node stops completely, it reports nothing, so `BlockNodeMetricsMissing` covers that case. `for: 5m` makes each rule fire only after its condition holds for 5 minutes, so a normal restart, while the node reports `0` (starting), does not trigger it. The `severity` label lets Alertmanager route the alerts.

Add more rules to the same list for the other recommendations. Save the file as `block-node-alerts.yaml` and apply it:

```bash
kubectl apply -f block-node-alerts.yaml
```

Prometheus loads the rules within a few minutes. To check, forward the Prometheus port and open [http://localhost:9090/rules](http://localhost:9090/rules):

```bash
kubectl port-forward -n <namespace> svc/<release>-kubepromstack-prometheus 9090:9090
```

The stack's Alertmanager sends no notifications until you add a receiver, for example email or Slack, under `kubepromstack.alertmanager.config` in your values. See the [Alertmanager configuration](https://prometheus.io/docs/alerting/latest/configuration/) documentation.

## Dashboards

All **Block-Node** dashboards have an **Environment** and an **Instance** filter at the top. Leave them at **All** for a single Block Node.

|                                                      Dashboard                                                       |                                                                  What it shows                                                                   |
|----------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------|
| **Block-Node: Overview**                                                                                             | Node status, the newest block, connected publishers and subscribers, the block pipeline rate, messaging queue use, stored bytes, and error rates |
| **Block-Node: Full-History Metrics**                                                                                 | A health row per node, sorted by how far each node is behind, plus throughput, verification, ingest, serving, backfill, storage, and errors      |
| **Block-Node: Performance Metrics**                                                                                  | Average time per block for receiving, hashing, verification, and persistence, plus throughput, block sizes, and error rates                      |
| **Block-Node: Stream Publisher**                                                                                     | Connected publishers, inbound block numbers, items in and out, acknowledgments, receive latency, flow-control pauses, and publisher problems     |
| **Block-Node: Verification**                                                                                         | Verification rate and success rate, verification and hashing time, and verification failures and errors                                          |
| **Block-Node: Messaging Facility**                                                                                   | How full the item and notification queues are, their listeners, and the items and notifications passing through                                  |
| **Block-Node: Recent Tier (files.recent)** and **Block-Node: Historic Tier (files.historic)**                        | Blocks and bytes stored in each tier, blocks written, read, and deleted, delete failures, and, for the recent tier, persistence time             |
| **Block-Node: Application State**                                                                                    | Node status and the oldest and newest stored block over time                                                                                     |
| **Block-Node: Backfill**                                                                                             | Backfill status, pending and in-flight blocks, gaps detected, blocks backfilled, and backfill problems                                           |
| **Block-Node: Stream Subscriber**, **Block-Node: Block Access Service**, and **Block-Node: Server Status API**       | Connected subscribers and their errors, `getBlock` requests and outcomes, and `serverStatus` requests                                            |
| **Block-Node: Cloud Storage Archive**                                                                                | Archive tasks, bytes archived, failures, and duplicate blocks discarded                                                                          |
| **Block-Node: Roster Bootstrap (RSA)**, **Block-Node: Roster Bootstrap (TSS)**, and **Block-Node: Health Endpoints** | Roster entries loaded and peer requests, TSS data requests, and liveness and readiness requests                                                  |
| **Kubernetes / Views / Pods** and **Node Exporter Full Copy**                                                        | CPU, memory, and network for each pod, and CPU, memory, network, and disk for the host                                                           |

A plugin's dashboard stays empty if the plugin is not loaded. For example, **Block-Node: Cloud Storage Archive** shows data only when `cloud-storage-archive` is in your plugin list. See [Default Hiero plugins](../configuration.md#default-hiero-plugins).

## Use your own Grafana

If you already run Prometheus and Grafana, import the Block Node dashboards instead of turning on the stack:

1. Make sure your Prometheus scrapes the Block Node metrics port. See [How to Access Metrics](../metrics.md#how-to-access-metrics).
2. Download the dashboard JSON files from [`charts/block-node-server/dashboards/block-node/`](https://github.com/hiero-ledger/hiero-block-node/tree/main/charts/block-node-server/dashboards/block-node), including the per-plugin dashboards in its `Hiero-Block-Node-Plugins/` folder. On GitHub, switch to the tag for your chart version (`v<version>`) first, so the dashboards match the metrics your Block Node exposes.
3. In Grafana, import each file (**Dashboards** > **New** > **Import**).
4. Open a dashboard and select your Prometheus data source in the **Datasource** filter at the top. Each dashboard keeps its ID when you import it, so the Overview is at `/d/blocknode-overview` on your Grafana.

The dashboards were tested with Grafana 12, the version the monitoring stack installs. For Block Node alerts, add rules based on the [alerting recommendations](../metrics.md#alerting-recommendations) the way your Prometheus loads rule files.

To change a dashboard or add one, see the [dashboards README](https://github.com/hiero-ledger/hiero-block-node/blob/main/charts/block-node-server/dashboards/README.md).

## Troubleshooting

|                                                                                   Symptom                                                                                   |                                                                            Likely cause                                                                             |                                                                                        Resolution                                                                                         |
|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| The Prometheus, Grafana, or Loki pod stays `Pending`, and `kubectl get pvc -n <namespace>` shows `Pending` volumes                                                          | The cluster has no default storage class.                                                                                                                           | Add one as shown in [Prerequisites](#prerequisites).                                                                                                                                      |
| The Grafana pod stays in `Init:CrashLoopBackOff`, and `kubectl logs -n <namespace> <grafana-pod> -c init-chown-data` shows `chown: /var/lib/grafana/csv: Permission denied` | Grafana's `initChownData` start-up step is on. It fails on every start after the first.                                                                             | Set `initChownData.enabled: false` as shown in [Step 1](#step-1-create-the-monitoring-values-file), then run the `helm upgrade` from [Step 2](#step-2-install-or-upgrade-the-block-node). |
| The monitoring pods are gone after an upgrade                                                                                                                               | The upgrade did not pass `monitoring-values.yaml`, so the stack was turned off.                                                                                     | Run the `helm upgrade` from [Step 2](#step-2-install-or-upgrade-the-block-node) again, and pass the file on later upgrades.                                                               |
| [http://localhost:3000](http://localhost:3000) does not open                                                                                                                | The port-forward is not running, or it runs on a remote server.                                                                                                     | Start the port-forward from [Step 3](#step-3-open-grafana). For a remote server, also open the SSH tunnel.                                                                                |
| Block-Node panels show **No data**                                                                                                                                          | The Block Node has not received blocks yet, the dashboard's plugin is not loaded, or, in your own Grafana, the **Datasource** filter is not set to your Prometheus. | Publish test blocks with the [simulator](./testing-a-deployed-block-node-using-the-simulator.md), check your plugin list, or select your Prometheus in the **Datasource** filter.         |
| An alert rule does not appear at [http://localhost:9090/rules](http://localhost:9090/rules)                                                                                 | The `PrometheusRule` does not have the `release: <release>` label.                                                                                                  | Add the label as shown in [Step 4](#step-4-add-block-node-alert-rules-optional) and apply the file again.                                                                                 |
| An alert shows as firing at [http://localhost:9090/alerts](http://localhost:9090/alerts), but no notification arrives                                                       | The stack's Alertmanager has no receiver, so it drops every alert.                                                                                                  | Add a receiver under `kubepromstack.alertmanager.config` in your values and run `helm upgrade` again. See [Step 4](#step-4-add-block-node-alert-rules-optional).                          |
