# Setting Up Block Nodes in a Network

## Overview

Use this guide to set up Block Nodes in a private or permissioned network where you control the Consensus Node configuration. When you finish, blocks flow from the Consensus Nodes through the Block Nodes to the Mirror Node, and the Consensus Nodes and the Mirror Node fail over to another Block Node when one goes down.

On Hedera mainnet and testnet, you do not configure the Consensus Nodes yourself: the Network Management Tool (NMT) generates `block-nodes.json` and overwrites `application.properties` on each Consensus Node. Most Mirror Node operators on those networks subscribe to public Block Nodes (see [Connecting a Mirror Node to a Block Node](./connecting-a-mirror-node-to-a-block-node.md)).

The steps set up a new network. To add a Block Node to a network that you already set up this way, see [Add a Block Node to a running network](#add-a-block-node-to-a-running-network).

This page covers the minimum settings on each service and the order to apply them in. Each setting links to its full reference.

## Prerequisites

Before you begin, ensure you have:

- Consensus Node, Block Node, and Mirror Node versions that work together. See [Version Compatibility](./version-compatibility.md).
- Consensus Nodes that have not started yet ([Step 2](#step-2-configure-and-start-the-consensus-nodes) sets TSS signing, which must be set before the network starts), with access to their `application.properties` file and `data/config` directory.
- Kubernetes to run the Block Nodes on (one cluster per Block Node host, or a shared cluster), with `kubectl` and `helm` installed. See [Bare Metal Single Node Kubernetes Deployment](./single-node-k8s-deployment.md) or [Virtual Machine Single Node Kubernetes Deployment](./solo-weaver-single-node-k8s-deployment.md).
- A Mirror Node. See the [Mirror Node Installation Guide](https://github.com/hiero-ledger/hiero-mirror-node/blob/main/docs/installation.md).
- Network access for every connection in the table in [Plan the topology](#plan-the-topology).

## Plan the topology

![block-node-network-architecture](../../assets/block-node-network-architecture.svg)

*Block Nodes sit between the Consensus Nodes that produce blocks and the Mirror Nodes, Block Nodes, and applications that consume them. The reconnect and saved-state paths in the diagram are planned features.*

A minimal network that can survive the loss of one Block Node has two or more Consensus Nodes, two or more Block Nodes, and one Mirror Node, set up so that:

- Each Consensus Node lists every Block Node in its `block-nodes.json`. The first choices (priority `0`) are spread evenly across the Block Nodes, so that each Block Node is the first choice of about the same number of Consensus Nodes.
- Each Block Node lists the other Block Nodes as backfill sources.
- The Mirror Node lists every Block Node.

These rules follow from how the services behave:

- **Failover.** Each Consensus Node streams to one Block Node at a time. When that Block Node stops answering, the Consensus Node moves to the next one in its `block-nodes.json`. A Block Node accepts streams from any number of Consensus Nodes. See [How assignment and failback work](./consensus-node-to-block-node-configuration.md#how-assignment-and-failback-work).
- **No Block Node reachable.** The Consensus Node holds new blocks in a buffer of up to 150 blocks by default (`blockStream.buffer.maxBlocks`), about 5 minutes at 2-second blocks. When the buffer is full, the Consensus Node stops handling transactions until a Block Node is reachable again. In a small network, this can stop the whole network.
- **Priorities.** A Consensus Node switches back to its priority `0` Block Node when that Block Node is available again and has caught up. Block Nodes that share a priority are picked at random, with no switch back until the periodic stream reset (every 24 hours by default), so all Consensus Nodes can end up on the same Block Node.
- **Backfill.** A Consensus Node drops blocks from its buffer once a Block Node has acknowledged them. A Block Node that restarts and misses blocks cannot get them from the Consensus Nodes, so they stop streaming to it. It can catch up only through [backfill](../glossary.md#backfill) from another Block Node. Without a backfill peer, it stays behind for good.

The table lists each connection, the Block Node API it uses, and where you set it. For the ports, firewall rules, and TLS of each connection, see [Network Ports and Protocols](./network-ports-and-protocols.md).

|                Connection                 |  Block Node API   | Port (LFH profile / base chart) |     Set on     |                      Setting                      |
|-------------------------------------------|-------------------|---------------------------------|----------------|---------------------------------------------------|
| Consensus Node streams blocks             | Publish           | `40984` / `40840`               | Consensus Node | `streamingPort` in `block-nodes.json`             |
| Consensus Node checks Block Node is ready | Status            | `40982` / `40840`               | Consensus Node | `servicePort` in `block-nodes.json`               |
| Block Node backfills from a peer          | Subscribe, Status | `40980`, `40982` / `40840`      | Block Node     | `blockNode.backfill.sources` (Helm values)        |
| Mirror Node subscribes to blocks          | Subscribe, Status | `40980`, `40982` / `40840`      | Mirror Node    | `hiero.mirror.importer.block.nodes[].endpoints[]` |

## Step 1: Deploy the Block Nodes as backfill peers of each other

Deploy every Block Node and wait until it is running **before you start the Consensus Nodes**. On a new network, the Block Node reads the TSS data it needs to verify blocks from block 0. A Block Node that is running when the Consensus Nodes start receives block 0 from them. A Block Node that you add later gets the TSS data from its peers instead (see [Add a Block Node to a running network](#add-a-block-node-to-a-running-network)).

1. For each Block Node, decide the address (hostname or IP) that the other services use to reach it, and note the ports of its Publish, Subscribe, and Status APIs. With the LFH profile these are `40984`, `40980`, and `40982`. With the base chart, all three share `40840`.

2. For each Block Node, add the **other** Block Nodes as backfill sources to your values file for that Block Node. For example, on `bn-1.example.com` with the LFH profile:

   ```yaml
   blockNode:
     config:
       BACKFILL_BLOCK_NODE_SOURCES_PATH: "/opt/hiero/block-node/backfill/block-node-sources.json"
       ROSTER_BOOTSTRAP_TSS_BLOCK_NODE_SOURCES_PATH: "/opt/hiero/block-node/backfill/block-node-sources.json"
     backfill:
       sources:
         - address: "bn-2.example.com"
           subscribePort: 40980
           statusPort: 40982
           priority: 1
   ```

   Keep these entries in the values file you always deploy with, not in a separate file. A later upgrade or Solo Provisioner `reconfigure` with a values file that lacks them removes the backfill sources.

   - With the base chart, replace `subscribePort` and `statusPort` with `port: 40840`.
   - Keep both paths as shown. They point at the file that the chart writes the `sources` list to.
   - `BACKFILL_BLOCK_NODE_SOURCES_PATH` tells the Block Node where to backfill from. `ROSTER_BOOTSTRAP_TSS_BLOCK_NODE_SOURCES_PATH` lets a Block Node that did not receive block 0 get the TSS data from the same peers.

   For all backfill settings, see [Backfill Plugin Configuration](../configuration.md#backfill-plugin-configuration) and the chart's [`backfill.yaml`](https://github.com/hiero-ledger/hiero-block-node/blob/main/charts/block-node-server/values-overrides/backfill.yaml) example.

3. Install each Block Node with a Tier 1 plugin profile, for example `plugin-profile-lfh`, and include the values file from the previous step. With Helm, pass it with `-f` together with your other values files (see [Bare Metal Single Node Kubernetes Deployment](./single-node-k8s-deployment.md)). With Solo Provisioner, pass it with `--values` (see [Virtual Machine Single Node Kubernetes Deployment](./solo-weaver-single-node-k8s-deployment.md)). For the profiles, see [Choose Your Deployment Profile](../block-node-overview.md#choose-your-deployment-profile).

4. Wait until each Block Node pod is ready:

   ```bash
   kubectl get pods -n <namespace>
   ```

   Each Block Node pod shows `1/1` and `Running`. The pod name depends on your release name:

   ```text
   NAME             READY   STATUS    RESTARTS   AGE
   block-node-1-0   1/1     Running   0          35s
   ```

## Step 2: Configure and start the Consensus Nodes

1. In each Consensus Node's `application.properties`, set the Consensus Node to stream blocks and sign them with TSS:

   ```properties
   blockStream.streamMode=BLOCKS
   blockStream.writerMode=FILE_AND_GRPC
   tss.hintsEnabled=true
   tss.historyEnabled=true
   tss.forceMockSignatures=false
   ```

   On Consensus Node v0.79, `tss.hintsEnabled` and `tss.historyEnabled` default to `false`, and `tss.forceMockSignatures` defaults to `true`. If any of the three keeps its default, the Consensus Nodes sign blocks with a mock signature that a Block Node cannot verify. For `streamMode` and `writerMode`, see [Configuring a Consensus Node to Stream Blocks to a Block Node](./consensus-node-to-block-node-configuration.md#step-1---verify-stream-configuration-on-the-consensus-node).

2. On each Consensus Node, create `block-nodes.json` in the `data/config` directory. List every Block Node, and spread the priority `0` choices evenly across the Block Nodes. For example, with two Block Nodes on the LFH profile, the first Consensus Node uses:

   ```json
   {
     "nodes": [
       { "address": "bn-1.example.com", "streamingPort": 40984, "servicePort": 40982, "priority": 0 },
       { "address": "bn-2.example.com", "streamingPort": 40984, "servicePort": 40982, "priority": 1 }
     ]
   }
   ```

   With the base chart, use `40840` for both `streamingPort` and `servicePort`. The second Consensus Node uses the same file with the priorities swapped. For the file location and the full schema, see [Create block-nodes.json](./consensus-node-to-block-node-configuration.md#step-2---create-block-nodesjson).

3. Start the Consensus Nodes.

4. On each Consensus Node, confirm that it streams to its priority `0` Block Node. The Consensus Node writes Block Node connection events to `output/block-node-comms.log`, which shows:

   ```text
   Selected new block node for streaming: bn-1.example.com:40984 (wantedBlock: N)
   ```

   Right after start, a Consensus Node can pick another Block Node first if its priority `0` Block Node does not answer in time. It switches to its priority `0` Block Node within about 15 seconds, and the log shows `Streaming connection update requested (reason: higher-priority-connection-found)` before the new `Selected new block node for streaming` line.

## Step 3: Subscribe the Mirror Node

Add every Block Node to the Mirror Node's `application.yml`. The Consensus Nodes stream only blocks (`blockStream.streamMode=BLOCKS`), so turn on the block source and turn off the record downloader. The Mirror Node does not start with both turned on. With the LFH profile, each Block Node needs two endpoints, one for each API:

```yaml
hiero:
  mirror:
    importer:
      downloader:
        record:
          enabled: false
      block:
        enabled: true
        nodes:
          - endpoints:
              - host: bn-1.example.com
                port: 40980
                apis: [SUBSCRIBE_STREAM]
              - host: bn-1.example.com
                port: 40982
                apis: [STATUS]
          - endpoints:
              - host: bn-2.example.com
                port: 40980
                apis: [SUBSCRIBE_STREAM]
              - host: bn-2.example.com
                port: 40982
                apis: [STATUS]
```

With the base chart, use one endpoint per Block Node on port `40840`. For priorities, failover, and the other settings, see [Connecting a Mirror Node to a Block Node](./connecting-a-mirror-node-to-a-block-node.md#configuration).

Restart the Mirror Node importer to apply the change. A new Mirror Node starts importing from block 0, so you can add it at any time, as long as the Block Nodes still hold the earlier blocks.

## Step 4: Confirm blocks flow end to end

Check each hop:

1. **Consensus Node to Block Node.** Each Consensus Node's `output/block-node-comms.log` shows `Selected new block node for streaming` with its priority `0` Block Node, as in [Step 2](#step-2-configure-and-start-the-consensus-nodes).
2. **Block Node.** On each Block Node, check that blocks arrive and verify. Forward the metrics port in one terminal:

   ```bash
   kubectl port-forward -n <namespace> pod/<block-node-pod> 16007:16007
   ```

   Then, in a second terminal, read the metrics:

   ```bash
   curl -s http://localhost:16007/metrics | grep -E \
     'blocknode_app_historical_newest_block|blocknode_publisher_active_handlers|proof_type="tss"'
   ```

   The output looks like this:

   ```text
   blocknode_app_historical_newest_block 214
   blocknode_verification_proof_total_total{proof_type="tss",result="success"} 215
   blocknode_verification_proof_total_total{proof_type="tss",result="failure"} 0
   blocknode_publisher_active_handlers 1
   ```

   - `blocknode_app_historical_newest_block` increases, and is about the same on every Block Node.
   - `blocknode_verification_proof_total_total{proof_type="tss",result="success"}` increases, and `result="failure"` stays at `0`.
   - `blocknode_publisher_active_handlers` is above `0` on each Block Node that a Consensus Node streams to.

   See [Block Node Metrics](../metrics.md) for the full list.

3. **Block Node to Mirror Node.** The Mirror Node importer log shows each block it receives:

   ```text
   Streamed block N from BlockNode(bn-1.example.com:40980)
   ```

   The Mirror Node REST API returns the latest block:

   ```bash
   curl -s "http://<mirror-node-rest>/api/v1/blocks?limit=1&order=desc"
   ```

   The response lists one block. Run the command again after a few seconds: the block's `number` increases.

## Add a Block Node to a running network

A Block Node that you add after the network has started did not receive block 0. It gets the TSS data and the earlier blocks from its peers.

1. Deploy the new Block Node with the other Block Nodes as backfill sources in its values file, as in [Step 1](#step-1-deploy-the-block-nodes-as-backfill-peers-of-each-other).
2. Add the new Block Node to the backfill sources in the values file of every other Block Node, and apply it with the chart version that Block Node already runs (the `CHART` column of `helm list -n <namespace>`). Pass every values file you deploy with:

   ```bash
   helm upgrade <release> oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server \
     --version <chart-version> -n <namespace> -f <your-values-file>.yaml
   ```

   A Block Node reads its backfill sources only when it starts, so restart each Block Node pod after the upgrade:

   ```bash
   kubectl delete pod <block-node-pod> -n <namespace>
   ```

   If you deployed the Block Node with Solo Provisioner, run `sudo solo-provisioner block node reconfigure --profile=<profile> --values=<your-values-file>.yaml` instead. It restarts the Block Node pod for you.

   Update one Block Node at a time, and wait until its pod is ready before you move to the next, so that the Consensus Nodes always have a Block Node to stream to.

3. Add the new Block Node to `block-nodes.json` on each Consensus Node. Rebalance the priorities so that the new Block Node is the first choice (priority `0`) of some Consensus Nodes, as described in [Plan the topology](#plan-the-topology). Otherwise it serves only as a fallback. The Consensus Node reloads the file without a restart, and its `output/block-node-comms.log` shows `Block node configuration loaded (version: N)`.

4. Add the new Block Node to the Mirror Node's `nodes[]` list, and restart the Mirror Node importer.

5. On the new Block Node, check that `blocknode_backfill_blocks_fetched_total` increases while it catches up, and that `blocknode_verification_proof_total_total{proof_type="tss",result="failure"}` stays at `0`. It has caught up when `blocknode_app_historical_newest_block` reaches the same value as on the other Block Nodes.

## Troubleshooting

|                                                                                                                                                            Symptom                                                                                                                                                             |                                                                      Likely cause                                                                      |                                                                                                                                                                               Resolution                                                                                                                                                                                |
|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Consensus Node `output/block-node-comms.log`: `Block node is not a candidate for streaming (reason: block out of range (wantedBlock: N, blocksAvailable: A-B))`, and the Block Node's `blocknode_app_historical_newest_block` stops increasing                                                                                 | The Block Node missed blocks while it was down, and the Consensus Nodes no longer hold them. It has no backfill peer to fetch them from.               | Add the other Block Nodes as backfill sources ([Step 1](#step-1-deploy-the-block-nodes-as-backfill-peers-of-each-other)) and apply them as in [Add a Block Node to a running network](#add-a-block-node-to-a-running-network). `blocknode_backfill_blocks_fetched_total` increases while it catches up, and the Consensus Nodes stream to it again once it is in range. |
| `blocknode_verification_proof_total_total{proof_type="tss",result="failure"}` increases on every Block Node, and no new blocks are stored. The Block Node log shows `failed with MISSING_VERIFICATION_DATA`, and the Consensus Node log shows `Received EndOfStream response (lastVerifiedBlock: -1, ... responseCode: ERROR)` | The Consensus Nodes sign blocks with a mock signature (`tss.hintsEnabled` or `tss.historyEnabled` is `false`, or `tss.forceMockSignatures` is `true`). | Set all three as shown in [Step 2](#step-2-configure-and-start-the-consensus-nodes).                                                                                                                                                                                                                                                                                    |
| Consensus Node `output/block-node-comms.log`: `Block buffer is saturated; blocking thread until buffer is no longer saturated`                                                                                                                                                                                                 | The Consensus Node has not reached any Block Node for longer than its block buffer holds.                                                              | Bring back any Block Node listed in its `block-nodes.json`. The Consensus Node resumes on its own. To avoid this, list every Block Node on every Consensus Node (see [Plan the topology](#plan-the-topology)).                                                                                                                                                          |
| All Consensus Nodes stream to the same Block Node                                                                                                                                                                                                                                                                              | Every Consensus Node gives the same Block Node priority `0`, or several Block Nodes share the same priority.                                           | Spread the priority `0` choices evenly across the Block Nodes, and give each Block Node a different priority within each file ([Step 2](#step-2-configure-and-start-the-consensus-nodes)).                                                                                                                                                                              |
| A Consensus Node does not stream after it starts                                                                                                                                                                                                                                                                               | `block-nodes.json`, `blockStream.writerMode`, or network access is wrong.                                                                              | See the Consensus Node log messages in [Confirm streaming is active](./consensus-node-to-block-node-configuration.md#step-3---confirm-streaming-is-active).                                                                                                                                                                                                             |
| Mirror Node importer does not start, and its log shows `Cannot enable both block source and record downloader`                                                                                                                                                                                                                 | `hiero.mirror.importer.block.enabled` and `hiero.mirror.importer.downloader.record.enabled` are both `true`.                                           | Set `downloader.record.enabled` to `false`, as shown in [Step 3](#step-3-subscribe-the-mirror-node).                                                                                                                                                                                                                                                                    |
| The Mirror Node does not import blocks                                                                                                                                                                                                                                                                                         | A Subscribe or Status endpoint is missing or uses the wrong port.                                                                                      | See [Connecting a Mirror Node to a Block Node](./connecting-a-mirror-node-to-a-block-node.md).                                                                                                                                                                                                                                                                          |
