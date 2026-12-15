# WRB Seeding Runbook

## Overview

This runbook covers deploying a Local-Full-History (LFH) Block Node via Solo Provisioner and seeding it with a historical [Wrapped Record Block](../glossary.md#wrb-wrapped-record-block) (WRB) archive. The procedure applies to any environment (previewnet, testnet, mainnet) that uses the single-node Solo-Provisioner deployment shape; the env-specific YAML files live in the private [hashgraph/block-node-infrastructure](https://github.com/hashgraph/block-node-infrastructure) repo under `deployments/<env>/configs/BN/wrb/`, and this runbook references them by their file names inside that directory (`config.yaml`, `lfh.yaml`, etc.). Substituting the `<env>` profile targets the same steps across previewnet, testnet, and mainnet.

**Audience**: Operators standing up a Tier 1 Block Node for the first time, or seeding an existing empty install with historical blocks.

**Scope**: Covers the T1 backfill portion of the WRB distribution operator runbook (part of #2961). Does not cover T2 live-push, T3 address-book conversion, or T4 roster/TSS configuration.

---

## Prerequisites

- GCP VM (or equivalent) provisioned per [Solo Weaver Single-Node K8s Deployment](./solo-weaver-single-node-k8s-deployment.md)
- `sudo solo-provisioner -v` returns a version string on the VM
- `kubectl` on PATH, current context pointed at the target cluster
- `java` on PATH (JDK 25+)
- A shaded tools jar (`tools-*-all.jar`) from the [Block Node releases](https://github.com/hiero-ledger/hiero-block-node/releases) staged on the VM
- A local WRB archive directory to seed from
- The values/config files staged on the VM. Environment-specific copies live in the private `hashgraph/block-node-infrastructure` repo under `deployments/<env>/configs/BN/wrb/`; a Hashgraph engineer will hand these to you if you are running an operator seed. The filenames used below are the names inside that directory:
  - `config.yaml` — Solo Provisioner config for the production shape
  - `lfh.yaml` — Helm values override for the production shape
  - `config-smoketest.yaml` / `lfh-smoketest.yaml` — smaller-disk dev/CI variants (see [Smoke-test variants](#smoke-test-variants))
  - `static-pvs.yaml` — only needed if the target cluster does not have a default `StorageClass` (see [Footgun 1](#footgun-1-persistencecreate-true-requires-a-default-storageclass) below)

---

## Fresh install + seed (recommended)

### Step 1. Pre-provision static PVs (single-node clusters only)

If the target cluster does not have a default `StorageClass`, pre-apply the static PVs before running `solo-provisioner install`. Otherwise the chart's `volumeClaimTemplate` PVCs stay `Pending` forever and the BN pod cannot schedule. This applies to any single-node Solo Provisioner install (not previewnet-specific); the stock Solo Provisioner cluster ships without a default `StorageClass`. See [Footgun 1](#footgun-1-persistencecreate-true-requires-a-default-storageclass) and the linked follow-up bug for the upstream fix.

```bash
kubectl apply -f static-pvs.yaml
```

Alternatively, set `blockNode.persistence.<volume>.pv.path` in the values so the chart renders a hostPath `PersistentVolume` and bound claim itself (chart README, "Use Pre-Provisioned Host Storage"); then this step is not needed.

Verify PVs are `Available`:

```bash
kubectl get pv | grep pv-static
```

### Step 2. Install the Block Node

**Production shape** (properly-sized VM, 3 TB+ disk):

```bash
sudo solo-provisioner block node install \
  -p <env> \
  --config config.yaml \
  --values lfh.yaml \
  --non-interactive
```

**Smoke-test shape** (smaller-disk VM; see [Smoke-test variants](#smoke-test-variants)):

```bash
sudo solo-provisioner block node install \
  -p <env> \
  --config config-smoketest.yaml \
  --values lfh-smoketest.yaml \
  --skip-hardware-checks \
  --non-interactive
```

Verify install completed:

```bash
kubectl get pods -n block-node
kubectl get pvc -n block-node
```

Expected: pod `1/1 Running`, 5 PVCs `Bound`.

### Step 3. Seed the historic archive

Scale the BN down (the seed writes to the archive PV directly and must not race the running pod):

```bash
kubectl scale statefulset/block-node-block-node-server --replicas=0 -n block-node
```

Wait for pod termination, then run the backfill in pre-install mode. It seeds the stopped install and leaves the StatefulSet at 0, so the BN starts only in Step 4:

```bash
CLI_JAR=/path/to/tools-<version>-all.jar \
sudo -E ./backfill-wrb-to-bn.sh --pre-install /path/to/wrappedBlocks
```

`--install-and-seed` is the one-shot alternative for a box where Step 2 has not run yet. It installs the BN and scales it back up when it finishes, so scale down again before continuing.

The script runs `blocks bulk-load` to stage the archive, hard-links (or copies, if cross-filesystem) into the archive PV's hostPath under the chart's archive `subPath` (`archive-data` by default, override with `ARCHIVE_SUBPATH`, or set it to an empty string if your values use `subPath: ""`), and chowns to `2000:2000` (the BN's runtime user). It drops the bulk-load resume file `historic-plugin-bulk-load-state.json` from the staged files, since the BN archive does not use it.

### Step 4. Scale the BN back up

```bash
kubectl scale statefulset/block-node-block-node-server --replicas=1 -n block-node
```

Wait ~30s for the pod to become `1/1 Ready`. Check for crashes:

```bash
kubectl get pod -n block-node
```

If `RESTARTS > 0`, see [Footgun 3](#footgun-3-plugin-crash-loop-on-single-corrupt-zip).

### Step 5. Verify blocks are served

```bash
kubectl port-forward -n block-node svc/block-node-block-node-server 18082:40982 &
sleep 3
grpcurl -plaintext -emit-defaults \
  -import-path /path/to/block-node-protobuf-<version> \
  -proto block-node/api/node_service.proto \
  -d '{}' \
  localhost:18082 org.hiero.block.api.BlockNodeService/serverStatus
```

Alternatively, `tools-and-tests/scripts/node-operations/bn-endpoint-checker.sh` bundles the port-forward, protobuf import path, and `serverStatus` call in a single script and handles proto version resolution automatically.

Expected shape after a successful seed:

```json
{
  "firstAvailableBlock": "0",
  "lastAvailableBlock": "<highest block number in the seeded archive>",
  "onlyLatestState": true,
  "nextExpectedBlock": "0"
}
```

The BN startup log should also show the range populated:

```
Started BlockNode Server : State=RUNNING HistoricBlockRange=0->1699999
```

If `serverStatus` returns `firstAvailableBlock: "18446744073709551615"` (UINT64_MAX sentinel), the plugin scanned an empty archive — the seed data is likely at the volume root instead of `archive-data/`, for example after seeding with an older version of the script. Move the files into the `archive-data/` subdirectory and restart the BN.

---

## Smoke-test variants

The `-smoketest` config/values pair (`config-smoketest.yaml` + `lfh-smoketest.yaml`) exists so a Tier 1 install can be exercised end-to-end on a small dev/CI VM that does not meet the production hardware baseline. The differences from the production variant are:

- Smaller PV sizes (fits on the ~100 GiB scratch disks used in dev/CI images).
- Reduced resource requests/limits on the pod.

Because the smoketest VM is deliberately under-spec, `solo-provisioner install` will refuse to install without `--skip-hardware-checks`. That flag is **not** the default in `backfill-wrb-to-bn.sh`; pass it explicitly via `--solo-flag --skip-hardware-checks` when running the smoketest path so operators on production-sized VMs still get the hardware check.

Do not use the `-smoketest` variants for real Tier 1 deployments; they do not size the archive PV for a full historical seed.

---

## Operational footguns

Non-obvious behaviors an operator will encounter. Working around each is documented; upstream fixes are tracked as separate follow-up issues.

### Footgun 1: `persistence.create: true` requires a default StorageClass

**Symptom**: after `solo-provisioner install`, `kubectl get pvc -n block-node` shows all 5 chart-provisioned PVCs (`*-storage-block-node-block-node-server-0`) `Pending`, and the pod is stuck at `Pending` with scheduling event `pod has unbound immediate PersistentVolumeClaims`.

**Cause**: the values file sets `persistence.*.create: true`, which asks the chart to provision PVCs via the cluster's default `StorageClass`. Solo Provisioner's stock previewnet install does not create a default `StorageClass`, so no `PersistentVolume` is ever produced to bind those PVCs to.

**Fix**: either set `blockNode.persistence.<volume>.pv.path` so the chart renders a hostPath `PersistentVolume` and bound claim itself (chart README, "Use Pre-Provisioned Host Storage"), or apply `static-pvs.yaml` (Step 1 above) BEFORE `solo-provisioner install`. The 5 PVs in that file are pre-bound (`spec.claimRef`) to the exact PVC names the chart's volumeClaimTemplate generates, so they bind on creation.

**Upstream fix pending** ([#3669](https://github.com/hiero-ledger/hiero-block-node/issues/3669)): Solo Provisioner should install `local-path-provisioner` (or equivalent) into its default cluster setup so `persistence.create: true` works out of the box and this runbook does not need to embed infrastructure assumptions.

### Footgun 2: subPath mismatch in the backfill script

**Symptom**: after seeding with an older version of `backfill-wrb-to-bn.sh` (one that wrote to the PV root) and starting the BN, `serverStatus` returns `firstAvailableBlock: "18446744073709551615"` (UINT64_MAX sentinel) even though the seed reported success. The startup log shows `HistoricBlockRange=` (empty).

**Cause**: the chart's `archive-storage` volumeMount uses `subPath: archive-data` by default, so the pod's `/opt/hiero/block-node/data/historic` is backed by `<pv-hostpath>/archive-data/` rather than the PV root. The chart honors `subPath: ""` when the values set it (chart README, "Use Pre-Provisioned Host Storage"), in which case the PV root is the archive.

**Fix**: the script now copies into `<pv-hostpath>/${ARCHIVE_SUBPATH}` (default `archive-data`), so no manual move is needed. Set `ARCHIVE_SUBPATH=""` for an install whose values use `subPath: ""`. If a seed from an older script left files at the PV root, move them into `archive-data/` and `chown -R 2000:2000` it before starting the BN.

### Footgun 3: plugin crash-loop on single corrupt zip

**Symptom**: after seeding, the pod initially starts fine (1/1 Ready, `HistoricBlockRange` populated in the startup log). On the NEXT restart (helm upgrade, pod delete, node reboot) it enters `CrashLoopBackOff` with this exception:

```
Exception in thread "main" java.lang.IllegalStateException:
  First zipped block number [0] cannot be greater than the latest zipped block number [-1]
    at BlockFileHistoricPlugin.init(BlockFileHistoricPlugin.java:181)
```

This has been observed once on a previewnet smoke-test seed where a single zip in the source archive was truncated; it is not a symptom every seed will hit, but the failure mode is deterministic once any file in the source archive is content-corrupt, so any operator seeding from an untrusted archive should know the recovery.

**Cause**: during the first successful startup, `BlockFileHistoricPlugin` scans the archive and detects any content-corrupt zip files (valid ZIP structure, but internal block data unreadable). Corrupt files are moved to a `corrupted/` quarantine subdirectory. The quarantine leaves three artifacts that trip up subsequent inits:

1. `corrupted/` subdirectory inside the historic dir (walked by the plugin as if it were part of the archive)
2. An empty leaf directory where the quarantined file used to live (e.g., `000/000/000/000/17/`)
3. A stale `historic-plugin-bulk-load-state.json` file left over from the bulk-load tool (current versions of the script no longer copy it into the archive)

Any of these three can make `maxStoredBlockNumber` return `-1` on subsequent init, which triggers the fatal `firstBlock (0) > latestBlock (-1)` check.

**Fix**: scale down, remove all three artifacts, scale back up:

```bash
kubectl scale statefulset/block-node-block-node-server --replicas=0 -n block-node

# Wait for pod to terminate, then clean up:
sudo rm -rf /mnt/fast-storage/block-node/archive/archive-data/corrupted
sudo rmdir /mnt/fast-storage/block-node/archive/archive-data/000/000/000/000/<empty-leaf>
sudo rm /mnt/fast-storage/block-node/archive/archive-data/historic-plugin-bulk-load-state.json

kubectl scale statefulset/block-node-block-node-server --replicas=1 -n block-node
```

After cleanup the plugin comes up cleanly and serves the (170-out-of-171) valid blocks. The single corrupt file's block range (e.g., blocks 170000–179999 for `17/00000.zip`) is missing from the archive — the BN can still fill that gap via live backfill from Tier 0 once wired up.

**Upstream fix pending**: `BlockFileHistoricPlugin.init()` should be resilient to (a) the `corrupted/` subdirectory in the walk, (b) empty leaf directories left by quarantine, and (c) stale state files from the bulk-load tool. One bad file in a 171-file archive should not permanently prevent the BN from starting.

---

## Reference

- Deployment shape and hardware guidance: [Solo Weaver Single-Node K8s Deployment](./solo-weaver-single-node-k8s-deployment.md)
- WRB CLI operations (produce/wrap/validate WRB archives): [WRB CLI Runbook](./wrb-cli-runbook.md)
- Preparing a BN for WRB cutover: [Preparing Your Block Node for WRB Cutover](./preparing-your-block-node-for-wrb-cutover.md)
- WRB streaming design: [Special-purpose WRB BN design](../../design/wrb-streaming/sp-wrb-bn-design.md)
- Backfill script source: `tools-and-tests/tools/scripts/backfill-wrb-to-bn.sh`
- BN endpoint checker: `tools-and-tests/scripts/node-operations/bn-endpoint-checker.sh`
- Static PVs YAML: `deployments/<env>/configs/BN/wrb/static-pvs.yaml` in hashgraph/block-node-infrastructure, or set `blockNode.persistence.<volume>.pv.path` (chart README, "Use Pre-Provisioned Host Storage")
