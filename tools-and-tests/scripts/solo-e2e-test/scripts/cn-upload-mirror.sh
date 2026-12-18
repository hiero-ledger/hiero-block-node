#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Stand-in for the consensus node block upload. Copies every block the feeder block
# node's expanded cloud storage plugin wrote into the folder layout consensus nodes
# upload to, once per consensus node ID, so the cloud-storage-download plugin has a
# bucket to pull from. Delete this script once a consensus node build that uploads
# blocks runs in Solo.
#
# Copies are bucket to bucket inside the S3 store (one CopyObject per block and node
# folder); nothing is read from a block node's disk.
#
# Usage:
#   ./cn-upload-mirror.sh deploy --namespace NS --target-bucket B [options]
#   ./cn-upload-mirror.sh pause|resume --namespace NS
#   ./cn-upload-mirror.sh skip-node|unskip-node <node-id> --namespace NS
#   ./cn-upload-mirror.sh corrupt-block <node-id>:<block> --namespace NS
#   ./cn-upload-mirror.sh add-node <node-id> --namespace NS
#   ./cn-upload-mirror.sh run [options]       (the loop; runs inside the pod)
#
# deploy starts the loop as a Deployment (amazon/aws-cli image, script in a
# ConfigMap, credentials from the cloud-storage-creds Secret) and waits for it.
# The control commands write marker files into the pod's /state directory with
# kubectl exec; the loop reads them on its next pass:
#   pause / resume       stop or restart copying into every node folder
#   skip-node <id>       stop copying into that node folder (a slow or failed CN);
#                        unskip-node <id> lets it catch up from where it stopped
#   corrupt-block <id>:<n>
#                        that node's copy of block n is replaced with random bytes,
#                        now if it was already copied, otherwise when it is
#   add-node <id>        start a folder for a consensus node that joined the network;
#                        it receives blocks from the other folders' position on, like a
#                        new node that uploads from the block it joined at
#
# Options:
#   --namespace NS          Kubernetes namespace (deploy and control commands)
#   --source-bucket B       expanded plugin's bucket (default: block-archive-expanded)
#   --target-bucket B       CN upload bucket, created if missing (required)
#   --prefix P              network folder, e.g. solo-202611011200 (default: none)
#   --node-ids LIST         comma-separated CN node IDs (default: 0,1)
#   --interval-seconds N    pause between passes (default: 2)
#   --endpoint URL          S3 endpoint (default: in-namespace RustFS service)
#
# A pod restart loses /state, so the next pass copies every block again and drops
# earlier corrupt-block and skip-node markers.

set -o pipefail

DEPLOYMENT_NAME="cn-upload-mirror"
STATE_DIR="${STATE_DIR:-/state}"
AWS_OPTS=(--cli-read-timeout 30 --cli-connect-timeout 10)

NAMESPACE=""
SOURCE_BUCKET="block-archive-expanded"
TARGET_BUCKET=""
PREFIX=""
NODE_IDS="0,1"
INTERVAL_SECONDS=2
ENDPOINT=""

# Source key of a block in the expanded plugin's bucket (empty objectKeyPrefix):
# AAAA/BBBB/CCCC/DDDD/EEE.blk.zstd, the 19-digit block number split 4/4/4/4/3.
function source_key {
  local digits
  digits=$(printf '%019d' "$1")
  echo "${digits:0:4}/${digits:4:4}/${digits:8:4}/${digits:12:4}/${digits:16:3}.blk.zstd"
}

# Key a consensus node uploads the same block to. Must match BlockKeys.blockKey in
# block-node/cloud-storage-download: {prefix}/{nodeId}/block/AAAA/BBBB/CCCC/DDDD/EEE.blk.zstd.
# The block path below the node folder is the expanded plugin's key unchanged.
function target_key {
  local key="$1" prefix="$2" node_id="$3"
  echo "${prefix:+${prefix}/}${node_id}/block/${key}"
}

function cursor_of {
  cat "${STATE_DIR}/cursor-$1" 2>/dev/null
}

# Writes one block into one node folder: a server-side copy, or random bytes when a
# corrupt-block marker names it.
function put_block {
  local node_id="$1" key="$2"
  local target marker
  target=$(target_key "${key}" "${PREFIX}" "${node_id}")
  marker="${STATE_DIR}/corrupt-${node_id}-$(block_of_key "${key}")"
  if [[ -f "${marker}" ]]; then
    head -c 512 /dev/urandom > "${STATE_DIR}/garbage" \
      && aws "${AWS_OPTS[@]}" s3api put-object --bucket "${TARGET_BUCKET}" --key "${target}" \
           --body "${STATE_DIR}/garbage" > /dev/null \
      && touch "${marker}.done"
  else
    aws "${AWS_OPTS[@]}" s3api copy-object --bucket "${TARGET_BUCKET}" --key "${target}" \
      --copy-source "${SOURCE_BUCKET}/${key}" > /dev/null
  fi
}

function block_of_key {
  local digits="${1//\//}"
  echo $((10#${digits%.blk.zstd}))
}

# One pass: copy every source block newer than a node folder's cursor into that
# folder, in key order. A failed copy stops that folder for this pass, so its cursor
# never skips a block. So does a gap: the expanded plugin does not upload in block
# order (a failed upload is retried seconds later, backfilled blocks arrive in any
# order), so a block is copied only right after the cursor's block, and a folder
# waits for a missing block instead of moving its cursor past it for good.
function mirror_pass {
  # Keys are compared as strings; byte order makes that block order.
  local LC_ALL=C
  local node_id key cursor from=""
  local -a active=()
  local -A failed=()

  [[ -f "${STATE_DIR}/paused" ]] && return 0
  local node_ids="${NODE_IDS}"
  [[ -f "${STATE_DIR}/node-ids" ]] && node_ids=$(cat "${STATE_DIR}/node-ids")
  IFS=',' read -ra ids <<< "${node_ids}"
  for node_id in "${ids[@]}"; do
    [[ -f "${STATE_DIR}/skip-${node_id}" ]] && continue
    active+=("${node_id}")
    cursor=$(cursor_of "${node_id}")
    if [[ ${#active[@]} -eq 1 || "${cursor}" < "${from}" ]]; then
      from="${cursor}"
    fi
  done
  [[ ${#active[@]} -eq 0 ]] && return 0

  # Corrupt blocks a corrupt-block marker named after they were copied.
  for marker in "${STATE_DIR}"/corrupt-*; do
    [[ -f "${marker}" && "${marker}" != *.done && ! -f "${marker}.done" ]] || continue
    local spec="${marker##*/corrupt-}"
    node_id="${spec%%-*}"
    key=$(source_key "${spec#*-}")
    [[ -f "${STATE_DIR}/skip-${node_id}" ]] && continue
    cursor=$(cursor_of "${node_id}")
    if [[ -n "${cursor}" && ! "${key}" > "${cursor}" ]]; then
      put_block "${node_id}" "${key}" || echo "WARN: corrupting ${spec} failed, retrying next pass"
    fi
  done

  local -a list_args=(--bucket "${SOURCE_BUCKET}" --query 'Contents[].Key' --output text)
  [[ -n "${from}" ]] && list_args+=(--start-after "${from}")
  local keys
  if ! keys=$(aws "${AWS_OPTS[@]}" s3api list-objects-v2 "${list_args[@]}"); then
    echo "WARN: listing ${SOURCE_BUCKET} failed, retrying next pass"
    return 1
  fi
  [[ "${keys}" == "None" ]] && return 0

  for key in ${keys}; do
    for node_id in "${active[@]}"; do
      [[ -n "${failed[${node_id}]:-}" ]] && continue
      cursor=$(cursor_of "${node_id}")
      [[ "${key}" > "${cursor}" ]] || continue
      if [[ -n "${cursor}" ]] && (( $(block_of_key "${key}") != $(block_of_key "${cursor}") + 1 )); then
        echo "WARN: node ${node_id} waits for block $(( $(block_of_key "${cursor}") + 1 )) before ${key}, retrying next pass"
        failed[${node_id}]=1
      elif put_block "${node_id}" "${key}"; then
        echo "${key}" > "${STATE_DIR}/cursor-${node_id}"
      else
        echo "WARN: writing ${key} for node ${node_id} failed, retrying next pass"
        failed[${node_id}]=1
      fi
    done
  done
  return 0
}

# Adds a node folder to the mirrored set (STATE_DIR/node-ids). It starts at the highest
# cursor of the other folders (a skipped folder's cursor is behind), so it receives
# blocks from now on rather than the whole history.
function register_node {
  local LC_ALL=C
  local id="$1" ids other cursor highest=""
  local -a others=()
  ids=$(cat "${STATE_DIR}/node-ids")
  if [[ ",${ids}," != *",${id},"* ]]; then
    IFS=',' read -ra others <<< "${ids}"
    for other in "${others[@]}"; do
      cursor=$(cursor_of "${other}")
      [[ "${cursor}" > "${highest}" ]] && highest="${cursor}"
    done
    [[ -n "${highest}" ]] && echo "${highest}" > "${STATE_DIR}/cursor-${id}"
    echo "${ids},${id}" > "${STATE_DIR}/node-ids"
  fi
}

function run_loop {
  [[ -z "${TARGET_BUCKET}" ]] && { echo "ERROR: --target-bucket is required"; return 1; }
  mkdir -p "${STATE_DIR}"
  [[ -f "${STATE_DIR}/node-ids" ]] || echo "${NODE_IDS}" > "${STATE_DIR}/node-ids"
  echo "Mirroring s3://${SOURCE_BUCKET} to s3://${TARGET_BUCKET}/${PREFIX:+${PREFIX}/}<node>/block for nodes ${NODE_IDS}"
  aws "${AWS_OPTS[@]}" s3 mb "s3://${TARGET_BUCKET}" > /dev/null 2>&1 || true
  while true; do
    mirror_pass
    sleep "${INTERVAL_SECONDS}"
  done
}

function deploy {
  [[ -z "${NAMESPACE}" ]] && { echo "ERROR: --namespace is required"; return 1; }
  [[ -z "${TARGET_BUCKET}" ]] && { echo "ERROR: --target-bucket is required"; return 1; }
  local endpoint="${ENDPOINT:-http://rustfs-svc.${NAMESPACE}.svc.cluster.local:9000}"

  kubectl create configmap "${DEPLOYMENT_NAME}-script" -n "${NAMESPACE}" \
    --from-file=cn-upload-mirror.sh="${BASH_SOURCE[0]}" \
    --dry-run=client -o yaml | kubectl apply -f - || return 1

  cat <<EOF | kubectl apply -f - || return 1
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ${DEPLOYMENT_NAME}
  namespace: ${NAMESPACE}
  labels:
    app: ${DEPLOYMENT_NAME}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: ${DEPLOYMENT_NAME}
  template:
    metadata:
      labels:
        app: ${DEPLOYMENT_NAME}
    spec:
      containers:
        - name: mirror
          image: amazon/aws-cli:2.43.1
          command: ["bash", "/scripts/cn-upload-mirror.sh", "run",
                    "--source-bucket", "${SOURCE_BUCKET}", "--target-bucket", "${TARGET_BUCKET}",
                    "--prefix", "${PREFIX}", "--node-ids", "${NODE_IDS}",
                    "--interval-seconds", "${INTERVAL_SECONDS}"]
          env:
            - name: AWS_ENDPOINT_URL
              value: "${endpoint}"
            - name: AWS_DEFAULT_REGION
              value: "us-east-1"
            - name: AWS_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef: { name: cloud-storage-creds, key: CLOUD_STORAGE_EXPANDED_ACCESS_KEY }
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef: { name: cloud-storage-creds, key: CLOUD_STORAGE_EXPANDED_SECRET_KEY }
          volumeMounts:
            - { name: script, mountPath: /scripts }
            - { name: state, mountPath: /state }
      volumes:
        - name: script
          configMap: { name: ${DEPLOYMENT_NAME}-script }
        - name: state
          emptyDir: {}
EOF

  kubectl rollout status "deployment/${DEPLOYMENT_NAME}" -n "${NAMESPACE}" --timeout=300s
}

# Runs a shell command in the mirror pod's /state directory.
function in_pod {
  [[ -z "${NAMESPACE}" ]] && { echo "ERROR: --namespace is required"; return 1; }
  timeout 60 kubectl exec -n "${NAMESPACE}" "deployment/${DEPLOYMENT_NAME}" -- \
    sh -c "cd ${STATE_DIR} && $1"
}

function main {
  local cmd="${1:-}" arg=""
  shift || true
  case "${cmd}" in
    skip-node|unskip-node|corrupt-block|add-node|register-node) arg="${1:-}"; shift || true ;;
  esac
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --namespace)        NAMESPACE="$2"; shift 2 ;;
      --source-bucket)    SOURCE_BUCKET="$2"; shift 2 ;;
      --target-bucket)    TARGET_BUCKET="$2"; shift 2 ;;
      --prefix)           PREFIX="$2"; shift 2 ;;
      --node-ids)         NODE_IDS="$2"; shift 2 ;;
      --interval-seconds) INTERVAL_SECONDS="$2"; shift 2 ;;
      --endpoint)         ENDPOINT="$2"; shift 2 ;;
      *) echo "Unknown option: $1"; return 1 ;;
    esac
  done

  case "${cmd}" in
    run)           run_loop ;;
    deploy)        deploy ;;
    pause)         in_pod "touch paused" ;;
    resume)        in_pod "rm -f paused" ;;
    skip-node)     [[ "${arg}" =~ ^[0-9]+$ ]] || { echo "ERROR: skip-node needs a node ID"; return 1; }
                   in_pod "touch skip-${arg}" ;;
    unskip-node)   [[ "${arg}" =~ ^[0-9]+$ ]] || { echo "ERROR: unskip-node needs a node ID"; return 1; }
                   in_pod "rm -f skip-${arg}" ;;
    corrupt-block) [[ "${arg}" =~ ^[0-9]+:[0-9]+$ ]] || { echo "ERROR: corrupt-block needs <node-id>:<block>"; return 1; }
                   in_pod "touch corrupt-${arg%%:*}-${arg#*:}" ;;
    add-node)      [[ "${arg}" =~ ^[0-9]+$ ]] || { echo "ERROR: add-node needs a node ID"; return 1; }
                   in_pod "bash /scripts/cn-upload-mirror.sh register-node ${arg}" ;;
    register-node) register_node "${arg}" ;;
    *) sed -n '2,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; return 1 ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
  exit $?
fi
