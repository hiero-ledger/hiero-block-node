#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Deploys Hiero network components (Block Nodes, Consensus Nodes, Mirror Node)
# using Solo CLI based on a topology configuration.
#
# Usage:
#   ./solo-deploy-network.sh [options]
#
# Options:
#   --deployment DEPLOYMENT    Solo deployment name (required)
#   --namespace NAMESPACE      Kubernetes namespace (required)
#   --cluster-ref REF          Cluster reference (required)
#   --topology TOPOLOGY        Topology name from topologies/*.yaml (default: single)
#   --topologies-dir DIR       Directory containing topology files (default: SCRIPT_DIR/topologies)
#   --cn-version VERSION       Consensus Node version
#   --cn-local-build-path DIR  Consensus Node `hedera-node/data` directory from a local CN build.
#                              Required when --cn-version is a -SNAPSHOT (e.g. CN_VERSION=main),
#                              since builds.hedera.com publishes no SNAPSHOT artifact.
#   --mn-version VERSION       Mirror Node version
#   --bn-version VERSION       Block Node version (used for Helm chart version)
#   --bn-chart-dir DIR         Local charts/ directory to install the Block Node chart from,
#                              instead of Solo's published chart (for testing unreleased chart changes)
#   --relay-version VERSION    Relay version (default: Solo's built-in default)
#   --tss-enabled true|false   Enable TSS on consensus nodes (default: true)
#   --enable-metrics           Enable observability stack (Prometheus+Grafana) on last block node
#   --help                     Show this help message
#
# Environment:
#   CN_NOVA_WRAPS              'true' or 'false' when the CN is known to be on, or to predate, the
#                              Nova WRAPS TSS library; unset decides from --cn-version against
#                              CN_NOVA_WRAPS_MIN_VERSION (see lib/cn-application-properties.sh).
#                              Decides WRAPS proving key staging and the tss.wraps* properties.

set -o pipefail
set +e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

function fail {
    printf '%s\n' "$1" >&2
    exit "${2-1}"
}

function log_line {
  local message="${1}"
  shift
  if [[ $# -eq 0 ]]; then
    # No format args, print message as-is (avoids printf interpreting dashes)
    printf '%s\n' "${message}"
  else
    local formatted
    # shellcheck disable=SC2059
    formatted=$(printf -- "${message}" "${@}")
    printf '%s\n' "${formatted}"
  fi
}

function start_task {
  local message="${1}"
  shift
  if [[ $# -eq 0 ]]; then
    printf '%s .....\t' "${message}"
  else
    local formatted
    # shellcheck disable=SC2059
    formatted=$(printf "${message}" "${@}")
    printf '%s .....\t' "${formatted}"
  fi
}

function end_task {
  printf "%s\n" "${1:-DONE}"
}

readonly POD_RECOVERY_TIMEOUT_SECONDS=300

function wait_for_pods_ready {
  local selector="${1}"
  local what="${2}"
  local wait_out

  if [[ -z "$(kubectl get pod -n "${NAMESPACE}" -l "${selector}" -o name 2>/dev/null)" ]]; then
    log_line "  No pod matches '%s', so %s cannot recover." "${selector}" "${what}"
    return 1
  fi

  log_line "  Waiting up to %ss for %s to become ready." "${POD_RECOVERY_TIMEOUT_SECONDS}" "${what}"
  if wait_out=$(kubectl wait --for=condition=ready pod \
    -n "${NAMESPACE}" \
    -l "${selector}" \
    --timeout="${POD_RECOVERY_TIMEOUT_SECONDS}s" 2>&1); then
    log_line "  %s became ready." "${what}"
    return 0
  fi

  log_line "  %s did not become ready: %s" "${what}" "${wait_out}"
  return 1
}

function show_help {
  cat << EOF
Usage: $(basename "$0") [options]

Deploys Hiero network components using Solo CLI.

Options:
  --deployment DEPLOYMENT    Solo deployment name (required)
  --namespace NAMESPACE      Kubernetes namespace (required)
  --cluster-ref REF          Cluster reference (required)
  --topology TOPOLOGY        Topology name from topologies/*.yaml (default: single)
  --topologies-dir DIR       Directory containing topology files (default: SCRIPT_DIR/topologies)
  --cn-version VERSION       Consensus Node version
  --cn-local-build-path DIR  Consensus Node 'hedera-node/data' directory from a local CN build.
                             Required when --cn-version is a -SNAPSHOT (e.g. CN_VERSION=main),
                             since builds.hedera.com publishes no SNAPSHOT artifact.
  --mn-version VERSION       Mirror Node version
  --bn-version VERSION       Block Node version (used for Helm chart version)
  --bn-chart-dir DIR         Local charts/ directory to install the Block Node chart from,
                             instead of Solo's published chart (for testing unreleased chart changes)
  --relay-version VERSION    Relay version (default: Solo's built-in default)
  --tss-enabled true|false   Enable TSS on consensus nodes (default: true)
  --enable-metrics           Enable observability stack (Prometheus+Grafana) on last block node
  --verbose, -v              Print detailed output including generated overlay file contents
  --help                     Show this help message

Available Topologies:
EOF
  for f in "${TOPOLOGIES_DIR}"/*.yaml; do
    if [[ -f "$f" ]]; then
      local name desc
      name=$(grep "^name:" "$f" | sed 's/name:[[:space:]]*//')
      desc=$(grep "^description:" "$f" | sed 's/description:[[:space:]]*//' | tr -d '"')
      printf "  %-20s %s\n" "${name}" "${desc}"
    fi
  done
  echo ""
  echo "Example:"
  echo "  $(basename "$0") --deployment my-deploy --namespace my-ns --cluster-ref kind-solo \\"
  echo "                   --topology paired-3 --cn-version v0.68.6"
  exit 0
}

# Required parameters
DEPLOYMENT=""
NAMESPACE=""
CLUSTER_REF=""

# Default values
TOPOLOGY="single"
TOPOLOGIES_DIR="${SCRIPT_DIR}/topologies"
CN_VERSION=""
CN_LOCAL_BUILD_PATH=""
MN_VERSION=""
BN_VERSION=""
BN_CHART_DIR=""
RELAY_VERSION=""
TSS_ENABLED="true"
ENABLE_METRICS="false"
VERBOSE="false"

# Values loaded from topology
CN_COUNT="1"
BN_COUNT="1"
SKIP_MIRROR="false"
SKIP_RELAY="false"
SKIP_EXPLORER="false"

# Block verification mode (loaded from topology). "rsa-wrb" deploys Wrapped Record
# Blocks verified against the RSA roster (TSS disabled); anything else is TSS.
VERIFICATION_MODE="tss"
WRB_RSA="false"

# Full Block Node plugin list with roster-bootstrap-rsa appended (rsa-wrb mode only).
# Mirrors charts/block-node-server/values.yaml plugins.names plus roster-bootstrap-rsa.
readonly WRB_RSA_PLUGIN_NAMES="facility-app-state,facility-messaging,block-access-service,health,server-status,stream-publisher,stream-subscriber,block-verification,blocks-file-historic,blocks-file-recent,backfill,roster-bootstrap-rsa"

# Generated overlay directory (set by deploy_block_nodes, used by deploy_mirror_node)
OVERLAY_DIR=""

# Parse command line arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --deployment)
      DEPLOYMENT="$2"
      shift 2
      ;;
    --namespace)
      NAMESPACE="$2"
      shift 2
      ;;
    --cluster-ref)
      CLUSTER_REF="$2"
      shift 2
      ;;
    --topology)
      TOPOLOGY="$2"
      shift 2
      ;;
    --topologies-dir)
      TOPOLOGIES_DIR="$2"
      shift 2
      ;;
    --cn-version)
      CN_VERSION="$2"
      shift 2
      ;;
    --cn-local-build-path)
      CN_LOCAL_BUILD_PATH="$2"
      shift 2
      ;;
    --mn-version)
      MN_VERSION="$2"
      shift 2
      ;;
    --bn-version)
      BN_VERSION="$2"
      shift 2
      ;;
    --bn-chart-dir)
      BN_CHART_DIR="$2"
      shift 2
      ;;
    --relay-version)
      RELAY_VERSION="$2"
      shift 2
      ;;
    --tss-enabled)
      TSS_ENABLED="$2"
      shift 2
      ;;
    --enable-metrics)
      ENABLE_METRICS="true"
      shift
      ;;
    --verbose|-v)
      VERBOSE="true"
      shift
      ;;
    --help|-h)
      show_help
      ;;
    *)
      fail "Unknown option: $1. Use --help for usage information." 1
      ;;
  esac
done

# Validate required parameters
[[ -z "${DEPLOYMENT}" ]] && fail "ERROR: --deployment is required" 1
[[ -z "${NAMESPACE}" ]] && fail "ERROR: --namespace is required" 1
[[ -z "${CLUSTER_REF}" ]] && fail "ERROR: --cluster-ref is required" 1

# Validate the Consensus Node source before any cluster work happens.
#
# Solo does not pull the Consensus Node as a container image — `consensus node setup`
# downloads a platform build zip from
# builds.hedera.com/node/software/<vMAJOR.MINOR>/build-<release-tag>.zip and unpacks it into
# the pod's root-container. Only tagged releases are published there, so a -SNAPSHOT release
# tag (what CN_VERSION=main resolves to, via version.txt on the CN main branch) always 404s.
#
# --local-build-path short-circuits that download: Solo uploads the jars from a local CN build
# instead. That is the only way to run an unreleased CN commit. Solo still needs the release tag
# for its staging directory and for its TSS capability gate, and it explicitly tolerates a
# release-tag/build mismatch when a local build path is set.
function validate_consensus_node_source {
  if [[ -n "${CN_LOCAL_BUILD_PATH}" ]]; then
    if [[ ! -d "${CN_LOCAL_BUILD_PATH}" ]]; then
      fail "ERROR: --cn-local-build-path '${CN_LOCAL_BUILD_PATH}' is not a directory" 1
    fi
    # Solo requires the data directory itself, not the repo root.
    local subdirectory
    for subdirectory in apps lib; do
      if [[ ! -d "${CN_LOCAL_BUILD_PATH}/${subdirectory}" ]]; then
        log_line "ERROR: --cn-local-build-path '%s' has no '%s/' subdirectory." \
          "${CN_LOCAL_BUILD_PATH}" "${subdirectory}" >&2
        log_line "It must point at a *built* Consensus Node data directory, e.g. <cn-repo>/hedera-node/data" >&2
        fail "Build it first: cd <cn-repo> && ./gradlew assemble" 1
      fi
    done
    return 0
  fi

  if [[ "${CN_VERSION}" == *-SNAPSHOT ]]; then
    log_line "ERROR: Consensus Node %s has no published build artifact." "${CN_VERSION}" >&2
    log_line "builds.hedera.com only hosts tagged releases, so 'solo consensus node setup' would" >&2
    log_line "fail with a 404 after the cluster and Block Nodes are already deployed." >&2
    log_line "" >&2
    log_line "To run an unreleased Consensus Node commit, build it locally and point the deploy at it:" >&2
    log_line "  cd <cn-repo> && ./gradlew assemble" >&2
    log_line "  task up CN_LOCAL_BUILD_PATH=<cn-repo>/hedera-node/data" >&2
    fail "Or pin a released tag instead, e.g. CN_VERSION=v0.79.0-alpha.1" 1
  fi
}

validate_consensus_node_source

# Decide whether an optional component (mirror/relay/explorer) is deployed.
#
# A component is deployed only when the topology lists at least one node for it.
# `<section> | length` is used instead of `keys | length` because yq errors on a
# null section — e.g. `relay_nodes:` with every entry commented out — which left
# the count empty, fell through to the legacy `components.<key> // true` default
# and silently deployed a component the topology never asked for.
#
# The legacy `components.<key>` flag now has to say `true` explicitly to force a
# component on; no bundled topology uses it.
function skip_component {
  local topology_file="${1}"
  local section="${2}"
  local legacy_key="${3}"

  local node_count legacy_enabled
  node_count=$(yq ".${section} | length" "${topology_file}" 2>/dev/null || echo "0")
  legacy_enabled=$(yq ".components.${legacy_key} // false" "${topology_file}" 2>/dev/null)

  if [[ "${node_count}" -gt 0 || "${legacy_enabled}" == "true" ]]; then
    echo "false"
  else
    echo "true"
  fi
}

# Load topology from YAML file
function load_topology {
  local topology_name="${1}"
  local topology_file="${TOPOLOGIES_DIR}/${topology_name}.yaml"

  if [[ ! -f "${topology_file}" ]]; then
    fail "Topology not found: ${topology_name}. Use --help to see available topologies." 1
  fi

  log_line "Loading topology: %s" "${topology_name}"

  # Count consensus nodes using yq (PR #1834 schema: consensus_nodes.<id>)
  CN_COUNT=$(yq '.consensus_nodes | keys | length' "${topology_file}" 2>/dev/null || echo "1")

  # Count block nodes using yq (PR #1834 schema: block_nodes.<id>)
  BN_COUNT=$(yq '.block_nodes | keys | length' "${topology_file}" 2>/dev/null || echo "1")

  # Optional components come from the mirror_nodes/relay_nodes/explorer_nodes
  # sections, with the legacy components section as an explicit opt-in.
  SKIP_MIRROR=$(skip_component "${topology_file}" "mirror_nodes" "mirror_node")
  SKIP_RELAY=$(skip_component "${topology_file}" "relay_nodes" "relay")
  SKIP_EXPLORER=$(skip_component "${topology_file}" "explorer_nodes" "explorer")

  # Read verification mode. "rsa-wrb" switches the deployment to Wrapped Record
  # Blocks verified against the RSA roster, which requires TSS to be disabled.
  VERIFICATION_MODE=$(yq '.verification_mode // "tss"' "${topology_file}" 2>/dev/null)
  if [[ "${VERIFICATION_MODE}" == "rsa-wrb" ]]; then
    WRB_RSA="true"
    TSS_ENABLED="false"
  fi

  log_line "  Consensus Nodes: %s" "${CN_COUNT}"
  log_line "  Block Nodes:     %s" "${BN_COUNT}"
  log_line "  Mirror Node:     %s" "$([[ "${SKIP_MIRROR}" == "true" ]] && echo "Disabled" || echo "Enabled")"
  log_line "  Relay:           %s" "$([[ "${SKIP_RELAY}" == "true" ]] && echo "Disabled" || echo "Enabled")"
  log_line "  Explorer:        %s" "$([[ "${SKIP_EXPLORER}" == "true" ]] && echo "Disabled" || echo "Enabled")"
  log_line "  Verification:    %s" "${VERIFICATION_MODE}"
}

# Generate node aliases
function generate_node_aliases {
  local count="${1}"
  local aliases=""
  for ((i = 1; i <= count; i++)); do
    if [[ -n "${aliases}" ]]; then
      aliases="${aliases},"
    fi
    aliases="${aliases}node${i}"
  done
  echo "${aliases}"
}

# Generate all Helm overlays (BN backfill, MN config, priority mappings) from the
# topology. Runs before any component is deployed so the overlays are available
# regardless of deployment order (rsa-wrb deploys the Mirror Node before Block Nodes).
function generate_overlays {
  log_line ""
  log_line "Generating Helm Overlays"
  log_line "------------------------"

  local overlay_dir="${SCRIPT_DIR}/../out"
  mkdir -p "${overlay_dir}"
  local generator_script="${TOPOLOGIES_DIR}/../../network-topology-tool/generate-chart-values-config-overlays.sh"
  local topology_file="${TOPOLOGIES_DIR}/${TOPOLOGY}.yaml"

  [[ ! -x "${generator_script}" ]] && fail "ERROR: Generator script not found: ${generator_script}" 1
  [[ ! -f "${topology_file}" ]] && fail "ERROR: Topology file not found: ${topology_file}" 1

  # Clean output directory to avoid stale overlays from previous topology runs
  rm -f "${overlay_dir}"/bn-*.yaml "${overlay_dir}"/mn-*.yaml \
        "${overlay_dir}"/bn-*-priority-mapping.txt \
        "${overlay_dir}"/cn-*-block-nodes.json 2>/dev/null

  start_task "Generating Helm overlays from topology"
  local generator_output
  generator_output=$("${generator_script}" "${topology_file}" \
    --namespace "${NAMESPACE}" \
    --verification-mode "${VERIFICATION_MODE}" \
    --output-dir "${overlay_dir}" 2>&1)
  local generator_exit_code=$?

  if [[ ${generator_exit_code} -ne 0 ]]; then
    end_task "FAILED"
    log_line ""
    log_line "Overlay generator failed (exit code ${generator_exit_code}):"
    log_line "${generator_output}"
    log_line ""
    log_line "Diagnostics:"
    log_line "  Generator script: %s" "${generator_script}"
    log_line "  Topology file:    %s" "${topology_file}"
    log_line "  Output directory:  %s" "${overlay_dir}"
    log_line "  yq available:     %s" "$(command -v yq >/dev/null 2>&1 && echo "yes ($(yq --version 2>&1))" || echo "NO - yq is required")"
    log_line ""
    log_line "Try running the generator manually:"
    log_line "  %s %s --namespace %s --output-dir %s" "${generator_script}" "${topology_file}" "${NAMESPACE}" "${overlay_dir}"
    fail "ERROR: Failed to generate Helm overlays" 1
  fi
  end_task

  # Count and validate generated overlay files
  local overlay_count
  overlay_count=$(find "${overlay_dir}" -maxdepth 1 \( -name "*.yaml" -o -name "*.json" -o -name "*.txt" \) -type f 2>/dev/null | wc -l | tr -d ' ')

  if [[ "${overlay_count}" -eq 0 ]]; then
    # Zero overlays is legitimate only when the topology has no Block Nodes
    # declared at deploy time (e.g. WRB Distribution E2E slices where BNs
    # are added post-hoc via `solo block node add`). For a topology that
    # DOES declare BNs, zero overlays means the generator failed silently
    # and we should still hard-fail — Nana-EC flagged the original relaxation
    # as too broad, so we keep the ERROR for that case.
    local topology_file="${TOPOLOGIES_DIR}/${TOPOLOGY}.yaml"
    local declared_bn_count
    declared_bn_count=$(yq '.block_nodes | keys | length // 0' "${topology_file}" 2>/dev/null || echo 0)
    if [[ "${declared_bn_count}" -eq 0 ]]; then
      log_line "  No overlay files generated (topology declares block_nodes: {}; BNs handled post-deploy)."
    else
      log_line ""
      log_line "ERROR: Overlay generator succeeded but produced 0 files for a topology that declares ${declared_bn_count} block nodes."
      log_line ""
      log_line "Generator output:"
      log_line "${generator_output}"
      fail "Overlay generator failed silently" 1
    fi
  fi

  # Print overlay details
  if [[ "${VERBOSE}" == "true" ]]; then
    log_line ""
    log_line "Generated overlay files:"
    for overlay_file in "${overlay_dir}"/*.yaml "${overlay_dir}"/*.json "${overlay_dir}"/*.txt; do
      if [[ -f "${overlay_file}" ]]; then
        log_line "--- %s ---" "$(basename "${overlay_file}")"
        cat "${overlay_file}"
        log_line "--- End %s ---" "$(basename "${overlay_file}")"
        log_line ""
      fi
    done
  else
    log_line "  Generated ${overlay_count} overlay files (use --verbose to see contents)"
  fi

  # Store overlay directory for block node and mirror node deployment
  OVERLAY_DIR="${overlay_dir}"
}

# Generate the shared Block Node WRB overlay for rsa-wrb mode. Enables the
# roster-bootstrap-rsa plugin and points it at the in-cluster Mirror Node REST
# service. The Mirror Node must already be deployed so its service is discoverable.
function generate_bn_wrb_overlay {
  local output_file="${1}"

  # Block Nodes deploy before the Mirror Node (so the Consensus Node gets the BNs
  # wired as stream sources), so the MN REST service usually does not exist yet.
  # The /api/v1/network/nodes endpoint the roster plugin needs is served by the
  # rest-java service (mirror-<n>-restjava), NOT the JS rest service (which 404s).
  # Solo names it mirror-<n>-restjava (n starts at 1 on a fresh deployment); try to
  # discover a live service first, otherwise fall back to the first-instance name.
  # The roster-bootstrap-rsa plugin polls this URL indefinitely until the Mirror
  # Node is reachable, so the Block Node does not need the MN to be up at startup.
  local mn_rest_svc
  mn_rest_svc=$(kubectl get svc -n "${NAMESPACE}" -o name 2>/dev/null | grep -E "mirror-.*-restjava$" | head -1 | sed 's#^service/##')
  [[ -z "${mn_rest_svc}" ]] && mn_rest_svc="mirror-1-restjava"

  local mn_base_url="http://${mn_rest_svc}.${NAMESPACE}.svc.cluster.local"
  cat > "${output_file}" << EOF
# Generated by solo-deploy-network.sh for rsa-wrb verification mode.
# Enables the roster-bootstrap-rsa plugin and points it at the in-cluster Mirror Node.
plugins:
  names: "${WRB_RSA_PLUGIN_NAMES}"
blockNode:
  config:
    ROSTER_BOOTSTRAP_RSA_MIRROR_NODE_BASE_URL: "${mn_base_url}"
    # Poll the Mirror Node frequently so the roster loads ASAP after the MN is up — this
    # narrows the startup window in which the genesis block (0) can arrive before the roster
    # and be dropped. See wrb-startup-block-gap-issue: the real fix is no-gap-from-genesis on the BN.
    ROSTER_BOOTSTRAP_RSA_MN_INITIAL_QUERY_INTERVAL_MILLIS: "3000"
EOF
  log_line "  Generated BN WRB overlay (roster URL: %s)" "${mn_base_url}"
}

# shellcheck source=lib/cloud-storage-overlay.sh
source "${SCRIPT_DIR}/lib/cloud-storage-overlay.sh"
# shellcheck source=lib/cn-application-properties.sh
source "${SCRIPT_DIR}/lib/cn-application-properties.sh"

# Deploy RustFS via solo-deploy-rustfs.sh when the topology declares s3_nodes.
function deploy_rustfs {
  local topology_file="${TOPOLOGIES_DIR}/${TOPOLOGY}.yaml"
  local s3_node_count
  s3_node_count=$(yq '.s3_nodes | keys | length // 0' "${topology_file}" 2>/dev/null || echo "0")

  if [[ "${s3_node_count}" -eq 0 ]]; then
    return 0
  fi

  log_line ""
  log_line "Deploying RustFS"
  log_line "----------------"

  local rustfs_script="${SCRIPT_DIR}/solo-deploy-rustfs.sh"
  [[ ! -x "${rustfs_script}" ]] && fail "ERROR: RustFS deploy script not found or not executable: ${rustfs_script}" 1

  # Collect all buckets from all s3_nodes into a comma-separated list
  local all_buckets
  all_buckets=$(yq '[.s3_nodes[] | .buckets[]] | join(",")' "${topology_file}" 2>/dev/null)

  start_task "Deploying RustFS (buckets: %s)" "${all_buckets}"
  "${rustfs_script}" \
    --namespace "${NAMESPACE}" \
    --buckets "${all_buckets}" || fail "ERROR: Failed to deploy RustFS" 1
  end_task
}

# Deploy the CN upload mirror (cn-upload-mirror.sh) when the topology has a cn_upload
# section. It copies the feeder BN's expanded bucket into the CN upload layout, standing in
# for consensus nodes that do not upload blocks yet.
function deploy_cn_upload_mirror {
  local topology_file="${TOPOLOGIES_DIR}/${TOPOLOGY}.yaml"
  local bucket prefix node_ids
  bucket=$(yq '.cn_upload.bucket // ""' "${topology_file}" 2>/dev/null)
  [[ -z "${bucket}" ]] && return 0
  prefix=$(yq '.cn_upload.prefix // ""' "${topology_file}")
  node_ids=$(yq '.cn_upload.node_ids // "0,1"' "${topology_file}")

  start_task "Deploying CN upload mirror (%s -> %s/%s)" "${EXPANDED_BUCKET}" "${bucket}" "${prefix}"
  "${SCRIPT_DIR}/cn-upload-mirror.sh" deploy \
    --namespace "${NAMESPACE}" \
    --source-bucket "${EXPANDED_BUCKET}" \
    --target-bucket "${bucket}" \
    --prefix "${prefix}" \
    --node-ids "${node_ids}" || fail "ERROR: Failed to deploy the CN upload mirror" 1
  end_task
}

function deploy_block_nodes {
  log_line ""
  log_line "Deploying Block Nodes"
  log_line "---------------------"

  # Kill any orphaned Solo processes that may be holding the deployment lock, then release
  # the K8s Lease. A stale 'solo block node add' from a prior run actively renews the Lease
  # across cluster teardown/recreate, blocking the next deployment attempt.
  pkill -f "solo block node" 2>/dev/null || true
  kubectl delete lease solo-network -n "${NAMESPACE}" --ignore-not-found=true 2>/dev/null || true

  local bn_args=""
  if [[ -n "${BN_VERSION}" ]]; then
    bn_args="--chart-version ${BN_VERSION}"
  fi
  if [[ -n "${BN_CHART_DIR}" ]]; then
    bn_args="${bn_args} --block-node-chart-dir ${BN_CHART_DIR}"
  fi
  if [[ -n "${CN_VERSION}" ]]; then
    bn_args="${bn_args} --release-tag ${CN_VERSION}"
  fi

  # A local chart source directory doesn't vendor its subchart dependencies
  # (kube-prometheus-stack, loki, promtail) the way a packaged chart does;
  # fetch them once so `solo block node add` doesn't fail on install.
  if [[ -n "${BN_CHART_DIR}" ]]; then
    start_task "Fetching local Block Node chart dependencies"
    (cd "${BN_CHART_DIR}/block-node-server" && helm dependency build > /dev/null 2>&1) \
      || fail "ERROR: helm dependency build failed for ${BN_CHART_DIR}/block-node-server" 1
    end_task
  fi

  local overlay_dir="${OVERLAY_DIR}"

  # In rsa-wrb mode generate the shared WRB overlay (enables roster-bootstrap-rsa)
  # and skip the TSS overlay, since verification uses the RSA roster instead of TSS.
  local wrb_overlay_args=""
  local tss_overlay_arg="--block-node-tss-overlay"
  if [[ "${WRB_RSA}" == "true" ]]; then
    local wrb_overlay="${overlay_dir}/bn-wrb-rsa-values.yaml"
    generate_bn_wrb_overlay "${wrb_overlay}"
    wrb_overlay_args="-f ${wrb_overlay}"
    tss_overlay_arg=""
  fi

  # Path to observability overlay (relative to scripts dir)
  local observability_overlay="${SCRIPT_DIR}/../../../../charts/block-node-server/values-overrides/enable-observability.yaml"

  for ((i = 1; i <= BN_COUNT; i++)); do
    local bn_overlay="${overlay_dir}/bn-block-node-${i}-values.yaml"
    local overlay_args=""

    if [[ -f "${bn_overlay}" ]]; then
      overlay_args="${overlay_args} -f ${bn_overlay}"
      log_line "  Using generated overlay for block-node-${i}"
    fi

    # rsa-wrb: append the shared WRB overlay enabling the roster-bootstrap-rsa plugin.
    if [[ -n "${wrb_overlay_args}" ]]; then
      overlay_args="${overlay_args} ${wrb_overlay_args}"
    fi

    # Read priority mapping for this BN (BN-centric CN routing config)
    local priority_mapping_file="${overlay_dir}/bn-block-node-${i}-priority-mapping.txt"
    local priority_mapping_args=""
    if [[ -f "${priority_mapping_file}" ]]; then
      local priority_mapping
      priority_mapping=$(cat "${priority_mapping_file}")
      if [[ -n "${priority_mapping}" ]]; then
        priority_mapping_args="--priority-mapping ${priority_mapping}"
        log_line "  Priority mapping for block-node-${i}: %s" "${priority_mapping}"
      fi
    fi

    # Enable observability stack only on the last block node if enabled.
    if [[ "${ENABLE_METRICS}" == "true" && "${i}" -eq "${BN_COUNT}" ]]; then
      if [[ -f "${observability_overlay}" ]]; then
        overlay_args="${overlay_args} -f ${observability_overlay}"
        log_line "  Enabling observability stack on block-node-${i}"
        log_line "  --- Observability overlay contents ---"
        cat "${observability_overlay}"
        log_line "  --- End observability overlay ---"
      else
        log_line "  WARNING: Observability overlay not found: ${observability_overlay}"
      fi
    fi

    # Memory override applied LAST so it wins over the packaged chart's tiny
    # placeholder JVM limits (-Xmx24m / 2Gi) that OOM the BN around block ~428.
    local bn_memory_overlay="${SCRIPT_DIR}/../overrides/bn-memory.yaml"
    if [[ -f "${bn_memory_overlay}" ]]; then
      overlay_args="${overlay_args} -f ${bn_memory_overlay}"
      log_line "  Applying BN memory override for block-node-${i}"
    fi

    # Per-topology, per-BN static overlay (checked-in). Mirrors the bn-memory
    # pattern above but scoped to the current topology so tests can set BN
    # env vars (e.g. BLOCK_NODE_EARLIEST_MANAGED_BLOCK) without teaching the
    # topology tool a new schema. See tools-and-tests/scripts/solo-e2e-test/
    # overrides/<topology>/bn-block-node-<i>-values.yaml.
    local bn_topology_overlay="${SCRIPT_DIR}/../overrides/${TOPOLOGY}/bn-block-node-${i}-values.yaml"
    if [[ -f "${bn_topology_overlay}" ]]; then
      overlay_args="${overlay_args} -f ${bn_topology_overlay}"
      log_line "  Applying topology overlay for block-node-${i}: %s" "${bn_topology_overlay#${SCRIPT_DIR}/../}"
    fi

    local topology_file="${TOPOLOGIES_DIR}/${TOPOLOGY}.yaml"

    # Apply a shipped plugin profile when the topology names one via plugin_profile:.
    # The plugin profile overlay sets plugins.names, and it lands AFTER the per-topology overlay
    # above -- a plugins.names in overrides/<topology>/ would be silently overridden.
    # Only the archive overlay below is applied later and can still win.
    local plugin_profile
    plugin_profile=$(yq ".block_nodes[\"block-node-${i}\"].plugin_profile // \"\"" "${topology_file}" 2>/dev/null)
    if [[ -n "${plugin_profile}" ]]; then
      local plugin_profile_file="${SCRIPT_DIR}/../../../../charts/block-node-server/values-overrides/plugin-profile-${plugin_profile}.yaml"
      [[ ! -f "${plugin_profile_file}" ]] && fail "ERROR: Unknown BN plugin profile '${plugin_profile}' for block-node-${i}: ${plugin_profile_file} not found" 1
      overlay_args="${overlay_args} -f ${plugin_profile_file}"
      log_line "  Applying plugin profile '%s' to block-node-${i}" "${plugin_profile}"
    fi

    # Apply cloud-storage archive overlay for BNs that have archive.backend set in the topology.
    # The plugin profile that enables cloud-storage-archive/expanded must be declared via plugin_profile:.
    local archive_backend
    archive_backend=$(yq ".block_nodes[\"block-node-${i}\"].archive.backend // \"\"" "${topology_file}" 2>/dev/null)
    [[ "${archive_backend}" == "null" ]] && archive_backend=""
    if [[ -n "${archive_backend}" && "${archive_backend}" != "rustfs" ]]; then
      fail "ERROR: block-node-${i} has unknown archive.backend: '${archive_backend}' -- only 'rustfs' is supported" 1
    fi
    if [[ "${archive_backend}" == "rustfs" ]] &&
      { [[ -z "${plugin_profile}" ]] || ! grep -q "cloud-storage-archive" "${plugin_profile_file}"; }; then
      fail "ERROR: block-node-${i} has archive.backend: ${archive_backend} but plugin profile '${plugin_profile:-<unset>}' does not enable the cloud-storage plugins -- use a plugin profile (e.g. rfh, all) that includes cloud-storage-archive" 1
    fi
    if [[ "${archive_backend}" == "rustfs" ]]; then
      local cloud_overlay="${overlay_dir}/bn-block-node-${i}-cloud-archive.yaml"
      generate_s3_archive_overlay "${cloud_overlay}"
      overlay_args="${overlay_args} -f ${cloud_overlay}"
      log_line "  Enabling cloud-storage archive plugins on block-node-${i}"
    fi

    # Apply the cloud-storage-download overlay for BNs that have download.backend set. The
    # bucket and prefix come from the topology's cn_upload section, the same values the
    # CN upload mirror writes with, so the two cannot disagree.
    local download_backend
    download_backend=$(yq ".block_nodes[\"block-node-${i}\"].download.backend // \"\"" "${topology_file}" 2>/dev/null)
    [[ "${download_backend}" == "null" ]] && download_backend=""
    if [[ -n "${download_backend}" && "${download_backend}" != "rustfs" ]]; then
      fail "ERROR: block-node-${i} has unknown download.backend: '${download_backend}' -- only 'rustfs' is supported" 1
    fi
    if [[ "${download_backend}" == "rustfs" ]]; then
      if [[ -z "${plugin_profile}" ]] || ! grep -q "cloud-storage-download" "${plugin_profile_file}"; then
        fail "ERROR: block-node-${i} has download.backend: ${download_backend} but plugin profile '${plugin_profile:-<unset>}' does not enable cloud-storage-download -- use a plugin profile (e.g. cn-download, all) that includes it" 1
      fi
      local download_bucket download_prefix download_threshold download_poll_ms
      download_bucket=$(yq '.cn_upload.bucket // ""' "${topology_file}")
      download_prefix=$(yq '.cn_upload.prefix // ""' "${topology_file}")
      download_threshold=$(yq ".block_nodes[\"block-node-${i}\"].download.threshold // \"\"" "${topology_file}")
      download_poll_ms=$(yq ".block_nodes[\"block-node-${i}\"].download.poll_interval_ms // \"\"" "${topology_file}")
      if [[ -z "${download_bucket}" || -z "${download_threshold}" || -z "${download_poll_ms}" ]]; then
        fail "ERROR: block-node-${i} has download.backend set but cn_upload.bucket, download.threshold or download.poll_interval_ms is missing" 1
      fi
      local download_overlay="${overlay_dir}/bn-block-node-${i}-cloud-download.yaml"
      generate_s3_download_overlay "${download_overlay}" "${download_bucket}" "${download_prefix}" \
        "${download_threshold}" "${download_poll_ms}"
      overlay_args="${overlay_args} -f ${download_overlay}"
      log_line "  Enabling cloud-storage download on block-node-${i}"
    fi

    start_task "Deploying Block Node ${i}"
    # shellcheck disable=SC2086
    solo block node add \
      --deployment "${DEPLOYMENT}" \
      --cluster-ref "${CLUSTER_REF}" \
      ${tss_overlay_arg} \
      ${bn_args} \
      ${overlay_args} \
      ${priority_mapping_args} || fail "ERROR: Failed to deploy Block Node ${i}" 1
    end_task
  done
}


# WRAPS v1.0.0 proving keys, only for a CN older than the Nova WRAPS TSS library (see
# cn_needs_wraps_proving_key in lib/cn-application-properties.sh; a Nova CN needs no proving key
# and gets none of this): the tarball + its extracted .bin files are cached once and handed to
# Solo via --wraps-key-path on every deploy (no ~2 GB re-download). Solo stages both into each CN
# pod: the extracted .bin files (TSS_LIB_WRAPS_ARTIFACTS_PATH, used by CN v0.75.x) and the tarball
# at data/keys/wraps.tar.gz (tss.wrapsProvingKeyPath, used by CN >= v0.76 at genesis). Keeping the
# tarball is what lets CN >= v0.76 load the proving key at genesis instead of racing a runtime
# download, see project-patterns.md (WRAPS on solo-e2e). CN >= v0.76 only verifies and extracts
# the tarball when tss.wrapsProvingKeyDownloadEnabled=true (set in cn-application-properties.sh).
WRAPS_DOWNLOAD_URL="https://builds.hedera.com/tss/hiero/wraps/v1.0/wraps-v1.0.0.tar.gz"
WRAPS_KEYS_DIR="${HOME}/.solo/cache/wraps-v1.0.0-keys"
WRAPS_KEY_FILES="decider_pp.bin decider_vp.bin nova_pp.bin nova_vp.bin"

## Cache the WRAPS v1.0.0 proving key tarball and its extracted .bin files into `keys_dir` once;
## later deploys reuse them. The tarball is kept (not deleted) so Solo can stage it into the CN pod.
function ensure_wraps_keys_cached {
  local keys_dir="${1}"
  local tarball="${keys_dir}/wraps-v1.0.0.tar.gz"
  local f=""
  local need_extract="false"
  for f in ${WRAPS_KEY_FILES}; do
    [[ -f "${keys_dir}/${f}" ]] || need_extract="true"
  done

  if [[ ! -f "${tarball}" ]]; then
    log_line "Caching WRAPS v1.0.0 proving key tarball (one-time download, ~2 GB)"
    mkdir -p "${keys_dir}"
    curl -fSL "${WRAPS_DOWNLOAD_URL}" -o "${tarball}" || fail "ERROR: Failed to download WRAPS v1.0.0" 1
    need_extract="true"
  fi

  if [[ "${need_extract}" == "true" ]]; then
    tar -xzf "${tarball}" -C "${keys_dir}" || fail "ERROR: Failed to extract WRAPS v1.0.0 archive" 1
  fi

  for f in ${WRAPS_KEY_FILES}; do
    [[ -f "${keys_dir}/${f}" ]] || fail "ERROR: WRAPS v1.0.0 key ${f} missing after extract" 1
  done
}

# Undo Solo's rewrite of the block-stream properties we pass via --application-properties.
# Since Solo 0.87 (still true in 0.91), when Block Nodes are deployed Solo forces
# blockStream.streamWrappedRecordBlocks=false whenever streamMode=BOTH, and resolves
# BOTH with WRB off to BLOCKS on CN >= 0.74 (helpers.ts ensureWrappedRecordBlocksDisabled /
# resolveBlockStreamModeForConsensusVersion). That leaves rsa-wrb topologies streaming TSS
# blocks the BN cannot verify, and TSS topologies writing no record files.
# Solo rewrites the file on the CN pod in `network deploy` and again in `node setup`
# (updateBlockNodesJson), so this has to run after `node setup` and before `node start`,
# which starts the JVM in the running pod. A later pod restart re-copies Solo's ConfigMap.
# On each Solo bump, check the rewrite still exists; drop this once Solo honors our values.
function restore_cn_block_stream_properties {
  local cn_app_properties="${1}"
  local config_path="/opt/hgcapp/services-hedera/HapiApp2.0/data/config/application.properties"
  # Fail rather than create a stray file if the CN layout ever moves the config.
  local sed_script="test -f ${config_path} || exit 1; "
  local expected=""
  local key=""
  local line=""
  for key in blockStream.streamMode blockStream.streamWrappedRecordBlocks; do
    line=$(grep -E "^${key}=" "${cn_app_properties}" | tail -1)
    [[ -z "${line}" ]] && fail "ERROR: ${key} missing from ${cn_app_properties}" 1
    sed_script="${sed_script}if grep -q '^${key}=' ${config_path}; then sed -i 's/^${key}=.*/${line}/' ${config_path}; else echo '${line}' >> ${config_path}; fi; "
    expected="${expected}${line}"$'\n'
  done
  expected=$(sort <<< "${expected%$'\n'}")

  local alias=""
  local actual=""
  for alias in ${NODE_ALIASES//,/ }; do
    start_task "Restoring block-stream properties on network-${alias}-0"
    actual=$(kubectl exec "network-${alias}-0" -n "${NAMESPACE}" -c root-container -- bash -c \
      "${sed_script} grep -E '^blockStream\.(streamMode|streamWrappedRecordBlocks)=' ${config_path}" | sort)
    if [[ "${actual}" != "${expected}" ]]; then
      end_task "FAILED"
      fail "ERROR: network-${alias}-0 ${config_path} has '${actual//$'\n'/ }', expected '${expected//$'\n'/ }'" 1
    fi
    end_task
  done
}

function deploy_consensus_nodes {
  log_line ""
  log_line "Deploying Consensus Nodes"
  log_line "-------------------------"

  local cn_args=""
  if [[ -n "${CN_VERSION}" ]]; then
    cn_args="--release-tag ${CN_VERSION}"
  fi

  local overlay_dir="${SCRIPT_DIR}/../out"
  mkdir -p "${overlay_dir}"
  local cn_app_properties="${overlay_dir}/cn-application.properties"
  generate_cn_application_properties "${cn_app_properties}" "${CN_VERSION}"

  start_task "Generating consensus keys for ${NODE_ALIASES}"
  solo keys consensus generate \
    --gossip-keys \
    --tls-keys \
    --deployment "${DEPLOYMENT}" \
    --node-aliases "${NODE_ALIASES}" || fail "ERROR: Failed to generate consensus keys" 1
  end_task

  # Pre-stage the WRAPS v1.0.0 keys via --wraps-key-path so the library is ready at genesis (CN
  # runtime download is too late on CN v0.75.x and the WRAPS proof gets dropped). The CN-side
  # download flag is on in cn-application.properties, but the staged tarball's hash matches, so the
  # CN installs it without downloading. --tss is kept so Solo still patches
  # block-nodes.json with the TSS message-size limits the large WRAPS genesis block needs.
  # A CN on the Nova WRAPS TSS library (cn_needs_wraps_proving_key) needs no proving key, so
  # nothing WRAPS related is passed for it; --tss alone covers it.
  local wraps_key_args=""
  if [[ "${TSS_ENABLED}" == "true" ]]; then
    if cn_needs_wraps_proving_key "${CN_VERSION}"; then
      ensure_wraps_keys_cached "${WRAPS_KEYS_DIR}"
      wraps_key_args="--wraps true --wraps-key-path ${WRAPS_KEYS_DIR}"
    else
      log_line "CN %s is on the Nova WRAPS TSS library, no WRAPS proving key is staged" "${CN_VERSION:-default}"
    fi
  fi

  start_task "Deploying consensus network"
  # shellcheck disable=SC2086
  # adding --dev flag so in case it fails we have more information on details
  eval solo consensus network deploy \
    --deployment "${DEPLOYMENT}" \
    --pvcs true \
    --tss "${TSS_ENABLED}" \
    ${wraps_key_args} \
    --node-aliases "${NODE_ALIASES}" \
    --application-properties "${cn_app_properties}" \
    ${cn_args} --dev || fail "ERROR: Failed to deploy consensus network" 1
  end_task

  # With --local-build-path Solo uploads the jars from a local CN build instead of
  # downloading the release zip, which is what makes an unreleased CN commit deployable.
  local cn_local_build_args=""
  if [[ -n "${CN_LOCAL_BUILD_PATH}" ]]; then
    cn_local_build_args="--local-build-path ${CN_LOCAL_BUILD_PATH}"
    log_line "Using local Consensus Node build: %s" "${CN_LOCAL_BUILD_PATH}"
  fi

  start_task "Setting up consensus nodes"
  # shellcheck disable=SC2086
  solo consensus node setup \
    --node-aliases "${NODE_ALIASES}" \
    --deployment "${DEPLOYMENT}" \
    ${cn_local_build_args} \
    ${cn_args} || fail "ERROR: Failed to setup consensus nodes" 1
  end_task

  restore_cn_block_stream_properties "${cn_app_properties}"

  start_task "Starting consensus nodes"
  local start_status=0
  solo consensus node start \
    --deployment "${DEPLOYMENT}" \
    --node-aliases "${NODE_ALIASES}" || start_status=$?
  if [[ "${start_status}" -ne 0 ]]; then
    end_task "FAILED (checking pods)"
    log_line "  WARNING: 'solo consensus node start' failed; checking whether the pods recovered."
    wait_for_pods_ready "solo.hedera.com/type=haproxy" "Consensus Node proxies" \
      || fail "ERROR: Failed to start consensus nodes" 1
    wait_for_pods_ready "solo.hedera.com/type=network-node" "Consensus Nodes" \
      || fail "ERROR: Failed to start consensus nodes" 1
    log_line "  WARNING: continuing; Solo did not finish verifying the nodes are ACTIVE."
  else
    end_task
  fi
}

# Apply generated CN block-nodes.json files to CN pods when the topology sets
# non-default publisher (streamingPort) or serverStatus (servicePort) ports.
# Solo's block node add always writes block-nodes.json with port 40840 for both fields;
# this step overwrites that file when the topology specifies different ports.
function apply_cn_block_nodes_configs {
  local overlay_dir="${OVERLAY_DIR}"

  local config_files
  config_files=$(find "${overlay_dir}" -maxdepth 1 -name "cn-*-block-nodes.json" -type f 2>/dev/null)
  [[ -z "${config_files}" ]] && return 0

  log_line ""
  log_line "Applying CN block-nodes.json port overrides"
  log_line "--------------------------------------------"

  local config_path="/opt/hgcapp/services-hedera/HapiApp2.0/data/config/block-nodes.json"

  while IFS= read -r config_file; do
    [[ -z "${config_file}" ]] && continue

    local cn_name
    cn_name=$(basename "${config_file}" | sed 's/^cn-//' | sed 's/-block-nodes\.json$//')
    local cn_pod="network-${cn_name}-0"

    start_task "Applying block-nodes.json to %s" "${cn_pod}"

    local attempts=0
    until kubectl exec "${cn_pod}" -n "${NAMESPACE}" -c root-container -- true 2>/dev/null; do
      attempts=$((attempts + 1))
      if [[ "${attempts}" -ge 30 ]]; then
        end_task "TIMEOUT (pod not ready after 30s)"
        break
      fi
      sleep 1
    done
    if [[ "${attempts}" -ge 30 ]]; then
      continue
    fi

    if kubectl exec -i "${cn_pod}" -n "${NAMESPACE}" -c root-container -- \
        bash -c "cat > ${config_path}" < "${config_file}"; then
      end_task
    else
      end_task "FAILED"
    fi
  done <<< "${config_files}"
}

function deploy_mirror_node {
  log_line ""
  log_line "deploy_mirror_node called with SKIP_MIRROR=${SKIP_MIRROR}"

  if [[ "${SKIP_MIRROR}" == "true" ]]; then
    log_line "Skipping Mirror Node deployment (disabled in topology)"
    return 0
  fi

  log_line ""
  log_line "Deploying Mirror Nodes"
  log_line "----------------------"

  # Count Mirror Nodes from topology
  local topology_file="${TOPOLOGIES_DIR}/${TOPOLOGY}.yaml"
  local mn_count
  mn_count=$(yq '.mirror_nodes | keys | length // 0' "${topology_file}" 2>/dev/null || echo "1")

  if [[ "${mn_count}" -eq 0 ]]; then
    mn_count=1  # Fallback to single MN for backward compatibility
  fi

  log_line "  Mirror Nodes to deploy: %s" "${mn_count}"

  local mn_args=""
  if [[ -n "${MN_VERSION}" ]]; then
    mn_args="--mirror-node-version ${MN_VERSION}"
  fi

  # Deploy each Mirror Node
  for ((i = 1; i <= mn_count; i++)); do
    local mn_overlay="${OVERLAY_DIR}/mn-mirror-${i}-values.yaml"

    local overlay_arg=""
    if [[ -f "${mn_overlay}" ]]; then
      log_line "  Using generated overlay: %s" "${mn_overlay}"
      if [[ "${VERBOSE}" == "true" ]]; then
        log_line "  --- Mirror Node ${i} overlay contents ---"
        cat "${mn_overlay}"
        log_line "  --- End Mirror Node ${i} overlay ---"
      fi
      overlay_arg="-f ${mn_overlay}"
    else
      # No overlay is generated when the topology has no MN→BN wiring — e.g.
      # the wrb-distribution slices, where BNs are added post-deploy so they
      # can't be referenced in the topology yet. Still install MN with the
      # chart defaults so downstream test-def events can patch it.
      log_line "  No overlay for Mirror Node ${i} (topology has no MN→BN wiring); installing with chart defaults."
    fi

    start_task "Deploying Mirror Node ${i}"
    local add_status=0
    # shellcheck disable=SC2086
    solo mirror node add \
      --deployment "${DEPLOYMENT}" \
      --pinger \
      --cluster-ref "${CLUSTER_REF}" \
      --enable-ingress \
      ${mn_args} \
      ${overlay_arg} || add_status=$?
    if [[ "${add_status}" -ne 0 ]]; then
      end_task "FAILED (checking pods)"
      log_line "  WARNING: 'solo mirror node add' failed for Mirror Node ${i}; checking whether the pods recovered."
      wait_for_pods_ready "app.kubernetes.io/instance=mirror-${i},app.kubernetes.io/component!=pinger" \
        "Mirror Node ${i} without its pinger" \
        || fail "ERROR: Failed to deploy Mirror Node ${i}" 1
      wait_for_pods_ready "app.kubernetes.io/instance=mirror-${i},app.kubernetes.io/component=pinger" \
        "Mirror Node ${i} pinger" \
        || log_line "  WARNING: continuing without the Mirror Node ${i} pinger; it only generates load."
    else
      end_task
    fi
  done
}

function deploy_relay {
  if [[ "${SKIP_RELAY}" == "true" ]]; then
    log_line ""
    log_line "Skipping Relay deployment (disabled in topology)"
    return 0
  fi

  log_line ""
  log_line "Deploying Relay"
  log_line "---------------"

  local relay_args=""
  if [[ -n "${RELAY_VERSION}" && "${RELAY_VERSION}" != "latest" ]]; then
    relay_args="--relay-release ${RELAY_VERSION}"
  fi

  start_task "Deploying Relay Node"
  # shellcheck disable=SC2086
  solo relay node add \
    --deployment "${DEPLOYMENT}" \
    --node-aliases "${NODE_ALIASES}" \
    --cluster-ref "${CLUSTER_REF}" \
    ${relay_args} || fail "ERROR: Failed to deploy Relay" 1
  end_task
}

function deploy_explorer {
  if [[ "${SKIP_EXPLORER}" == "true" ]]; then
    log_line ""
    log_line "Skipping Explorer deployment (disabled in topology)"
    return 0
  fi

  log_line ""
  log_line "Deploying Explorer"
  log_line "------------------"

  start_task "Deploying Explorer Node"
  solo explorer node add \
    --deployment "${DEPLOYMENT}" \
    --cluster-ref "${CLUSTER_REF}" || fail "ERROR: Failed to deploy Explorer" 1
  end_task
}

function wait_for_pods {
  log_line ""
  log_line "Waiting for Pods"
  log_line "----------------"

  start_task "Waiting for network stabilization"
  sleep 10
  end_task

  log_line ""
  log_line "Pod status:"
  kubectl get pods -n "${NAMESPACE}"

  log_line ""
  log_line "Service status:"
  kubectl get svc -n "${NAMESPACE}"
}

function print_summary {
  log_line ""
  log_line "Deployment Summary"
  log_line "=================="
  log_line ""
  log_line "Network Configuration:"
  log_line "  Deployment:      %s" "${DEPLOYMENT}"
  log_line "  Namespace:       %s" "${NAMESPACE}"
  log_line "  Topology:        %s" "${TOPOLOGY}"
  log_line ""
  log_line "Components:"
  log_line "  Consensus Nodes: %s" "${CN_COUNT}"
  log_line "  Block Nodes:     %s" "${BN_COUNT}"
  log_line "  Mirror Node:     %s" "$([[ "${SKIP_MIRROR}" == "true" ]] && echo "Skipped" || echo "Deployed")"
  log_line "  Relay:           %s" "$([[ "${SKIP_RELAY}" == "true" ]] && echo "Skipped" || echo "Deployed")"
  log_line "  Explorer:        %s" "$([[ "${SKIP_EXPLORER}" == "true" ]] && echo "Skipped" || echo "Deployed")"
  log_line ""
  log_line "Versions:"
  log_line "  Solo CLI:        %s" "$(solo --version 2>/dev/null | grep 'Version' | awk -F': ' '{print $2}' || echo 'unknown')"
  log_line "  CN Version:      %s" "${CN_VERSION:-default}"
  [[ -n "${CN_LOCAL_BUILD_PATH}" ]] && log_line "  CN Build:        %s (local)" "${CN_LOCAL_BUILD_PATH}"
  log_line "  MN Version:      %s" "${MN_VERSION:-default}"
  log_line "  BN Version:      %s" "${BN_VERSION:-default}"
  if [[ -n "${BN_CHART_DIR}" ]]; then
    log_line "  BN Chart Dir:    %s" "${BN_CHART_DIR}"
  fi

  # Output key=value pairs to stdout for capture by caller
  echo ""
  echo "cn_count=${CN_COUNT}"
  echo "bn_count=${BN_COUNT}"
  echo "topology=${TOPOLOGY}"
  echo "node_aliases=${NODE_ALIASES}"
}

readonly SOLO_MIN_VERSION="0.63.0"

function check_prerequisites {
  if ! command -v yq &> /dev/null; then
    fail "ERROR: yq not found. Install from: https://github.com/mikefarah/yq" 1
  fi
  if ! command -v kubectl &> /dev/null; then
    fail "ERROR: kubectl not found. Please install kubectl." 1
  fi
  if ! command -v solo &> /dev/null; then
    fail "ERROR: solo CLI not found. Install with: npm i @hashgraph/solo -g" 1
  fi

  # Enforce minimum Solo version (required for TSS support).
  # A custom build (SOLO_SOURCE=git) may be based on older code; we trust the
  # operator who explicitly selected a git source and skip the hard-fail.
  local solo_version
  solo_version=$(solo --version 2>&1 | grep 'Version' | sed 's/.*: *//' | tr -d '[:space:]')
  if [[ "${SOLO_SOURCE:-npm}" == "git" ]]; then
    log_line "  NOTE: Custom Solo build detected (SOLO_SOURCE=git), version %s - skipping minimum-version check" "${solo_version:-unknown}"
  elif [[ -n "${solo_version}" ]]; then
    # Simple semver comparison: split into major.minor.patch and compare numerically
    IFS='.' read -r cur_major cur_minor cur_patch <<< "${solo_version}"
    IFS='.' read -r min_major min_minor min_patch <<< "${SOLO_MIN_VERSION}"
    local is_outdated="false"
    if (( cur_major < min_major )); then is_outdated="true"
    elif (( cur_major == min_major && cur_minor < min_minor )); then is_outdated="true"
    elif (( cur_major == min_major && cur_minor == min_minor && cur_patch < min_patch )); then is_outdated="true"
    fi
    if [[ "${is_outdated}" == "true" ]]; then
      fail "ERROR: Solo CLI version ${solo_version} is outdated. Minimum supported version is ${SOLO_MIN_VERSION} (required for TSS support). Upgrade with: npm i @hashgraph/solo@${SOLO_MIN_VERSION} -g" 1
    fi
  fi
}

# Main execution
function main {
  log_line "Solo Network Deployment"
  log_line "======================="
  log_line ""

  check_prerequisites

  # Load topology first
  load_topology "${TOPOLOGY}"

  # Generate node aliases
  NODE_ALIASES=$(generate_node_aliases "${CN_COUNT}")

  log_line ""
  log_line "Configuration:"
  log_line "  Deployment:     %s" "${DEPLOYMENT}"
  log_line "  Namespace:      %s" "${NAMESPACE}"
  log_line "  Cluster Ref:    %s" "${CLUSTER_REF}"
  log_line "  Node Aliases:   %s" "${NODE_ALIASES}"

  # Generate all overlays up front (used by both Block Node and Mirror Node deploys).
  generate_overlays

  # Deploy RustFS before block nodes if the topology declares s3_nodes.
  deploy_rustfs

  # Deploy in order: BN -> CN -> MN -> Relay -> Explorer.
  # Block Nodes must come first so Solo wires them as stream sources on the
  # Consensus Nodes. In rsa-wrb mode the Block Node's roster-bootstrap-rsa plugin
  # polls the Mirror Node indefinitely, so it tolerates the MN starting later.
  deploy_block_nodes
  deploy_cn_upload_mirror
  deploy_consensus_nodes
  apply_cn_block_nodes_configs
  deploy_mirror_node
  deploy_relay
  deploy_explorer

  wait_for_pods
  print_summary

  log_line ""
  log_line "Network deployment complete!"
}

main
