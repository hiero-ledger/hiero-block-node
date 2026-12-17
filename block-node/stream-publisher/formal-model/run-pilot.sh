#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Clean-checkout runner for the publishBlockStream Quint model pilot (#4156).
# Uses the pinned Quint version from quint-version.txt (0.33.0), runs typecheck,
# Quint unit tests, clean invariant checks, fresh ITF witness generation with strict
# `#meta.status == "violation"` verification and per-file manifest export, and Java replay.
#
# Usage:
#   ./block-node/stream-publisher/formal-model/run-pilot.sh
#   ./block-node/stream-publisher/formal-model/run-pilot.sh --fuzz
#   ./block-node/stream-publisher/formal-model/run-pilot.sh --skip-gradle

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
MODEL_FILE="${SCRIPT_DIR}/PublishAckRetryModel.qnt"
PINNED_VERSION="$(tr -d '[:space:]' < "${SCRIPT_DIR}/quint-version.txt")"

FUZZ_MODE=false
SKIP_GRADLE=false
for arg in "$@"; do
  case "${arg}" in
    --fuzz) FUZZ_MODE=true ;;
    --skip-gradle) SKIP_GRADLE=true ;;
    *)
      echo "Unknown option: ${arg}" >&2
      echo "Usage: $0 [--fuzz] [--skip-gradle]" >&2
      exit 2
      ;;
  esac
done

QUINT_CMD=(npx --yes "@informalsystems/quint@${PINNED_VERSION}")
if command -v quint >/dev/null 2>&1 && [[ "$(quint --version)" == "${PINNED_VERSION}" ]]; then
  QUINT_CMD=(quint)
fi
MODEL_SHA="$(shasum -a 256 "${MODEL_FILE}" | awk '{print substr($1, 1, 12)}')"

# Runs Quint against a negated witness invariant and distinguishes:
#   - rc == 0: search exhausted without reaching the witness (FAIL)
#   - rc != 1: Quint tool/parse/runtime error (FAIL)
#   - rc == 1: verifies `#meta.status === "violation"` and non-empty trace states (PASS)
generate_witness() {
  local out_file="$1"
  local instance="$2"
  local property="$3"
  local max_samples="$4"
  local max_steps="$5"
  local seed="$6"

  local log_file="${out_file}.log"
  set +e
  "${QUINT_CMD[@]}" run --backend=typescript --mbt \
    --main="${instance}" \
    --invariant="${property}" \
    --max-samples="${max_samples}" \
    --max-steps="${max_steps}" \
    --seed="${seed}" \
    --out-itf="${out_file}" \
    "${MODEL_FILE}" >"${log_file}" 2>&1
  local rc=$?
  set -e

  if [[ "${rc}" -eq 0 ]]; then
    echo "ERROR: Search exhausted without reaching witness ${property} (instance=${instance}, seed=${seed}, maxSamples=${max_samples}, maxSteps=${max_steps})." >&2
    tail -n 20 "${log_file}" >&2 || true
    exit 1
  fi
  if [[ "${rc}" -ne 1 ]]; then
    echo "ERROR: Quint failed with exit code ${rc} while generating ${out_file} (instance=${instance}, property=${property}, seed=${seed})." >&2
    cat "${log_file}" >&2 || true
    exit 1
  fi
  if [[ ! -s "${out_file}" ]]; then
    echo "ERROR: Quint exited 1 for ${property} (seed=${seed}) but did not write ${out_file}." >&2
    cat "${log_file}" >&2 || true
    exit 1
  fi

  local meta_info
  meta_info="$(node -e '
    const fs = require("fs");
    const data = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
    const status = data["#meta"] && data["#meta"].status;
    const states = Array.isArray(data.states) ? data.states.length : 0;
    console.log(`${status}|${states}`);
  ' "${out_file}")"
  local meta_status="${meta_info%%|*}"
  local state_count="${meta_info##*|}"

  if [[ "${meta_status}" != "violation" || "${state_count}" -le 1 ]]; then
    echo "ERROR: Witness ${out_file} did not reach expected outcome (status=${meta_status}, states=${state_count}, seed=${seed})." >&2
    exit 1
  fi
  rm -f "${log_file}"
  echo "  generated $(basename "${out_file}") (instance=${instance}, property=${property}, seed=${seed}, status=${meta_status}, states=${state_count})"
}

echo "=== Publish Block Stream Quint Pilot (#4156) ==="
echo "Quint version:  ${PINNED_VERSION} (command: ${QUINT_CMD[*]})"
echo "Model file:     ${MODEL_FILE}"
echo "Model revision: ${MODEL_SHA}"
echo

echo "--- 1. Typecheck ---"
"${QUINT_CMD[@]}" typecheck "${MODEL_FILE}"
echo "OK"
echo

echo "--- 2. Deterministic Quint scenario tests ---"
"${QUINT_CMD[@]}" test --backend=typescript --main=tests "${MODEL_FILE}"
echo

echo "--- 3. Clean-instance invariant checks (0 faults, in-order storage) ---"
"${QUINT_CMD[@]}" run --backend=typescript --main=est_clean_1pub --invariant=AllContractInvariants --max-samples=2000 --max-steps=40 --seed=0x4156c001 "${MODEL_FILE}"
"${QUINT_CMD[@]}" run --backend=typescript --main=est_clean_2pub --invariant=AllContractInvariants --max-samples=3000 --max-steps=45 --seed=0x4156c002 "${MODEL_FILE}"
echo

TMP_TRACE_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_TRACE_DIR}"' EXIT

if [[ "${FUZZ_MODE}" == "true" ]]; then
  SEED_BASE="$(printf '0x%x' "$(date +%s)")"
  SEED_1="${SEED_BASE}1"
  SEED_2="${SEED_BASE}2"
  SEED_3="${SEED_BASE}3"
  echo "--- 4. Generating fresh randomized ITF witness traces (base seed ${SEED_BASE}) ---"
else
  SEED_1="0x41560001"
  SEED_2="0x41560002"
  SEED_3="0x41560003"
  echo "--- 4. Generating deterministic ITF witness traces ---"
fi

generate_witness "${TMP_TRACE_DIR}/clean_1pub.itf.json" est_clean_1pub NotCleanDone 2000 40 "${SEED_1}"
generate_witness "${TMP_TRACE_DIR}/clean_2pub_skip_settle.itf.json" est_clean_2pub NotSkipAndSettled 5000 45 "${SEED_2}"
generate_witness "${TMP_TRACE_DIR}/clean_2pub_split_suppliers.itf.json" est_clean_2pub NotSplitSuppliersSettled 5000 45 "${SEED_3}"

cat > "${TMP_TRACE_DIR}/manifest.json" <<EOF
{
  "modelRevision": "${MODEL_SHA}",
  "quintVersion": "${PINNED_VERSION}",
  "traces": [
    {
      "file": "clean_1pub.itf.json",
      "instance": "est_clean_1pub",
      "property": "NotCleanDone",
      "bounds": "pubs=1, base=8, max=10, stallK=3, maxFaults=0, maxSteps=40",
      "seed": "${SEED_1}",
      "baseBlock": 8,
      "maxBlock": 10,
      "stallK": 3,
      "inOrderStorage": true,
      "category": "clean_1pub"
    },
    {
      "file": "clean_2pub_skip_settle.itf.json",
      "instance": "est_clean_2pub",
      "property": "NotSkipAndSettled",
      "bounds": "pubs=2, base=8, max=10, stallK=3, maxFaults=0, maxSteps=45",
      "seed": "${SEED_2}",
      "baseBlock": 8,
      "maxBlock": 10,
      "stallK": 3,
      "inOrderStorage": true,
      "category": "clean_2pub_skip_settle"
    },
    {
      "file": "clean_2pub_split_suppliers.itf.json",
      "instance": "est_clean_2pub",
      "property": "NotSplitSuppliersSettled",
      "bounds": "pubs=2, base=8, max=10, stallK=3, maxFaults=0, maxSteps=45",
      "seed": "${SEED_3}",
      "baseBlock": 8,
      "maxBlock": 10,
      "stallK": 3,
      "inOrderStorage": true,
      "category": "clean_2pub_block10_before_9"
    }
  ]
}
EOF
echo

if [[ "${SKIP_GRADLE}" == "false" ]]; then
  echo "--- 5. Replaying committed + freshly generated traces against Java LiveStreamPublisherManager ---"
  (
    cd "${REPO_ROOT}"
    ./gradlew :stream-publisher:test --rerun \
      --tests "org.hiero.block.node.stream.publisher.PublishModelReplayTest" \
      -DpublishModel.traceDir="${TMP_TRACE_DIR}"
  )
fi

echo
echo "=== Pilot run complete ==="
