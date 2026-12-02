#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Fixture-based unit tests for cn-upload-mirror.sh.
#
# Runs without a cluster: sources the script without starting the loop and overrides
# aws with a stub over a fake bucket listing.
# Exit 0 on all-pass, 1 on any failure.

set -u -o pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# shellcheck disable=SC1091
source "${SCRIPT_DIR}/../cn-upload-mirror.sh"

STATE_DIR=$(mktemp -d)
WORK_DIR=$(mktemp -d)
trap 'rm -rf "${STATE_DIR}" "${WORK_DIR}"' EXIT

# Read by the sourced script.
# shellcheck disable=SC2034
TARGET_BUCKET="cn-upload"
# shellcheck disable=SC2034
PREFIX="net"
# shellcheck disable=SC2034
NODE_IDS="0,1"
SOURCE_KEYS=""     # space-separated keys the fake source bucket holds
FAIL_KEY=""        # writes of this key fail

# aws stub: answers list-objects-v2 from SOURCE_KEYS (honouring --start-after) and
# records every copy-object / put-object target key in WORK_DIR/writes.
function aws {
  local op="" key="" start_after=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      list-objects-v2|copy-object|put-object) op="$1"; shift ;;
      --key) key="$2"; shift 2 ;;
      --start-after) start_after="$2"; shift 2 ;;
      *) shift ;;
    esac
  done
  case "${op}" in
    list-objects-v2)
      local out="" k
      for k in ${SOURCE_KEYS}; do
        [[ "${k}" > "${start_after}" ]] && out="${out}${out:+	}${k}"
      done
      echo "${out:-None}"
      ;;
    copy-object|put-object)
      [[ -n "${FAIL_KEY}" && "${key}" == *"${FAIL_KEY}" ]] && return 1
      echo "${op} ${key}" >> "${WORK_DIR}/writes"
      ;;
  esac
}

function reset {
  rm -rf "${STATE_DIR:?}"/* "${WORK_DIR:?}"/*
  SOURCE_KEYS=""
  FAIL_KEY=""
}

function writes {
  cat "${WORK_DIR}/writes" 2>/dev/null
}

passed=0
failed=0
function pass { echo "  PASS  $1"; passed=$((passed+1)); }
function fail { echo "  FAIL  $1"; failed=$((failed+1)); }
function expect_eq {
  if [[ "$2" == "$3" ]]; then pass "$1"; else fail "$1 (expected '$2', got '$3')"; fi
}

K1=$(source_key 1)
K2=$(source_key 2)
K3=$(source_key 3)

echo "[1] Key mapping matches BlockKeys"
expect_eq "source key, small" "0000/0000/0000/0000/001.blk.zstd" "${K1}"
expect_eq "source key, large" "0000/0000/0010/8273/182.blk.zstd" "$(source_key 108273182)"
expect_eq "target key with prefix" "net/1/block/0000/0000/0010/8273/182.blk.zstd" \
  "$(target_key "0000/0000/0010/8273/182.blk.zstd" net 1)"
expect_eq "target key without prefix" "0/block/${K1}" "$(target_key "${K1}" "" 0)"
expect_eq "block of key" "108273182" "$(block_of_key "0000/0000/0010/8273/182.blk.zstd")"

echo "[2] A pass copies every block into every node folder"
reset
SOURCE_KEYS="${K1} ${K2}"
mirror_pass
expect_eq "four copies" "copy-object net/0/block/${K1}
copy-object net/1/block/${K1}
copy-object net/0/block/${K2}
copy-object net/1/block/${K2}" "$(writes)"
expect_eq "cursor advanced" "${K2}" "$(cursor_of 0)"

echo "[3] Next pass copies only new blocks"
: > "${WORK_DIR}/writes"
SOURCE_KEYS="${K1} ${K2} ${K3}"
mirror_pass
expect_eq "only block 3" "copy-object net/0/block/${K3}
copy-object net/1/block/${K3}" "$(writes)"

echo "[4] Paused: nothing copied"
reset
SOURCE_KEYS="${K1}"
touch "${STATE_DIR}/paused"
mirror_pass
expect_eq "no writes" "" "$(writes)"

echo "[5] Skipped node stops, then catches up when unskipped"
reset
SOURCE_KEYS="${K1} ${K2}"
touch "${STATE_DIR}/skip-1"
mirror_pass
expect_eq "only node 0" "copy-object net/0/block/${K1}
copy-object net/0/block/${K2}" "$(writes)"
: > "${WORK_DIR}/writes"
rm "${STATE_DIR}/skip-1"
mirror_pass
expect_eq "node 1 catches up" "copy-object net/1/block/${K1}
copy-object net/1/block/${K2}" "$(writes)"

echo "[6] Corrupt marker on a future block writes garbage instead of a copy"
reset
SOURCE_KEYS="${K1} ${K2}"
touch "${STATE_DIR}/corrupt-1-2"
mirror_pass
expect_eq "node 1 block 2 put" "copy-object net/0/block/${K1}
copy-object net/1/block/${K1}
copy-object net/0/block/${K2}
put-object net/1/block/${K2}" "$(writes)"
: > "${WORK_DIR}/writes"
mirror_pass
expect_eq "not corrupted twice" "" "$(writes)"

echo "[7] Corrupt marker on an already copied block overwrites it"
reset
SOURCE_KEYS="${K1} ${K2}"
mirror_pass
: > "${WORK_DIR}/writes"
touch "${STATE_DIR}/corrupt-0-1"
mirror_pass
expect_eq "node 0 block 1 put" "put-object net/0/block/${K1}" "$(writes)"

echo "[8] A failed write stops that folder for the pass without moving its cursor"
reset
SOURCE_KEYS="${K1} ${K2} ${K3}"
FAIL_KEY="0/block/${K2}"
mirror_pass > /dev/null
expect_eq "node 0 cursor stays at block 1" "${K1}" "$(cursor_of 0)"
expect_eq "node 1 not held back" "${K3}" "$(cursor_of 1)"
FAIL_KEY=""
: > "${WORK_DIR}/writes"
mirror_pass
expect_eq "node 0 retries block 2" "copy-object net/0/block/${K2}
copy-object net/0/block/${K3}" "$(writes)"

echo "[9] An added node folder receives blocks from the join point on"
reset
SOURCE_KEYS="${K1} ${K2}"
echo "0,1" > "${STATE_DIR}/node-ids"
mirror_pass
register_node 2
register_node 2
expect_eq "node registered once" "0,1,2" "$(cat "${STATE_DIR}/node-ids")"
expect_eq "new folder starts at the other folders' cursor" "${K2}" "$(cursor_of 2)"
: > "${WORK_DIR}/writes"
SOURCE_KEYS="${K1} ${K2} ${K3}"
mirror_pass
expect_eq "only the new block, in all three folders" "copy-object net/0/block/${K3}
copy-object net/1/block/${K3}
copy-object net/2/block/${K3}" "$(writes)"

echo "[9b] An added node folder starts at the highest cursor, not a skipped folder's"
reset
SOURCE_KEYS="${K1}"
echo "0,1" > "${STATE_DIR}/node-ids"
mirror_pass
touch "${STATE_DIR}/skip-0"
SOURCE_KEYS="${K1} ${K2}"
mirror_pass
register_node 2
expect_eq "new folder starts at node 1's cursor" "${K2}" "$(cursor_of 2)"

echo "[10] A block that lands after its successor is still copied"
reset
SOURCE_KEYS="${K1} ${K3}"
mirror_pass > /dev/null
expect_eq "block 3 waits for block 2" "copy-object net/0/block/${K1}
copy-object net/1/block/${K1}" "$(writes)"
expect_eq "cursor stays at block 1" "${K1}" "$(cursor_of 0)"
: > "${WORK_DIR}/writes"
SOURCE_KEYS="${K1} ${K2} ${K3}"
mirror_pass
expect_eq "blocks 2 and 3 copied in order" "copy-object net/0/block/${K2}
copy-object net/1/block/${K2}
copy-object net/0/block/${K3}
copy-object net/1/block/${K3}" "$(writes)"

echo ""
echo "RESULT: ${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
