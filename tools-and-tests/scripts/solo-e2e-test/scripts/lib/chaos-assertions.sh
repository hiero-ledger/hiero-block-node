#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Phase 3: latency-aware assertion primitives. Sourced by solo-test-runner.sh
# and by scripts/test/test-chaos-assertions.sh (which provides mocks).
#
# Expects the following to be defined by the caller:
#   - kctl()                   - kubectl wrapper that honours CONTEXT
#   - get_bn_metrics_port()    - maps a BN name to its local metrics port
#   - get_all_block_nodes()    - lists BN names from the topology file
#   - NAMESPACE                - kubernetes namespace string
#
# Functions exported:
#   compare_numeric             - awk-based float-safe comparator
#   fetch_metric                - read a single Prometheus metric value
#   fetch_pod_logs              - read recent pod logs (overridable in tests)
#   assert_metric_threshold     - generic metric primitive
#   assert_block_rate_floor     - sugar built on metric scraping
#   assert_log_match            - log-substring presence (powers backfill-triggered)

# An empty Block Node reports firstAvailableBlock/lastAvailableBlock as UINT64_MAX,
# not null and not 0 — 0 means "block 0 is available". The field is present and
# populated, so a `== "null"` check does not catch it.
NO_BLOCKS_SENTINEL="18446744073709551615"

# is_valid_block_number: true only for a plain decimal that fits in a signed 64-bit
# integer, which is the range bash arithmetic can compare without wrapping.
#
# Any uint64 field out of serverStatus carries this hazard: UINT64_MAX wraps to -1
# inside `[[ ... -gt ... ]]`, so a naive `[[ "${first}" -gt "${min}" ]]` *passes* for
# a node holding no blocks at all. Rejecting the whole out-of-range class rather than
# just the current sentinel value means a future sentinel change cannot silently
# reintroduce the overflow.
function is_valid_block_number {
  local value="${1-}"

  [[ -n "${value}" && "${value}" != "null" ]] || return 1
  [[ "${value}" =~ ^[0-9]+$ ]] || return 1

  # Compare by length, then lexically. The value may exceed what bash arithmetic can
  # hold, so it cannot be range-checked numerically here without hitting the very
  # overflow this guard exists to prevent.
  local int64_max="9223372036854775807"
  (( ${#value} < ${#int64_max} )) && return 0
  (( ${#value} > ${#int64_max} )) && return 1
  [[ "${value}" > "${int64_max}" ]] && return 1
  return 0
}

# compare_numeric: arithmetic comparison via awk (handles floats).
# Echoes ok/violation line; returns 0 on pass, 1 on fail.
function compare_numeric {
    local lhs="$1" op="$2" rhs="$3" label="${4:-value}"
    local result
    result=$(awk -v l="$lhs" -v r="$rhs" -v op="$op" 'BEGIN {
        if      (op == "<")  print (l+0 <  r+0) ? "true" : "false"
        else if (op == "<=") print (l+0 <= r+0) ? "true" : "false"
        else if (op == ">")  print (l+0 >  r+0) ? "true" : "false"
        else if (op == ">=") print (l+0 >= r+0) ? "true" : "false"
        else if (op == "==") print (l+0 == r+0) ? "true" : "false"
        else                 print "bad-op"
    }')
    case "$result" in
        true)    echo "${label}=${lhs} ${op} ${rhs}: ok"; return 0 ;;
        false)   echo "${label}=${lhs} NOT ${op} ${rhs}"; return 1 ;;
        bad-op)  echo "Unknown comparator: '${op}' (expected <, <=, >, >=, ==)"; return 1 ;;
    esac
}

# select_metric: print the value of the first line of Prometheus text on stdin
# that matches a selector. A bare name ("metric") matches the bare line and any
# labelled one ("metric{...} value"), so it keeps working if a scraped metric
# gains labels. A labelled selector ('metric{result="persisted"}') matches a
# line of that name carrying at least those labels, in any order.
function select_metric {
    awk -v m="$1" '
        BEGIN {
            name = m; n = 0
            i = index(m, "{")
            if (i > 0) {
                name = substr(m, 1, i - 1)
                n = split(substr(m, i + 1, length(m) - i - 1), want, ",")
            }
        }
        {
            j = index($1, "{")
            if ((j > 0 ? substr($1, 1, j - 1) : $1) != name) next
            labels = j > 0 ? "," substr($1, j + 1) : ""
            for (k = 1; k <= n; k++) if (index(labels, "," want[k]) == 0) next
            print $2; exit
        }'
}

# fetch_metric: read one Prometheus metric value from a BN's /metrics endpoint
# via the locally-bound port. Returns empty string on miss; 5s timeout.
# The metric may carry a label selector, see select_metric.
# Exposed for override in fixture tests.
function fetch_metric {
    local target="$1" metric="$2"
    local port
    port=$(get_bn_metrics_port "$target")
    curl -s --max-time 5 "http://localhost:${port}/metrics" 2>/dev/null | select_metric "$metric"
}

# fetch_cn_comms_log: a CN's block node connection log. The CN writes it to a file in
# its pod, not to stdout, so log-match cannot see it. Overridable in fixture tests.
function fetch_cn_comms_log {
    local target="$1"
    kctl exec -n "${NAMESPACE}" "${target}-0" -c root-container --request-timeout=60s -- \
        cat /opt/hgcapp/services-hedera/HapiApp2.0/output/block-node-comms.log 2>/dev/null || true
}

# utc_seconds_ago: the UTC time N seconds ago as "YYYY-MM-DD HH:MM:SS". GNU date takes
# -d @epoch, BSD date (macOS) takes -r epoch.
function utc_seconds_ago {
    local epoch=$(( $(date +%s) - $1 ))
    date -u -d "@${epoch}" '+%Y-%m-%d %H:%M:%S' 2>/dev/null || date -u -r "${epoch}" '+%Y-%m-%d %H:%M:%S'
}

# cn-log-match: a fixed string in a CN's block node connection log, counting only lines
# newer than since_seconds. Lines start with a "YYYY-MM-DD HH:MM:SS" UTC timestamp, so a
# string comparison against the cutoff selects them.
function assert_cn_log_match {
    local target="$1" pattern="$2" since_seconds="${3:-300}"
    local cutoff hits
    cutoff=$(utc_seconds_ago "${since_seconds}")
    hits=$(fetch_cn_comms_log "$target" | awk -v c="$cutoff" 'substr($0, 1, 19) >= c' \
        | grep -F -c -- "$pattern")
    if [[ "${hits:-0}" -gt 0 ]]; then
        echo "${target}: matched '${pattern}' (${hits} hit$([[ ${hits} -gt 1 ]] && echo s)) in the last ${since_seconds}s"
        return 0
    fi
    echo "${target}: pattern '${pattern}' NOT found in the last ${since_seconds}s of block-node-comms.log"
    return 1
}

# check_contiguous_ranges: read a serverStatusDetail JSON on stdin and pass only when
# available_ranges is one range that starts at or below min_block. A second range
# means a hole between them. Echoes the ranges either way.
function check_contiguous_ranges {
    local min_block="$1"
    local ranges count start
    ranges=$(jq -r '[.availableRanges[]? | "\(.rangeStart)-\(.rangeEnd)"] | join(" ")')
    count=$(wc -w <<< "${ranges}")
    if [[ "${count}" -ne 1 ]]; then
        echo "available ranges: '${ranges}' (expected exactly one)"
        return 1
    fi
    start="${ranges%%-*}"
    if ! is_valid_block_number "${start}" || [[ "${start}" -gt "${min_block}" ]]; then
        echo "available range ${ranges} does not start at or below ${min_block}"
        return 1
    fi
    echo "available range ${ranges}"
}

function assert_metric_threshold_single {
    local target="$1" metric="$2" op="$3" threshold="$4"
    local samples="${5:-1}" wait_seconds="${6:-0}"
    local i=1 value
    while [[ $i -le $samples ]]; do
        if [[ $i -gt 1 && $wait_seconds -gt 0 ]]; then sleep "$wait_seconds"; fi
        value=$(fetch_metric "$target" "$metric")
        if [[ -z "$value" ]]; then
            echo "${target}: metric '${metric}' not found on /metrics (port $(get_bn_metrics_port "$target"))"
            return 1
        fi
        if ! compare_numeric "$value" "$op" "$threshold" "${target}:${metric}"; then
            return 1
        fi
        i=$((i + 1))
    done
}

function assert_metric_threshold {
    local target="${1:-all}" metric="$2" op="$3" threshold="$4"
    local samples="${5:-1}" wait_seconds="${6:-0}"
    if [[ "$target" == "all" ]]; then
        local failed=0 results=""
        for bn in $(get_all_block_nodes); do
            local result
            result=$(assert_metric_threshold_single "$bn" "$metric" "$op" "$threshold" "$samples" "$wait_seconds") || failed=1
            results="${results}${result}\n"
        done
        echo -e "${results%\\n}"
        return $failed
    else
        assert_metric_threshold_single "$target" "$metric" "$op" "$threshold" "$samples" "$wait_seconds"
    fi
}

# block-rate-floor: derives Δblocks/Δtime from publisher_highest_block_number_inbound,
# asserts the rate (blocks/sec) is at or above min_rate. Provides the
# "blocks-per-second under chaos" signal the Phase 3 ticket called for; the BN
# does not currently expose a histogram metric for true p99.
function assert_block_rate_floor_single {
    local target="$1" min_rate="$2" window_seconds="${3:-30}"
    local baseline current rate
    baseline=$(fetch_metric "$target" "blocknode_publisher_highest_block_number_inbound")
    if [[ -z "$baseline" ]]; then
        echo "${target}: no baseline (publisher_highest_block_number_inbound unavailable)"
        return 1
    fi
    sleep "$window_seconds"
    current=$(fetch_metric "$target" "blocknode_publisher_highest_block_number_inbound")
    if [[ -z "$current" ]]; then
        echo "${target}: no current sample after ${window_seconds}s wait"
        return 1
    fi
    rate=$(awk -v b="$baseline" -v c="$current" -v w="$window_seconds" 'BEGIN { printf "%.3f", (c - b) / w }')
    if compare_numeric "$rate" ">=" "$min_rate" "${target}:rate(blk/s)" >/dev/null 2>&1; then
        echo "${target}: ${baseline} -> ${current} over ${window_seconds}s (rate=${rate}/s, floor=${min_rate}/s)"
        return 0
    else
        echo "${target}: ${baseline} -> ${current} over ${window_seconds}s (rate=${rate}/s, BELOW floor ${min_rate}/s)"
        return 1
    fi
}

function assert_block_rate_floor {
    local target="${1:-all}" min_rate="$2" window_seconds="${3:-30}"
    if [[ "$target" == "all" ]]; then
        local failed=0 results=""
        for bn in $(get_all_block_nodes); do
            local result
            result=$(assert_block_rate_floor_single "$bn" "$min_rate" "$window_seconds") || failed=1
            results="${results}${result}\n"
        done
        echo -e "${results%\\n}"
        return $failed
    else
        assert_block_rate_floor_single "$target" "$min_rate" "$window_seconds"
    fi
}

# fetch_pod_logs: read recent pod logs for a target (matched by label, not
# pod-name suffix, so it doesn't depend on Deployment vs StatefulSet pod
# naming). Overridable in fixture tests.
function fetch_pod_logs {
    local target="$1" since="$2"
    kctl logs -n "${NAMESPACE}" -l "app.kubernetes.io/name=${target}" \
        --since="${since}s" --tail=10000 --prefix 2>/dev/null || true
}

function assert_log_match_single {
    local target="$1" grep_pattern="$2" since_seconds="${3:-300}"
    local logs
    logs=$(fetch_pod_logs "$target" "$since_seconds")
    if echo "$logs" | grep -F -- "$grep_pattern" >/dev/null 2>&1; then
        local count
        count=$(echo "$logs" | grep -F -c -- "$grep_pattern")
        echo "${target}: matched '${grep_pattern}' (${count} hit$([[ $count -gt 1 ]] && echo s))"
        return 0
    else
        echo "${target}: pattern '${grep_pattern}' NOT found in last ${since_seconds}s of logs"
        return 1
    fi
}

function assert_log_match {
    local target="${1:-all}" grep_pattern="$2" since_seconds="${3:-300}"
    if [[ "$target" == "all" ]]; then
        local failed=0 results=""
        for bn in $(get_all_block_nodes); do
            local result
            result=$(assert_log_match_single "$bn" "$grep_pattern" "$since_seconds") || failed=1
            results="${results}${result}\n"
        done
        echo -e "${results%\\n}"
        return $failed
    else
        assert_log_match_single "$target" "$grep_pattern" "$since_seconds"
    fi
}
