#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Admission control benchmark: acceptance tests 8, 9, 10 and 11 of docs/design/apis/api-throttling.md.
#
# For each configuration it publishes blocks of about 10,000 transactions, one per second, runs the k6
# read storm (tools-and-tests/k6/src/throttle/bn-read-storm.js: baseline, storm, recovery) and scrapes the
# node's /metrics. summarize.py then writes summary.md with one verdict per acceptance test.
#
#   local     Starts the node and a simulator publisher with Gradle, once with the default ceilings ("on"),
#             once with every ceiling out of reach ("off"), once with a read bulkhead small enough for the
#             storm to fill ("bulkhead") and, if SIZED_OVERRIDES is set, once with ceilings sized for this
#             machine ("sized"); then checks the removed-setting WARNING.
#   remote    Runs one storm against a node someone else runs (e.g. BNCE), labelled CONFIG_LABEL. Run it
#             once per configuration into the same OUT_DIR, then run summarize.py on that directory.
#   capacity  Calibration for the tuning guide: starts the node with every ceiling out of reach and the
#             largest read bulkhead, then measures getBlock on recent and on historic blocks and subscribers
#             catching up with tools-and-tests/k6/src/throttle/bn-capacity.js, and live subscribers with
#             simulator consumers. The consumers use grpc-java, which accepts gzip like the Mirror Node importer;
#             k6's long-lived grpc-go streams end with INTERNAL on blocks this large (#4193).
#   burst     Short ingest bursts against admitted subscribers: starts the node with its default settings, publishes
#             EVENTS_PER_BLOCK events per block with bursts of BURST_EVENTS_PER_BLOCK, and holds BURST_SUBSCRIBERS
#             live simulator consumers from BURST_LEAD_BLOCKS blocks before the first burst to BURST_TAIL_BLOCKS
#             blocks after the last. summarize.py lines up each block's send and acknowledgement (publisher log)
#             with its arrival at every consumer (consumer logs), per burst: before, during and after.
#
# The local, capacity and burst modes also sample the node process's CPU, memory and traffic with ps and nettop,
# which needs macOS; elsewhere those columns of the summary are n/a. With NODE_IMAGE, the capacity and burst modes
# run the node in a Docker container instead, NODE_CPUS can hold it to a few cores, and its CPU, memory and traffic
# come from the container's cgroup (container_sampler.py). Build an image of this checkout with
# ./gradlew :app:createDockerImage, or with the commands in block-node/app/docker/docker-build.sh for the full
# target alone, under a tag of its own.
#
# Usage: tools-and-tests/scripts/throttle-bench/run.sh [local|remote|capacity|burst]
#
# Settings (environment variables):
#   OUT_DIR                  results directory (default build/throttle-bench/<timestamp>)
#   BLOCK_NODE_URL           gRPC host:port of the node (default localhost:40840)
#   BN_METRICS_URL           the node's metrics endpoint (default http://localhost:16007/metrics); locally, the
#                            node is started on this port and on BLOCK_NODE_URL's
#   SCRAPE_INTERVAL_SECONDS  metrics scrape interval (default 5)
#   EVENTS_PER_BLOCK         simulator events per block (default 100)
#   TRANSACTIONS_PER_EVENT   simulator transactions per event (default 100)
#   TRANSACTION_BODY_BYTES   simulator transaction body size (default 820: with the crafted items around it, a
#                            10,000-transaction block is about the 8.86 MB of a real 10K TPS block)
#   MILLIS_PER_BLOCK         simulator block interval (default 1000)
#   BURST_EVENTS_PER_BLOCK   simulator events per block during a burst, to step the ingest rate up and back down
#                            (default 0, no burst; burst mode needs it); BURST_START_BLOCK, BURST_LENGTH_BLOCKS and
#                            BURST_PERIOD_BLOCKS place the bursts (defaults 120, 30 and 0, a single burst), see
#                            docs/simulator/configuration.md
#   BURST_COUNT              burst mode: bursts to record (default 1; above 1 needs BURST_PERIOD_BLOCKS)
#   BURST_SUBSCRIBERS        burst mode: live consumers held through the bursts (default 8)
#   BURST_LEAD_BLOCKS        burst mode: blocks recorded before the first burst, with the consumers attached
#                            (default 60; below BURST_START_BLOCK)
#   BURST_TAIL_BLOCKS        burst mode: blocks recorded after the last burst, to see recovery (default 180)
#   BURST_NODE_OVERRIDES     burst mode: NAME=value node settings, separated by spaces (default none)
#   NODE_IMAGE               capacity and burst modes: run the node from this Docker image, with all plugins
#                            (the full target), instead of with Gradle (default none)
#   NODE_CPUS                with NODE_IMAGE: the cores the node may use, docker run --cpus (default: all)
#   NODE_HEALTH_PORT         with NODE_IMAGE: the host port for the node's health endpoints (default 40993)
#   CONSUMER_KIND            capacity and burst modes: "simulator", one simulator JVM per live consumer, or "light",
#                            every consumer in one JVM that counts bytes without parsing blocks (LightConsumer.java),
#                            so this machine can host many more (default simulator)
#   WARMUP_BLOCKS            blocks published before the storm starts, so there is a range to read (default 120)
#   CONFIG_LABEL             remote mode: name of the configuration under test (default remote)
#   SIZED_OVERRIDES          local mode: NAME=value settings for the "sized" configuration, separated by spaces,
#                            e.g. ceilings computed for this machine with the tuning guide
#   CONFIGS                  local mode: the configurations to run (default "on off bulkhead sized removed-setting";
#                            "sized" runs only if SIZED_OVERRIDES is set), e.g. to repeat one into an existing OUT_DIR
#   STORM_*                  read storm settings, e.g. STORM_SUBSCRIBERS=80, see bn-read-storm.js
#   CAPACITY_WARMUP_BLOCKS   capacity mode: blocks published before the sweeps (default 300)
#   CAPACITY_RECENT_RETENTION capacity mode: blocks kept in recent storage, older ones only in historic zips
#                            (default 100)
#   CAPACITY_SWEEPS          capacity mode: the sweeps to run (default "get_block:recent get_block:historic
#                            subscribers catchup")
#   CAPACITY_STEP_SECONDS    capacity mode: how long each load level is measured (default 30)
#   CAPACITY_SUBSCRIBER_LEVELS capacity mode: live subscriber counts to measure (default "0 2 4 8 16"); 0 is the
#                            node's cost without subscribers
#   CAPACITY_CATCHUP_LEVELS  capacity mode: catching-up subscriber counts to measure (default "1 2 4")
#   CAPACITY_*               other getBlock sweep settings, e.g. CAPACITY_LEVELS=1,8,64, see bn-capacity.js
set -euo pipefail

readonly MODE="${1:-local}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIR
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
readonly REPO_ROOT
readonly K6_DIR="${REPO_ROOT}/tools-and-tests/k6"

readonly OUT_DIR="${OUT_DIR:-${REPO_ROOT}/build/throttle-bench/$(date +%Y%m%d-%H%M%S)}"
export BLOCK_NODE_URL="${BLOCK_NODE_URL:-localhost:40840}"
readonly BN_METRICS_URL="${BN_METRICS_URL:-http://localhost:16007/metrics}"
readonly SCRAPE_INTERVAL_SECONDS="${SCRAPE_INTERVAL_SECONDS:-5}"
readonly EVENTS_PER_BLOCK="${EVENTS_PER_BLOCK:-100}"
readonly TRANSACTIONS_PER_EVENT="${TRANSACTIONS_PER_EVENT:-100}"
readonly TRANSACTION_BODY_BYTES="${TRANSACTION_BODY_BYTES:-820}"
readonly MILLIS_PER_BLOCK="${MILLIS_PER_BLOCK:-1000}"
readonly BURST_EVENTS_PER_BLOCK="${BURST_EVENTS_PER_BLOCK:-0}"
readonly BURST_START_BLOCK="${BURST_START_BLOCK:-120}"
readonly BURST_LENGTH_BLOCKS="${BURST_LENGTH_BLOCKS:-30}"
readonly BURST_PERIOD_BLOCKS="${BURST_PERIOD_BLOCKS:-0}"
readonly BURST_COUNT="${BURST_COUNT:-1}"
readonly BURST_SUBSCRIBERS="${BURST_SUBSCRIBERS:-8}"
readonly BURST_LEAD_BLOCKS="${BURST_LEAD_BLOCKS:-60}"
readonly BURST_TAIL_BLOCKS="${BURST_TAIL_BLOCKS:-180}"
readonly WARMUP_BLOCKS="${WARMUP_BLOCKS:-120}"
readonly CAPACITY_WARMUP_BLOCKS="${CAPACITY_WARMUP_BLOCKS:-300}"
readonly CAPACITY_RECENT_RETENTION="${CAPACITY_RECENT_RETENTION:-100}"
readonly CAPACITY_SWEEPS="${CAPACITY_SWEEPS:-get_block:recent get_block:historic subscribers catchup}"
# Exported so bn-capacity.js measures each getBlock level for as long as each subscriber level.
export CAPACITY_STEP_SECONDS="${CAPACITY_STEP_SECONDS:-30}"
readonly CAPACITY_SUBSCRIBER_LEVELS="${CAPACITY_SUBSCRIBER_LEVELS:-0 2 4 8 16}"
readonly CAPACITY_CATCHUP_LEVELS="${CAPACITY_CATCHUP_LEVELS:-1 2 4}"
# Time for every consumer of a level to start its JVM and subscribe before the level is measured.
readonly CONSUMER_CONNECT_SECONDS=10
# Time for the consumers of a level to exit, and the node to close their sessions, before the next level.
readonly CONSUMER_SETTLE_SECONDS=10
readonly SIMULATOR="${REPO_ROOT}/tools-and-tests/simulator/build/install/simulator/bin/simulator"
readonly NODE_PORT="${BLOCK_NODE_URL##*:}"
METRICS_PORT="${BN_METRICS_URL##*:}"
readonly METRICS_PORT="${METRICS_PORT%%/*}"
readonly STARTUP_TIMEOUT_SECONDS=300
readonly NODE_IMAGE="${NODE_IMAGE:-}"
readonly NODE_CPUS="${NODE_CPUS:-}"
readonly NODE_HEALTH_PORT="${NODE_HEALTH_PORT:-40993}"
readonly NODE_CONTAINER="throttle-bench-node"
# Where the node image keeps the newest blocks (files.recent.liveRootPath).
readonly CONTAINER_LIVE_BLOCKS_DIR="/opt/hiero/block-node/data/live"
readonly CONSUMER_KIND="${CONSUMER_KIND:-simulator}"
# Where :app:runWithCleanStorage keeps the newest blocks.
readonly LIVE_BLOCKS_DIR="${REPO_ROOT}/block-node/app/build/block-node-storage/files-live"

# Metrics the summary reads; everything else the node exports is dropped to keep the scrape small.
readonly SCRAPED_METRICS='^blocknode_(throttle_|bulkhead_read_|get_block_|subscriber_|publisher_(blocks_|receive_latency|highest_block|latest_block|flow_control|block_node_behind|stall_timeouts)|verification_block|files_recent_(blocks_written|persistence)|hashing_block_time|app_)|^(process_|jvm_)'

# Every node-wide ceiling out of reach and the subscriber ceiling off: admission control as close to
# off as configuration allows.
readonly CEILINGS_OFF=(
    THROTTLE_GLOBAL_SERVER_STATUS_MAX_CONCURRENT=1000000
    THROTTLE_GLOBAL_SERVER_STATUS_DETAIL_MAX_CONCURRENT=1000000
    THROTTLE_GLOBAL_GET_ADDRESS_BOOK_MAX_CONCURRENT=1000000
    THROTTLE_GLOBAL_GET_TSS_DATA_MAX_CONCURRENT=1000000
    THROTTLE_GLOBAL_GET_BLOCK_MAX_CONCURRENT=1000000
    THROTTLE_GLOBAL_SUBSCRIBE_BLOCK_STREAM_MAX_CONCURRENT=1000000
    SUBSCRIBER_THROTTLE_ENABLED=false
)

# A read bulkhead the storm fills (acceptance test 8). A read holds its permit only for the storage read,
# a few milliseconds, so only a pool this small is full often enough to refuse calls. The getBlock
# ceiling stays at its default, above the pool, so both call paths compete for the same permits.
readonly SMALL_BULKHEAD=(
    BLOCKREADBULKHEAD_PERMITS=2
)

node_gradle_pid=""
node_container_running=""
node_log_pid=""
publisher_pid=""
simulator_built=""
scraper_pid=""
sampler_pid=""
consumer_pids=()

log() {
    printf '%s %s\n' "$(date +%H:%M:%S)" "$*"
}

die() {
    log "ERROR: $*" >&2
    exit 1
}

# macOS date has no millisecond format.
now_millis() {
    python3 -c 'import time; print(int(time.time() * 1000))'
}

# The pid of the process listening on a local TCP port, empty if none.
listener_pid() {
    lsof -nP -iTCP:"$1" -sTCP:LISTEN -t 2>/dev/null | head -1 || true
}

wait_for_listener() {
    local port="$1" deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS))
    until [[ -n "$(listener_pid "${port}")" ]]; do
        ((SECONDS < deadline)) || die "nothing listening on port ${port} after ${STARTUP_TIMEOUT_SECONDS}s"
        sleep 1
    done
}

# Sends SIGTERM to whatever listens on the port, then waits for the Gradle client that started it.
stop_listener() {
    local port="$1" gradle_pid="$2" pid
    pid="$(listener_pid "${port}")"
    if [[ -n "${pid}" ]]; then
        kill -TERM "${pid}" 2>/dev/null || true
    fi
    if [[ -n "${gradle_pid}" ]]; then
        wait "${gradle_pid}" 2>/dev/null || true
    fi
}

# The newest block the node has persisted, from its metrics; -1 before the first block. The metrics server serves
# one request at a time and rejects the rest, so a fetch that collides with the scraper's also reports -1, and the
# caller asks again.
newest_block() {
    { curl -fsS "${BN_METRICS_URL}" 2>/dev/null || true; } |
        awk '/^blocknode_files_recent_blocks_written_total[ {]/ {sum += $NF; seen = 1} END {print (seen ? sum - 1 : -1)}'
}

wait_for_blocks() {
    local wanted="$1"
    local deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS + wanted * 2)) newest
    log "waiting for ${wanted} blocks"
    while :; do
        newest="$(newest_block)"
        ((newest + 1 >= wanted)) && break
        ((SECONDS < deadline)) || die "only $((newest + 1)) of ${wanted} blocks after waiting"
        sleep 2
    done
}

# Appends every scraped metric line as "epochMillis line" to metrics.log, and, when local, the node's CPU %, RSS
# in KB and total bytes received and sent to process.log (process_sampler.py). The two run separately, so
# neither delays the other.
start_scraper() {
    local run_dir="$1" node_pid="${2:-}"
    (
        while :; do
            local now
            now="$(now_millis)"
            curl -fsS --max-time 4 "${BN_METRICS_URL}" 2>/dev/null |
                grep -E "${SCRAPED_METRICS}" | sed "s/^/${now} /" >>"${run_dir}/metrics.log" || true
            sleep "${SCRAPE_INTERVAL_SECONDS}"
        done
    ) &
    scraper_pid=$!
    if [[ -n "${node_container_running}" ]]; then
        python3 "${SCRIPT_DIR}/container_sampler.py" "${NODE_CONTAINER}" "${SCRAPE_INTERVAL_SECONDS}" \
            >>"${run_dir}/process.log" 2>/dev/null &
        sampler_pid=$!
    elif [[ -n "${node_pid}" ]]; then
        python3 "${SCRIPT_DIR}/process_sampler.py" "${node_pid}" "${SCRAPE_INTERVAL_SECONDS}" \
            >>"${run_dir}/process.log" 2>/dev/null &
        sampler_pid=$!
    fi
}

stop_scraper() {
    local pid
    for pid in "${scraper_pid}" "${sampler_pid}"; do
        if [[ -n "${pid}" ]]; then
            kill "${pid}" 2>/dev/null || true
            wait "${pid}" 2>/dev/null || true
        fi
    done
    scraper_pid=""
    sampler_pid=""
}

# Starts the node with clean storage; extra arguments are NAME=value environment overrides.
start_node() {
    local run_dir="$1"
    shift
    if [[ -n "${NODE_IMAGE}" ]]; then
        start_node_container "${run_dir}" "$@"
        return
    fi
    local state_dir="${run_dir}/node-state"
    mkdir -p "${state_dir}"
    [[ -z "$(listener_pid "${NODE_PORT}")" ]] || die "port ${NODE_PORT} is already in use"
    log "starting the node ($*)"
    (
        cd "${REPO_ROOT}"
        # The defaults live under /opt, which a developer machine usually cannot write.
        export APP_STATE_TSS_BOOTSTRAP_FILE_PATH="${state_dir}/tss-bootstrap-roster.json"
        export APP_STATE_TSS_HISTORY_FILE_PATH="${state_dir}/tss-history.json"
        export APP_STATE_RSA_BOOTSTRAP_FILE_PATH="${state_dir}/rsa-bootstrap-roster.json"
        export APP_STATE_BLOCK_RANGES_FILE_PATH="${state_dir}/block-ranges.json"
        export APP_STATE_KNOWN_PUBLISHERS_FILE_PATH="${state_dir}/known-publishers.json"
        export APP_STATE_INBOUND_PARTNERS_FILE_PATH="${state_dir}/inbound-partners.json"
        export APP_STATE_OUTBOUND_PARTNERS_FILE_PATH="${state_dir}/outbound-partners.json"
        export VERIFICATION_DUMP_DIRECTORY_PATH="${state_dir}/verification-dumps"
        export STATE_MANAGEMENT_SNAPSHOT_RECENT_PATH="${state_dir}/state-snapshot"
        # The ports from BLOCK_NODE_URL and BN_METRICS_URL, so the node can run next to a Solo port-forward that
        # holds the defaults. The metrics port is a library property, set only as a JVM system property.
        export SERVER_PORT="${NODE_PORT}"
        export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dmetrics.exporter.openmetrics.http.port=${METRICS_PORT}"
        for override in "$@"; do
            export "${override?}"
        done
        exec ./gradlew :app:runWithCleanStorage --console=plain
    ) >"${run_dir}/node.log" 2>&1 &
    node_gradle_pid=$!
    wait_for_listener "${NODE_PORT}"
}

stop_node() {
    log "stopping the node"
    if [[ -n "${node_container_running}" ]]; then
        docker stop --time 10 "${NODE_CONTAINER}" >/dev/null 2>&1 || true
        docker rm --force "${NODE_CONTAINER}" >/dev/null 2>&1 || true
        [[ -z "${node_log_pid}" ]] || wait "${node_log_pid}" 2>/dev/null || true
        node_container_running=""
        node_log_pid=""
        return
    fi
    stop_listener "${NODE_PORT}" "${node_gradle_pid}"
    node_gradle_pid=""
}

# Starts the node from NODE_IMAGE, held to NODE_CPUS cores when set. Its storage is the container's own, so every run
# starts clean, and its log streams to node.log. Docker's port forwarding listens as soon as the container starts,
# so readiness comes from the node's health endpoint, not from a listener.
start_node_container() {
    local run_dir="$1"
    shift
    local deadline=$((SECONDS + STARTUP_TIMEOUT_SECONDS)) override
    local -a options=(--detach --name "${NODE_CONTAINER}" --publish "${NODE_PORT}:40840"
        --publish "${METRICS_PORT}:16007" --publish "${NODE_HEALTH_PORT}:40983")
    [[ -z "${NODE_CPUS}" ]] || options+=(--cpus "${NODE_CPUS}")
    for override in "$@"; do
        options+=(--env "${override}")
    done
    [[ -z "$(listener_pid "${NODE_PORT}")" ]] || die "port ${NODE_PORT} is already in use"
    log "starting the node from ${NODE_IMAGE}${NODE_CPUS:+ on ${NODE_CPUS} cores} ($*)"
    docker rm --force "${NODE_CONTAINER}" >/dev/null 2>&1 || true
    docker run "${options[@]}" "${NODE_IMAGE}" >/dev/null
    node_container_running=true
    docker logs --follow "${NODE_CONTAINER}" >"${run_dir}/node.log" 2>&1 &
    node_log_pid=$!
    until curl -fsS "http://localhost:${NODE_HEALTH_PORT}/healthz/readyz" >/dev/null 2>&1; do
        ((SECONDS < deadline)) || die "the node container was not ready after ${STARTUP_TIMEOUT_SECONDS}s"
        sleep 1
    done
}

start_publisher() {
    local run_dir="$1"
    log "starting the publisher: ${EVENTS_PER_BLOCK} events x ${TRANSACTIONS_PER_EVENT} transactions per block"
    if ((BURST_EVENTS_PER_BLOCK > 0)); then
        log "bursts of ${BURST_LENGTH_BLOCKS} blocks at ${BURST_EVENTS_PER_BLOCK} events per block from block" \
            "${BURST_START_BLOCK}, every ${BURST_PERIOD_BLOCKS} blocks (0: once)"
    fi
    build_simulator "${run_dir}"
    (
        # The installed simulator, as runPublisherClient runs it, but without Gradle, whose every start fetches the
        # consensus node protos from GitHub.
        export BLOCK_STREAM_SIMULATOR_MODE=PUBLISHER_CLIENT
        export PROMETHEUS_ENDPOINT_ENABLED=false
        export GRPC_PORT="${NODE_PORT}"
        export GENERATOR_MIN_EVENTS_PER_BLOCK="${EVENTS_PER_BLOCK}"
        export GENERATOR_MAX_EVENTS_PER_BLOCK="${EVENTS_PER_BLOCK}"
        export GENERATOR_MIN_TRANSACTIONS_PER_EVENT="${TRANSACTIONS_PER_EVENT}"
        export GENERATOR_MAX_TRANSACTIONS_PER_EVENT="${TRANSACTIONS_PER_EVENT}"
        export GENERATOR_TRANSACTION_BODY_BYTES="${TRANSACTION_BODY_BYTES}"
        export GENERATOR_BURST_EVENTS_PER_BLOCK="${BURST_EVENTS_PER_BLOCK}"
        export GENERATOR_BURST_START_BLOCK="${BURST_START_BLOCK}"
        export GENERATOR_BURST_LENGTH_BLOCKS="${BURST_LENGTH_BLOCKS}"
        export GENERATOR_BURST_PERIOD_BLOCKS="${BURST_PERIOD_BLOCKS}"
        export BLOCK_STREAM_STREAMING_MODE=MILLIS_PER_BLOCK
        export BLOCK_STREAM_MILLISECONDS_PER_BLOCK="${MILLIS_PER_BLOCK}"
        # The default stops the stream after 100,000 items, a few blocks at this size.
        export BLOCK_STREAM_MAX_BLOCK_ITEMS_TO_STREAM=2000000000
        exec "${SIMULATOR}"
    ) >"${run_dir}/publisher.log" 2>&1 &
    publisher_pid=$!
}

stop_publisher() {
    log "stopping the publisher"
    kill -TERM "${publisher_pid}" 2>/dev/null || true
    wait "${publisher_pid}" 2>/dev/null || true
    publisher_pid=""
}

run_storm() {
    local run_dir="$1"
    log "running the read storm"
    now_millis >"${run_dir}/storm-start-millis"
    (
        cd "${K6_DIR}/src/throttle"
        # Lower priority, so the load generator sharing this machine takes CPU from the node as little as
        # possible, closer to clients on other hosts.
        K6_CSV_TIME_FORMAT=unix_milli nice -n 10 k6 run --quiet \
            --out "csv=${run_dir}/k6-samples.csv" \
            --summary-export "${run_dir}/k6-summary.json" \
            bn-read-storm.js
    ) >"${run_dir}/k6.log" 2>&1 || log "k6 reported failed thresholds, see ${run_dir}/k6.log"
}

# Mean size of the ten newest stored blocks, on disk (zstd) and on the wire (uncompressed).
# Reads block file paths and keeps the 10 newest, up to block NEWEST when given. Files are named by zero-padded
# block number, so sorted is block order.
newest_block_files() {
    sort | awk -v newest="$1" '{number = $0; sub(/.*\//, "", number); sub(/\..*/, "", number)}
        newest == "" || number + 0 <= newest + 0' | tail -10
}

# Copies the 10 newest blocks the node container stored, up to block NEWEST when given, to DIR.
copy_container_blocks() {
    local dir="$1" newest="$2" path
    mkdir -p "${dir}"
    docker exec "${NODE_CONTAINER}" bash -c \
        "shopt -s globstar nullglob; printf '%s\n' ${CONTAINER_LIVE_BLOCKS_DIR}/**/*.blk.zstd" |
        newest_block_files "${newest}" |
        while read -r path; do
            docker cp "${NODE_CONTAINER}:${path}" "${dir}/" >/dev/null
        done
}

measure_block_size() {
    local run_dir="$1" newest="${2:-}" files blocks_dir="${LIVE_BLOCKS_DIR}"
    if [[ -n "${node_container_running}" ]]; then
        blocks_dir="${run_dir}/block-sample"
        copy_container_blocks "${blocks_dir}" "${newest}"
    fi
    files="$(find "${blocks_dir}" -name '*.blk.zstd' 2>/dev/null | newest_block_files "${newest}")"
    if [[ -z "${files}" ]]; then
        log "no stored blocks found under ${blocks_dir}"
        return
    fi
    # shellcheck disable=SC2086 # one path per word
    {
        cat ${files} | wc -c
        zstd -dc ${files} | wc -c
        wc -l <<<"${files}"
    } | tr -s ' \n' ' ' | awk '{printf "%.2f MB on disk, %.2f MB uncompressed (mean of %d blocks)\n", $1 / $3 / 1e6, $2 / $3 / 1e6, $3}' \
        >"${run_dir}/block-size.txt"
    log "block size: $(cat "${run_dir}/block-size.txt")"
    [[ -z "${node_container_running}" ]] || rm -rf "${blocks_dir}"
}

# One full configuration locally: fresh node, publisher, warm-up, scraped storm, shutdown.
run_local_config() {
    local label="$1"
    shift
    local run_dir="${OUT_DIR}/${label}"
    mkdir -p "${run_dir}"
    log "=== configuration ${label}"
    start_node "${run_dir}" "$@"
    start_publisher "${run_dir}"
    wait_for_blocks "${WARMUP_BLOCKS}"
    start_scraper "${run_dir}" "$(listener_pid "${NODE_PORT}")"
    run_storm "${run_dir}"
    stop_scraper
    stop_publisher
    measure_block_size "${run_dir}"
    stop_node
}

# Builds the simulator the publisher and the consumers run from, once per run of this script. The build fetches the
# consensus node protos from GitHub, so a dropped connection gets two more tries.
build_simulator() {
    local run_dir="$1" attempt
    [[ -z "${simulator_built}" ]] || return 0
    for attempt in 1 2 3; do
        log "building the simulator (attempt ${attempt})"
        if (cd "${REPO_ROOT}" && ./gradlew :simulator:installDist --console=plain) \
            >"${run_dir}/simulator-build.log" 2>&1; then
            simulator_built=true
            return 0
        fi
    done
    die "simulator build failed, see ${run_dir}/simulator-build.log"
}

# Starts `count` simulator consumers, each a live subscription from the newest block.
start_consumers() {
    local run_dir="$1" count="$2" consumer
    if [[ "${CONSUMER_KIND}" == light ]]; then
        # A single-file program on the simulator's libraries, which hold grpc-java.
        java -Xmx2g --class-path "$(dirname "$(dirname "${SIMULATOR}")")/lib/*" "${SCRIPT_DIR}/LightConsumer.java" \
            "localhost:${NODE_PORT}" "${count}" "${run_dir}/consumer-${count}" \
            >"${run_dir}/light-consumers-${count}.log" 2>&1 &
        consumer_pids+=("$!")
        return
    fi
    for ((consumer = 1; consumer <= count; consumer++)); do
        BLOCK_STREAM_SIMULATOR_MODE=CONSUMER PROMETHEUS_ENDPOINT_ENABLED=false GRPC_PORT="${NODE_PORT}" \
            JAVA_OPTS="-Xmx512m" nice -n 10 "${SIMULATOR}" >"${run_dir}/consumer-${count}-${consumer}.log" 2>&1 &
        consumer_pids+=("$!")
    done
}

stop_consumers() {
    local pid
    # The expansion guards an empty array, which bash 3 treats as unset under set -u.
    for pid in ${consumer_pids[@]+"${consumer_pids[@]}"}; do
        kill -TERM "${pid}" 2>/dev/null || true
        wait "${pid}" 2>/dev/null || true
    done
    consumer_pids=()
}

# Live subscriber cost: each level of CAPACITY_SUBSCRIBER_LEVELS consumers is measured for
# CAPACITY_STEP_SECONDS, and its time window is appended to subscriber-levels.log as "level startMillis
# endMillis" for summarize.py to line up with the node's CPU, egress and open subscriptions.
run_subscriber_sweep() {
    local run_dir="$1" level start
    build_simulator "${run_dir}"
    : >"${run_dir}/subscriber-levels.log"
    for level in ${CAPACITY_SUBSCRIBER_LEVELS}; do
        log "capacity sweep subscribers: ${level}"
        start_consumers "${run_dir}" "${level}"
        sleep "${CONSUMER_CONNECT_SECONDS}"
        start="$(now_millis)"
        sleep "${CAPACITY_STEP_SECONDS}"
        echo "${level} ${start} $(now_millis)" >>"${run_dir}/subscriber-levels.log"
        stop_consumers
        sleep "${CONSUMER_SETTLE_SECONDS}"
    done
}

# One bn-capacity.js sweep into k6-<name>.csv; extra arguments are NAME=value settings for k6.
run_k6_sweep() {
    local run_dir="$1" name="$2"
    shift 2
    log "capacity sweep ${name}"
    (
        cd "${K6_DIR}/src/throttle"
        env "$@" K6_CSV_TIME_FORMAT=unix_milli \
            nice -n 10 k6 run --quiet --out "csv=${run_dir}/k6-${name}.csv" bn-capacity.js
    ) >"${run_dir}/k6-${name}.log" 2>&1 || log "k6 failed, see ${run_dir}/k6-${name}.log"
}

# Capacity calibration: the node's own limits, with admission control out of the way.
run_capacity() {
    local run_dir="${OUT_DIR}/capacity"
    mkdir -p "${run_dir}"
    log "=== capacity"
    start_node "${run_dir}" "${CEILINGS_OFF[@]}" BLOCKREADBULKHEAD_PERMITS=1000 \
        FILES_RECENT_BLOCK_RETENTION_THRESHOLD="${CAPACITY_RECENT_RETENTION}" \
        FILES_HISTORIC_POWERS_OF_TEN_PER_ZIP_FILE_CONTENTS=1
    start_publisher "${run_dir}"
    wait_for_blocks "${CAPACITY_WARMUP_BLOCKS}"
    start_scraper "${run_dir}" "$(listener_pid "${NODE_PORT}")"
    local sweep
    for sweep in ${CAPACITY_SWEEPS}; do
        case "${sweep}" in
            get_block:recent | get_block:historic) run_k6_sweep "${run_dir}" "get_block-${sweep##*:}" \
                CAPACITY_TEST=get_block CAPACITY_RANGE="${sweep##*:}" ;;
            catchup) run_k6_sweep "${run_dir}" catchup \
                CAPACITY_TEST=catchup CAPACITY_LEVELS="${CAPACITY_CATCHUP_LEVELS// /,}" ;;
            subscribers) run_subscriber_sweep "${run_dir}" ;;
            *) die "unknown capacity sweep ${sweep}" ;;
        esac
    done
    stop_scraper
    stop_publisher
    measure_block_size "${run_dir}"
    stop_node
}

# Ingest bursts against live subscribers admitted at the base rate. The consumers stay attached from
# BURST_LEAD_BLOCKS blocks before the first burst until BURST_TAIL_BLOCKS blocks after the last, so every burst has a
# before, a during and an after with the same sessions.
run_burst() {
    local run_dir="${OUT_DIR}/burst" last_block
    local -a overrides=()
    ((BURST_EVENTS_PER_BLOCK > 0)) ||
        die "burst mode needs BURST_EVENTS_PER_BLOCK, e.g. EVENTS_PER_BLOCK=20 BURST_EVENTS_PER_BLOCK=100 for" \
            "2K TPS with bursts to 10K"
    ((BURST_START_BLOCK > BURST_LEAD_BLOCKS)) || die "BURST_START_BLOCK must be above BURST_LEAD_BLOCKS"
    ((BURST_COUNT == 1 || BURST_PERIOD_BLOCKS > 0)) || die "more than one burst needs BURST_PERIOD_BLOCKS"
    last_block=$((BURST_START_BLOCK + (BURST_COUNT - 1) * BURST_PERIOD_BLOCKS + BURST_LENGTH_BLOCKS
        + BURST_TAIL_BLOCKS))
    mkdir -p "${run_dir}"
    log "=== burst"
    # Before the node starts, so the build never overlaps the recorded blocks.
    build_simulator "${run_dir}"
    [[ -z "${BURST_NODE_OVERRIDES:-}" ]] || read -r -a overrides <<<"${BURST_NODE_OVERRIDES}"
    start_node "${run_dir}" ${overrides[@]+"${overrides[@]}"}
    start_publisher "${run_dir}"
    wait_for_blocks $((BURST_START_BLOCK - BURST_LEAD_BLOCKS))
    start_scraper "${run_dir}" "$(listener_pid "${NODE_PORT}")"
    log "starting ${BURST_SUBSCRIBERS} live consumers"
    start_consumers "${run_dir}" "${BURST_SUBSCRIBERS}"
    wait_for_blocks "${last_block}"
    stop_consumers
    stop_scraper
    stop_publisher
    # The base blocks just before the first burst; the newest blocks may be burst blocks.
    measure_block_size "${run_dir}" $((BURST_START_BLOCK - 1))
    stop_node
}

# Acceptance test 11: a removed per-client setting is reported in one WARNING at startup.
check_removed_setting_warning() {
    local run_dir="${OUT_DIR}/removed-setting"
    mkdir -p "${run_dir}"
    log "=== removed per-client setting"
    start_node "${run_dir}" THROTTLE_SERVERSTATUS_RATE_PER_SECOND=50
    stop_node
}

cleanup() {
    stop_consumers
    stop_scraper
    [[ -z "${publisher_pid}" ]] || stop_publisher
    [[ -z "${node_gradle_pid}" && -z "${node_container_running}" ]] || stop_node
}

# k6 loads the API protos from tools-and-tests/k6/k6-proto, which is not committed. Unpack them from the
# protobuf-sources artifact, building it first if needed, as tools-and-tests/k6/run-k6-tests.sh does.
prepare_k6_protos() {
    [[ -f "${K6_DIR}/k6-proto/block-node/api/node_service.proto" ]] && return
    local version artifact
    version="$(cat "${REPO_ROOT}/version.txt")"
    artifact="${REPO_ROOT}/protobuf-sources/block-node-protobuf-${version}.tgz"
    if [[ ! -f "${artifact}" ]]; then
        log "building the protobuf artifact for k6"
        (cd "${REPO_ROOT}" && ./gradlew -q :protobuf-sources:generateBlockNodeProtoArtifact) ||
            die "could not build ${artifact}"
    fi
    mkdir -p "${K6_DIR}/k6-proto"
    tar -xzf "${artifact}" -C "${K6_DIR}/k6-proto"
}

main() {
    command -v k6 >/dev/null || die "k6 is not installed"
    mkdir -p "${OUT_DIR}"
    prepare_k6_protos
    trap cleanup EXIT
    # Exiting on a signal runs the EXIT trap, so an interrupted run never leaves the node running.
    trap 'exit 130' INT TERM
    case "${MODE}" in
        local)
            local config
            for config in ${CONFIGS:-on off bulkhead sized removed-setting}; do
                case "${config}" in
                    on) run_local_config on ;;
                    off) run_local_config off "${CEILINGS_OFF[@]}" ;;
                    bulkhead) run_local_config bulkhead "${SMALL_BULKHEAD[@]}" ;;
                    sized)
                        if [[ -n "${SIZED_OVERRIDES:-}" ]]; then
                            local -a sized
                            read -r -a sized <<<"${SIZED_OVERRIDES}"
                            run_local_config sized "${sized[@]}"
                        fi
                        ;;
                    removed-setting) check_removed_setting_warning ;;
                    *) die "unknown configuration ${config}" ;;
                esac
            done
            ;;
        capacity)
            run_capacity
            ;;
        burst)
            run_burst
            ;;
        remote)
            local run_dir="${OUT_DIR}/${CONFIG_LABEL:-remote}"
            mkdir -p "${run_dir}"
            start_scraper "${run_dir}"
            run_storm "${run_dir}"
            stop_scraper
            ;;
        *)
            die "unknown mode ${MODE}; use local, remote, capacity or burst"
            ;;
    esac
    python3 "${SCRIPT_DIR}/summarize.py" "${OUT_DIR}"
    log "results in ${OUT_DIR}/summary.md"
}

main
