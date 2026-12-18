// SPDX-License-Identifier: Apache-2.0

// Read storm for acceptance test 8 of docs/design/apis/api-throttling.md: heavy subscribe and getBlock
// traffic must not slow down publishing. Runs a baseline, a storm and a recovery phase while a monitor
// polls serverStatus and, on every poll, records how long it has been since the newest block last
// advanced, tagged by phase. A stall therefore shows in the phase it happens in, even if publishing
// only resumes later or never does.
//
// Run it while a consensus node publishes; it loads the node-wide ceilings and the read bulkhead.
// BLOCK_NODE_URL and STORM_<SETTING> environment variables override data.json, see withEnvOverrides.
// Compare publisher latency and acknowledgements across the phases with the node's publisher
// metrics; this script only fails if the newest block stalls during the storm.

import { Client } from "k6/net/grpc";
import { SharedArray } from "k6/data";
import { Counter, Trend } from "k6/metrics";
import { instance, vu } from "k6/execution";
import {
    GetBlockRequest,
    ServerStatusRequest,
    SubscribeBlockStreamRequest,
} from "../lib/grpc.js";
import {
    availableBlocks,
    blockNodeUrl,
    classifyUnary,
    connectOrFail,
    isNodeRejection,
    withEnvOverrides,
} from "../lib/throttle.js";

const data = new SharedArray("BN Test Configs", function () {
    return JSON.parse(open("../../data.json")).configs;
})[0];
// Every setting can be overridden with STORM_<SETTING>, e.g. STORM_GET_BLOCK_RATE=200.
const storm = withEnvOverrides(data.readStormConfigs, "STORM_");
const nodeUrl = blockNodeUrl(data);
const stormStartSeconds = storm.baselineSeconds;
const stormEndSeconds = storm.baselineSeconds + storm.stormSeconds;
const totalSeconds = stormEndSeconds + storm.recoverySeconds;

const timeSinceBlockAdvance = new Trend("time_since_block_advance_ms", true);
const monitorSamples = new Counter("monitor_samples");
const getBlockOutcomes = {
    admitted: new Counter("storm_get_block_admitted"),
    rejected: new Counter("storm_get_block_rejected"),
    unexpected: new Counter("storm_get_block_unexpected_outcome"),
};
const subscribeOutcomes = {
    completed: new Counter("storm_subscribe_completed"),
    rejected: new Counter("storm_subscribe_rejected"),
    // Includes the streams k6 cancels when the storm phase ends.
    errored: new Counter("storm_subscribe_errored"),
};

export const options = {
    scenarios: {
        monitor: {
            executor: "constant-vus",
            exec: "monitor",
            vus: 1,
            duration: `${totalSeconds}s`,
        },
        storm_subscribe: {
            executor: "constant-vus",
            exec: "catchUpSubscriber",
            vus: storm.subscribers,
            startTime: `${stormStartSeconds}s`,
            duration: `${storm.stormSeconds}s`,
            gracefulStop: "10s",
        },
        storm_get_block: {
            executor: "constant-arrival-rate",
            exec: "getBlockReader",
            rate: storm.getBlockRate,
            timeUnit: "1s",
            startTime: `${stormStartSeconds}s`,
            duration: `${storm.stormSeconds}s`,
            preAllocatedVUs: 20,
            maxVUs: 200,
        },
    },
    thresholds: {
        [`time_since_block_advance_ms{phase:storm}`]: [
            `max<${storm.maxTimeSinceBlockAdvanceMillis}`,
        ],
        // A storm phase with no samples must fail rather than pass on an empty trend.
        [`monitor_samples{phase:storm}`]: ["count>0"],
        storm_get_block_unexpected_outcome: ["count==0"],
    },
};

const client = new Client();
client.load(
    [data.protobufPath],
    "block-node/api/node_service.proto",
    "block-node/api/block_access_service.proto",
    "block-node/api/block_stream_subscribe_service.proto"
);

function phaseNow() {
    const elapsedSeconds = instance.currentTestRunDuration / 1000;
    if (elapsedSeconds < stormStartSeconds) {
        return "baseline";
    }
    return elapsedSeconds < stormEndSeconds ? "storm" : "recovery";
}

function sleepMillis(millis) {
    return new Promise((resolve) => setTimeout(resolve, millis));
}

/**
 * Reads the available range once, so the storm readers do not add serverStatus calls of their own.
 *
 * @return the first and last available block, as strings
 */
export function setup() {
    connectOrFail(client, nodeUrl);
    const blocks = availableBlocks(client);
    client.close();
    return { first: blocks.first.toString(), last: blocks.last.toString() };
}

let lastSeenBlock = -1n;
let lastAdvanceAt = 0;

/**
 * Polls serverStatus and records, on every poll, the time since the newest block last advanced,
 * tagged by the current phase. A failed poll still records it, so the monitor being refused does
 * not hide a stall.
 */
export async function monitor() {
    if (vu.iterationInScenario === 0) {
        connectOrFail(client, nodeUrl);
    }
    const response = new ServerStatusRequest(client).invoke({
        tags: { name: "monitor_server_status" },
    });
    const now = instance.currentTestRunDuration;
    if (classifyUnary(response) === "admitted") {
        const newest = BigInt(response.message.lastAvailableBlock);
        if (newest > lastSeenBlock) {
            lastSeenBlock = newest;
            lastAdvanceAt = now;
        }
    }
    // Nothing to measure until the first block has been seen.
    if (lastSeenBlock >= 0n) {
        const phase = { phase: phaseNow() };
        timeSinceBlockAdvance.add(now - lastAdvanceAt, phase);
        monitorSamples.add(1, phase);
    }
    await sleepMillis(storm.monitorIntervalMillis);
}

/** Streams a bounded range of the oldest blocks, so every session reads through the bulkhead. */
export async function catchUpSubscriber(blockRange) {
    if (vu.iterationInScenario === 0) {
        connectOrFail(client, nodeUrl);
    }
    const first = BigInt(blockRange.first);
    const last = BigInt(blockRange.last);
    const endBlock = first + BigInt(storm.blocksPerSubscription - 1);
    const stream = new SubscribeBlockStreamRequest(client).invoke({
        tags: { name: "storm_subscribe" },
        // Only how the stream ends is used; decoding every block would load k6, not the node.
        discardResponseMessage: true,
    });
    const finished = new Promise((resolve) => {
        stream.on("error", (error) =>
            resolve(
                isNodeRejection(error.code, error.message)
                    ? "rejected"
                    : "errored"
            )
        );
        stream.on("end", () => resolve("completed"));
    });
    stream.write({
        start_block_number: first.toString(),
        end_block_number: (endBlock < last ? endBlock : last).toString(),
    });
    stream.end();
    const outcome = await finished;
    subscribeOutcomes[outcome].add(1);
    if (outcome === "rejected") {
        // Back off like a well-behaved client instead of spinning on RESOURCE_EXHAUSTED.
        await sleepMillis(storm.rejectedBackoffMillis);
    }
}

/** Reads one random block from the range available at setup. */
export function getBlockReader(blockRange) {
    if (vu.iterationInScenario === 0) {
        connectOrFail(client, nodeUrl);
    }
    const first = BigInt(blockRange.first);
    const span = Number(BigInt(blockRange.last) - first) + 1;
    const blockNumber = first + BigInt(Math.floor(Math.random() * span));
    const response = new GetBlockRequest(client).invoke(
        blockNumber.toString(),
        {
            tags: { name: "storm_get_block" },
            // Only the status is used; decoding a large block would load k6, not the node.
            discardResponseMessage: true,
        }
    );
    getBlockOutcomes[classifyUnary(response)].add(1);
}
