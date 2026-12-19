// SPDX-License-Identifier: Apache-2.0

// Capacity calibration for the admission control defaults (docs/block-node/operations/tuning-admission-control.md):
// how much read load a node serves, one concurrency level at a time, so each level's throughput, latency and the
// node's CPU and egress (scraped by tools-and-tests/scripts/throttle-bench/run.sh) line up by time.
//
// Run it against a node with every ceiling out of reach and a large read bulkhead, so the node's own capacity is
// measured rather than its limits, while a publisher sends blocks of the size under test.
//
// CAPACITY_TEST selects the load, closed loop at each level of CAPACITY_LEVELS VUs:
//   get_block  each VU calls getBlock again as soon as the previous call ends. CAPACITY_RANGE picks the blocks:
//              "recent" (the newest CAPACITY_RECENT_BLOCKS) or "historic" (the oldest CAPACITY_HISTORIC_BLOCKS).
//   catchup    each VU subscribes to the oldest CAPACITY_CATCHUP_BLOCKS blocks, streams them as fast as the node
//              sends, and subscribes again. Short ranges keep each stream well under the 10 s after which k6's
//              grpc-go streams fail on large blocks (#4193).
// Each level runs CAPACITY_STEP_SECONDS, after a CAPACITY_PAUSE_SECONDS pause, as its own scenario named
// "<test>_<level>". BLOCK_NODE_URL overrides data.json's node.
//
// Live subscribers are measured by run.sh with simulator consumers instead: k6's long-lived streams hit #4193.

import { Client, StatusOK } from "k6/net/grpc";
import { SharedArray } from "k6/data";
import { Counter } from "k6/metrics";
import { vu } from "k6/execution";
import { GetBlockRequest, SubscribeBlockStreamRequest } from "../lib/grpc.js";
import {
    availableBlocks,
    blockNodeUrl,
    connectOrFail,
} from "../lib/throttle.js";

const data = new SharedArray("BN Test Configs", function () {
    return JSON.parse(open("../../data.json")).configs;
})[0];
const nodeUrl = blockNodeUrl(data);

const test = __ENV.CAPACITY_TEST || "get_block";
const range = __ENV.CAPACITY_RANGE || "recent";
const catchUpBlocks = BigInt(__ENV.CAPACITY_CATCHUP_BLOCKS || 20);
const stepSeconds = Number(__ENV.CAPACITY_STEP_SECONDS || 30);
const pauseSeconds = Number(__ENV.CAPACITY_PAUSE_SECONDS || 5);
const recentBlocks = BigInt(__ENV.CAPACITY_RECENT_BLOCKS || 100);
const historicBlocks = BigInt(__ENV.CAPACITY_HISTORIC_BLOCKS || 100);
const levels = (__ENV.CAPACITY_LEVELS || "1,2,4,8,16,32,64,128")
    .split(",")
    .map(Number);

const calls = new Counter("capacity_calls");
const failedCalls = new Counter("capacity_failed_calls");
const catchUpStreams = new Counter("capacity_catchup_streams");
const failedCatchUpStreams = new Counter("capacity_failed_catchup_streams");

function buildScenarios() {
    const scenarios = {};
    levels.forEach((level, index) => {
        scenarios[`${test}_${level}`] = {
            executor: "constant-vus",
            exec: test === "catchup" ? "catchUpLoop" : "getBlockLoop",
            vus: level,
            startTime: `${index * (stepSeconds + pauseSeconds)}s`,
            duration: `${stepSeconds}s`,
            gracefulStop: "5s",
        };
    });
    return scenarios;
}

export const options = {
    scenarios: buildScenarios(),
    // The sweep measures; it has nothing to pass or fail.
    thresholds: {},
};

const client = new Client();
client.load(
    [data.protobufPath],
    "block-node/api/node_service.proto",
    "block-node/api/block_access_service.proto",
    "block-node/api/block_stream_subscribe_service.proto"
);

/**
 * Reads the available range once, before any load.
 *
 * @return the first and last available block, as strings
 */
export function setup() {
    connectOrFail(client, nodeUrl);
    const blocks = availableBlocks(client);
    client.close();
    return { first: blocks.first.toString(), last: blocks.last.toString() };
}

/** The blocks getBlockLoop reads: the newest or the oldest stored, per CAPACITY_RANGE. */
function readRange(blockRange) {
    const first = BigInt(blockRange.first);
    const last = BigInt(blockRange.last);
    if (range === "historic") {
        const end = first + historicBlocks - 1n;
        return { low: first, high: end < last ? end : last };
    }
    const start = last - recentBlocks + 1n;
    return { low: start > first ? start : first, high: last };
}

/** One getBlock for a random block in the range; the VU calls again as soon as it returns. */
export function getBlockLoop(blockRange) {
    if (vu.iterationInScenario === 0) {
        connectOrFail(client, nodeUrl);
    }
    const { low, high } = readRange(blockRange);
    const span = Number(high - low) + 1;
    const blockNumber = low + BigInt(Math.floor(Math.random() * span));
    const response = new GetBlockRequest(client).invoke(
        blockNumber.toString(),
        {
            tags: { name: "capacity_get_block" },
            // Only the status is used; decoding a large block would load k6, not the node.
            discardResponseMessage: true,
        }
    );
    if (response && response.status === StatusOK) {
        calls.add(1);
    } else {
        failedCalls.add(1);
        console.log(
            `getBlock ${blockNumber} failed: ${response && response.status}`
        );
    }
}

/** Streams the oldest stored blocks once, as fast as the node sends them; the VU subscribes again when it ends. */
export async function catchUpLoop(blockRange) {
    if (vu.iterationInScenario === 0) {
        connectOrFail(client, nodeUrl);
    }
    const first = BigInt(blockRange.first);
    const last = BigInt(blockRange.last);
    const end = first + catchUpBlocks - 1n;
    const stream = new SubscribeBlockStreamRequest(client).invoke({
        tags: { name: "capacity_catchup" },
        // Only how the stream ends is used; decoding every block would load k6, not the node.
        discardResponseMessage: true,
    });
    const finished = new Promise((resolve) => {
        stream.on("error", (error) =>
            resolve(`${error.code}: ${error.message}`)
        );
        stream.on("end", () => resolve(""));
    });
    stream.write({
        start_block_number: first.toString(),
        end_block_number: (end < last ? end : last).toString(),
    });
    stream.end();
    const failure = await finished;
    if (failure) {
        failedCatchUpStreams.add(1);
        console.log(`catch-up stream failed with ${failure}`);
    } else {
        catchUpStreams.add(1);
    }
}
