// SPDX-License-Identifier: Apache-2.0

// Capacity calibration for the admission control defaults (docs/block-node/operations/tuning-admission-control.md):
// how much getBlock and live subscriber load a node serves, one load level at a time, so each level's throughput,
// latency and the node's CPU and egress (scraped by tools-and-tests/scripts/throttle-bench/run.sh) line up by time.
//
// Run it against a node with every ceiling out of reach and a large read bulkhead, so the node's own capacity is
// measured rather than its limits, while a publisher sends blocks of the size under test.
//
// CAPACITY_TEST selects the sweep:
//   get_block    closed loop: each VU calls getBlock again as soon as the previous call ends, at each level of
//                CAPACITY_LEVELS VUs. CAPACITY_RANGE picks the blocks: "recent" (the newest CAPACITY_RECENT_BLOCKS)
//                or "historic" (the oldest CAPACITY_HISTORIC_BLOCKS).
//   subscribers  CAPACITY_LEVELS live subscribers at each level, each streaming the next CAPACITY_STEP_SECONDS x
//                CAPACITY_BLOCKS_PER_SECOND blocks as they arrive, then ending, so no stream outlives its level.
// Each level runs CAPACITY_STEP_SECONDS, after a CAPACITY_PAUSE_SECONDS pause, as its own scenario named
// "<test>_<level>". BLOCK_NODE_URL overrides data.json's node.

import { Client, StatusOK } from "k6/net/grpc";
import { SharedArray } from "k6/data";
import { Counter } from "k6/metrics";
import { vu } from "k6/execution";
import {
    GetBlockRequest,
    ServerStatusRequest,
    SubscribeBlockStreamRequest,
} from "../lib/grpc.js";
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
const stepSeconds = Number(__ENV.CAPACITY_STEP_SECONDS || 30);
const pauseSeconds = Number(__ENV.CAPACITY_PAUSE_SECONDS || 5);
const recentBlocks = BigInt(__ENV.CAPACITY_RECENT_BLOCKS || 100);
const historicBlocks = BigInt(__ENV.CAPACITY_HISTORIC_BLOCKS || 100);
const blocksPerSecond = Number(__ENV.CAPACITY_BLOCKS_PER_SECOND || 1);
// A subscription may finish a little after its blocks are due; the next level waits for it.
const streamSlackSeconds = 20;
const defaultLevels =
    test === "subscribers" ? "5,10,20,40,80" : "1,2,4,8,16,32,64,128";
const levels = (__ENV.CAPACITY_LEVELS || defaultLevels).split(",").map(Number);

const calls = new Counter("capacity_calls");
const failedCalls = new Counter("capacity_failed_calls");
const streamMessages = new Counter("capacity_stream_messages");
const streamsEnded = new Counter("capacity_streams_ended");

function buildScenarios() {
    const scenarios = {};
    levels.forEach((level, index) => {
        if (test === "subscribers") {
            // One bounded subscription per VU, so every stream of a level starts and ends together.
            scenarios[`${test}_${level}`] = {
                executor: "per-vu-iterations",
                exec: "liveSubscriber",
                vus: level,
                iterations: 1,
                startTime: `${
                    index * (stepSeconds + streamSlackSeconds + pauseSeconds)
                }s`,
                maxDuration: `${stepSeconds + streamSlackSeconds}s`,
            };
        } else {
            scenarios[`${test}_${level}`] = {
                executor: "constant-vus",
                exec: "getBlockLoop",
                vus: level,
                startTime: `${index * (stepSeconds + pauseSeconds)}s`,
                duration: `${stepSeconds}s`,
                gracefulStop: "5s",
            };
        }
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

/** A live subscription to the next blocks, as many as arrive during one level. */
export async function liveSubscriber() {
    connectOrFail(client, nodeUrl);
    const status = new ServerStatusRequest(client).invoke({
        tags: { name: "capacity_server_status" },
    });
    if (!status || status.status !== StatusOK) {
        failedCalls.add(1);
        console.log(`serverStatus failed: ${status && status.status}`);
        return;
    }
    const start = BigInt(status.message.lastAvailableBlock) + 1n;
    const end = start + BigInt(Math.ceil(stepSeconds * blocksPerSecond)) - 1n;
    const stream = new SubscribeBlockStreamRequest(client).invoke({
        tags: { name: "capacity_subscribe" },
        discardResponseMessage: true,
    });
    const finished = new Promise((resolve) => {
        stream.on("data", () => streamMessages.add(1));
        stream.on("error", (error) => {
            console.log(
                `subscription ended with ${error.code}: ${error.message}`
            );
            resolve();
        });
        stream.on("end", () => resolve());
    });
    // A start just past the newest block is a live subscription; the node allows starts a little ahead.
    stream.write({
        start_block_number: start.toString(),
        end_block_number: end.toString(),
    });
    stream.end();
    await finished;
    streamsEnded.add(1);
    client.close();
}
