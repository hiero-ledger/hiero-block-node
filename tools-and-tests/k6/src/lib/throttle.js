// SPDX-License-Identifier: Apache-2.0

import { fail } from "k6";
import { StatusOK, StatusResourceExhausted } from "k6/net/grpc";
import { ServerStatusRequest } from "./grpc.js";

// The largest uint64; an end block of this value asks for a stream with no end.
const UINT64_MAX = "18446744073709551615";
// Large enough for any block; the gRPC client default (4 MiB) answers a bigger response with a
// client-side RESOURCE_EXHAUSTED that would look like a throttle rejection.
const MAX_RECEIVE_BYTES = 64 * 1024 * 1024;
// The reasons the node gives when it refuses a call: the node-wide ceiling and the read bulkhead.
const NODE_REJECTION =
    /concurrency limit reached|block storage read capacity exhausted/;

/**
 * Connects a k6 gRPC client to the Block Node, failing the test if it cannot.
 *
 * @param client the k6 gRPC client
 * @param blockNodeUrl host:port of the Block Node
 */
function connectOrFail(client, blockNodeUrl) {
    try {
        client.connect(blockNodeUrl, {
            plaintext: true,
            maxReceiveSize: MAX_RECEIVE_BYTES,
        });
    } catch (error) {
        fail(`Failed to connect to ${blockNodeUrl}: ${error.message}`);
    }
}

/**
 * Reads the available block range from serverStatus.
 *
 * @param client a connected k6 gRPC client
 * @return {{first: bigint, last: bigint}} the first and last available block
 */
function availableBlocks(client) {
    const response = new ServerStatusRequest(client).invoke({
        tags: { name: "block_node_server_status" },
    });
    if (!response || response.status !== StatusOK) {
        fail(`serverStatus failed: ${JSON.stringify(response)}`);
    }
    if (response.message.firstAvailableBlock === UINT64_MAX) {
        fail("The Block Node has no blocks yet.");
    }
    return {
        first: BigInt(response.message.firstAvailableBlock),
        last: BigInt(response.message.lastAvailableBlock),
    };
}

/**
 * Whether a gRPC error is the node refusing the call (throttle or read bulkhead), rather than a
 * client-side limit or a cancellation that happens to share the status code.
 *
 * @param code the gRPC status code
 * @param message the error message
 * @return true for a node-side RESOURCE_EXHAUSTED refusal
 */
function isNodeRejection(code, message) {
    return (
        code === StatusResourceExhausted && NODE_REJECTION.test(message || "")
    );
}

/**
 * Classifies one unary throttled call: "admitted" when it returned OK, "rejected" when the node
 * refused it with RESOURCE_EXHAUSTED, "unexpected" otherwise (logged).
 *
 * @param response the k6 gRPC response
 * @return "admitted", "rejected" or "unexpected"
 */
function classifyUnary(response) {
    if (response && response.status === StatusOK) {
        return "admitted";
    }
    if (
        response &&
        isNodeRejection(
            response.status,
            response.error && response.error.message
        )
    ) {
        return "rejected";
    }
    console.log(`Unexpected response: ${JSON.stringify(response)}`);
    return "unexpected";
}

/**
 * Returns the Block Node to test: the BLOCK_NODE_URL environment variable if set, else data.json's.
 *
 * @param data the data.json config
 * @return host:port of the Block Node
 */
function blockNodeUrl(data) {
    return __ENV.BLOCK_NODE_URL || data.blockNodeUrl;
}

/**
 * Returns a copy of a numeric data.json config section with each key overridable from the
 * environment, so a harness can change load and durations without editing data.json. The variable
 * name is the prefix plus the key in upper snake case: with prefix "STORM_", "getBlockRate" is
 * read from STORM_GET_BLOCK_RATE.
 *
 * @param section the data.json config section, every value a number
 * @param prefix the environment variable prefix
 * @return the section with any overridden values
 */
function withEnvOverrides(section, prefix) {
    const resolved = {};
    for (const [key, value] of Object.entries(section)) {
        const name = prefix + key.replace(/([A-Z])/g, "_$1").toUpperCase();
        const override = __ENV[name];
        if (override === undefined || override === "") {
            resolved[key] = value;
        } else if (Number.isNaN(Number(override))) {
            fail(`${name} must be a number, was "${override}"`);
        } else {
            resolved[key] = Number(override);
        }
    }
    return resolved;
}

export {
    UINT64_MAX,
    isNodeRejection,
    connectOrFail,
    availableBlocks,
    classifyUnary,
    blockNodeUrl,
    withEnvOverrides,
};
