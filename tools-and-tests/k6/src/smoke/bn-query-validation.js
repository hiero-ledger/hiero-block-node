// SPDX-License-Identifier: Apache-2.0

import { Client, StatusOK } from "k6/net/grpc";
import { check, fail, sleep } from "k6";
import { SharedArray } from "k6/data";
import { GetBlockRequest, ServerStatusRequest } from "../lib/grpc.js";
import { Counter } from "k6/metrics";

const connectionError = new Counter("grpc_connection_error");

// setup options
export const options = {
    thresholds: {
        // todo make these good defaults, we need these to display tags in the result, but also to ping us if they go over
        "grpc_req_duration{name:block_node_server_status}": ["p(95)<300"],
        "grpc_req_duration{name:get_block}": ["p(95)<300"],
        grpc_connection_error: [{ threshold: "count<1", abortOnFail: true }],
    },
};

// load test configuration data
const data = new SharedArray("BN Test Configs", function () {
    return JSON.parse(open("../../data.json")).configs;
})[0];

// initialize gRPC client
const client = new Client();
client.load(
    [data.protobufPath],
    "block-node/api/node_service.proto",
    "block-node/api/block_access_service.proto",
    "block-node/api/block_stream_subscribe_service.proto"
);

// run test
export default async () => {
    // catch any connect errors to fail fast
    try {
        client.connect(data.blockNodeUrl, {
            plaintext: true,
        });
    } catch (error) {
        connectionError.add(1);
        console.error("gRPC connection error:", error.message);
        fail("Failed to connect to gRPC server, aborting test.");
    }
    const serverStatusParams = {
        tags: { name: "block_node_server_status" },
    };
    const response = new ServerStatusRequest(client).invoke(serverStatusParams);
    check(response, {
        "status is OK": (r) => r && r.status === StatusOK,
    });
    const firstAvailableBlock = response.message.firstAvailableBlock;
    const lastAvailableBlock = response.message.lastAvailableBlock;
    console.log(
        `First Available Block: ${firstAvailableBlock}, Latest Block: ${lastAvailableBlock}`
    );
    if (firstAvailableBlock === "18446744073709551615") {
        console.log(`No blocks to fetch, exiting test.`);
    } else {
        // Query the newest blocks only, so the run time does not grow with the chain.
        const lastBlock = parseInt(lastAvailableBlock, 10);
        const firstBlock = Math.max(
            parseInt(firstAvailableBlock, 10),
            lastBlock - data.smokeTestConfigs.numOfBlocksToQuery + 1
        );
        for (let i = firstBlock; i <= lastBlock; i++) {
            const getBlockRequestParams = {
                tags: { name: "get_block" },
            };
            const blockResponse = new GetBlockRequest(client).invoke(
                i,
                getBlockRequestParams
            );
            try {
                check(blockResponse, {
                    "block fetch status is OK": (r) =>
                        r && r.status === StatusOK,
                    "fetched block number is correct": (r) =>
                        r &&
                        parseInt(
                            r.message.block.items[0].blockHeader.number,
                            10
                        ) === i,
                });
            } catch (e) {
                console.log(
                    `error fetching block: ${i}\nresponse: ${JSON.stringify(
                        blockResponse
                    )}`
                );
            }
            // Sleep just for a tiny bit, it seems networking with k6 is not always fast enough and we do see
            // some errors when fetching blocks, sometimes no data is received at all.
            await new Promise((r) => setTimeout(r, 50));
        }
        sleep(1);
    }
    client.close();
    sleep(1);
};
