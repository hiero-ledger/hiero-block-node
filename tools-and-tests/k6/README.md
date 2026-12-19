# K6 Performance Tests

This directory contains performance tests for the application using [k6](https://k6.io/), a modern load testing tool.

## Prerequisites

- Ensure you have [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) installed on your machine.
- Ensure the [solo-e2e-test prerequisites](../scripts/solo-e2e-test/README.md#prerequisites) are met
  (the test runner uses `task up`/`task down` to spin up and tear down the test environment).
- Node 22 (for the Spotless JS check) and a working Gradle/JDK setup.

## Setup

The tests utilize protobuf files specific to the Block Node (BN) application for validation purposes and config settings
located in the `./tools-and-tests/k6/data.json` file.

The BN protobuf files are generated automatically by the `runK6Tests` Gradle task and extracted to
`tools-and-tests/k6/k6-proto/`. No manual download is needed when using `./gradlew runK6Tests`.

The `data.json` file should be updated to reflect the paths to these
protobuf files.
- `configs.blockNodeUrl`: URL of the Block Node instance to be tested.
- `configs.protobufPath`: Path to the directory containing the Block Node protobuf files.

- Example:

  ```json
  {
    "configs": [{
        "blockNodeUrl": "localhost:40840",
        "protobufPath": "../../k6-proto",
        ...
    }]
  }
  ```

## Test Types

The k6 setup will be used to run different [test types](https://grafana.com/docs/k6/latest/testing-guides/test-types/) located in subdirectories.
Each subdirectory contains its own k6 test scripts and configuration files.

### Average Load Tests

The `./tools-and-tests/k6/src/average-load` directory contains test scripts designed to simulate average load conditions on
the application.

### Throttle Tests

The `./tools-and-tests/k6/src/throttle` directory checks the API throttle (see
[Throttle Configuration](../../docs/block-node/configuration.md#throttle-configuration)).
`bn-read-storm.js` runs heavy subscribe and `getBlock` traffic and checks that the newest block does not stall while a
consensus node publishes. Its settings are in `configs.readStormConfigs` in `data.json`. Run it with `k6 run` against a
node that a consensus node is publishing to. `BLOCK_NODE_URL` overrides `configs.blockNodeUrl`, and `STORM_<SETTING>`
overrides one setting, e.g. `STORM_GET_BLOCK_RATE=200` or `STORM_SUBSCRIBERS=80`.

`bn-capacity.js` measures how many `getBlock` calls a node serves, one concurrency level at a time, for the
[admission control tuning guide](../../docs/block-node/operations/tuning-admission-control.md). Its settings are
`CAPACITY_*` environment variables, described at the top of the script. Live subscribers are measured with simulator
consumers instead, since k6 streams fail on large blocks (#4193).

[`tools-and-tests/scripts/throttle-bench/run.sh`](../scripts/throttle-bench/run.sh) runs the read storm against a
local node and simulator publisher, or a remote node, and the capacity sweeps, simulator consumers included, against a
local node. Its burst mode steps the publisher's rate up and back down while live simulator consumers stay attached, to
see how ingest and subscribers ride out a burst. With `NODE_IMAGE` it runs the node in a Docker container that
`NODE_CPUS` can hold to a few cores, and `CONSUMER_KIND=light` hosts every live consumer in one JVM that counts
bytes without parsing, so one machine can push a small node past its CPU. It scrapes the node's metrics and
writes a summary.

### Smoke Tests

The `./tools-and-tests/k6/src/smoke` directory contains basic smoke test scripts to verify the application's core functionality.
No additional load is applied during these tests but a test runner can configure virtual users if needed.

The `data.json` file may be updated to change the following settings:
- `configs.smokeTestConfigs.numOfBlocksToStream`: Number of blocks to stream as a subscriber during the smoke test.

- Example:

  ```json
  {
    "configs": [{
        ...,
        "smokeTestConfigs": {
            "numOfBlocksToStream": 10
        }
    }]
  }
  ```

## Running the Tests

1. From the project root directory run: `./gradlew runK6Tests`

This gradle task calls `run-k6-tests.sh` script which runs all the tests. This script then performs the following steps:
1. `task up` from solo-e2e-test which uses the default config and starts a 1 CN (Consensus Node), 1 BN (Block Node), 1 MN (Mirror Node) environment for testing
2. runs the tests
3. `task down` from solo-e2e-test which tears down the solo environment
