<!-- SPDX-License-Identifier: Apache-2.0 -->

# Publish stream acknowledgement and retry pilot

Quint explores the order in which one or two publishers send blocks to an established block node. Java then plays selected event sequences through the real `LiveStreamPublisherManager` and `PublisherHandler`. A separate checker compares the replies each publisher received with the blocks the test fixture saw verified and saved. [Pilot issue](https://github.com/hiero-ledger/hiero-block-node/issues/4156)

## Run the pilot

From the repository root, run the Java tests with JDK 25. They read committed traces and require no Quint installation.

```bash
./gradlew :stream-publisher:test --tests 'org.hiero.block.node.stream.publisher.PublishModelReplayTest'
```

To generate and replay fresh traces, install Node.js and npm as well, then run the pilot.

```bash
./block-node/stream-publisher/formal-model/run-pilot.sh
```

The runner uses Quint 0.33.0 from the path if available, or obtains that version through `npx`. It uses the bundled TypeScript evaluator so local and CI runs share the same backend. It typechecks the model, runs the deterministic scenario, and checks the contract over 2,000 single-publisher and 3,000 two-publisher simulated runs. These are bounded samples. It also searches for three examples and passes those exact traces to Java. The default seeds are repeatable. Use `--fuzz` to change the three example seeds, or `--skip-gradle` to run just the model checks and example generation. [Pinned version](quint-version.txt)

## What the checks mean

- The node starts with blocks 0 through 8 already verified and saved. The models explore what happens as blocks 9 and 10 arrive. Either publisher may supply a block. Finishing the transfer, forwarding the block, verifying it, storing it and receiving a reply are separate events. The model assumes successful storage callbacks arrive in block-number order. [Publish design](../../../docs/design/communication-protocol/publish-block-stream.md)
- The pilot interprets an acknowledgement for block 10 as covering both 9 and 10 in this range. The checker consults its own record of successful verification and storage for each block. At the end of a completed scenario it also checks that each participating healthy publisher received a covering acknowledgement. [Acknowledgement definition](../../../protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto)
- A request to skip a block must identify the most recent offered header on that connection. The skipped block must eventually be covered by an acknowledgement or requested again. Java checks the replies in finite scenarios that have reached an outcome. The generated examples cover a single publisher, a skip followed by completion, and two different suppliers completing block 10 ahead of 9. [Skip and resend definitions](../../../protobuf-sources/src/main/proto/block-node/api/block_stream_publish_service.proto)
- The replay harness gates forwarding at the test messaging facility and records each observed forward. Resetting that gate cancels callbacks already waiting at the gate. The Java tests also feed synthetic reply records directly to the checker to confirm it rejects an early or omitted acknowledgement.

## Reading a generated trace

An ITF file records the model actions and states in a machine-readable form. The manifest identifies its model revision, Quint version, configuration, bounds and seed. Each example search asks whether the desired outcome is *always absent*. Quint marks a trace `violation` when it finds that outcome. The runner requires that marker and a populated trace, and Java checks the named outcome against the observed replies. The committed collection also includes a passing skip-and-resend example from the earlier model revision recorded in its manifest. Reports identify the first unexpected or missing reply along with the independent verification and storage records. [Committed traces and manifest](../src/test/resources/publish-model/traces/)

## Maintainer review

A handwritten JUnit table can use the same checker and makes a few known event orders easy to maintain. The model additionally samples schedules across publishers and stages, while the Java cases verify that selected schedules work through the handlers. The cost is keeping the model, replay adapter and protocol aligned as the publisher changes. The workflow runs when the publisher, publish protocol definition, design document or pilot workflow changes. [Pilot workflow](../../../.github/workflows/publish-model-pilot.yaml)

Before expanding this pilot, a publisher maintainer should confirm the cumulative acknowledgement range, where storage callback order is guaranteed, and who will update the model and checker when those assumptions change. Timing thresholds used by the implementation are policy choices outside the scope of the covering-acknowledgement checks.
