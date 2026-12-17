// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.access.service;

import static org.hiero.block.node.base.ParseHelper.standardParse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.GrpcStatus;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import org.hiero.block.api.BlockRequest;
import org.hiero.block.api.BlockResponse;
import org.hiero.block.api.BlockResponse.Code;
import org.hiero.block.node.app.fixtures.async.BlockingExecutor;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.plugintest.GrpcPluginTestBase;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.spi.bulkhead.BlockReadBulkhead;
import org.hiero.block.node.spi.throttle.ThrottleMetrics;
import org.hiero.block.node.spi.throttle.ThrottledServiceInterface;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Admission control for `getBlock` together with the block-read bulkhead: the plugin wrapped by
/// hand in the same decorator the server registers it with, under a node-wide ceiling of 1, so
/// the next call is admitted only if the previous one released its admission permit.
class BlockAccessServicePluginThrottleTest
        extends GrpcPluginTestBase<BlockAccessServicePlugin, BlockingExecutor, ScheduledExecutorService> {
    private static final String CEILING = "throttle.global.getBlockMaxConcurrent";
    private static final long STORED_BLOCKS = 5L;
    private static final long REQUESTED_BLOCK = 1L;

    private ThrottledServiceInterface throttled;
    private BlockReadBulkhead bulkhead;

    BlockAccessServicePluginThrottleTest() {
        super(
                new BlockingExecutor(new LinkedBlockingQueue<>()),
                new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
    }

    @BeforeEach
    void startThrottled() {
        final BlockAccessServicePlugin plugin = new BlockAccessServicePlugin();
        start(plugin, plugin.methods().getFirst(), new SimpleInMemoryHistoricalBlockFacility(), Map.of(CEILING, "1"));
        for (long blockNumber = 0; blockNumber < STORED_BLOCKS; blockNumber++) {
            blockMessaging.sendBlockItems(
                    TestBlockBuilder.generateBlockWithNumber(blockNumber).asBlockItems());
        }
        // A higher ceiling would admit the next call whether or not the permit was released.
        assertEquals(
                1, plugin.concurrencyLimits().get("getBlock").maxConcurrent(), "precondition: getBlock ceiling of 1");
        throttled = new ThrottledServiceInterface(
                plugin,
                plugin.concurrencyLimits(),
                new ThrottleMetrics(MetricRegistry.builder().build()));
        bulkhead = webserviceBuilder.blockReadBulkhead();
    }

    @Test
    @DisplayName("An admitted getBlock that finds the bulkhead exhausted fails with the bulkhead's RESOURCE_EXHAUSTED")
    void exhaustedBulkheadRejectsAdmittedCall() {
        final Replies replies = getBlockWithBulkheadExhausted();

        assertEquals(List.of("block storage read capacity exhausted"), replies.errorMessages());
    }

    @Test
    @DisplayName("A bulkhead rejection releases the admission permit, so the next getBlock is admitted and served")
    void bulkheadRejectionReleasesAdmissionPermit() throws ParseException {
        getBlockWithBulkheadExhausted();
        final Replies next = getBlock();

        assertEquals(Code.SUCCESS, next.status());
    }

    /// Sends one getBlock while every bulkhead permit is held, then frees the permits. PBJ's unary
    /// pipeline sends the failure to `onError()` and also rethrows it to the caller of `onNext()`.
    private Replies getBlockWithBulkheadExhausted() {
        final int permits = bulkhead.totalPermits();
        for (int permit = 0; permit < permits; permit++) {
            assertTrue(
                    bulkhead.tryAcquire(BlockReadBulkhead.Method.SUBSCRIBER_CATCH_UP),
                    "precondition: drain bulkhead permit " + permit);
        }
        try {
            final Replies replies = new Replies();
            final Pipeline<? super Bytes> requests = throttled.open(method, OPTIONS, replies);
            assertThrows(GrpcException.class, () -> requests.onNext(requestBytes()));
            return replies;
        } finally {
            for (int permit = 0; permit < permits; permit++) {
                bulkhead.release();
            }
        }
    }

    private Replies getBlock() {
        final Replies replies = new Replies();
        throttled.open(method, OPTIONS, replies).onNext(requestBytes());
        return replies;
    }

    private static Bytes requestBytes() {
        return BlockRequest.PROTOBUF.toBytes(
                BlockRequest.newBuilder().blockNumber(REQUESTED_BLOCK).build());
    }

    /// Response pipeline that records the response and every error.
    private static final class Replies implements Pipeline<Bytes> {
        private final List<Bytes> received = new CopyOnWriteArrayList<>();
        private final List<Throwable> errors = new CopyOnWriteArrayList<>();

        @Override
        public void onSubscribe(final Flow.Subscription subscription) {
            // Nothing to do: responses are never flow controlled here.
        }

        @Override
        public void onNext(final Bytes item) {
            received.add(item);
        }

        @Override
        public void onError(final Throwable throwable) {
            errors.add(throwable);
        }

        @Override
        public void onComplete() {
            // Nothing to record.
        }

        /// @return the message of every `RESOURCE_EXHAUSTED` error received
        private List<String> errorMessages() {
            return errors.stream()
                    .filter(GrpcException.class::isInstance)
                    .map(GrpcException.class::cast)
                    .filter(error -> error.status() == GrpcStatus.RESOURCE_EXHAUSTED)
                    .map(GrpcException::getMessage)
                    .toList();
        }

        /// @return the status of the one response received
        private Code status() throws ParseException {
            assertEquals(List.of(), errors, "the call must not fail");
            assertEquals(1, received.size(), "the call must answer once");
            return standardParse(BlockResponse.PROTOBUF, received.getFirst()).status();
        }
    }

    /// The throttle decorator ignores request options; any value satisfies `open()`'s signature.
    private static final ServiceInterface.RequestOptions OPTIONS = new ServiceInterface.RequestOptions() {
        @Override
        public Optional<String> authority() {
            return Optional.empty();
        }

        @Override
        public String contentType() {
            return ServiceInterface.RequestOptions.APPLICATION_GRPC_PROTO;
        }
    };
}
