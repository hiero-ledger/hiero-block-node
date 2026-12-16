// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.server.status;

import static org.hiero.block.node.app.fixtures.TestUtils.enableDebugLogging;
import static org.hiero.block.node.base.ParseHelper.standardParse;
import static org.hiero.block.node.spi.BlockNodePlugin.UNKNOWN_BLOCK_NUMBER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.GrpcStatus;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.logging.Formatter;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.hiero.block.api.ServerStatusRequest;
import org.hiero.block.api.ServerStatusResponse;
import org.hiero.block.node.app.fixtures.async.BlockingExecutor;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.blocks.TestBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.logging.TestLogHandler;
import org.hiero.block.node.app.fixtures.plugintest.GrpcPluginTestBase;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.spi.throttle.ConcurrencyLimit;
import org.hiero.block.node.spi.throttle.ThrottleMetrics;
import org.hiero.block.node.spi.throttle.ThrottledServiceInterface;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Tests for the ServerStatusServicePlugin class.
 * Validates the functionality of the server status service and its responses
 * under different conditions.
 */
public class ServerStatusServicePluginTest
        extends GrpcPluginTestBase<ServerStatusServicePlugin, BlockingExecutor, ScheduledExecutorService> {
    private final ServerStatusServicePlugin plugin = new ServerStatusServicePlugin();

    public ServerStatusServicePluginTest() {
        super(
                new BlockingExecutor(new LinkedBlockingQueue<>()),
                new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
        start(plugin, plugin.methods().getFirst(), new SimpleInMemoryHistoricalBlockFacility());
    }

    /**
     * Enable debug logging for each test.
     */
    @BeforeEach
    void setup() {
        enableDebugLogging();
    }

    /**
     * Tests that the server status response is valid when no blocks are available.
     * Verifies the first and last available block numbers and other response properties.
     *
     * @throws ParseException if there is an error parsing the response
     */
    @Test
    @DisplayName("Should return valid Server Status when no blocks available")
    void shouldReturnValidServerStatus() throws ParseException {
        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        assertEquals(1, fromPluginBytes.size());

        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getFirst());

        assertNotNull(response);
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.firstAvailableBlock());
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.lastAvailableBlock());
        // No publisher has reported a next expected block, so the default (-1) is reported.
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
        assertTrue(response.onlyLatestState());
    }

    /**
     * Tests the server status response after adding a new batch of blocks.
     * Verifies that the first and last available block numbers are correctly updated.
     *
     * @throws ParseException if there is an error parsing the response
     */
    @Test
    @DisplayName("Should return valid Server Status, after new batch of blocks")
    void shouldReturnValidServerStatusForNewBlockBatch() throws ParseException {
        final int blocks = 5;
        sendBlocks(blocks);
        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        assertEquals(1, fromPluginBytes.size());

        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        assertNotNull(response);
        assertEquals(0, response.firstAvailableBlock());
        assertEquals(blocks - 1, response.lastAvailableBlock());
        // Blocks were delivered via messaging, but no publisher manager updated the application
        // state, so next expected block remains the default (-1).
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
        assertTrue(response.onlyLatestState());
    }

    /// Tests that when a publisher has reported a next expected block at or above
    /// `earliestManagedBlock`, the value is reported verbatim in `nextExpectedBlock`.
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName("Should report the next expected block reported by the application state")
    void shouldReportNextExpectedBlockWhenSet() throws ParseException {
        final int blocks = 5;
        sendBlocks(blocks);
        // Simulate the publisher manager advancing the next expected block via the application state.
        updateExpectedBlock(blocks);

        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        assertEquals(0, response.firstAvailableBlock());
        assertEquals(blocks - 1, response.lastAvailableBlock());
        assertEquals(blocks, response.nextExpectedBlock());
    }

    /// Regression for #3910: after a restart the publisher manager has not set a next expected
    /// block yet, so the value the publisher plugin learned from `BehindPublisher` is reported.
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName("Should report the next expected publisher block when the manager value is unknown")
    void shouldReportNextExpectedPublisherBlockWhenManagerValueUnknown() throws ParseException {
        sendBlocks(5);
        nextExpectedPublisherBlock = 5L;

        final ServerStatusResponse response = requestServerStatus();

        assertEquals(5L, response.nextExpectedBlock());
    }

    /// The publisher manager value is authoritative once set; the `BehindPublisher` value is only
    /// a fallback for the time before any header is accepted.
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName("Should report the manager next expected block over the publisher value")
    void shouldPreferManagerNextExpectedBlockOverPublisherValue() throws ParseException {
        sendBlocks(5);
        nextExpectedPublisherBlock = 5L;
        updateExpectedBlock(7L);

        final ServerStatusResponse response = requestServerStatus();

        assertEquals(7L, response.nextExpectedBlock());
    }

    /// The `earliestManagedBlock` clamp applies to the publisher value too.
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName("Should report nextExpectedBlock = -1 when the publisher value is below earliestManagedBlock")
    void shouldReportUnknownWhenPublisherValueBelowEarliestManagedBlock() throws ParseException {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of("block.node.earliestManagedBlock", "100"));
        sendBlocks(5);
        nextExpectedPublisherBlock = 50L;

        final ServerStatusResponse response = requestServerStatus();

        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
    }

    /// Tests that a next expected block below the configured `earliestManagedBlock` is reported as
    /// `-1` (unknown) so publishers know they may stream any block, while `lastAvailableBlock`
    /// still reports the true highest block held.
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName("Should report nextExpectedBlock = -1 when the reported value is below earliestManagedBlock")
    void shouldReportUnknownNextExpectedBlockWhenBelowEarliestManagedBlock() throws ParseException {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of("block.node.earliestManagedBlock", "100"));
        sendBlocks(5);
        // 50 is below the configured earliestManagedBlock (100) and must be reported as unknown.
        updateExpectedBlock(50L);

        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        // lastAvailableBlock reports the true max (bug #3203 fix now lives in nextExpectedBlock).
        assertEquals(0, response.firstAvailableBlock());
        assertEquals(4, response.lastAvailableBlock());
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
    }

    /// Tests the boundary condition where the reported next expected block is exactly
    /// `earliestManagedBlock`; it must be reported verbatim (not clamped to `-1`).
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName("Should report nextExpectedBlock verbatim when it equals earliestManagedBlock")
    void shouldReportNextExpectedBlockWhenEqualToEarliestManagedBlock() throws ParseException {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of("block.node.earliestManagedBlock", "100"));
        updateExpectedBlock(100L);

        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        assertEquals(100L, response.nextExpectedBlock());
    }

    /// Tests that when `earliestManagedBlock` is configured higher than the last block currently
    /// held by the node, `lastAvailableBlock` now reports the true highest block held (the
    /// clamping removed by the next-expected-block change), while `nextExpectedBlock` carries the
    /// `-1` "stream anything" signal because no publisher has reported a value at or above
    /// `earliestManagedBlock`.
    ///
    /// @throws ParseException if there is an error parsing the response
    @Test
    @DisplayName(
            "Should report raw lastAvailableBlock and nextExpectedBlock = -1 when node holds only blocks below earliestManagedBlock")
    void shouldReportRawLastAvailableAndUnknownNextExpectedBelowEarliestManagedBlock() throws ParseException {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of("block.node.earliestManagedBlock", "100"));
        sendBlocks(5);

        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        assertEquals(0, response.firstAvailableBlock());
        assertEquals(4, response.lastAvailableBlock());
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
    }

    /**
     * Tests that {@code earliestManagedBlock} has no effect on {@code lastAvailableBlock} when the
     * node already holds blocks at or beyond that configured value.
     *
     * @throws ParseException if there is an error parsing the response
     */
    @Test
    @DisplayName("Should not lower or otherwise change lastAvailableBlock when it already meets earliestManagedBlock")
    void shouldNotChangeLastAvailableBlockWhenAlreadyAtOrAboveEarliestManagedBlock() throws ParseException {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of("block.node.earliestManagedBlock", "2"));
        sendBlocks(5);

        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        assertEquals(0, response.firstAvailableBlock());
        assertEquals(4, response.lastAvailableBlock());
        // No value reported by a publisher, so the default (-1) is still returned.
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
    }

    /**
     * Tests that {@code earliestManagedBlock} has no effect when the node holds no blocks at all, since
     * there is no meaningful "last available block" to report yet.
     *
     * @throws ParseException if there is an error parsing the response
     */
    @Test
    @DisplayName(
            "Should leave lastAvailableBlock as unknown when no blocks are available, even with earliestManagedBlock set")
    void shouldLeaveLastAvailableBlockUnknownWhenNoBlocksAvailable() throws ParseException {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of("block.node.earliestManagedBlock", "100"));

        final ServerStatusRequest request = ServerStatusRequest.newBuilder().build();
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(request));
        final ServerStatusResponse response = standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());

        assertEquals(UNKNOWN_BLOCK_NUMBER, response.firstAvailableBlock());
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.lastAvailableBlock());
        assertEquals(UNKNOWN_BLOCK_NUMBER, response.nextExpectedBlock());
    }

    /// Tests that the periodic status heartbeat emits a single INFO line reporting the available
    /// block range, so operators can follow block progression from INFO logs alone.
    @Test
    @DisplayName("Status heartbeat emits the available block range")
    void shouldLogStatusHeartbeat() {
        sendBlocks(5);
        final TestLogHandler logHandler = new TestLogHandler();
        final Logger julLogger = Logger.getLogger(ServerStatusServicePlugin.class.getName());
        julLogger.addHandler(logHandler);
        try {
            plugin.logStatusHeartbeat();
        } finally {
            julLogger.removeHandler(logHandler);
        }
        assertEquals(1, logHandler.countContaining("Status heartbeat"));
    }

    /// The heartbeat reports the resolved next expected block and both of its sources, so operators
    /// can tell which one `serverStatus` is using.
    @Test
    @DisplayName("Status heartbeat logs the manager and publisher next expected blocks")
    void shouldLogBothNextExpectedBlockSources() {
        nextExpectedPublisherBlock = 5L;
        updateExpectedBlock(7L);
        final List<String> formattedMessages = new CopyOnWriteArrayList<>();
        final Handler formattingHandler = new Handler() {
            private final Formatter formatter = new SimpleFormatter();

            @Override
            public void publish(final LogRecord record) {
                formattedMessages.add(formatter.formatMessage(record));
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        final Logger julLogger = Logger.getLogger(ServerStatusServicePlugin.class.getName());
        julLogger.addHandler(formattingHandler);
        try {
            plugin.logStatusHeartbeat();
        } finally {
            julLogger.removeHandler(formattingHandler);
        }
        assertTrue(formattedMessages.stream()
                .anyMatch(message -> message.contains("nextExpected=7 managerNextExpected=7 publisherNextExpected=5")));
    }

    /// Tests that the heartbeat task scheduled by `start()` runs and emits its line when the
    /// executor fires it, exercising the `start()` scheduling path and `runHeartbeat()`.
    @Test
    @DisplayName("Scheduled heartbeat task runs and emits its line")
    void shouldRunScheduledHeartbeat() {
        sendBlocks(5);
        final TestLogHandler logHandler = new TestLogHandler();
        final Logger julLogger = Logger.getLogger(ServerStatusServicePlugin.class.getName());
        julLogger.addHandler(logHandler);
        try {
            // start() (run during setup) scheduled the heartbeat on the test executor; fire it now.
            ((ScheduledBlockingExecutor) testThreadPoolManager.scheduledExecutor()).executeSerially();
        } finally {
            julLogger.removeHandler(logHandler);
        }
        assertTrue(logHandler.countContaining("Status heartbeat") >= 1);
    }

    private ServerStatusResponse requestServerStatus() throws ParseException {
        toPluginPipe.onNext(ServerStatusRequest.PROTOBUF.toBytes(
                ServerStatusRequest.newBuilder().build()));
        return standardParse(ServerStatusResponse.PROTOBUF, fromPluginBytes.getLast());
    }

    /// Tests that `stop()` shuts down the heartbeat scheduler.
    @Test
    @DisplayName("stop() shuts down the heartbeat scheduler")
    void shouldStopHeartbeatScheduler() {
        plugin.stop();
        assertTrue(testThreadPoolManager.scheduledExecutor().isShutdown());
    }

    /// Tests that a heartbeat period of `0` disables the heartbeat: `start()` logs the disabled
    /// message and schedules nothing, and `stop()` is a safe no-op.
    @Test
    @DisplayName("Heartbeat disabled when heartbeatPeriodSeconds <= 0")
    void shouldDisableHeartbeatWhenPeriodNotPositive() {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        final TestLogHandler logHandler = new TestLogHandler();
        final Logger julLogger = Logger.getLogger(ServerStatusServicePlugin.class.getName());
        julLogger.addHandler(logHandler);
        try {
            start(
                    localPlugin,
                    localPlugin.methods().getFirst(),
                    new SimpleInMemoryHistoricalBlockFacility(),
                    Map.of("server.status.heartbeatPeriodSeconds", "0"));
            localPlugin.stop();
        } finally {
            julLogger.removeHandler(logHandler);
        }
        assertEquals(1, logHandler.countContaining("Server status heartbeat disabled"));
    }

    @Test
    @DisplayName("ThrottleSpec reports each method's own node-wide ceiling and the shared unary hold limit")
    void concurrencyLimitsReflectConfigPerMethod() {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(
                localPlugin,
                localPlugin.methods().getFirst(),
                new SimpleInMemoryHistoricalBlockFacility(),
                Map.of(
                        "throttle.global.serverStatusMaxConcurrent", "99",
                        "throttle.global.serverStatusDetailMaxConcurrent", "55",
                        "throttle.global.getAddressBookMaxConcurrent", "77",
                        "throttle.global.getTssDataMaxConcurrent", "88",
                        "throttle.global.unaryMaxPermitHoldSeconds", "11"));

        assertEquals(
                Map.of(
                        "serverStatus", new ConcurrencyLimit(99, 11),
                        "serverStatusDetail", new ConcurrencyLimit(55, 11),
                        "getAddressBook", new ConcurrencyLimit(77, 11),
                        "getTssData", new ConcurrencyLimit(88, 11)),
                localPlugin.concurrencyLimits());
    }

    @Test
    @DisplayName("Default throttle settings give each method its default ceiling and a 60 s permit hold limit")
    void defaultConcurrencyLimits() {
        final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
        start(localPlugin, localPlugin.methods().getFirst(), new SimpleInMemoryHistoricalBlockFacility(), Map.of());

        assertEquals(
                Map.of(
                        "serverStatus", new ConcurrencyLimit(1000, 60),
                        "serverStatusDetail", new ConcurrencyLimit(1000, 60),
                        "getAddressBook", new ConcurrencyLimit(100, 60),
                        "getTssData", new ConcurrencyLimit(500, 60)),
                localPlugin.concurrencyLimits());
    }

    @Nested
    @DisplayName("Throttling of the roster calls")
    class RosterCallThrottling {

        private static final String[] ROSTER_METHODS = {"getAddressBook", "getTssData"};

        /// Starts a plugin with the given settings and wraps it in the same throttle decorator the server registers it
        /// with, so the rejection comes from the real node-wide limits of the plugin.
        private ThrottledServiceInterface throttled(final Map<String, String> settings) {
            final ServerStatusServicePlugin localPlugin = new ServerStatusServicePlugin();
            start(localPlugin, localPlugin.methods().getFirst(), new SimpleInMemoryHistoricalBlockFacility(), settings);
            return new ThrottledServiceInterface(
                    localPlugin,
                    localPlugin.concurrencyLimits(),
                    new ThrottleMetrics(MetricRegistry.builder().build()));
        }

        private ServiceInterface.Method method(final ThrottledServiceInterface service, final String name) {
            return service.methods().stream()
                    .filter(m -> m.name().equals(name))
                    .findFirst()
                    .orElseThrow();
        }

        @Test
        @DisplayName("The node-wide ceiling rejects a second concurrent call with RESOURCE_EXHAUSTED")
        void nodeWideCeilingRejectsSecondCall() {
            for (final String name : ROSTER_METHODS) {
                final ThrottledServiceInterface service =
                        throttled(Map.of("throttle.global." + name + "MaxConcurrent", "1"));
                final ServiceInterface.Method method = method(service, name);
                final CapturingPipeline first = new CapturingPipeline();
                final CapturingPipeline second = new CapturingPipeline();

                // The first call keeps its permit because it is never completed.
                service.open(method, OPTIONS, first);
                service.open(method, OPTIONS, second);

                assertTrue(first.errors.isEmpty(), name + ": the first call is admitted");
                assertEquals(1, second.errors.size(), name + ": the node-wide ceiling rejects the second call");
                assertInstanceOf(GrpcException.class, second.errors.getFirst());
                assertEquals(GrpcStatus.RESOURCE_EXHAUSTED, ((GrpcException) second.errors.getFirst()).status(), name);
            }
        }

        @Test
        @DisplayName("The ceiling of one roster call does not affect the other")
        void ceilingsAreIndependentPerMethod() {
            final ThrottledServiceInterface service = throttled(Map.of(
                    "throttle.global.getAddressBookMaxConcurrent", "1",
                    "throttle.global.getTssDataMaxConcurrent", "1"));
            final CapturingPipeline tss = new CapturingPipeline();

            service.open(method(service, "getAddressBook"), OPTIONS, new CapturingPipeline());
            service.open(method(service, "getTssData"), OPTIONS, tss);

            assertTrue(tss.errors.isEmpty(), "getTssData has its own ceiling");
        }
    }

    /// A reply pipeline that records the errors sent to it.
    private static final class CapturingPipeline implements Pipeline<Bytes> {
        private final List<Throwable> errors = new ArrayList<>();

        @Override
        public void onSubscribe(final Flow.Subscription subscription) {}

        @Override
        public void onNext(final Bytes item) {}

        @Override
        public void onError(final Throwable throwable) {
            errors.add(throwable);
        }

        @Override
        public void onComplete() {}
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

    /**
     * Helper method to send a specified number of test blocks to the block messaging system.
     *
     * @param numberOfBlocks the number of test blocks to create and send
     */
    private void sendBlocks(int numberOfBlocks) {
        // Send some blocks
        for (long bn = 0; bn < numberOfBlocks; bn++) {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(bn);
            blockMessaging.sendBlockItems(block.asBlockItems());
        }
    }
}
