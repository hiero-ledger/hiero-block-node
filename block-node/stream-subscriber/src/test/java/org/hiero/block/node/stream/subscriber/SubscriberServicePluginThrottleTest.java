// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import static java.util.concurrent.locks.LockSupport.parkNanos;
import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.GrpcStatus;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.hiero.block.api.SubscribeStreamRequest;
import org.hiero.block.api.SubscribeStreamResponse;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.logging.TestLogHandler;
import org.hiero.block.node.app.fixtures.plugintest.GrpcPluginTestBase;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.spi.throttle.MethodWeight;
import org.hiero.block.node.spi.throttle.PerClientThrottleSettings;
import org.hiero.block.node.spi.throttle.RemoteAddressKeyExtractor;
import org.hiero.block.node.spi.throttle.ThrottleMetrics;
import org.hiero.block.node.spi.throttle.WeightClass;
import org.hiero.block.node.spi.throttle.WeightedThrottledServiceInterface;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Admission control for `subscribeBlockStream`: the plugin wrapped by hand in the same weighted
/// decorator the server registers it with, so every rejection comes from the plugin's real limits.
/// Blocks 0 to 19 are stored and the historical threshold is 5 blocks, so a subscription from
/// block 0 is historical and a live one is not.
class SubscriberServicePluginThrottleTest
        extends GrpcPluginTestBase<SubscriberServicePlugin, ExecutorService, ScheduledBlockingExecutor> {
    private static final long STORED_BLOCKS = 20L;
    private static final long LIVE = -1L;
    private static final long HISTORICAL_START = 0L;
    private static final String CLIENT_A = "10.0.0.1";
    private static final String CLIENT_B = "10.0.0.2";
    private static final String CLIENT_C = "10.0.0.3";
    private static final String ONE = "1";
    private static final String LIVE_PER_CLIENT = "throttle.subscribeLive.maxConcurrentPerClient";
    /// Bounds every wait, so a regression fails the test instead of hanging it.
    private static final long WAIT_NANOS = TimeUnit.SECONDS.toNanos(10);

    private SubscriberServicePlugin subscriber;
    private WeightedThrottledServiceInterface throttled;

    SubscriberServicePluginThrottleTest() {
        // One thread per session: these tests hold several sessions open at once.
        super(Executors.newVirtualThreadPerTaskExecutor(), new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
    }

    @Nested
    @DisplayName("Admission")
    class AdmissionTests {
        @Test
        @DisplayName("A second live subscription from the same client is rejected at the live per-client limit")
        void livePerClientLimitRejectsSecondCall() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            holdLive(CLIENT_A);

            assertThat(openLive(CLIENT_A).rejected()).isTrue();
        }

        @Test
        @DisplayName("A historical subscription is admitted while the same client is at its live limit")
        void historicalIsIndependentOfLive() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            holdLive(CLIENT_A);

            assertThat(openHistorical(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A live subscription is admitted while the same client is at its historical limit")
        void liveIsIndependentOfHistorical() {
            startThrottled(Map.of("throttle.subscribeHistorical.maxConcurrentPerClient", ONE));
            holdHistorical(CLIENT_A);

            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("Another client's live subscription is rejected at the node-wide live ceiling")
        void nodeWideLiveCeilingRejectsAnotherClient() {
            startThrottled(Map.of("throttle.global.subscribeLiveMaxConcurrent", ONE));
            holdLive(CLIENT_A);

            assertThat(openLive(CLIENT_B).rejected()).isTrue();
        }

        @Test
        @DisplayName("Another client's historical subscription is rejected at the node-wide historical ceiling")
        void nodeWideHistoricalCeilingRejectsAnotherClient() {
            startThrottled(Map.of("throttle.global.subscribeHistoricalMaxConcurrent", ONE));
            holdHistorical(CLIENT_A);

            assertThat(openHistorical(CLIENT_B).rejected()).isTrue();
        }

        @Test
        @DisplayName("The rate limit rejects a fast second subscription while concurrency is still free")
        void rateIsIndependentOfConcurrency() {
            startThrottled(
                    Map.of("throttle.subscribeLive.ratePerSecond", ONE, "throttle.subscribeLive.burstTolerance", "0"));
            holdLive(CLIENT_A);

            assertThat(openLive(CLIENT_A).rejectionMessage()).contains("rate limit");
        }

        @Test
        @DisplayName("A live subscription keeps its live permit after the chain moves past the threshold")
        void liveCallIsNeverReclassified() {
            startThrottled(Map.of("throttle.subscribeHistorical.maxConcurrentPerClient", ONE));
            final Call live = holdLive(CLIENT_A);
            sendBlocks(STORED_BLOCKS, STORED_BLOCKS + 10);
            awaitReplies(live, 2);

            assertThat(openHistorical(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A historical subscription that catches up to live keeps its historical permit")
        void historicalCallKeepsItsPermitAfterCatchingUp() {
            startThrottled(Map.of("throttle.subscribeHistorical.maxConcurrentPerClient", ONE));
            final Call caughtUp = holdHistorical(CLIENT_A);
            sendBlocks(STORED_BLOCKS, STORED_BLOCKS + 1);
            awaitEndOfBlock(caughtUp, STORED_BLOCKS);

            assertThat(openHistorical(CLIENT_A).rejected()).isTrue();
        }
    }

    /// At a live per-client limit of 1, the next subscription is admitted only if the previous one
    /// released its permit.
    @Nested
    @DisplayName("Permit release")
    class ReleaseTests {
        @Test
        @DisplayName("A subscription that completes normally releases its permit")
        void normalCompletionReleases() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            final Call bounded = holdAdmitted(CLIENT_A, STORED_BLOCKS - 5, STORED_BLOCKS - 1);
            awaitEnded(bounded);

            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription whose deadline passes releases its permit")
        void deadlineReleases() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            holdLive(CLIENT_A).requests().onError(new GrpcException(GrpcStatus.DEADLINE_EXCEEDED));

            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription reset by its client releases its permit")
        void clientResetReleases() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            holdLive(CLIENT_A).requests().onComplete();

            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription whose send fails releases its permit")
        void failedSendReleases() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            final Call live = holdLive(CLIENT_A);
            live.replies().failSends.set(true);
            sendBlocks(STORED_BLOCKS, STORED_BLOCKS + 1);
            awaitEnded(live);

            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription closed by the idle session limit releases its permit")
        void idleCloseReleases() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE, "subscriber.idleSessionTimeoutSeconds", ONE));
            awaitEnded(holdLive(CLIENT_A));

            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription closed by stopping the plugin releases its permit")
        void stopReleases() {
            startThrottled(Map.of(LIVE_PER_CLIENT, ONE));
            final Call live = holdLive(CLIENT_A);
            subscriber.stop();
            awaitEnded(live);

            // The stopped plugin answers NOT_AVAILABLE, but only after admission let the call through.
            assertThat(openLive(CLIENT_A).rejected()).isFalse();
        }

        @Test
        @DisplayName("A session that closes twice after a failed send releases its permit only once")
        void failedSendReleasesOnlyOnce() {
            startThrottled(Map.of("throttle.global.subscribeLiveMaxConcurrent", ONE));
            final Call live = holdLive(CLIENT_A);
            live.replies().failSends.set(true);
            sendBlocks(STORED_BLOCKS, STORED_BLOCKS + 1);
            awaitEnded(live);
            awaitNoOpenSessions();
            // Admitted only if the failed send released the permit, so the next check proves "once".
            holdLive(CLIENT_B);

            // A second release would have let this call in too.
            assertThat(openLive(CLIENT_C).rejected()).isTrue();
        }

        @Test
        @DisplayName("1,000 subscribe and reset cycles leave every permit and session released")
        void churnReleasesEverything() {
            startThrottled(Map.of(
                    LIVE_PER_CLIENT,
                    ONE,
                    "throttle.subscribeLive.ratePerSecond",
                    "1000000",
                    "throttle.subscribeLive.burstTolerance",
                    "1000000"));
            int rejected = 0;
            for (int cycle = 0; cycle < 1_000; cycle++) {
                final Call live = openLive(CLIENT_A);
                rejected += live.rejected() ? 1 : 0;
                live.requests().onComplete();
            }
            awaitNoOpenSessions();

            assertThat(List.of(rejected, subscriber.getOpenSessions().size())).containsExactly(0, 0);
        }
    }

    @Nested
    @DisplayName("Configuration")
    class ConfigurationTests {
        @Test
        @DisplayName("The default live and historical per-client settings")
        void defaultSettings() {
            startThrottled(Map.of());

            assertThat(subscriber.weightedPerClientSettings())
                    .containsExactlyInAnyOrderEntriesOf(Map.of(
                            new MethodWeight("subscribeBlockStream", WeightClass.STANDARD),
                            new PerClientThrottleSettings(10, 20, 20, 0),
                            new MethodWeight("subscribeBlockStream", WeightClass.HEAVY),
                            new PerClientThrottleSettings(5, 10, 8, 0)));
        }

        @Test
        @DisplayName("The default node-wide live and historical ceilings")
        void defaultCeilings() {
            startThrottled(Map.of());

            assertThat(subscriber.weightedGlobalConcurrencyCeilings())
                    .containsExactlyInAnyOrderEntriesOf(Map.of(WeightClass.STANDARD, 200, WeightClass.HEAVY, 50));
        }

        @Test
        @DisplayName("Turning throttling off leaves the service without a weigher, limits or ceilings")
        void killSwitchRemovesWeigher() {
            final SubscriberServicePlugin plugin = new SubscriberServicePlugin();
            start(
                    plugin,
                    plugin.methods().getFirst(),
                    new SimpleInMemoryHistoricalBlockFacility(),
                    Map.of("subscriber.throttleEnabled", "false"));

            assertThat(List.of(
                            plugin.weigher().isEmpty(),
                            plugin.perClientSettings().isEmpty(),
                            plugin.globalConcurrencyCeilings().isEmpty(),
                            plugin.weightedPerClientSettings().isEmpty(),
                            plugin.weightedGlobalConcurrencyCeilings().isEmpty()))
                    .containsOnly(true);
        }

        @Test
        @DisplayName("Throttling with the idle session limit off logs a warning")
        void idleLimitOffWarns() {
            final TestLogHandler logHandler = new TestLogHandler();
            final Logger logger = Logger.getLogger(SubscriberServicePlugin.class.getName());
            logger.addHandler(logHandler);
            try {
                startThrottled(Map.of("subscriber.idleSessionTimeoutSeconds", "0"));
            } finally {
                logger.removeHandler(logHandler);
            }

            assertThat(logHandler.countContaining(Level.WARNING, "idleSessionTimeoutSeconds is 0"))
                    .isEqualTo(1);
        }
    }

    /// Starts the plugin with the given settings on top of a 5-block historical threshold, stores
    /// blocks 0 to 19, and wraps the plugin in the weighted decorator.
    private void startThrottled(final Map<String, String> settings) {
        final Map<String, String> allSettings = new HashMap<>(settings);
        allSettings.put("throttle.global.historicalThresholdBlocks", "5");
        subscriber = new SubscriberServicePlugin();
        start(subscriber, subscriber.methods().getFirst(), new SimpleInMemoryHistoricalBlockFacility(), allSettings);
        sendBlocks(0, STORED_BLOCKS);
        final MetricRegistry registry = MetricRegistry.builder().build();
        throttled = new WeightedThrottledServiceInterface(
                subscriber,
                subscriber.weightedPerClientSettings(),
                subscriber.weightedGlobalConcurrencyCeilings(),
                new RemoteAddressKeyExtractor(registry),
                subscriber.weigher().orElseThrow(),
                new ThrottleMetrics(registry),
                Duration.ofDays(1));
    }

    private void sendBlocks(final long first, final long endExclusive) {
        for (long blockNumber = first; blockNumber < endExclusive; blockNumber++) {
            blockMessaging.sendBlockItems(
                    TestBlockBuilder.generateBlockWithNumber(blockNumber).asBlockItems());
        }
    }

    private Call openLive(final String client) {
        return open(client, LIVE, LIVE);
    }

    private Call openHistorical(final String client) {
        return open(client, HISTORICAL_START, LIVE);
    }

    private Call holdLive(final String client) {
        return holdAdmitted(client, LIVE, LIVE);
    }

    private Call holdHistorical(final String client) {
        return holdAdmitted(client, HISTORICAL_START, LIVE);
    }

    /// Opens a call that the test relies on holding a permit, and fails fast if it was rejected:
    /// a rejected call holds nothing, so any later check would pass trivially.
    private Call holdAdmitted(final String client, final long start, final long end) {
        final Call call = open(client, start, end);
        assertThat(call.rejected())
                .as("precondition: the held call from %s must be admitted", client)
                .isFalse();
        return call;
    }

    /// Opens a call and sends its request. An admitted call returns once its session has started.
    private Call open(final String client, final long start, final long end) {
        final Replies replies = new Replies();
        final Pipeline<? super Bytes> requests = throttled.open(method, new ClientOptions(client), replies);
        requests.onNext(SubscribeStreamRequest.PROTOBUF.toBytes(SubscribeStreamRequest.newBuilder()
                .startBlockNumber(start)
                .endBlockNumber(end)
                .build()));
        return new Call(requests, replies);
    }

    private void awaitEnded(final Call call) {
        final long deadline = System.nanoTime() + WAIT_NANOS;
        while (!call.replies().ended.get() && System.nanoTime() < deadline) {
            parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        assertThat(call.replies().ended).as("the call must end").isTrue();
    }

    private void awaitReplies(final Call call, final int count) {
        awaitPluginResponses(List.of(call.replies().received), count);
        assertThat(call.replies().received).as("the call must stream").hasSizeGreaterThanOrEqualTo(count);
    }

    private void awaitEndOfBlock(final Call call, final long blockNumber) {
        final long deadline = System.nanoTime() + WAIT_NANOS;
        while (!hasEndOfBlock(call, blockNumber) && System.nanoTime() < deadline) {
            parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        assertThat(hasEndOfBlock(call, blockNumber))
                .as("the call must stream block %d", blockNumber)
                .isTrue();
    }

    private static boolean hasEndOfBlock(final Call call, final long blockNumber) {
        for (final Bytes reply : call.replies().received) {
            final SubscribeStreamResponse response = parseResponse(reply);
            if (response.hasEndOfBlock() && response.endOfBlock().blockNumber() == blockNumber) {
                return true;
            }
        }
        return false;
    }

    private static SubscribeStreamResponse parseResponse(final Bytes reply) {
        try {
            return SubscribeStreamResponse.PROTOBUF.parse(reply);
        } catch (final ParseException e) {
            throw new AssertionError("The plugin sent an unreadable response", e);
        }
    }

    /// Pumps the session reaper until no session is open.
    private void awaitNoOpenSessions() {
        final long deadline = System.nanoTime() + WAIT_NANOS;
        while (!subscriber.getOpenSessions().isEmpty() && System.nanoTime() < deadline) {
            testThreadPoolManager.scheduledExecutor().executeSerially();
            if (!subscriber.getOpenSessions().isEmpty()) {
                parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            }
        }
    }

    /// One call: its request pipeline and the responses it received.
    private record Call(Pipeline<? super Bytes> requests, Replies replies) {
        private boolean rejected() {
            return !rejectionMessage().isEmpty();
        }

        /// @return the `RESOURCE_EXHAUSTED` message the call was rejected with, or empty if admitted
        private String rejectionMessage() {
            for (final Throwable error : replies.errors) {
                if (error instanceof final GrpcException grpcError
                        && grpcError.status() == GrpcStatus.RESOURCE_EXHAUSTED) {
                    return String.valueOf(grpcError.getMessage());
                }
            }
            return "";
        }
    }

    /// Response pipeline that, like PBJ's, drops responses once the call ended. It can also fail
    /// every send, as a client connection that broke would.
    private static final class Replies implements Pipeline<Bytes> {
        private final List<Bytes> received = new CopyOnWriteArrayList<>();
        private final List<Throwable> errors = new CopyOnWriteArrayList<>();
        private final AtomicBoolean ended = new AtomicBoolean(false);
        private final AtomicBoolean failSends = new AtomicBoolean(false);

        @Override
        public void onSubscribe(final Flow.Subscription subscription) {
            // Nothing to do: responses are never flow controlled here.
        }

        @Override
        public void onNext(final Bytes item) {
            if (failSends.get()) {
                throw new UncheckedIOException(new IOException("Simulated broken client connection"));
            }
            if (!ended.get()) {
                received.add(item);
            }
        }

        @Override
        public void onError(final Throwable throwable) {
            errors.add(throwable);
            ended.set(true);
        }

        @Override
        public void onComplete() {
            ended.set(true);
        }
    }

    /// Request options for a protobuf call from the given client address.
    private record ClientOptions(String clientAddress) implements ServiceInterface.RequestOptions {
        @Override
        public Optional<String> authority() {
            return Optional.empty();
        }

        @Override
        public String contentType() {
            return ServiceInterface.RequestOptions.APPLICATION_GRPC_PROTO;
        }

        @Override
        public SocketAddress remoteAddress() {
            return new InetSocketAddress(clientAddress, 40840);
        }
    }
}
