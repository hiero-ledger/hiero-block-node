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
import org.hiero.block.node.app.fixtures.plugintest.RecordingServiceBuilder;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.spi.bulkhead.BlockReadBulkhead;
import org.hiero.block.node.spi.throttle.ConcurrencyLimit;
import org.hiero.block.node.spi.throttle.ThrottleMetrics;
import org.hiero.block.node.spi.throttle.ThrottledServiceInterface;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Admission control for `subscribeBlockStream`: the plugin wrapped by hand in the same decorator
/// the server registers it with, so every rejection comes from the plugin's real node-wide ceiling.
/// Blocks 0 to 19 are stored, so a subscription from block 0 is historical and a live one is not.
class SubscriberServicePluginThrottleTest
        extends GrpcPluginTestBase<SubscriberServicePlugin, ExecutorService, ScheduledBlockingExecutor> {
    private static final long STORED_BLOCKS = 20L;
    private static final long LIVE = -1L;
    private static final long HISTORICAL_START = 0L;
    private static final String ONE = "1";
    private static final String CEILING = "throttle.global.subscribeBlockStreamMaxConcurrent";
    /// Bounds every wait, so a regression fails the test instead of hanging it.
    private static final long WAIT_NANOS = TimeUnit.SECONDS.toNanos(10);

    private SubscriberServicePlugin subscriber;
    private ThrottledServiceInterface throttled;

    SubscriberServicePluginThrottleTest() {
        // One thread per session: these tests hold several sessions open at once.
        super(Executors.newVirtualThreadPerTaskExecutor(), new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
    }

    @Nested
    @DisplayName("Admission")
    class AdmissionTests {
        @Test
        @DisplayName("A second live subscription is rejected at the node-wide ceiling")
        void nodeWideCeilingRejectsSecondLiveCall() {
            startThrottled(Map.of(CEILING, ONE));
            holdLive();

            assertThat(openLive().rejected()).isTrue();
        }

        @Test
        @DisplayName("A historical subscription counts against the same ceiling as a live one")
        void historicalSharesTheCeilingWithLive() {
            startThrottled(Map.of(CEILING, ONE));
            holdLive();

            assertThat(openHistorical().rejected()).isTrue();
        }

        @Test
        @DisplayName("Subscriptions below the ceiling are admitted")
        void callsBelowCeilingAreAdmitted() {
            startThrottled(Map.of(CEILING, "2"));
            holdLive();

            assertThat(openHistorical().rejected()).isFalse();
        }
    }

    /// At a node-wide ceiling of 1, the next subscription is admitted only if the previous one
    /// released its permit.
    @Nested
    @DisplayName("Permit release")
    class ReleaseTests {
        @Test
        @DisplayName("A subscription that completes normally releases its permit")
        void normalCompletionReleases() {
            startThrottled(Map.of(CEILING, ONE));
            final Call bounded = holdAdmitted(STORED_BLOCKS - 5, STORED_BLOCKS - 1);
            awaitEnded(bounded);

            assertThat(openLive().rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription whose deadline passes releases its permit")
        void deadlineReleases() {
            startThrottled(Map.of(CEILING, ONE));
            holdLive().requests().onError(new GrpcException(GrpcStatus.DEADLINE_EXCEEDED));

            assertThat(openLive().rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription reset by its client releases its permit")
        void clientResetReleases() {
            startThrottled(Map.of(CEILING, ONE));
            holdLive().requests().onComplete();

            assertThat(openLive().rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription whose send fails releases its permit")
        void failedSendReleases() {
            startThrottled(Map.of(CEILING, ONE));
            final Call live = holdLive();
            live.replies().failSends.set(true);
            sendBlocks(STORED_BLOCKS, STORED_BLOCKS + 1);
            awaitEnded(live);

            assertThat(openLive().rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription closed by the idle session limit releases its permit")
        void idleCloseReleases() {
            startThrottled(Map.of(CEILING, ONE, "subscriber.idleSessionTimeoutSeconds", ONE));
            awaitEnded(holdLive());

            assertThat(openLive().rejected()).isFalse();
        }

        @Test
        @DisplayName("A subscription closed by stopping the plugin releases its permit")
        void stopReleases() {
            startThrottled(Map.of(CEILING, ONE));
            final Call live = holdLive();
            subscriber.stop();
            awaitEnded(live);

            // The stopped plugin answers NOT_AVAILABLE, but only after admission let the call through.
            assertThat(openLive().rejected()).isFalse();
        }

        @Test
        @DisplayName("A session that closes twice after a failed send releases its permit only once")
        void failedSendReleasesOnlyOnce() {
            startThrottled(Map.of(CEILING, ONE));
            final Call live = holdLive();
            live.replies().failSends.set(true);
            sendBlocks(STORED_BLOCKS, STORED_BLOCKS + 1);
            awaitEnded(live);
            awaitNoOpenSessions();
            // Admitted only if the failed send released the permit, so the next check proves "once".
            holdLive();

            // A second release would have let this call in too.
            assertThat(openLive().rejected()).isTrue();
        }

        @Test
        @DisplayName("1,000 subscribe and reset cycles leave every permit and session released")
        void churnReleasesEverything() {
            startThrottled(Map.of(CEILING, ONE));
            int rejected = 0;
            for (int cycle = 0; cycle < 1_000; cycle++) {
                final Call live = openLive();
                rejected += live.rejected() ? 1 : 0;
                live.requests().onComplete();
            }
            awaitNoOpenSessions();

            assertThat(List.of(rejected, subscriber.getOpenSessions().size())).containsExactly(0, 0);
        }
    }

    /// A catch-up session denied a block-read bulkhead permit counts the denial as progress, so the
    /// idle session limit does not close it, and it keeps its subscribe permit while it waits.
    @Nested
    @DisplayName("Catch-up starved of bulkhead permits")
    class StarvedCatchUpTests {
        /// Each denial takes about 0.6 s (a 0.1 s permit wait plus up to 0.5 s waiting for live
        /// blocks), so 4 denials outlast the 1 s idle limit and its 10% jitter.
        private static final long DENIALS_PAST_IDLE_LIMIT = 4L;

        private int drainedPermits;

        @AfterEach
        void freeBulkhead() {
            final BlockReadBulkhead bulkhead = webserviceBuilder.blockReadBulkhead();
            for (; drainedPermits > 0; drainedPermits--) {
                bulkhead.release();
            }
        }

        @Test
        @DisplayName("A starved catch-up session is not closed by the idle session limit")
        void starvedSessionStaysOpen() {
            final Call starved = starveCatchUp();

            assertThat(starved.replies().ended).isFalse();
        }

        @Test
        @DisplayName("A starved catch-up session keeps its subscribe permit")
        void starvedSessionKeepsPermit() {
            starveCatchUp();

            assertThat(openLive().rejected()).isTrue();
        }

        @Test
        @DisplayName("A starved catch-up session ends with SUCCESS once permits are free")
        void starvedSessionFinishesOncePermitsAreFree() throws ParseException {
            final Call starved = starveCatchUp();
            freeBulkhead();
            awaitEnded(starved);

            assertThat(starved.replies().endStatus()).isEqualTo(SubscribeStreamResponse.Code.SUCCESS);
        }

        @Test
        @DisplayName("A starved catch-up session releases its subscribe permit once it ends")
        void starvedSessionReleasesPermitOnceEnded() {
            final Call starved = starveCatchUp();
            freeBulkhead();
            awaitEnded(starved);

            assertThat(openLive().rejected()).isFalse();
        }

        /// Takes every bulkhead permit, opens a catch-up subscription for blocks 0 to 19 under a
        /// ceiling of 1 and a 1 s idle limit, and waits until it has been denied a permit for longer
        /// than that limit, or has ended.
        private Call starveCatchUp() {
            startThrottled(Map.of(CEILING, ONE, "subscriber.idleSessionTimeoutSeconds", ONE));
            final BlockReadBulkhead bulkhead = webserviceBuilder.blockReadBulkhead();
            while (bulkhead.tryAcquire(BlockReadBulkhead.Method.GET_BLOCK)) {
                drainedPermits++;
            }
            final Call starved = holdAdmitted(HISTORICAL_START, STORED_BLOCKS - 1);
            final long deadline = System.nanoTime() + WAIT_NANOS;
            while (catchUpDenials() < DENIALS_PAST_IDLE_LIMIT
                    && !starved.replies().ended.get()
                    && System.nanoTime() < deadline) {
                parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            }
            // A session that ended early is what the tests check, so only a wait that timed out first
            // invalidates them: then the idle limit may not have passed yet.
            assertThat(starved.replies().ended.get() || catchUpDenials() >= DENIALS_PAST_IDLE_LIMIT)
                    .as("precondition: the session must be denied bulkhead permits for longer than the idle limit")
                    .isTrue();
            return starved;
        }

        private long catchUpDenials() {
            return ((RecordingServiceBuilder) webserviceBuilder)
                    .blockReadBulkheadRequests(BlockReadBulkhead.Method.SUBSCRIBER_CATCH_UP, "rejected");
        }
    }

    @Nested
    @DisplayName("Configuration")
    class ConfigurationTests {
        @Test
        @DisplayName("The default node-wide ceiling, whose permits are never reaped")
        void defaultLimits() {
            startThrottled(Map.of());

            assertThat(subscriber.concurrencyLimits())
                    .containsExactlyEntriesOf(Map.of("subscribeBlockStream", new ConcurrencyLimit(200, 0)));
        }

        @Test
        @DisplayName("Turning throttling off leaves the service without limits")
        void killSwitchRemovesLimits() {
            final SubscriberServicePlugin plugin = new SubscriberServicePlugin();
            start(
                    plugin,
                    plugin.methods().getFirst(),
                    new SimpleInMemoryHistoricalBlockFacility(),
                    Map.of("subscriber.throttleEnabled", "false"));

            assertThat(plugin.concurrencyLimits()).isEmpty();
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

    /// Starts the plugin with the given settings, stores blocks 0 to 19, and wraps the plugin in
    /// the throttle decorator.
    private void startThrottled(final Map<String, String> settings) {
        subscriber = new SubscriberServicePlugin();
        start(subscriber, subscriber.methods().getFirst(), new SimpleInMemoryHistoricalBlockFacility(), settings);
        sendBlocks(0, STORED_BLOCKS);
        throttled = new ThrottledServiceInterface(
                subscriber,
                subscriber.concurrencyLimits(),
                new ThrottleMetrics(MetricRegistry.builder().build()));
    }

    private void sendBlocks(final long first, final long endExclusive) {
        for (long blockNumber = first; blockNumber < endExclusive; blockNumber++) {
            blockMessaging.sendBlockItems(
                    TestBlockBuilder.generateBlockWithNumber(blockNumber).asBlockItems());
        }
    }

    private Call openLive() {
        return open(LIVE, LIVE);
    }

    private Call openHistorical() {
        return open(HISTORICAL_START, LIVE);
    }

    private Call holdLive() {
        return holdAdmitted(LIVE, LIVE);
    }

    /// Opens a call that the test relies on holding a permit, and fails fast if it was rejected:
    /// a rejected call holds nothing, so any later check would pass trivially.
    private Call holdAdmitted(final long start, final long end) {
        final Call call = open(start, end);
        assertThat(call.rejected())
                .as("precondition: the held call must be admitted")
                .isFalse();
        return call;
    }

    /// Opens a call and sends its request. An admitted call returns once its session has started.
    private Call open(final long start, final long end) {
        final Replies replies = new Replies();
        final Pipeline<? super Bytes> requests = throttled.open(method, OPTIONS, replies);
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

        /// @return the status of the last response, the one a session ends with
        private SubscribeStreamResponse.Code endStatus() throws ParseException {
            return SubscribeStreamResponse.PROTOBUF.parse(received.getLast()).status();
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
