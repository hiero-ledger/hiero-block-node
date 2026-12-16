// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.GrpcStatus;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Verifies node-wide admission per method and that the concurrency permit is released via the
/// *outgoing* `responses` pipeline passed into [ServiceInterface#open], not the pipeline `open()`
/// returns. The fake delegate's returned pipeline is never wired to anything, mimicking a real
/// server-streaming call, to prove the decorator doesn't depend on it.
class ThrottledServiceInterfaceTest {

    private static final ServiceInterface.Method ONLY_METHOD = () -> "onlyMethod";
    private static final ServiceInterface.Method OTHER_METHOD = () -> "otherMethod";

    private RecordingService recordingService;
    private MetricRegistry metricRegistry;
    private ThrottleMetrics throttleMetrics;

    @BeforeEach
    void setUp() {
        recordingService = new RecordingService();
        metricRegistry = MetricRegistry.builder()
                .setMetricsExporter(new NoOpMetricsExporter())
                .build();
        throttleMetrics = new ThrottleMetrics(metricRegistry);
    }

    @Test
    @DisplayName("An admitted call is passed through to the delegate")
    void admittedCallReachesDelegate() {
        final ThrottledServiceInterface throttled = throttledWith(5);
        final CapturingPipeline replies = new CapturingPipeline();

        throttled.open(ONLY_METHOD, OPTIONS, replies);

        assertEquals(1, recordingService.openCalls);
        assertTrue(replies.errors.isEmpty());
    }

    @Test
    @DisplayName("A call over the node-wide ceiling is answered RESOURCE_EXHAUSTED and never reaches the delegate")
    void callOverCeilingIsRejectedWithResourceExhausted() {
        final ThrottledServiceInterface throttled = throttledWith(1);
        final CapturingPipeline firstCallReplies = new CapturingPipeline();
        final CapturingPipeline secondCallReplies = new CapturingPipeline();

        throttled.open(ONLY_METHOD, OPTIONS, firstCallReplies); // holds the one permit
        throttled.open(ONLY_METHOD, OPTIONS, secondCallReplies); // should be rejected

        assertEquals(1, recordingService.openCalls, "the rejected call must never reach the delegate");
        assertTrue(firstCallReplies.errors.isEmpty());
        assertEquals(1, secondCallReplies.errors.size());
        assertInstanceOf(GrpcException.class, secondCallReplies.errors.getFirst());
        assertEquals(GrpcStatus.RESOURCE_EXHAUSTED, ((GrpcException) secondCallReplies.errors.getFirst()).status());
    }

    @Test
    @DisplayName("Completing the outgoing responses pipeline releases the permit; completing the delegate's "
            + "unrelated returned pipeline does not")
    void permitReleaseAttachesToOutgoingPipelineNotTheReturnValue() {
        final ThrottledServiceInterface throttled = throttledWith(1);
        final CapturingPipeline firstCallReplies = new CapturingPipeline();

        final Pipeline<? super Bytes> returnedFromOpen = throttled.open(ONLY_METHOD, OPTIONS, firstCallReplies);

        // Simulates a server-streaming call where the returned pipeline completes while the call is
        // still in flight (e.g. the client half-closing). Must NOT release the permit.
        returnedFromOpen.onComplete();
        final CapturingPipeline stillBlockedReplies = new CapturingPipeline();
        throttled.open(ONLY_METHOD, OPTIONS, stillBlockedReplies);
        assertEquals(
                1, stillBlockedReplies.errors.size(), "the returned pipeline completing must not release the permit");

        // The outgoing responses pipeline is the correct completion signal and must release the permit.
        recordingService.capturedReplies.onComplete();
        final CapturingPipeline nowAdmittedReplies = new CapturingPipeline();
        throttled.open(ONLY_METHOD, OPTIONS, nowAdmittedReplies);
        assertTrue(nowAdmittedReplies.errors.isEmpty(), "completing the outgoing pipeline must release the permit");
        assertEquals(2, recordingService.openCalls, "only the two admitted calls should reach the delegate");
    }

    @Test
    @DisplayName("An error on the outgoing responses pipeline releases the permit exactly once")
    void errorOnOutgoingPipelineReleasesPermitOnce() {
        final ThrottledServiceInterface throttled = throttledWith(2);
        throttled.open(ONLY_METHOD, OPTIONS, new CapturingPipeline());
        final Pipeline<? super Bytes> firstCallReplies = recordingService.capturedReplies;
        throttled.open(ONLY_METHOD, OPTIONS, new CapturingPipeline()); // both permits now held

        // A duplicate completion signal follows to prove the release is idempotent: releasing twice
        // would free the second call's permit too and admit two more calls instead of one.
        firstCallReplies.onError(new RuntimeException("simulated cancellation"));
        firstCallReplies.onComplete();

        final CapturingPipeline admittedReplies = new CapturingPipeline();
        throttled.open(ONLY_METHOD, OPTIONS, admittedReplies);
        final CapturingPipeline rejectedReplies = new CapturingPipeline();
        throttled.open(ONLY_METHOD, OPTIONS, rejectedReplies);
        assertTrue(admittedReplies.errors.isEmpty(), "the permit must be released after the error");
        assertEquals(1, rejectedReplies.errors.size(), "the duplicate signal must not release a second permit");
    }

    @Test
    @DisplayName("Concurrent admissions never collectively overshoot the node-wide ceiling")
    void concurrentAdmissionsNeverExceedCeiling() throws InterruptedException, BrokenBarrierException {
        // Regression test for a non-atomic check-then-increment race on the ceiling. Repeated over
        // several rounds, each with its own fresh gate; a CyclicBarrier releases every worker
        // simultaneously right before its one racy call to maximize real contention.
        final int ceiling = 5;
        final int callerCount = 200;
        final int rounds = 10;

        for (int round = 0; round < rounds; round++) {
            // Fresh registry per round: reusing one would throw registering the same metric twice.
            final MetricRegistry roundMetricRegistry = MetricRegistry.builder()
                    .setMetricsExporter(new NoOpMetricsExporter())
                    .build();
            final ThrottledServiceInterface throttled = new ThrottledServiceInterface(
                    recordingService,
                    Map.of(ONLY_METHOD.name(), new ConcurrencyLimit(ceiling, 0)),
                    new ThrottleMetrics(roundMetricRegistry));
            final CyclicBarrier barrier = new CyclicBarrier(callerCount);
            final CountDownLatch doneLatch = new CountDownLatch(callerCount);
            final AtomicInteger admittedCount = new AtomicInteger();
            final ExecutorService executor = Executors.newFixedThreadPool(callerCount);
            try {
                for (int i = 0; i < callerCount; i++) {
                    executor.submit(() -> {
                        final CapturingPipeline replies = new CapturingPipeline();
                        try {
                            barrier.await(10, TimeUnit.SECONDS);
                            throttled.open(ONLY_METHOD, OPTIONS, replies);
                            if (replies.errors.isEmpty()) {
                                admittedCount.incrementAndGet();
                            }
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } catch (final BrokenBarrierException | TimeoutException e) {
                            throw new IllegalStateException(e);
                        } finally {
                            doneLatch.countDown();
                        }
                    });
                }
                assertTrue(
                        doneLatch.await(10, TimeUnit.SECONDS),
                        "all concurrent callers should finish within the timeout");
            } finally {
                executor.shutdownNow();
            }

            // No permit is ever released, so exactly `ceiling` of `callerCount` attempts must succeed.
            assertEquals(
                    ceiling,
                    admittedCount.get(),
                    "round " + round + ": exactly " + ceiling + " of " + callerCount
                            + " concurrent calls should be admitted, no more");
        }
    }

    @Test
    @DisplayName("A delegate open() that throws releases the permit and rethrows the delegate's exception")
    void throwingDelegateOpenReleasesPermit() {
        // A ceiling of 1, so a leaked permit would reject the follow-up call.
        final ThrottledServiceInterface throttled = throttledWith(1);
        final GrpcException failure = new GrpcException(GrpcStatus.INVALID_ARGUMENT, "simulated");
        recordingService.failNextOpen = failure;

        final GrpcException thrown =
                assertThrows(GrpcException.class, () -> throttled.open(ONLY_METHOD, OPTIONS, new CapturingPipeline()));
        final CapturingPipeline nextCallReplies = new CapturingPipeline();
        throttled.open(ONLY_METHOD, OPTIONS, nextCallReplies);

        assertEquals(failure, thrown, "the delegate's exception must be rethrown unchanged");
        assertTrue(nextCallReplies.errors.isEmpty(), "the permit taken by the failed open() must have been released");
    }

    @Test
    @DisplayName("Each method has its own node-wide ceiling, not one shared across the service")
    void eachMethodHasItsOwnCeiling() {
        final ThrottledServiceInterface throttled = new ThrottledServiceInterface(
                recordingService,
                Map.of(ONLY_METHOD.name(), new ConcurrencyLimit(1, 0), OTHER_METHOD.name(), new ConcurrencyLimit(1, 0)),
                throttleMetrics);

        throttled.open(ONLY_METHOD, OPTIONS, new CapturingPipeline()); // fills ONLY_METHOD's ceiling
        final CapturingPipeline otherMethodReplies = new CapturingPipeline();
        throttled.open(OTHER_METHOD, OPTIONS, otherMethodReplies);
        final CapturingPipeline sameMethodReplies = new CapturingPipeline();
        throttled.open(ONLY_METHOD, OPTIONS, sameMethodReplies);

        assertTrue(
                otherMethodReplies.errors.isEmpty(),
                "a sibling method's node-wide ceiling must be independent of this method's");
        assertEquals(1, sameMethodReplies.errors.size(), "the full method's own ceiling must still reject");
    }

    @Test
    @DisplayName("A method with no limit is passed through unthrottled")
    void methodWithNoLimitIsPassedThrough() {
        final ThrottledServiceInterface throttled = new ThrottledServiceInterface(
                recordingService, Map.of(ONLY_METHOD.name(), new ConcurrencyLimit(1, 0)), throttleMetrics);
        throttled.open(OTHER_METHOD, OPTIONS, new CapturingPipeline());
        final CapturingPipeline replies = new CapturingPipeline();

        throttled.open(OTHER_METHOD, OPTIONS, replies);

        assertEquals(2, recordingService.openCalls);
        assertTrue(replies.errors.isEmpty());
    }

    @Test
    @DisplayName("Reaping across methods releases only the permits past their own method's hold limit")
    void reapsOnlyExpiredPermitsAcrossMethods() {
        final ThrottledServiceInterface throttled = new ThrottledServiceInterface(
                recordingService,
                Map.of(
                        ONLY_METHOD.name(),
                        new ConcurrencyLimit(5, 60),
                        OTHER_METHOD.name(),
                        new ConcurrencyLimit(5, 10)),
                throttleMetrics);
        throttled.open(ONLY_METHOD, OPTIONS, new CapturingPipeline());
        throttled.open(OTHER_METHOD, OPTIONS, new CapturingPipeline());
        final long later = System.nanoTime() + Duration.ofSeconds(11).toNanos();

        assertEquals(1, throttled.reapExpiredPermits(later), "only the method with the 10 s limit has expired");
    }

    @Test
    @DisplayName("smallestPermitHoldSeconds reports the smallest non-zero hold limit across methods")
    void reportsSmallestNonZeroHoldLimit() {
        final ThrottledServiceInterface throttled = new ThrottledServiceInterface(
                recordingService,
                Map.of(
                        ONLY_METHOD.name(),
                        new ConcurrencyLimit(5, 60),
                        OTHER_METHOD.name(),
                        new ConcurrencyLimit(5, 10)),
                throttleMetrics);

        assertEquals(10, throttled.smallestPermitHoldSeconds());
    }

    @Test
    @DisplayName("smallestPermitHoldSeconds is 0 for a service whose methods never reap")
    void reportsZeroHoldLimitWhenNoMethodReaps() {
        final ThrottledServiceInterface throttled = new ThrottledServiceInterface(
                recordingService, Map.of(ONLY_METHOD.name(), new ConcurrencyLimit(5, 0)), throttleMetrics);

        assertEquals(0, throttled.smallestPermitHoldSeconds());
    }

    private ThrottledServiceInterface throttledWith(final int maxConcurrent) {
        return new ThrottledServiceInterface(
                recordingService, Map.of(ONLY_METHOD.name(), new ConcurrencyLimit(maxConcurrent, 0)), throttleMetrics);
    }

    /// The decorator ignores request options; any value satisfies `open()`'s signature.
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

    /// A fake delegate that records every `open()` call and returns a fresh pipeline never wired to
    /// anything else, mirroring a real server-streaming call (see [ThrottledServiceInterface]).
    private static final class RecordingService implements ServiceInterface {
        private int openCalls;
        private Pipeline<? super Bytes> capturedReplies;
        /// When set, the next `open()` throws this instead of returning, then clears it.
        private RuntimeException failNextOpen;

        @Override
        public String serviceName() {
            return "RecordingService";
        }

        @Override
        public String fullName() {
            return "test.RecordingService";
        }

        @Override
        public List<Method> methods() {
            return List.of(ONLY_METHOD, OTHER_METHOD);
        }

        @Override
        public Pipeline<? super Bytes> open(
                final Method method, final RequestOptions options, final Pipeline<? super Bytes> replies) {
            openCalls++;
            this.capturedReplies = replies;
            if (failNextOpen != null) {
                final RuntimeException failure = failNextOpen;
                failNextOpen = null;
                throw failure;
            }
            return new InertPipeline();
        }
    }

    /// A pipeline that does nothing and whose completion is deliberately never observed by
    /// anything, standing in for the return value of a real server-streaming call's `open()`.
    private static final class InertPipeline implements Pipeline<Bytes> {
        @Override
        public void onSubscribe(final Flow.Subscription subscription) {}

        @Override
        public void onNext(final Bytes item) {}

        @Override
        public void onError(final Throwable throwable) {}

        @Override
        public void onComplete() {}
    }

    /// Captures every error signaled to this pipeline, for assertions.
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

    /// A no-op metrics exporter so tests don't need a real metrics backend.
    private static final class NoOpMetricsExporter implements org.hiero.metrics.core.MetricsExporter {
        @Override
        public void setSnapshotSupplier(
                final java.util.function.Supplier<org.hiero.metrics.core.MetricRegistrySnapshot> supplier) {}

        @Override
        public void close() {}
    }
}
