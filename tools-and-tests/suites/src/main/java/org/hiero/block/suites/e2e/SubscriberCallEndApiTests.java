// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.suites.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;
import org.hiero.block.api.protoc.BlockStreamSubscribeServiceGrpc;
import org.hiero.block.api.protoc.SubscribeStreamRequest;
import org.hiero.block.api.protoc.SubscribeStreamResponse;
import org.hiero.block.node.app.BlockNodeApp;
import org.hiero.block.node.spi.ServiceLoaderFunction;
import org.hiero.block.node.spi.health.HealthFacility.State;
import org.hiero.block.suites.metrics.MetricsAccessor;
import org.hiero.block.suites.metrics.MetricsAccessor.MetricType;
import org.hiero.block.suites.utils.BlockItemBuilderUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * E2E tests for subscriber sessions whose gRPC call ends from the client side while the session runs.
 * <p>
 * When a call's deadline passes, PBJ fails the call and drops every later response. These tests verify
 * on a real BlockNodeApp that the node also ends the session serving the call, as reported by the
 * {@code subscriber_open_connections} gauge. The idle session limit is off, so it cannot be what
 * releases the session.
 */
@Tag("api")
public class SubscriberCallEndApiTests {
    private static final String BLOCKS_DATA_DIR_PATH = "build/tmp/data";
    private static final String IDLE_TIMEOUT_PROPERTY = "subscriber.idleSessionTimeoutSeconds";
    private static final String IDLE_TIMEOUT_DISABLED = "0";
    private static final String REAP_INTERVAL_PROPERTY = "subscriber.completedSessionReapIntervalSeconds";
    private static final String REAP_INTERVAL_SECONDS = "1";
    /** The suites' app-test.properties disables the metrics endpoint; these tests read the gauge from it. */
    private static final String METRICS_ENABLED_PROPERTY = "metrics.exporter.openmetrics.http.enabled";

    private static final String METRICS_PORT_PROPERTY = "metrics.exporter.openmetrics.http.port";
    private static final String METRICS_PORT = "16009";
    private static final String OPEN_CONNECTIONS_METRIC = "subscriber_open_connections";
    private static final String METRICS_ENDPOINT = "http://localhost:" + METRICS_PORT + "/metrics";
    /** Long enough to see the session open before the deadline passes. */
    private static final Duration CALL_DEADLINE = Duration.ofSeconds(3);
    /** Covers the call deadline plus the reaper interval, with margin. */
    private static final Duration RELEASE_TIMEOUT = Duration.ofSeconds(30);

    private static final Duration POLL_INTERVAL = Duration.ofMillis(200);
    private static final long UNBOUNDED = -1L;

    private final String serverPort = System.getenv("SERVER_PORT") == null ? "40840" : System.getenv("SERVER_PORT");
    private final MetricsAccessor metricsAccessor = new MetricsAccessor(METRICS_ENDPOINT);

    private BlockNodeApp app;
    private ManagedChannel channel;

    @BeforeEach
    void beforeEach() throws IOException, InterruptedException {
        final Path dataDir = Paths.get(BLOCKS_DATA_DIR_PATH).toAbsolutePath();
        if (Files.exists(dataDir)) {
            try (Stream<Path> paths = Files.walk(dataDir)) {
                paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
            }
        }
        BlockItemBuilderUtils.provisionTssBootstrap();
        System.setProperty(IDLE_TIMEOUT_PROPERTY, IDLE_TIMEOUT_DISABLED);
        System.setProperty(REAP_INTERVAL_PROPERTY, REAP_INTERVAL_SECONDS);
        System.setProperty(METRICS_ENABLED_PROPERTY, "true");
        System.setProperty(METRICS_PORT_PROPERTY, METRICS_PORT);
        app = new BlockNodeApp(new ServiceLoaderFunction(), false);
        app.start();
        assertThat(app.blockNodeState()).isEqualTo(State.RUNNING);
        channel = ManagedChannelBuilder.forAddress("localhost", Integer.parseInt(serverPort))
                .usePlaintext()
                .build();
    }

    @AfterEach
    void afterEach() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        if (app != null && app.blockNodeState() != State.SHUTTING_DOWN) {
            app.shutdown("SubscriberCallEndApiTests", "API test teardown");
        }
        System.clearProperty(IDLE_TIMEOUT_PROPERTY);
        System.clearProperty(REAP_INTERVAL_PROPERTY);
        System.clearProperty(METRICS_ENABLED_PROPERTY);
        System.clearProperty(METRICS_PORT_PROPERTY);
    }

    @Test
    void liveSubscriberIsReleasedWhenItsDeadlinePasses() throws IOException, InterruptedException {
        final EndRecordingObserver subscription = subscribeLive();
        assertThat(awaitOpenConnections(1))
                .as("the session must be open before its deadline passes, otherwise this test proves nothing")
                .isEqualTo(1);
        assertThat(subscription.awaitEnd())
                .as("the call must end by its deadline, otherwise this test proves nothing")
                .isEqualTo(Status.Code.DEADLINE_EXCEEDED);

        assertThat(awaitOpenConnections(0)).isZero();
    }

    private EndRecordingObserver subscribeLive() {
        final SubscribeStreamRequest request = SubscribeStreamRequest.newBuilder()
                .setStartBlockNumber(UNBOUNDED)
                .setEndBlockNumber(UNBOUNDED)
                .build();
        final EndRecordingObserver observer = new EndRecordingObserver();
        BlockStreamSubscribeServiceGrpc.newStub(channel)
                .withDeadlineAfter(CALL_DEADLINE.toMillis(), TimeUnit.MILLISECONDS)
                .subscribeBlockStream(request, observer);
        return observer;
    }

    /**
     * Polls the open connections gauge until it equals the expected value or the release timeout
     * passes, and returns the last value read.
     */
    private long awaitOpenConnections(final long expected) throws IOException, InterruptedException {
        final long deadlineNanos = System.nanoTime() + RELEASE_TIMEOUT.toNanos();
        long openConnections = metricsAccessor.getMetricValue(OPEN_CONNECTIONS_METRIC, MetricType.GAUGE);
        while (openConnections != expected && System.nanoTime() < deadlineNanos) {
            LockSupport.parkNanos(POLL_INTERVAL.toNanos());
            openConnections = metricsAccessor.getMetricValue(OPEN_CONNECTIONS_METRIC, MetricType.GAUGE);
        }
        return openConnections;
    }

    /** Records how the call ended; responses are ignored. */
    private static final class EndRecordingObserver implements StreamObserver<SubscribeStreamResponse> {
        private final CountDownLatch ended = new CountDownLatch(1);
        private volatile Status.Code endStatus;

        @Override
        public void onNext(final SubscribeStreamResponse response) {
            // Only how the call ends is checked.
        }

        @Override
        public void onError(final Throwable error) {
            endStatus = Status.fromThrowable(error).getCode();
            ended.countDown();
        }

        @Override
        public void onCompleted() {
            endStatus = Status.Code.OK;
            ended.countDown();
        }

        /** Waits for the call to end and returns its status code, or null if it did not end in time. */
        private Status.Code awaitEnd() throws InterruptedException {
            return ended.await(RELEASE_TIMEOUT.toSeconds(), TimeUnit.SECONDS) ? endStatus : null;
        }
    }
}
