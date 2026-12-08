// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.suites.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.hapi.block.stream.BlockItem;
import com.hedera.pbj.grpc.client.helidon.PbjGrpcClient;
import com.hedera.pbj.grpc.client.helidon.PbjGrpcClientConfig;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.helidon.common.tls.Tls;
import io.helidon.webclient.api.WebClient;
import io.helidon.webclient.grpc.GrpcClientProtocolConfig;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;
import org.hiero.block.api.BlockEnd;
import org.hiero.block.api.BlockItemSet;
import org.hiero.block.api.BlockStreamPublishServiceInterface;
import org.hiero.block.api.PublishStreamRequest;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.protoc.BlockStreamSubscribeServiceGrpc;
import org.hiero.block.api.protoc.SubscribeStreamRequest;
import org.hiero.block.api.protoc.SubscribeStreamResponse;
import org.hiero.block.node.app.BlockNodeApp;
import org.hiero.block.node.spi.ServiceLoaderFunction;
import org.hiero.block.node.spi.health.HealthFacility.State;
import org.hiero.block.suites.metrics.MetricsAccessor;
import org.hiero.block.suites.metrics.MetricsAccessor.MetricType;
import org.hiero.block.suites.utils.BlockItemBuilderUtils;
import org.hiero.block.suites.utils.ResponsePipelineUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/// E2E tests for `subscribeBlockStream` admission control on a real [BlockNodeApp]: which
/// subscriptions are refused, and that every way a subscription ends releases its permit.
///
/// Blocks 0 to 2 are published and the historical threshold is 0 blocks, so a subscription from
/// block 0 is historical and a live one, or one from block 2, is not. A held live subscription
/// starts at block 2 with no end: it streams that block, then stays open. The idle session limit is off,
/// so it is never what releases a session. Every call comes from localhost, so all calls share one
/// client budget; the node-wide and rate cases check the rejection reason to tell the limits apart.
@Tag("api")
public class SubscriberThrottleApiTests {
    private static final String BLOCKS_DATA_DIR_PATH = "build/tmp/data";
    private static final String METRICS_PORT = "16010";
    private static final String METRICS_ENDPOINT = "http://localhost:" + METRICS_PORT + "/metrics";
    private static final String OPEN_CONNECTIONS_METRIC = "subscriber_open_connections";
    private static final String IN_FLIGHT_METRIC_LINE = "blocknode_throttle_in_flight{";
    private static final String SUBSCRIBE_SERVICE_LABEL = "service=\"BlockStreamSubscribeService\"";
    private static final Map<String, String> BASE_SETTINGS = Map.of(
            "metrics.exporter.openmetrics.http.enabled", "true",
            "metrics.exporter.openmetrics.http.port", METRICS_PORT,
            "subscriber.completedSessionReapIntervalSeconds", "1",
            "subscriber.idleSessionTimeoutSeconds", "0",
            "throttle.global.historicalThresholdBlocks", "0");
    private static final String LIVE_PER_CLIENT = "throttle.subscribeLive.maxConcurrentPerClient";
    private static final String LIVE_RATE = "throttle.subscribeLive.ratePerSecond";
    private static final String LIVE_BURST = "throttle.subscribeLive.burstTolerance";
    private static final String ONE = "1";
    private static final String HIGH = "100000";
    private static final long PUBLISHED_BLOCKS = 3L;
    private static final long LATEST_BLOCK = PUBLISHED_BLOCKS - 1;
    private static final long UNBOUNDED = -1L;
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(200);
    private static final PbjOptions PBJ_OPTIONS =
            new PbjOptions(Optional.empty(), ServiceInterface.RequestOptions.APPLICATION_GRPC);

    private final String serverPort = System.getenv("SERVER_PORT") == null ? "40840" : System.getenv("SERVER_PORT");
    private final MetricsAccessor metricsAccessor = new MetricsAccessor(METRICS_ENDPOINT);
    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final Map<String, String> settings = new HashMap<>();

    private BlockNodeApp app;
    private ManagedChannel channel;
    private Pipeline<? super PublishStreamRequest> publishStream;
    private ResponsePipelineUtils<PublishStreamResponse> publishResponses;
    private Bytes previousBlockHash;

    @BeforeEach
    void beforeEach() throws IOException {
        final Path dataDir = Paths.get(BLOCKS_DATA_DIR_PATH).toAbsolutePath();
        if (Files.exists(dataDir)) {
            try (Stream<Path> paths = Files.walk(dataDir)) {
                paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
            }
        }
        BlockItemBuilderUtils.provisionTssBootstrap();
    }

    @AfterEach
    void afterEach() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        if (app != null && app.blockNodeState() != State.SHUTTING_DOWN) {
            app.shutdown("SubscriberThrottleApiTests", "API test teardown");
        }
        settings.keySet().forEach(System::clearProperty);
    }

    @Test
    @DisplayName("A second live subscription is refused at the live per-client limit")
    void livePerClientLimitRefusesSecondSubscription() throws Exception {
        startWithBlocks(Map.of(LIVE_PER_CLIENT, ONE));
        holdLive();

        assertThat(subscribe(UNBOUNDED, UNBOUNDED).awaitEnd()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    }

    @Test
    @DisplayName("A historical subscription is admitted while the client is at its live limit")
    void historicalAdmittedAtLiveLimit() throws Exception {
        startWithBlocks(Map.of(LIVE_PER_CLIENT, ONE));
        holdLive();

        assertThat(subscribe(0L, UNBOUNDED).awaitFirstResponseOrEnd()).isNull();
    }

    @Test
    @DisplayName("A live subscription is refused at the node-wide live ceiling")
    void nodeWideLiveCeilingRefuses() throws Exception {
        startWithBlocks(Map.of("throttle.global.subscribeLiveMaxConcurrent", ONE));
        holdLive();
        final Subscription refused = subscribe(UNBOUNDED, UNBOUNDED);
        refused.awaitEnd();

        assertThat(refused.endDescription()).contains("node-wide");
    }

    @Test
    @DisplayName("A fast second live subscription is refused by the rate limit")
    void rateLimitRefuses() throws Exception {
        startWithBlocks(Map.of(LIVE_RATE, ONE, LIVE_BURST, "0"));
        holdLive();
        final Subscription refused = subscribe(UNBOUNDED, UNBOUNDED);
        refused.awaitEnd();

        assertThat(refused.endDescription()).contains("rate limit");
    }

    @Test
    @DisplayName("throttle_in_flight counts a held subscription, so the release checks below are not vacuous")
    void inFlightCountsHeldSubscription() throws Exception {
        startWithBlocks(Map.of());
        holdLive();

        assertThat(subscribeInFlight()).isEqualTo(1L);
    }

    @Test
    @DisplayName("A subscription that completes releases its permit and its session")
    void normalCompletionReleases() throws Exception {
        startWithBlocks(Map.of(LIVE_PER_CLIENT, ONE));
        assertThat(subscribe(LATEST_BLOCK, LATEST_BLOCK).awaitEnd()).isEqualTo(Status.Code.OK);

        assertThat(awaitReleased()).containsExactly(0L, 0L);
    }

    @Test
    @DisplayName("A subscription whose deadline passes releases its permit and its session")
    void deadlineReleases() throws Exception {
        startWithBlocks(Map.of(LIVE_PER_CLIENT, ONE));
        final Subscription live = subscribe(UNBOUNDED, UNBOUNDED, Duration.ofSeconds(2));
        assertThat(live.awaitEnd()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);

        assertThat(awaitReleased()).containsExactly(0L, 0L);
    }

    @Test
    @DisplayName("A cancelled subscription on a closed channel is released at the next block")
    void cancelAndChannelShutdownReleases() throws Exception {
        startWithBlocks(Map.of(LIVE_PER_CLIENT, ONE));
        final Subscription live = holdLive();
        live.cancel();
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        // The cancel may not reach the node (#3825); the send of the next block then fails.
        publishBlock(PUBLISHED_BLOCKS);

        assertThat(awaitReleased()).containsExactly(0L, 0L);
    }

    @Test
    @DisplayName("200 subscriptions in a row leave no permit or session behind")
    void churnReleasesEverything() throws Exception {
        startWithBlocks(Map.of(LIVE_RATE, HIGH, LIVE_BURST, HIGH));
        for (int cycle = 0; cycle < 200; cycle++) {
            assertThat(subscribe(LATEST_BLOCK, LATEST_BLOCK).awaitEnd())
                    .as("cycle %d", cycle)
                    .isEqualTo(Status.Code.OK);
        }

        assertThat(awaitReleased()).containsExactly(0L, 0L);
    }

    @Test
    @Disabled("pbj#977: a cancel of an idle, half-closed call never reaches the node; enable with pbj#1064")
    @DisplayName("A cancelled idle subscription is released without any further block")
    void cancelOnlyReleases() throws Exception {
        startWithBlocks(Map.of(LIVE_PER_CLIENT, ONE));
        final Subscription live = holdLive();
        live.cancel();

        assertThat(awaitReleased()).containsExactly(0L, 0L);
    }

    /// Starts the app with the base settings plus `overrides`, then publishes blocks 0 to 2.
    private void startWithBlocks(final Map<String, String> overrides) throws Exception {
        settings.putAll(BASE_SETTINGS);
        settings.putAll(overrides);
        settings.forEach(System::setProperty);
        app = new BlockNodeApp(new ServiceLoaderFunction(), false);
        app.start();
        assertThat(app.blockNodeState()).isEqualTo(State.RUNNING);
        channel = ManagedChannelBuilder.forAddress("localhost", Integer.parseInt(serverPort))
                .usePlaintext()
                .build();
        openPublishStream();
        for (long blockNumber = 0; blockNumber < PUBLISHED_BLOCKS; blockNumber++) {
            publishBlock(blockNumber);
        }
    }

    /// Opens a live subscription from the latest block with no end, and waits until it streams.
    /// Every test that holds one relies on its permit, so a held call that ended fails here.
    private Subscription holdLive() throws InterruptedException {
        final Subscription held = subscribe(LATEST_BLOCK, UNBOUNDED);
        assertThat(held.awaitFirstResponseOrEnd())
                .as("precondition: the held live subscription must be admitted and streaming")
                .isNull();
        return held;
    }

    private Subscription subscribe(final long start, final long end) {
        return subscribe(start, end, null);
    }

    private Subscription subscribe(final long start, final long end, final Duration deadline) {
        final Subscription subscription = new Subscription();
        BlockStreamSubscribeServiceGrpc.BlockStreamSubscribeServiceStub stub =
                BlockStreamSubscribeServiceGrpc.newStub(channel);
        if (deadline != null) {
            stub = stub.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS);
        }
        stub.subscribeBlockStream(
                SubscribeStreamRequest.newBuilder()
                        .setStartBlockNumber(start)
                        .setEndBlockNumber(end)
                        .build(),
                subscription);
        return subscription;
    }

    /// Waits until the subscribe service holds no permit and no session is open.
    ///
    /// @return the last in-flight count and open connections count read
    private List<Long> awaitReleased() throws IOException, InterruptedException {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        long inFlight = subscribeInFlight();
        long openConnections = metricsAccessor.getMetricValue(OPEN_CONNECTIONS_METRIC, MetricType.GAUGE);
        while ((inFlight != 0 || openConnections != 0) && System.nanoTime() < deadline) {
            LockSupport.parkNanos(POLL_INTERVAL.toNanos());
            inFlight = subscribeInFlight();
            openConnections = metricsAccessor.getMetricValue(OPEN_CONNECTIONS_METRIC, MetricType.GAUGE);
        }
        return List.of(inFlight, openConnections);
    }

    /// @return `throttle_in_flight` summed over every label set of the subscribe service
    private long subscribeInFlight() throws IOException, InterruptedException {
        final String body = httpClient
                .send(
                        HttpRequest.newBuilder(URI.create(METRICS_ENDPOINT)).build(),
                        HttpResponse.BodyHandlers.ofString())
                .body();
        long total = 0;
        for (final String line : body.lines().toList()) {
            if (line.startsWith(IN_FLIGHT_METRIC_LINE) && line.contains(SUBSCRIBE_SERVICE_LABEL)) {
                total += Math.round(Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)));
            }
        }
        return total;
    }

    private void openPublishStream() {
        final Duration timeout = Duration.ofSeconds(30);
        final Tls tls = Tls.builder().enabled(false).build();
        final WebClient webClient = WebClient.builder()
                .baseUri("http://localhost:" + serverPort)
                .tls(tls)
                .protocolConfigs(List.of(GrpcClientProtocolConfig.builder()
                        .abortPollTimeExpired(false)
                        .pollWaitTime(timeout)
                        .build()))
                .connectTimeout(timeout)
                .keepAlive(true)
                .build();
        final PbjGrpcClient publishClient = new PbjGrpcClient(
                webClient, new PbjGrpcClientConfig(timeout, tls, PBJ_OPTIONS.authority(), PBJ_OPTIONS.contentType()));
        publishResponses = new ResponsePipelineUtils<>();
        publishStream = new BlockStreamPublishServiceInterface.BlockStreamPublishServiceClient(
                        publishClient, PBJ_OPTIONS)
                .publishBlockStream(publishResponses);
        previousBlockHash = null;
    }

    /// Publishes one block, chained to the previous one, and waits until the node acknowledges it.
    private void publishBlock(final long blockNumber) throws Exception {
        // Acknowledgements are coalesced: one for block N also covers every block below it.
        final AtomicReference<CountDownLatch> acknowledged = publishResponses.setAndGetOnMatchLatch(
                response -> response.response().kind() == PublishStreamResponse.ResponseOneOfType.ACKNOWLEDGEMENT
                        && response.acknowledgement().blockNumber() >= blockNumber);
        final BlockItem[] items = BlockItemBuilderUtils.createSimpleBlockWithNumber(blockNumber, previousBlockHash);
        publishStream.onNext(PublishStreamRequest.newBuilder()
                .blockItems(BlockItemSet.newBuilder().blockItems(items).build())
                .build());
        publishStream.onNext(PublishStreamRequest.newBuilder()
                .endOfBlock(BlockEnd.newBuilder().blockNumber(blockNumber).build())
                .build());
        previousBlockHash = BlockItemBuilderUtils.computeBlockHash(blockNumber, previousBlockHash);
        assertThat(acknowledged.get().await(WAIT.toSeconds(), TimeUnit.SECONDS))
                .as("block %d acknowledged", blockNumber)
                .isTrue();
    }

    private record PbjOptions(Optional<String> authority, String contentType)
            implements ServiceInterface.RequestOptions {}

    /// One subscription: records its first response and how it ended, and can cancel it.
    private static final class Subscription
            implements ClientResponseObserver<SubscribeStreamRequest, SubscribeStreamResponse> {
        private final CountDownLatch firstResponseOrEnd = new CountDownLatch(1);
        private final CountDownLatch ended = new CountDownLatch(1);
        private final AtomicReference<Status> endStatus = new AtomicReference<>();
        private ClientCallStreamObserver<SubscribeStreamRequest> call;

        @Override
        public void beforeStart(final ClientCallStreamObserver<SubscribeStreamRequest> requestStream) {
            call = requestStream;
        }

        @Override
        public void onNext(final SubscribeStreamResponse response) {
            firstResponseOrEnd.countDown();
        }

        @Override
        public void onError(final Throwable error) {
            endStatus.set(Status.fromThrowable(error));
            firstResponseOrEnd.countDown();
            ended.countDown();
        }

        @Override
        public void onCompleted() {
            endStatus.set(Status.OK);
            firstResponseOrEnd.countDown();
            ended.countDown();
        }

        private void cancel() {
            call.cancel("test cancel", null);
        }

        /// @return the code the call ended with, or null if it is still streaming
        private Status.Code awaitFirstResponseOrEnd() throws InterruptedException {
            assertThat(firstResponseOrEnd.await(WAIT.toSeconds(), TimeUnit.SECONDS))
                    .as("the subscription must stream or end")
                    .isTrue();
            final Status status = endStatus.get();
            return status == null ? null : status.getCode();
        }

        /// @return the code the call ended with
        private Status.Code awaitEnd() throws InterruptedException {
            assertThat(ended.await(WAIT.toSeconds(), TimeUnit.SECONDS))
                    .as("the subscription must end")
                    .isTrue();
            return endStatus.get().getCode();
        }

        private String endDescription() {
            return String.valueOf(endStatus.get().getDescription());
        }
    }
}
