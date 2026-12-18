// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.suites.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.hapi.block.stream.BlockItem;
import com.hedera.pbj.grpc.client.helidon.PbjGrpcClient;
import com.hedera.pbj.grpc.client.helidon.PbjGrpcClientConfig;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;
import org.hiero.block.api.BlockEnd;
import org.hiero.block.api.BlockItemSet;
import org.hiero.block.api.BlockNodeVersions.PluginVersion;
import org.hiero.block.api.BlockStreamPublishServiceInterface;
import org.hiero.block.api.PublishStreamRequest;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.protoc.BlockAccessServiceGrpc;
import org.hiero.block.api.protoc.BlockRequest;
import org.hiero.block.api.protoc.BlockResponse;
import org.hiero.block.node.app.BlockNodeApp;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.ServiceLoaderFunction;
import org.hiero.block.node.spi.health.HealthFacility.State;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockProviderPlugin;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.suites.utils.BlockItemBuilderUtils;
import org.hiero.block.suites.utils.ResponsePipelineUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/// E2E tests for `getBlock` admission control on a real [BlockNodeApp], with a node-wide ceiling
/// of 1.
///
/// A unary call normally finishes in milliseconds, so the app's real block providers are wrapped
/// in a [GatedBlockProvider]. Once the gate is armed, a read of block 0 waits until the test opens
/// it, which holds that `getBlock` call, and its admission permit, for as long as a test needs.
@Tag("api")
public class BlockAccessThrottleApiTests {
    private static final String BLOCKS_DATA_DIR_PATH = "build/tmp/data";
    private static final String METRICS_PORT = "16011";
    private static final String METRICS_ENDPOINT = "http://localhost:" + METRICS_PORT + "/metrics";
    private static final String IN_FLIGHT_METRIC_LINE = "blocknode_throttle_in_flight{";
    private static final String BLOCK_ACCESS_SERVICE_LABEL = "service=\"BlockAccessService\"";
    private static final Map<String, String> SETTINGS = Map.of(
            "metrics.exporter.openmetrics.http.enabled", "true",
            "metrics.exporter.openmetrics.http.port", METRICS_PORT,
            "throttle.global.getBlockMaxConcurrent", "1");
    private static final long GATED_BLOCK = 0L;
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(200);
    private static final PbjOptions PBJ_OPTIONS =
            new PbjOptions(Optional.empty(), ServiceInterface.RequestOptions.APPLICATION_GRPC);

    private final String serverPort = System.getenv("SERVER_PORT") == null ? "40840" : System.getenv("SERVER_PORT");
    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final Map<String, String> settings = new HashMap<>();
    private final Gate gate = new Gate();

    private BlockNodeApp app;
    private ManagedChannel channel;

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
        gate.open();
        if (channel != null) {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        if (app != null && app.blockNodeState() != State.SHUTTING_DOWN) {
            app.shutdown("BlockAccessThrottleApiTests", "API test teardown");
        }
        settings.keySet().forEach(System::clearProperty);
    }

    @Test
    @DisplayName("A second getBlock is refused at the node-wide ceiling while one is held")
    void secondCallRefusedWhileOneIsHeld() throws Exception {
        startAndHoldOneCall();

        assertThat(getBlock().awaitEnd()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    }

    @Test
    @DisplayName("The refusal names the node-wide limit")
    void refusalNamesNodeWideLimit() throws Exception {
        startAndHoldOneCall();
        final Call refused = getBlock();
        refused.awaitEnd();

        assertThat(refused.endDescription()).contains("node-wide");
    }

    @Test
    @DisplayName("throttle_in_flight counts the held getBlock, so the release check below is not vacuous")
    void inFlightCountsHeldCall() throws Exception {
        startAndHoldOneCall();

        assertThat(getBlockInFlight()).isEqualTo(1L);
    }

    @Test
    @DisplayName("A held getBlock releases its permit when it completes")
    void heldCallReleasesPermitOnCompletion() throws Exception {
        final Call held = startAndHoldOneCall();
        gate.open();
        assertThat(held.awaitEnd())
                .as("precondition: the held call must complete once its read finishes")
                .isEqualTo(Status.Code.OK);

        assertThat(awaitGetBlockInFlight(0L)).isZero();
    }

    /// Starts the app with every block provider gated, publishes block 0, then sends one getBlock
    /// for it and waits until that call is held in the read.
    private Call startAndHoldOneCall() throws Exception {
        settings.putAll(SETTINGS);
        settings.forEach(System::setProperty);
        app = new BlockNodeApp(new GatedProviderLoader(gate), false);
        app.start();
        assertThat(app.blockNodeState()).isEqualTo(State.RUNNING);
        publishBlockZero();
        channel = ManagedChannelBuilder.forAddress("localhost", Integer.parseInt(serverPort))
                .usePlaintext()
                .build();
        gate.arm();
        final Call held = getBlock();
        assertThat(gate.awaitReadHeld())
                .as("precondition: the held getBlock must reach the block read")
                .isTrue();
        return held;
    }

    private Call getBlock() {
        final Call call = new Call();
        BlockAccessServiceGrpc.newStub(channel)
                .getBlock(BlockRequest.newBuilder().setBlockNumber(GATED_BLOCK).build(), call);
        return call;
    }

    /// Polls until `getBlock` holds `expected` permits or the wait passes.
    ///
    /// @return the last in-flight count read
    private long awaitGetBlockInFlight(final long expected) throws IOException, InterruptedException {
        final long deadline = System.nanoTime() + WAIT.toNanos();
        long inFlight = getBlockInFlight();
        while (inFlight != expected && System.nanoTime() < deadline) {
            LockSupport.parkNanos(POLL_INTERVAL.toNanos());
            inFlight = getBlockInFlight();
        }
        return inFlight;
    }

    /// @return `throttle_in_flight` summed over every label set of the block access service
    private long getBlockInFlight() throws IOException, InterruptedException {
        final String body = httpClient
                .send(
                        HttpRequest.newBuilder(URI.create(METRICS_ENDPOINT)).build(),
                        HttpResponse.BodyHandlers.ofString())
                .body();
        long total = 0;
        for (final String line : body.lines().toList()) {
            if (line.startsWith(IN_FLIGHT_METRIC_LINE) && line.contains(BLOCK_ACCESS_SERVICE_LABEL)) {
                total += Math.round(Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)));
            }
        }
        return total;
    }

    /// Publishes block 0 and waits until the node acknowledges it, so it can be read back.
    private void publishBlockZero() throws Exception {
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
        final ResponsePipelineUtils<PublishStreamResponse> responses = new ResponsePipelineUtils<>();
        final Pipeline<? super PublishStreamRequest> publishStream =
                new BlockStreamPublishServiceInterface.BlockStreamPublishServiceClient(publishClient, PBJ_OPTIONS)
                        .publishBlockStream(responses);
        final AtomicReference<CountDownLatch> acknowledged = responses.setAndGetOnMatchLatch(
                response -> response.response().kind() == PublishStreamResponse.ResponseOneOfType.ACKNOWLEDGEMENT
                        && response.acknowledgement().blockNumber() >= GATED_BLOCK);
        final BlockItem[] items = BlockItemBuilderUtils.createSimpleBlockWithNumber(GATED_BLOCK, null);
        publishStream.onNext(PublishStreamRequest.newBuilder()
                .blockItems(BlockItemSet.newBuilder().blockItems(items).build())
                .build());
        publishStream.onNext(PublishStreamRequest.newBuilder()
                .endOfBlock(BlockEnd.newBuilder().blockNumber(GATED_BLOCK).build())
                .build());
        assertThat(acknowledged.get().await(WAIT.toSeconds(), TimeUnit.SECONDS))
                .as("block %d acknowledged", GATED_BLOCK)
                .isTrue();
    }

    private record PbjOptions(Optional<String> authority, String contentType)
            implements ServiceInterface.RequestOptions {}

    /// Holds reads of the gated block between [#arm()] and [#open()]. Reads before arming, such
    /// as the node's own while it stores the block, pass straight through.
    private static final class Gate {
        private final AtomicBoolean armed = new AtomicBoolean(false);
        private final CountDownLatch readHeld = new CountDownLatch(1);
        private final CountDownLatch opened = new CountDownLatch(1);

        private void arm() {
            armed.set(true);
        }

        private void open() {
            opened.countDown();
        }

        /// Called by a provider before it reads a block: waits while the gate holds that block.
        private void passThrough(final long blockNumber) {
            if (armed.get() && blockNumber == GATED_BLOCK) {
                readHeld.countDown();
                try {
                    opened.await(WAIT.toSeconds(), TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        private boolean awaitReadHeld() throws InterruptedException {
            return readHeld.await(WAIT.toSeconds(), TimeUnit.SECONDS);
        }
    }

    /// Loads services as usual, but wraps every block provider in a [GatedBlockProvider].
    private static final class GatedProviderLoader extends ServiceLoaderFunction {
        private final Gate gate;

        private GatedProviderLoader(final Gate gate) {
            this.gate = gate;
        }

        @Override
        public <C> Stream<? extends C> loadServices(final Class<C> serviceClass) {
            if (serviceClass != BlockProviderPlugin.class) {
                return super.loadServices(serviceClass);
            }
            final List<C> gatedProviders = new ArrayList<>();
            for (final C provider : super.loadServices(serviceClass).toList()) {
                gatedProviders.add(serviceClass.cast(new GatedBlockProvider((BlockProviderPlugin) provider, gate)));
            }
            return gatedProviders.stream();
        }
    }

    /// A real block provider whose reads pass through a [Gate] first.
    private static final class GatedBlockProvider implements BlockProviderPlugin {
        private final BlockProviderPlugin delegate;
        private final Gate gate;

        private GatedBlockProvider(final BlockProviderPlugin delegate, final Gate gate) {
            this.delegate = delegate;
            this.gate = gate;
        }

        @Override
        public BlockAccessor block(final long blockNumber) {
            gate.passThrough(blockNumber);
            return delegate.block(blockNumber);
        }

        @Override
        public int defaultPriority() {
            return delegate.defaultPriority();
        }

        @Override
        public BlockRangeSet availableBlocks() {
            return delegate.availableBlocks();
        }

        @Override
        public String name() {
            return delegate.name();
        }

        @Override
        public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
            delegate.init(context, serviceBuilder);
        }

        @Override
        public void start() {
            delegate.start();
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public PluginVersion version() {
            return delegate.version();
        }
    }

    /// One getBlock call: records how it ended.
    private static final class Call implements StreamObserver<BlockResponse> {
        private final CountDownLatch ended = new CountDownLatch(1);
        private final AtomicReference<Status> endStatus = new AtomicReference<>();

        @Override
        public void onNext(final BlockResponse response) {
            // Only how the call ends is checked.
        }

        @Override
        public void onError(final Throwable error) {
            endStatus.set(Status.fromThrowable(error));
            ended.countDown();
        }

        @Override
        public void onCompleted() {
            endStatus.set(Status.OK);
            ended.countDown();
        }

        /// @return the code the call ended with
        private Status.Code awaitEnd() throws InterruptedException {
            assertThat(ended.await(WAIT.toSeconds(), TimeUnit.SECONDS))
                    .as("the call must end")
                    .isTrue();
            return endStatus.get().getCode();
        }

        private String endDescription() {
            return String.valueOf(endStatus.get().getDescription());
        }
    }
}
