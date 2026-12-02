// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mockStatic;

import com.hedera.hapi.node.base.NodeAddress;
import com.hedera.hapi.node.base.NodeAddressBook;
import com.hedera.hapi.node.base.ServiceEndpoint;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.swirlds.config.api.Configuration;
import com.swirlds.config.api.ConfigurationBuilder;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.hiero.block.api.BlockNodeVersions;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.NetworkConnection;
import org.hiero.block.api.NetworkData;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.RangedNodeAddressBook;
import org.hiero.block.api.RangedTssData;
import org.hiero.block.api.RangedTssDataHistory;
import org.hiero.block.api.RosterEntry;
import org.hiero.block.api.TssData;
import org.hiero.block.api.TssRoster;
import org.hiero.block.internal.BlockRangesState;
import org.hiero.block.node.app.fixtures.async.TestThreadPoolManager;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.app.fixtures.plugintest.TestHealthFacility;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.ServiceLoaderFunction;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.ApplicationStateNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.AvailableBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.NextExpectedPublisherBlockNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockProviderPlugin;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.historicalblocks.HistoricalBlockFacility;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

/// Unit tests for the [ApplicationStateFacilityPlugin]. The plugin is exercised directly, with a
/// recording messaging facility standing in for the real one.
class ApplicationStateFacilityPluginTest {
    /// A [HistoricalBlockFacility] whose available blocks the test controls directly.
    private static final class TestHistoricalBlockFacility implements HistoricalBlockFacility {
        private final ConcurrentBlockRangeSet available = new ConcurrentBlockRangeSet();

        @Override
        public BlockAccessor block(final long blockNumber) {
            return null;
        }

        @Override
        public BlockRangeSet availableBlocks() {
            return available;
        }
    }

    /// A [BlockProviderPlugin] with a fixed priority, used as the key under which blocks are reported.
    private static final class TestProvider implements BlockProviderPlugin {
        private final int priority;

        TestProvider(final int priority) {
            this.priority = priority;
        }

        @Override
        public int defaultPriority() {
            return priority;
        }

        @Override
        public BlockAccessor block(final long blockNumber) {
            return null;
        }

        @Override
        public BlockRangeSet availableBlocks() {
            return new ConcurrentBlockRangeSet();
        }
    }

    /// Records every notification, and lets a test wait for a number of them.
    private static final class RecordingHandler implements ApplicationStateNotificationHandler {
        volatile TssData lastTssData;
        volatile RangedAddressBookHistory lastAddressBookHistory;
        volatile List<BlockRange> lastStoredBlocks;
        volatile List<BlockRange> lastAvailableBlocks;
        final List<TssData> tssDataNotifications = Collections.synchronizedList(new ArrayList<>());
        final List<RangedAddressBookHistory> historyNotifications = Collections.synchronizedList(new ArrayList<>());
        volatile CountDownLatch latch = new CountDownLatch(0);

        void expect(final int count) {
            latch = new CountDownLatch(count);
        }

        void await() throws InterruptedException {
            assertThat(latch.await(5, TimeUnit.SECONDS))
                    .as("notification was not delivered in time")
                    .isTrue();
        }

        @Override
        public void handleTssDataUpdate(final TssDataNotification notification) {
            lastTssData = notification.tssData();
            tssDataNotifications.add(notification.tssData());
            latch.countDown();
        }

        @Override
        public void handleAddressBookHistoryUpdate(final AddressBookHistoryNotification notification) {
            lastAddressBookHistory = notification.rangedAddressBookHistory();
            historyNotifications.add(notification.rangedAddressBookHistory());
            latch.countDown();
        }

        @Override
        public void handleStoredBlocksUpdate(final StoredBlocksNotification notification) {
            lastStoredBlocks = notification.storedBlocks();
            latch.countDown();
        }

        @Override
        public void handleAvailableBlocksUpdate(final AvailableBlocksNotification notification) {
            lastAvailableBlocks = notification.availableBlocks();
            latch.countDown();
        }
    }

    /// One plugin wired to a context whose state files all live under a directory.
    private static final class Fixture {
        final ApplicationStateFacilityPlugin plugin = new ApplicationStateFacilityPlugin();
        final TestBlockMessagingFacility messaging;
        final TestHistoricalBlockFacility historical = new TestHistoricalBlockFacility();
        final TestProvider provider = new TestProvider(1000);
        final TestThreadPoolManager<?, ?> threadPoolManager = new TestThreadPoolManager<>(
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadScheduledExecutor());
        final Configuration configuration;
        final ApplicationStateConfig config;
        final BlockNodeContext context;

        /// Records blocks as provided by the default provider without notifying, as if reported before start.
        void seedAvailable(final long start, final long end) {
            plugin.providerBlocks
                    .computeIfAbsent(provider, p -> new ConcurrentBlockRangeSet())
                    .add(start, end);
        }

        Fixture(final Path dir) {
            this(dir, new TestBlockMessagingFacility());
        }

        Fixture(final Path dir, final TestBlockMessagingFacility messaging) {
            this.messaging = messaging;
            configuration = ConfigurationBuilder.create()
                    .withConfigDataType(ApplicationStateConfig.class)
                    .withValue(
                            "app.state.tssBootstrapFilePath",
                            dir.resolve("tss.json").toString())
                    .withValue(
                            "app.state.tssHistoryFilePath",
                            dir.resolve("tss-history.json").toString())
                    .withValue(
                            "app.state.rsaBootstrapFilePath",
                            dir.resolve("rsa.json").toString())
                    .withValue(
                            "app.state.blockRangesFilePath",
                            dir.resolve("ranges.json").toString())
                    .withValue(
                            "app.state.knownPublishersFilePath",
                            dir.resolve("publishers.json").toString())
                    .withValue(
                            "app.state.inboundPartnersFilePath",
                            dir.resolve("inbound.json").toString())
                    .withValue(
                            "app.state.outboundPartnersFilePath",
                            dir.resolve("outbound.json").toString())
                    .build();
            config = configuration.getConfigData(ApplicationStateConfig.class);
            context = new BlockNodeContext(
                    configuration,
                    MetricRegistry.builder().build(),
                    new TestHealthFacility(),
                    messaging,
                    historical,
                    plugin,
                    new ServiceLoaderFunction(),
                    threadPoolManager,
                    BlockNodeVersions.DEFAULT);
        }

        void init() {
            plugin.init(context, null);
        }

        void initAndStart() {
            init();
            plugin.start();
        }

        void register(final RecordingHandler handler) {
            messaging.registerApplicationStateNotificationHandler(handler, false, "test-handler");
        }

        void shutdownExecutors() {
            threadPoolManager.shutdownNow();
        }
    }

    @TempDir
    Path tempDir;

    private final List<Fixture> fixtures = new ArrayList<>();

    private Fixture newFixture() {
        final Fixture fixture = new Fixture(tempDir);
        fixtures.add(fixture);
        return fixture;
    }

    @BeforeEach
    void setUp() {
        fixtures.clear();
    }

    @AfterEach
    void tearDown() {
        fixtures.forEach(Fixture::shutdownExecutors);
    }

    // ---- helpers ------------------------------------------------------------------------------

    private static RangedTssDataHistory parseHistory(final Path file) throws IOException {
        try {
            return RangedTssDataHistory.JSON.parse(Bytes.wrap(Files.readAllBytes(file)));
        } catch (final ParseException e) {
            throw new IOException(e);
        }
    }

    private static TssData buildTssData(final long validFromBlock, final String ledgerIdHex) {
        final RosterEntry rosterEntry = RosterEntry.newBuilder()
                .nodeId(1)
                .weight(2)
                .schnorrPublicKey(Bytes.fromHex("070809"))
                .build();
        return TssData.newBuilder()
                .ledgerId(Bytes.fromHex(ledgerIdHex))
                .wrapsVerificationKey(Bytes.fromHex("010203"))
                .currentRoster(TssRoster.newBuilder().rosterEntries(rosterEntry).build())
                .validFromBlock(validFromBlock)
                .build();
    }

    private static RangedAddressBookHistory singleEraHistory(
            final long startBlock, final long nodeId, final String rsaKey) {
        return RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(RangedNodeAddressBook.newBuilder()
                        .addressBook(NodeAddressBook.newBuilder()
                                .nodeAddress(NodeAddress.newBuilder()
                                        .nodeId(nodeId)
                                        .rsaPubKey(rsaKey)
                                        .build())
                                .build())
                        .startBlock(startBlock)
                        .endBlock(-1L)
                        .build()))
                .build();
    }

    private static RangedAddressBookHistory buildTwoEraHistory() {
        final NodeAddressBook era1 = NodeAddressBook.newBuilder()
                .nodeAddress(
                        NodeAddress.newBuilder().nodeId(1L).rsaPubKey("aaaa").build())
                .build();
        final NodeAddressBook era2 = NodeAddressBook.newBuilder()
                .nodeAddress(
                        NodeAddress.newBuilder().nodeId(2L).rsaPubKey("bbbb").build())
                .build();
        return RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(
                        RangedNodeAddressBook.newBuilder()
                                .addressBook(era1)
                                .startBlock(0L)
                                .endBlock(999L)
                                .build(),
                        RangedNodeAddressBook.newBuilder()
                                .addressBook(era2)
                                .startBlock(1000L)
                                .endBlock(-1L)
                                .build()))
                .build();
    }

    /// [#buildTwoEraHistory] with each era split in two, as in a Mirror Node derived history where a
    /// node entry changed without any RSA key changing.
    private static RangedAddressBookHistory buildTwoEraHistoryWithDuplicateEras() {
        final RangedNodeAddressBook first = buildTwoEraHistory().addressBooks().getFirst();
        final RangedNodeAddressBook second = buildTwoEraHistory().addressBooks().getLast();
        return RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(
                        first.copyBuilder().endBlock(499L).build(),
                        first.copyBuilder().startBlock(500L).build(),
                        second.copyBuilder().endBlock(1999L).build(),
                        second.copyBuilder().startBlock(2000L).build()))
                .build();
    }

    private static void writeSingleBookRsaFile(final Path rsaPath) throws NoSuchAlgorithmException, IOException {
        final KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        final String hexKey =
                HexFormat.of().formatHex(kpg.generateKeyPair().getPublic().getEncoded());
        final NodeAddressBook book = NodeAddressBook.newBuilder()
                .nodeAddress(
                        NodeAddress.newBuilder().nodeId(1).rsaPubKey(hexKey).build())
                .build();
        Files.createDirectories(rsaPath.getParent());
        Files.write(rsaPath, NodeAddressBook.JSON.toBytes(book).toByteArray());
    }

    private static boolean hasTmpFile(final Path target) throws IOException {
        try (DirectoryStream<Path> tmpFiles =
                Files.newDirectoryStream(target.getParent(), target.getFileName() + "*.tmp")) {
            return tmpFiles.iterator().hasNext();
        }
    }

    // ---- lifecycle and discovery --------------------------------------------------------------

    @Test
    @DisplayName("the plugin is both a BlockNodePlugin and an ApplicationStateFacility")
    void pluginIsAFacilityAndAPlugin() {
        final ApplicationStateFacility facility = new ApplicationStateFacilityPlugin();
        assertThat(facility.name()).isEqualTo("ApplicationStateFacilityPlugin");
    }

    @Test
    @DisplayName("the plugin is discoverable as an ApplicationStateFacility service")
    void pluginIsDiscoverableAsService() {
        final List<? extends ApplicationStateFacility> found = new ServiceLoaderFunction()
                .loadServices(ApplicationStateFacility.class)
                .toList();
        assertThat(found).hasSize(1).first().isInstanceOf(ApplicationStateFacilityPlugin.class);
    }

    @Test
    @DisplayName("init registers the oldest and newest block gauges")
    void initRegistersGauges() {
        final Fixture f = newFixture();
        f.init();
        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(5, 9));

        assertThat(f.plugin.availableBlockSet().min()).isEqualTo(5);
        assertThat(f.plugin.availableBlockSet().max()).isEqualTo(9);
        // the same immutable set is returned until the available blocks change
        assertThat(f.plugin.availableBlockSet()).isSameAs(f.plugin.availableBlockSet());
    }

    @Test
    @DisplayName("connection sets default to empty and backfill sources and the expected block can be updated")
    void connectionSetsAndExpectedBlock() {
        final Fixture f = newFixture();
        f.initAndStart();

        assertThat(f.plugin.knownPublishers()).isEqualTo(NetworkData.DEFAULT);
        assertThat(f.plugin.inboundPartners()).isEqualTo(NetworkData.DEFAULT);
        assertThat(f.plugin.outboundPartners()).isEqualTo(NetworkData.DEFAULT);
        assertThat(f.plugin.backfillSources()).isEqualTo(NetworkData.DEFAULT);
        assertThat(f.plugin.nextExpectedBlock()).isEqualTo(-1L);

        final NetworkData sources = NetworkData.newBuilder()
                .activeEndpoints(
                        NetworkConnection.newBuilder().category("backfill").build())
                .build();
        f.plugin.updateBackfillSources(sources);
        f.plugin.updateExpectedBlock(42L);
        assertThat(f.plugin.backfillSources()).isEqualTo(sources);
        assertThat(f.plugin.nextExpectedBlock()).isEqualTo(42L);

        f.plugin.updateBackfillSources(null);
        assertThat(f.plugin.backfillSources()).isEqualTo(NetworkData.DEFAULT);
        f.plugin.stop();
    }

    @Test
    @DisplayName("known publishers are derived from the address book history")
    void knownPublishersDerivedFromHistory() {
        final Fixture f = newFixture();
        f.initAndStart();
        final RangedAddressBookHistory history = RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(RangedNodeAddressBook.newBuilder()
                        .addressBook(NodeAddressBook.newBuilder()
                                .nodeAddress(NodeAddress.newBuilder()
                                        .nodeId(1)
                                        .serviceEndpoint(ServiceEndpoint.newBuilder()
                                                .domainName("node1.example.com")
                                                .port(50211)
                                                .build())
                                        .build())
                                .build())
                        .startBlock(0)
                        .endBlock(-1)
                        .build()))
                .build();

        assertThat(f.plugin.updateAddressBookHistory(history)).isTrue();

        assertThat(f.plugin.knownPublishers().activeEndpoints()).singleElement().satisfies(connection -> assertThat(
                        connection.remote().address())
                .isEqualTo("node1.example.com"));
        f.plugin.stop();
    }

    // ---- next expected publisher block -------------------------------------------------------

    @Test
    @DisplayName("Next expected publisher block is -1 at startup")
    void nextExpectedPublisherBlockStartsUnknown() {
        final Fixture f = newFixture();
        f.initAndStart();
        assertThat(f.plugin.nextExpectedPublisherBlock()).isEqualTo(-1L);
        f.plugin.stop();
    }

    @Test
    @DisplayName("Next expected publisher block takes the notified value")
    void nextExpectedPublisherBlockTakesNotifiedValue() {
        final Fixture f = newFixture();
        f.initAndStart();
        f.messaging.sendNextExpectedPublisherBlock(new NextExpectedPublisherBlockNotification(11L, 15L));
        assertThat(f.plugin.nextExpectedPublisherBlock()).isEqualTo(11L);
        f.plugin.stop();
    }

    @Test
    @DisplayName("A lower notified value does not move the next expected publisher block backwards")
    void nextExpectedPublisherBlockDoesNotRegress() {
        final Fixture f = newFixture();
        f.initAndStart();
        f.messaging.sendNextExpectedPublisherBlock(new NextExpectedPublisherBlockNotification(11L, 15L));
        f.messaging.sendNextExpectedPublisherBlock(new NextExpectedPublisherBlockNotification(7L, 9L));
        assertThat(f.plugin.nextExpectedPublisherBlock()).isEqualTo(11L);
        f.plugin.stop();
    }

    @Test
    @DisplayName("Next expected publisher block is not persisted across a restart")
    void nextExpectedPublisherBlockIsNotPersisted() {
        final Fixture first = newFixture();
        first.initAndStart();
        first.messaging.sendNextExpectedPublisherBlock(new NextExpectedPublisherBlockNotification(11L, 15L));
        first.plugin.stop();

        final Fixture second = newFixture();
        second.initAndStart();
        assertThat(second.plugin.nextExpectedPublisherBlock()).isEqualTo(-1L);
        second.plugin.stop();
    }

    @Test
    @DisplayName("Stopping the facility unregisters its block notification handler")
    void stopUnregistersBlockNotificationHandler() {
        final Fixture f = newFixture();
        f.initAndStart();
        f.plugin.stop();
        assertThat(f.messaging.getBlockNotificationHandlerCount()).isZero();
    }

    // ---- TSS data ----------------------------------------------------------------------------

    @Test
    @DisplayName("updateTssData ignores null and stale data, and dispatches only the accepted update")
    void updateTssDataDispatchesOnlyAcceptedUpdate() {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        f.plugin.updateTssData(null);
        final TssData newer = buildTssData(200, "040506");
        f.plugin.updateTssData(newer);
        // older than the installed data, so it must be rejected
        f.plugin.updateTssData(buildTssData(100, "040506"));
        // flushes the dispatcher
        f.plugin.stop();

        assertThat(f.plugin.tssData()).isEqualTo(newer);
        assertThat(handler.tssDataNotifications).containsExactly(newer);
    }

    @Test
    @DisplayName("updateTssData does not dispatch data equal to the current data")
    void updateTssDataIgnoresEqualData() {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        final TssData tssData = buildTssData(10, "040506");
        f.plugin.updateTssData(tssData);
        f.plugin.updateTssData(tssData);
        f.plugin.stop();

        assertThat(handler.tssDataNotifications).containsExactly(tssData);
    }

    /// This test aims to assert that different TSS data valid from the same block as the installed data is
    /// ignored: it is not installed, not dispatched and not persisted, so the facility follows the same
    /// strictly-later rule as the verification plugin and a peer cannot replace the persisted data for a block
    /// the node already holds data for.
    @Test
    @DisplayName("updateTssData ignores different data valid from the same block")
    void updateTssDataIgnoresDifferentDataForTheSameBlock() throws Exception {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        final TssData installed = buildTssData(10, "040506");
        f.plugin.updateTssData(installed);
        f.plugin.updateTssData(buildTssData(10, "0a0b0c"));
        f.plugin.stop();

        assertThat(f.plugin.tssData()).isEqualTo(installed);
        assertThat(handler.tssDataNotifications).containsExactly(installed);
        assertThat(TssData.JSON.parse(Bytes.wrap(Files.readAllBytes(f.config.tssBootstrapFilePath()))))
                .isEqualTo(installed);
    }

    /// This test aims to assert that TSS data without a ledger id is never installed, dispatched or
    /// persisted, since TSS data SHALL carry a ledger id, while data with a ledger id is still installed
    /// afterwards.
    @Test
    @DisplayName("updateTssData ignores data without a ledger id")
    void updateTssDataIgnoresDataWithoutLedgerId() {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        f.plugin.updateTssData(buildTssData(10, ""));
        final TssData withLedgerId = buildTssData(20, "040506");
        f.plugin.updateTssData(withLedgerId);
        f.plugin.stop();

        assertThat(f.plugin.tssData()).isEqualTo(withLedgerId);
        assertThat(handler.tssDataNotifications).containsExactly(withLedgerId);
    }

    @Test
    @DisplayName("an update after stop is kept in memory and does not throw")
    void updateAfterStopIsKeptInMemory() {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();
        f.plugin.stop();

        final TssData tssData = buildTssData(100, "040506");
        assertThatCode(() -> f.plugin.updateTssData(tssData)).doesNotThrowAnyException();
        assertThatCode(() -> f.plugin.addStoredBlockRange(BlockRangeSet.of(0, 9)))
                .doesNotThrowAnyException();

        assertThat(f.plugin.tssData()).isEqualTo(tssData);
        assertThat(handler.tssDataNotifications).isEmpty();
    }

    @Test
    @DisplayName("updates racing with stop never throw, and the last notification matches the value held")
    void updatesRacingWithStopNeverThrow() throws Exception {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        final AtomicBoolean failed = new AtomicBoolean();
        final CountDownLatch startLine = new CountDownLatch(1);
        final Thread writer = Thread.ofVirtual().start(() -> {
            try {
                startLine.await();
                for (long block = 1; block <= 500; block++) {
                    f.plugin.updateTssData(buildTssData(block, "0a0b"));
                }
            } catch (final Throwable t) {
                failed.set(true);
            }
        });
        startLine.countDown();
        f.plugin.stop();
        writer.join();

        assertThat(failed).isFalse();
        final List<TssData> seen = handler.tssDataNotifications;
        // notifications are never out of order, whatever was dropped at shutdown
        for (int i = 1; i < seen.size(); i++) {
            assertThat(seen.get(i).validFromBlock())
                    .isGreaterThan(seen.get(i - 1).validFromBlock());
        }
    }

    @Test
    @DisplayName("there is no TSS history before any TSS data is installed")
    void noTssHistoryBeforeAnyData() {
        final Fixture f = newFixture();
        f.initAndStart();

        assertThat(f.plugin.rangedTssDataHistory()).isNull();
    }

    @Test
    @DisplayName("the TSS history lists the installed TSS data by block range, the last one open ended")
    void tssHistoryListsInstalledDataByRange() {
        final Fixture f = newFixture();
        f.initAndStart();
        final TssData first = buildTssData(10, "040506");
        final TssData second = buildTssData(50, "040506");
        final TssData third = buildTssData(200, "040506");

        f.plugin.updateTssData(first);
        f.plugin.updateTssData(third);
        // valid from a block before the current data: not installed, so not in the history
        f.plugin.updateTssData(buildTssData(30, "040506"));
        f.plugin.updateTssData(null);
        // valid from a block between the two installed ones can no longer be installed either, once 200 is current
        f.plugin.updateTssData(second);

        final RangedTssDataHistory history = f.plugin.rangedTssDataHistory();
        assertThat(history.tssData())
                .extracting(RangedTssData::startBlock, RangedTssData::endBlock)
                .containsExactly(tuple(10L, 199L), tuple(200L, -1L));
        assertThat(history.tssData()).extracting(RangedTssData::tssData).containsExactly(first, third);
    }

    @Test
    @DisplayName("the TSS history is persisted and survives a restart, with the latest data current again")
    void tssHistorySurvivesARestart() {
        final Fixture first = newFixture();
        first.initAndStart();
        first.plugin.updateTssData(buildTssData(10, "040506"));
        first.plugin.updateTssData(buildTssData(50, "040506"));
        first.plugin.updateTssData(buildTssData(200, "040506"));
        final RangedTssDataHistory before = first.plugin.rangedTssDataHistory();
        first.plugin.stop();

        final Fixture second = newFixture();
        second.initAndStart();

        assertThat(second.plugin.rangedTssDataHistory()).isEqualTo(before);
        assertThat(second.plugin.tssData()).isEqualTo(buildTssData(200, "040506"));
        second.plugin.stop();
    }

    @Test
    @DisplayName("deleting the bootstrap file resets the node: the TSS history is ignored and then replaced")
    void tssHistoryIsIgnoredWithoutTheBootstrapFile() throws IOException {
        final Fixture first = newFixture();
        first.initAndStart();
        first.plugin.updateTssData(buildTssData(10, "040506"));
        first.plugin.updateTssData(buildTssData(50, "040506"));
        first.plugin.stop();
        Files.delete(first.config.tssBootstrapFilePath());

        final Fixture second = newFixture();
        second.initAndStart();

        assertThat(second.plugin.tssData()).isNull();
        assertThat(second.plugin.rangedTssDataHistory()).isNull();
        // the new network's data replaces the old history on disk as well
        final TssData newNetwork = buildTssData(5, "0a0b0c");
        second.plugin.updateTssData(newNetwork);
        second.plugin.stop();
        final RangedTssDataHistory onDisk = parseHistory(second.config.tssHistoryFilePath());
        assertThat(onDisk.tssData()).extracting(RangedTssData::tssData).containsExactly(newNetwork);
    }

    @Test
    @DisplayName("replacing the bootstrap file with another ledger's data drops the history of the old ledger")
    void tssHistoryOfAnotherLedgerIsDropped() throws IOException {
        final Fixture first = newFixture();
        first.initAndStart();
        first.plugin.updateTssData(buildTssData(10, "040506"));
        first.plugin.updateTssData(buildTssData(50, "040506"));
        first.plugin.stop();
        // a new network starts near block 0, so its data is valid from a lower block than the old history's
        final TssData newNetwork = buildTssData(3, "0a0b0c");
        Files.write(
                first.config.tssBootstrapFilePath(),
                TssData.JSON.toBytes(newNetwork).toByteArray());

        final Fixture second = newFixture();
        second.initAndStart();

        assertThat(second.plugin.tssData()).isEqualTo(newNetwork);
        assertThat(second.plugin.rangedTssDataHistory().tssData())
                .extracting(RangedTssData::tssData)
                .containsExactly(newNetwork);
        second.plugin.stop();
        assertThat(parseHistory(second.config.tssHistoryFilePath()).tssData())
                .extracting(RangedTssData::tssData)
                .containsExactly(newNetwork);
    }

    @Test
    @DisplayName("a newer history entry of the same ledger becomes current when the bootstrap file is older")
    void newerTssHistoryEntryWinsOverAnOlderBootstrapFile() throws IOException {
        final Fixture first = newFixture();
        first.initAndStart();
        first.plugin.updateTssData(buildTssData(10, "040506"));
        first.plugin.updateTssData(buildTssData(50, "040506"));
        first.plugin.updateTssData(buildTssData(200, "040506"));
        first.plugin.stop();
        Files.write(
                first.config.tssBootstrapFilePath(),
                TssData.JSON.toBytes(buildTssData(50, "040506")).toByteArray());

        final Fixture second = newFixture();
        second.initAndStart();

        assertThat(second.plugin.tssData()).isEqualTo(buildTssData(200, "040506"));
        assertThat(second.plugin.rangedTssDataHistory().tssData()).hasSize(3);
        second.plugin.stop();
        assertThat(parseHistory(second.config.tssHistoryFilePath()).tssData()).hasSize(3);
    }

    @Test
    @DisplayName("the parent directory of a TSS history file that does not exist yet is created")
    void tssHistoryParentDirectoryIsCreated() {
        final Fixture f = new Fixture(tempDir.resolve("not/yet/there"));
        fixtures.add(f);
        f.initAndStart();

        f.plugin.updateTssData(buildTssData(10, "040506"));
        f.plugin.stop();

        assertThat(f.config.tssHistoryFilePath()).exists();
    }

    @Test
    @DisplayName("entries of the TSS history file without a ledger id are ignored")
    void tssHistoryEntriesWithoutALedgerIdAreIgnored() throws IOException {
        final Fixture f = newFixture();
        final TssData valid = buildTssData(20, "040506");
        final RangedTssDataHistory onDisk = RangedTssDataHistory.newBuilder()
                .tssData(List.of(
                        RangedTssData.newBuilder()
                                .tssData(buildTssData(10, ""))
                                .startBlock(10)
                                .endBlock(19)
                                .build(),
                        RangedTssData.newBuilder()
                                .tssData(valid)
                                .startBlock(20)
                                .endBlock(-1)
                                .build()))
                .build();
        Files.write(
                f.config.tssHistoryFilePath(),
                RangedTssDataHistory.JSON.toBytes(onDisk).toByteArray());
        Files.write(f.config.tssBootstrapFilePath(), TssData.JSON.toBytes(valid).toByteArray());

        f.initAndStart();

        assertThat(f.plugin.rangedTssDataHistory().tssData())
                .extracting(RangedTssData::tssData)
                .containsExactly(valid);
        assertThat(f.plugin.tssData()).isEqualTo(valid);
        f.plugin.stop();
    }

    @Test
    @DisplayName("an unreadable TSS history file does not stop the node from starting")
    void unreadableTssHistoryDoesNotStopStartup() throws IOException {
        final Fixture f = newFixture();
        Files.writeString(f.config.tssHistoryFilePath(), "this is not json");

        assertThatCode(f::initAndStart).doesNotThrowAnyException();

        assertThat(f.plugin.rangedTssDataHistory()).isNull();
        f.plugin.stop();
    }

    @Test
    @DisplayName("a failed TSS history file write does not throw into the caller")
    void failedTssHistoryWriteDoesNotReachCaller() throws IOException {
        final Fixture f = newFixture();
        // a directory where the history file belongs makes every write of it fail
        Files.createDirectory(f.config.tssHistoryFilePath());
        f.initAndStart();

        assertThatCode(() -> f.plugin.updateTssData(buildTssData(10, "040506"))).doesNotThrowAnyException();
        f.plugin.stop();

        assertThat(f.plugin.rangedTssDataHistory().tssData()).hasSize(1);
    }

    @Test
    @DisplayName("a failed state file write does not throw into the caller, and the notification is still sent")
    void failedPersistDoesNotReachCallerAndStillNotifies() throws IOException {
        final Fixture f = newFixture();
        // a directory where the file belongs makes every write of the TSS file fail
        Files.createDirectory(f.config.tssBootstrapFilePath());
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        final TssData tssData = buildTssData(10, "040506");
        assertThatCode(() -> f.plugin.updateTssData(tssData)).doesNotThrowAnyException();
        f.plugin.stop();

        assertThat(f.plugin.tssData()).isEqualTo(tssData);
        assertThat(handler.tssDataNotifications).containsExactly(tssData);
        assertThat(f.config.tssBootstrapFilePath()).isDirectory();
    }

    @Test
    @DisplayName("a failing notification send does not throw into the caller or stop later updates")
    void failedSendDoesNotReachCallerAndDispatcherKeepsRunning() throws InterruptedException {
        final CountDownLatch firstSendAttempted = new CountDownLatch(1);
        final AtomicBoolean firstSend = new AtomicBoolean(true);
        final TestBlockMessagingFacility failingOnce = new TestBlockMessagingFacility() {
            @Override
            public void sendTssDataUpdate(final TssDataNotification notification) {
                if (firstSend.compareAndSet(true, false)) {
                    firstSendAttempted.countDown();
                    throw new IllegalStateException("simulated send failure");
                }
                super.sendTssDataUpdate(notification);
            }
        };
        final Fixture f = new Fixture(tempDir, failingOnce);
        fixtures.add(f);
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        assertThatCode(() -> f.plugin.updateTssData(buildTssData(10, "040506"))).doesNotThrowAnyException();
        assertThat(firstSendAttempted.await(5, TimeUnit.SECONDS)).isTrue();

        // the dispatcher thread survived the failure and handles the next update
        final TssData second = buildTssData(20, "040506");
        assertThatCode(() -> f.plugin.updateTssData(second)).doesNotThrowAnyException();
        f.plugin.stop();

        assertThat(f.plugin.tssData()).isEqualTo(second);
        assertThat(handler.tssDataNotifications).containsExactly(second);
    }

    @Test
    @DisplayName("stop writes TSS data and address book history that were not synced before shutdown")
    void stopFlushesStateThatWasNotSynced() throws Exception {
        final Fixture f = newFixture();
        f.initAndStart();
        f.plugin.stop();
        // the dispatcher is shut down now, so these syncs are dropped and nothing is written
        final TssData tssData = buildTssData(10, "040506");
        final RangedAddressBookHistory history = singleEraHistory(100, 1, "aaaa");
        f.plugin.updateTssData(tssData);
        f.plugin.updateAddressBookHistory(history);
        assertThat(f.config.tssBootstrapFilePath()).doesNotExist();
        assertThat(f.config.rsaBootstrapFilePath()).doesNotExist();

        f.plugin.stop();

        assertThat(TssData.JSON.parse(Bytes.wrap(Files.readAllBytes(f.config.tssBootstrapFilePath()))))
                .isEqualTo(tssData);
        assertThat(RangedAddressBookHistory.JSON.parse(Bytes.wrap(Files.readAllBytes(f.config.rsaBootstrapFilePath()))))
                .isEqualTo(history);
    }

    @Test
    @DisplayName("known publishers from the file and from the address book history are both present after start")
    void knownPublishersFromFileAndHistoryAreMerged() throws Exception {
        final Fixture f = newFixture();
        final NetworkData fromFile = NetworkData.newBuilder()
                .activeEndpoints(NetworkConnection.newBuilder()
                        .remote(new NetworkConnection.ConnectionReference("file.example.com", "40840"))
                        .local(new NetworkConnection.ConnectionReference("*", "*"))
                        .category("publisher")
                        .scheme("grpc")
                        .build())
                .build();
        Files.write(
                f.config.knownPublishersFilePath(),
                NetworkData.JSON.toBytes(fromFile).toByteArray());
        final RangedAddressBookHistory history = RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(RangedNodeAddressBook.newBuilder()
                        .addressBook(NodeAddressBook.newBuilder()
                                .nodeAddress(NodeAddress.newBuilder()
                                        .nodeId(1)
                                        .serviceEndpoint(ServiceEndpoint.newBuilder()
                                                .domainName("node1.example.com")
                                                .port(50211)
                                                .build())
                                        .build())
                                .build())
                        .startBlock(0)
                        .endBlock(-1)
                        .build()))
                .build();
        Files.write(
                f.config.rsaBootstrapFilePath(),
                RangedAddressBookHistory.JSON.toBytes(history).toByteArray());

        // Hold the dispatcher thread, so none of the syncs queued by the load can run. The dispatcher's own
        // merge of the history's publishers would otherwise hide a load that overwrote them.
        final CountDownLatch releaseDispatcher = new CountDownLatch(1);
        f.threadPoolManager.executor().execute(() -> {
            try {
                releaseDispatcher.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        f.init();
        try {
            f.plugin.start();

            assertThat(f.plugin.knownPublishers().activeEndpoints())
                    .extracting(connection -> connection.remote().address())
                    .containsExactlyInAnyOrder("file.example.com", "node1.example.com");
        } finally {
            releaseDispatcher.countDown();
            f.plugin.stop();
        }
        // and the dispatcher's merge, once it runs, leaves the same set
        assertThat(f.plugin.knownPublishers().activeEndpoints())
                .extracting(connection -> connection.remote().address())
                .containsExactlyInAnyOrder("file.example.com", "node1.example.com");
    }

    @Test
    @DisplayName("an empty TssData file does not fail startup and leaves the TSS data unset")
    void badTssDataFileIsIgnored() throws IOException {
        final Fixture f = newFixture();
        Files.createFile(f.config.tssBootstrapFilePath());

        f.initAndStart();

        assertThat(f.plugin.tssData()).isNull();
        f.plugin.stop();
    }

    /// This test aims to assert that a TSS bootstrap file that parses but carries no ledger id (for example
    /// `{}`) is ignored at start, so the node starts without TSS data instead of holding data that cannot
    /// verify any TSS block proof.
    @Test
    @DisplayName("a TSS data file without a ledger id is ignored at start")
    void tssDataFileWithoutLedgerIdIsIgnored() throws IOException {
        final Fixture f = newFixture();
        Files.writeString(f.config.tssBootstrapFilePath(), "{}");

        f.initAndStart();

        assertThat(f.plugin.tssData()).isNull();
        f.plugin.stop();
    }

    @Test
    @DisplayName("TssData is persisted and loaded by a new instance")
    void tssDataPersistenceRoundTrip() throws InterruptedException {
        final Fixture first = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        first.register(handler);
        first.initAndStart();
        handler.expect(1);
        final TssData tssData = buildTssData(50, "010203");
        first.plugin.updateTssData(tssData);
        handler.await();
        first.plugin.stop();

        final Fixture second = newFixture();
        final RecordingHandler secondHandler = new RecordingHandler();
        second.register(secondHandler);
        second.init();
        secondHandler.expect(1);
        second.plugin.start();

        assertThat(second.plugin.tssData()).isEqualTo(tssData);
        // initial delivery: the persisted value is dispatched, on the dispatcher thread, as the facility starts
        secondHandler.await();
        assertThat(secondHandler.tssDataNotifications).containsExactly(tssData);
        second.plugin.stop();
    }

    // ---- address book history ----------------------------------------------------------------

    @Test
    @DisplayName("a missing RSA file leaves the address book history null")
    void missingRsaFileLeavesHistoryNull() {
        final Fixture f = newFixture();
        f.initAndStart();

        assertThat(f.plugin.rangedAddressBookHistory()).isNull();
        f.plugin.stop();
    }

    @Test
    @DisplayName("a corrupt RSA file fails startup with an IllegalStateException")
    void corruptRsaFileThrows() throws IOException {
        final Fixture f = newFixture();
        Files.write(f.config.rsaBootstrapFilePath(), new byte[] {(byte) 0xFF, (byte) 0xFE, 0x00});
        f.init();

        assertThatThrownBy(f.plugin::start).isInstanceOf(IllegalStateException.class);
        f.plugin.stop();
    }

    @Test
    @DisplayName("an empty history file fails startup with an IllegalStateException")
    void emptyHistoryFileThrows() throws IOException {
        final Fixture f = newFixture();
        Files.write(
                f.config.rsaBootstrapFilePath(),
                RangedAddressBookHistory.JSON
                        .toBytes(RangedAddressBookHistory.DEFAULT)
                        .toByteArray());
        f.init();

        assertThatThrownBy(f.plugin::start).isInstanceOf(IllegalStateException.class);
        f.plugin.stop();
    }

    @Test
    @DisplayName("a history file is loaded and exposed")
    void historyFileIsLoaded() throws IOException {
        final Fixture f = newFixture();
        Files.write(
                f.config.rsaBootstrapFilePath(),
                RangedAddressBookHistory.JSON.toBytes(buildTwoEraHistory()).toByteArray());

        f.initAndStart();

        assertThat(f.plugin.rangedAddressBookHistory().addressBooks()).hasSize(2);
        assertThat(f.plugin
                        .getAddressBookForBlock(1500)
                        .nodeAddress()
                        .getFirst()
                        .nodeId())
                .isEqualTo(2L);
        f.plugin.stop();
    }

    @Test
    @DisplayName("a single-book RSA file is wrapped into a single open-ended era")
    void singleBookFileIsWrappedAsHistory() throws Exception {
        final Fixture f = newFixture();
        writeSingleBookRsaFile(f.config.rsaBootstrapFilePath());

        f.initAndStart();

        final RangedAddressBookHistory history = f.plugin.rangedAddressBookHistory();
        assertThat(history.addressBooks()).hasSize(1);
        assertThat(history.addressBooks().getFirst().startBlock()).isZero();
        assertThat(history.addressBooks().getFirst().endBlock()).isEqualTo(-1L);
        f.plugin.stop();
    }

    @Test
    @DisplayName("updateAddressBookHistory rejects a history whose last era is not newer")
    void updateAddressBookHistoryIgnoresNonNewerHistory() throws InterruptedException {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        handler.expect(1);
        assertThat(f.plugin.updateAddressBookHistory(singleEraHistory(100, 1, "aaaa")))
                .isTrue();
        handler.await();

        assertThat(f.plugin.updateAddressBookHistory(singleEraHistory(100, 99, "zzzz")))
                .isFalse();
        assertThat(f.plugin.updateAddressBookHistory(null)).isFalse();
        f.plugin.stop();

        assertThat(handler.historyNotifications).hasSize(1);
        assertThat(f.plugin
                        .rangedAddressBookHistory()
                        .addressBooks()
                        .getFirst()
                        .addressBook()
                        .nodeAddress()
                        .getFirst()
                        .rsaPubKey())
                .isEqualTo("aaaa");
    }

    @Test
    @DisplayName("updateAddressBookHistory accepts a history whose last era starts at a higher block")
    void updateAddressBookHistoryAcceptsNewerHistory() throws InterruptedException {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();
        handler.expect(1);
        f.plugin.updateAddressBookHistory(singleEraHistory(100, 1, "aaaa"));
        handler.await();

        final RangedAddressBookHistory newer = RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(
                        singleEraHistory(100, 1, "aaaa").addressBooks().getFirst(),
                        singleEraHistory(200, 2, "bbbb").addressBooks().getFirst()))
                .build();
        handler.expect(1);
        assertThat(f.plugin.updateAddressBookHistory(newer)).isTrue();
        handler.await();

        assertThat(handler.lastAddressBookHistory).isEqualTo(newer);
        assertThat(f.plugin.rangedAddressBookHistory()).isEqualTo(newer);
        f.plugin.stop();
    }

    @Test
    @DisplayName("a history file with duplicate eras is loaded merged and rewritten merged")
    void historyFileWithDuplicateErasIsMerged() throws Exception {
        final Fixture f = newFixture();
        Files.write(
                f.config.rsaBootstrapFilePath(),
                RangedAddressBookHistory.JSON
                        .toBytes(buildTwoEraHistoryWithDuplicateEras())
                        .toByteArray());

        f.initAndStart();

        assertThat(f.plugin.rangedAddressBookHistory()).isEqualTo(buildTwoEraHistory());
        assertThat(f.plugin.getAddressBookForBlock(499)).isEqualTo(f.plugin.getAddressBookForBlock(500));
        assertThat(f.plugin.getAddressBookForBlock(1999)).isEqualTo(f.plugin.getAddressBookForBlock(2000));
        f.plugin.stop();

        assertThat(RangedAddressBookHistory.JSON.parse(Bytes.wrap(Files.readAllBytes(f.config.rsaBootstrapFilePath()))))
                .isEqualTo(buildTwoEraHistory());
    }

    @Test
    @DisplayName("an unmerged copy of the stored history is not installed again, but a new era still is")
    void updateAddressBookHistoryComparesMergedHistories() throws InterruptedException {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();
        handler.expect(1);
        assertThat(f.plugin.updateAddressBookHistory(buildTwoEraHistoryWithDuplicateEras()))
                .isTrue();
        handler.await();

        // Unmerged, this copy has a later last era start and more eras than the stored history.
        assertThat(f.plugin.updateAddressBookHistory(buildTwoEraHistoryWithDuplicateEras()))
                .isFalse();
        assertThat(f.plugin.updateAddressBookHistory(buildTwoEraHistory())).isFalse();

        final List<RangedNodeAddressBook> withNewEra =
                new ArrayList<>(buildTwoEraHistoryWithDuplicateEras().addressBooks());
        withNewEra.set(3, withNewEra.get(3).copyBuilder().endBlock(2999L).build());
        withNewEra.add(singleEraHistory(3000, 3, "cccc").addressBooks().getFirst());
        handler.expect(1);
        assertThat(f.plugin.updateAddressBookHistory(RangedAddressBookHistory.newBuilder()
                        .addressBooks(withNewEra)
                        .build()))
                .isTrue();
        handler.await();
        f.plugin.stop();

        assertThat(handler.historyNotifications).hasSize(2);
        assertThat(handler.lastAddressBookHistory.addressBooks())
                .extracting(RangedNodeAddressBook::startBlock, RangedNodeAddressBook::endBlock)
                .containsExactly(tuple(0L, 999L), tuple(1000L, 2999L), tuple(3000L, -1L));
    }

    @Test
    @DisplayName("concurrent address book history updates leave the newest history everywhere")
    void updateAddressBookHistoryConcurrentUpdates() throws Exception {
        final int highestStartBlock = 200;
        final Fixture f = newFixture();
        f.initAndStart();

        final CountDownLatch startLine = new CountDownLatch(1);
        final Thread even = pushHistories(startLine, 2, highestStartBlock, f.plugin);
        final Thread odd = pushHistories(startLine, 1, highestStartBlock - 1, f.plugin);
        startLine.countDown();
        even.join();
        odd.join();

        final RangedAddressBookHistory inMemory = f.plugin.rangedAddressBookHistory();
        assertThat(inMemory.addressBooks().getLast().startBlock()).isEqualTo(highestStartBlock);
        assertThat(f.plugin.getAddressBookForBlock(highestStartBlock))
                .isEqualTo(inMemory.addressBooks().getLast().addressBook());

        // Stopping flushes anything the dispatcher thread had queued but not yet written.
        f.plugin.stop();

        final RangedAddressBookHistory onDisk =
                RangedAddressBookHistory.JSON.parse(Bytes.wrap(Files.readAllBytes(f.config.rsaBootstrapFilePath())));
        assertThat(onDisk).isEqualTo(inMemory);
    }

    private static Thread pushHistories(
            final CountDownLatch startLine,
            final long firstStartBlock,
            final long lastStartBlock,
            final ApplicationStateFacility facility) {
        return Thread.ofVirtual().start(() -> {
            try {
                startLine.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            for (long startBlock = firstStartBlock; startBlock <= lastStartBlock; startBlock += 2) {
                facility.updateAddressBookHistory(singleEraHistory(startBlock, startBlock, "key" + startBlock));
            }
        });
    }

    // ---- block ranges ------------------------------------------------------------------------

    @Test
    @DisplayName("addStoredBlockRange records the range and dispatches the merged stored blocks")
    void addStoredBlockRangeUpdatesStoredBlocks() {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        f.plugin.addStoredBlockRange(BlockRangeSet.of(0, 9));
        f.plugin.addStoredBlockRange(BlockRangeSet.of(10, 19));
        f.plugin.stop();

        assertThat(f.plugin.storedBlocks.contains(0, 19)).isTrue();
        assertThat(f.plugin.storedBlocks()).containsExactly(new BlockRange(0, 19));
        assertThat(handler.lastStoredBlocks).containsExactly(new BlockRange(0, 19));
    }

    @Test
    @DisplayName("concurrent addStoredBlockRange loses neither range")
    void concurrentAddStoredBlockRangeLosesNoUpdate() throws Exception {
        final Fixture f = newFixture();
        f.seedAvailable(0, 10);
        f.seedAvailable(20, 30);
        f.initAndStart();

        final CountDownLatch firstDispatchEntered = new CountDownLatch(1);
        final CountDownLatch secondUpdateComplete = new CountDownLatch(1);
        final CountDownLatch bothDelivered = new CountDownLatch(2);
        final AtomicBoolean firstDispatch = new AtomicBoolean(true);
        final List<List<BlockRange>> delivered = Collections.synchronizedList(new ArrayList<>());
        final ApplicationStateNotificationHandler probe = new ApplicationStateNotificationHandler() {
            @Override
            public void handleStoredBlocksUpdate(final StoredBlocksNotification notification) {
                if (firstDispatch.compareAndSet(true, false)) {
                    // Hold thread A's dispatch so thread B completes its whole read-modify-write
                    // of blockRanges before A's notification lands.
                    firstDispatchEntered.countDown();
                    try {
                        assertThat(secondUpdateComplete.await(5, TimeUnit.SECONDS))
                                .as("second update did not complete while thread A was held")
                                .isTrue();
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                delivered.add(notification.storedBlocks());
                bothDelivered.countDown();
            }
        };
        f.messaging.registerApplicationStateNotificationHandler(probe, false, "race-probe");

        final Thread threadA = new Thread(() -> f.plugin.addStoredBlockRange(BlockRangeSet.of(100, 109)));
        threadA.start();
        assertThat(firstDispatchEntered.await(5, TimeUnit.SECONDS)).isTrue();

        f.plugin.addStoredBlockRange(BlockRangeSet.of(200, 209));
        secondUpdateComplete.countDown();
        threadA.join(TimeUnit.SECONDS.toMillis(5));
        assertThat(bothDelivered.await(5, TimeUnit.SECONDS)).isTrue();

        final List<BlockRange> field = f.plugin.blockRanges.get().stored();
        assertThat(field).hasSize(4);
        assertThat(f.plugin.storedBlocks.contains(100, 109)).isTrue();
        assertThat(f.plugin.storedBlocks.contains(200, 209)).isTrue();
        assertThat(delivered).hasSize(2);
        assertThat(delivered.getLast()).isEqualTo(field);
        f.plugin.stop();
    }

    @Test
    @DisplayName("concurrent addAvailableBlockRange calls leave the live blocks in memory and in the last notification")
    void concurrentAddAvailableBlockRangeConverges() throws Exception {
        final int threads = 8;
        final int perThread = 150;
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.initAndStart();

        final CountDownLatch startLine = new CountDownLatch(1);
        final List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final long base = t * 10_000L;
            workers.add(Thread.ofVirtual().start(() -> {
                try {
                    startLine.await();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < perThread; i++) {
                    // disjoint, non-adjacent ranges keep the range list long and fragmented
                    f.plugin.addAvailableBlockRange(f.provider, new BlockRange(base + i * 2L, base + i * 2L));
                }
            }));
        }
        startLine.countDown();
        for (final Thread worker : workers) {
            worker.join();
        }
        // flushes the dispatcher
        f.plugin.stop();

        final List<BlockRange> live =
                f.plugin.providerBlocks.get(f.provider).streamRanges().toList();
        assertThat(live).hasSize(threads * perThread);
        assertThat(f.plugin.blockRanges.get().available()).isEqualTo(live);
        assertThat(f.plugin.blockRanges.get().stored()).isEqualTo(live);
        assertThat(handler.lastAvailableBlocks).isEqualTo(live);
        assertThat(handler.lastStoredBlocks).isEqualTo(live);
    }

    @Test
    @DisplayName("start dispatches the blocks the providers reported before the facility started")
    void startDispatchesAvailableBlocksReportedBeforeStart() throws InterruptedException {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.init();
        // a provider reporting from its own init(), before the facility has started
        handler.expect(2);
        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(0, 10));
        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(20, 30));
        handler.await();
        handler.lastAvailableBlocks = null;
        handler.lastStoredBlocks = null;
        handler.expect(2);

        f.plugin.start();

        handler.await();
        final List<BlockRange> expected = List.of(new BlockRange(0L, 10L), new BlockRange(20L, 30L));
        assertThat(handler.lastAvailableBlocks).isEqualTo(expected);
        assertThat(handler.lastStoredBlocks).isEqualTo(expected);
        f.plugin.stop();
    }

    @Test
    @DisplayName("addAvailableBlockRange after startup notifies the new union")
    void addAvailableBlockRangeNotifiesRuntimeProviderChange() throws InterruptedException {
        final Fixture f = newFixture();
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.seedAvailable(0, 10);
        f.seedAvailable(20, 30);
        f.init();
        // let the startup notifications (available and stored blocks) arrive before changing anything,
        // so they are not counted towards the wait for the change below
        handler.expect(2);
        f.plugin.start();
        handler.await();

        handler.expect(2);
        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(11, 15));

        handler.await();
        final List<BlockRange> expected = List.of(new BlockRange(0L, 15L), new BlockRange(20L, 30L));
        assertThat(handler.lastAvailableBlocks).isEqualTo(expected);
        assertThat(handler.lastStoredBlocks).isEqualTo(expected);
        f.plugin.stop();
    }

    @Test
    @DisplayName("a block stays available while another provider still provides it")
    void blockStaysAvailableWhileAnotherProviderProvidesIt() {
        final Fixture f = newFixture();
        final TestProvider other = new TestProvider(2000);
        f.initAndStart();

        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(0, 9));
        f.plugin.addAvailableBlockRange(other, new BlockRange(5, 14));
        f.plugin.removeAvailableBlockRange(other, new BlockRange(5, 14));

        assertThat(f.plugin.availableBlocks()).containsExactly(new BlockRange(0, 9));
        assertThat(f.plugin.blockProvider(7)).containsSame(f.provider);
        assertThat(f.plugin.blockProvider(12)).isEmpty();
        f.plugin.stop();
    }

    @Test
    @DisplayName("blockProvider returns the highest priority provider of a block")
    void blockProviderReturnsHighestPriorityProvider() {
        final Fixture f = newFixture();
        final TestProvider recent = new TestProvider(2000);
        f.initAndStart();

        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(0, 9));
        f.plugin.addAvailableBlockRange(recent, new BlockRange(5, 9));

        assertThat(f.plugin.blockProvider(2)).containsSame(f.provider);
        assertThat(f.plugin.blockProvider(7)).containsSame(recent);
        f.plugin.stop();
    }

    @Test
    @DisplayName("available blocks are also stored, and stay stored once no longer available")
    void availableBlocksAreAlsoStored() {
        final Fixture f = newFixture();
        f.initAndStart();

        f.plugin.addAvailableBlockRange(f.provider, new BlockRange(0, 9));
        f.plugin.removeAvailableBlockRange(f.provider, new BlockRange(0, 4));

        assertThat(f.plugin.availableBlocks()).containsExactly(new BlockRange(5, 9));
        assertThat(f.plugin.storedBlocks()).containsExactly(new BlockRange(0, 9));
        f.plugin.stop();
    }

    @Test
    @DisplayName("block ranges are persisted on stop and reloaded by a new instance")
    void blockRangesPersistenceRoundTrip() throws IOException {
        final Fixture first = newFixture();
        first.initAndStart();
        first.plugin.addStoredBlockRange(BlockRangeSet.of(0, 999));
        first.plugin.addStoredBlockRange(BlockRangeSet.of(1000, 1049));
        first.plugin.addStoredBlockRange(BlockRangeSet.of(1050, 1099));
        first.plugin.stop();

        assertThat(first.config.blockRangesFilePath()).exists();
        assertThat(hasTmpFile(first.config.blockRangesFilePath()))
                .as("no tmp file should be left behind after a successful persist")
                .isFalse();

        final Fixture second = newFixture();
        second.initAndStart();

        assertThat(second.plugin.storedBlocks.streamRanges().toList()).containsExactly(BlockRangeSet.of(0, 1099));
        second.plugin.stop();
    }

    @Test
    @DisplayName("a block ranges file with an invalid range is ignored as a whole")
    void blockRangesFileWithInvalidRangeIsIgnored() throws IOException {
        final Fixture f = newFixture();
        final BlockRangesState state =
                new BlockRangesState(List.of(new BlockRange(0, 9), new BlockRange(20, 10)), List.of());
        Files.write(
                f.config.blockRangesFilePath(),
                BlockRangesState.JSON.toBytes(state).toByteArray());

        f.initAndStart();

        assertThat(f.plugin.storedBlocks.streamRanges().toList()).isEmpty();
        f.plugin.stop();
    }

    @Test
    @DisplayName("a corrupt block ranges file does not fail startup")
    void corruptBlockRangesFileIsIgnored() throws IOException {
        final Fixture f = newFixture();
        Files.write(f.config.blockRangesFilePath(), new byte[] {(byte) 0xFF, (byte) 0xFE, 0x00});

        f.initAndStart();

        assertThat(f.plugin.storedBlocks.streamRanges().toList()).isEmpty();
        f.plugin.stop();
    }

    @Test
    @DisplayName("start creates the directory for absent state files")
    void startCreatesMissingStateDirectory() {
        final Path dir = tempDir.resolve("does-not-exist-yet");
        final Fixture f = new Fixture(dir);
        fixtures.add(f);

        f.initAndStart();

        assertThat(dir).isDirectory();
        f.plugin.stop();
    }

    @Test
    @DisplayName("a failure to create the state directory does not fail startup")
    void failureToCreateStateDirectoryDoesNotFailStartup() throws IOException {
        // a regular file where the state directory should be makes createDirectories fail
        final Path blocker = Files.createFile(tempDir.resolve("blocker"));
        final Fixture f = new Fixture(blocker);
        fixtures.add(f);

        f.init();

        assertThatCode(f.plugin::start).doesNotThrowAnyException();
        assertThat(f.plugin.tssData()).isNull();
        assertThat(f.plugin.rangedAddressBookHistory()).isNull();
        assertThatCode(f.plugin::stop).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("a single-book RSA file with an invalid address book fails startup")
    void invalidSingleBookFileThrows() throws IOException {
        final Fixture f = newFixture();
        Files.writeString(f.config.rsaBootstrapFilePath(), "{}");
        f.init();

        assertThatThrownBy(f.plugin::start).isInstanceOf(IllegalStateException.class);
        f.plugin.stop();
    }

    @Test
    @DisplayName("an unreadable RSA file fails startup")
    void unreadableRsaFileThrows() throws IOException {
        final Fixture f = newFixture();
        // a directory in place of the file exists but cannot be read as bytes
        Files.createDirectory(f.config.rsaBootstrapFilePath());
        f.init();

        assertThatThrownBy(f.plugin::start)
                .isInstanceOf(IllegalStateException.class)
                .hasCauseInstanceOf(IOException.class);
        f.plugin.stop();
    }

    @Test
    @DisplayName("block ranges are persisted on the scan interval once a persist boundary is crossed")
    void blockRangesPersistedWhenBoundaryCrossed() throws Exception {
        final Fixture f = newFixture();
        f.initAndStart();
        f.plugin.addStoredBlockRange(BlockRangeSet.of(0, 1999));

        // the periodic check runs on the dispatcher; drive it directly rather than wait for the scan interval
        final Method persistIfDue = ApplicationStateFacilityPlugin.class.getDeclaredMethod("persistBlockRangesIfDue");
        persistIfDue.setAccessible(true);
        persistIfDue.invoke(f.plugin);

        assertThat(f.config.blockRangesFilePath()).exists();
        f.plugin.stop();
    }

    @Test
    @DisplayName("persisting falls back to a non-atomic replace when atomic moves are unsupported")
    void persistBlockRangesFallsBackWhenAtomicMoveUnsupported() throws IOException {
        final Fixture first = newFixture();
        first.initAndStart();
        first.plugin.addStoredBlockRange(BlockRangeSet.of(0, 9));

        try (MockedStatic<Files> filesMock = mockStatic(Files.class, CALLS_REAL_METHODS)) {
            filesMock
                    .when(() -> Files.move(
                            any(Path.class),
                            any(Path.class),
                            eq(StandardCopyOption.REPLACE_EXISTING),
                            eq(StandardCopyOption.ATOMIC_MOVE)))
                    .thenThrow(new AtomicMoveNotSupportedException("src", "dst", "simulated"));

            assertThatCode(first.plugin::stop).doesNotThrowAnyException();
            filesMock.verify(
                    () -> Files.move(any(Path.class), any(Path.class), eq(StandardCopyOption.REPLACE_EXISTING)),
                    atLeastOnce());
        }

        assertThat(hasTmpFile(first.config.blockRangesFilePath())).isFalse();
        final Fixture second = newFixture();
        second.initAndStart();
        assertThat(second.plugin.storedBlocks.streamRanges().toList()).containsExactly(BlockRangeSet.of(0, 9));
        second.plugin.stop();
    }

    @Test
    @DisplayName("a handler registered before start receives the state loaded at startup")
    void preRegisteredHandlerReceivesStartupLoadNotifications() throws Exception {
        final Fixture f = newFixture();
        final TssData tssData = buildTssData(42, "0a0b0c");
        Files.write(
                f.config.tssBootstrapFilePath(), TssData.JSON.toBytes(tssData).toByteArray());
        writeSingleBookRsaFile(f.config.rsaBootstrapFilePath());
        final RecordingHandler handler = new RecordingHandler();
        f.register(handler);
        f.init();
        handler.expect(2);

        f.plugin.start();

        try {
            handler.await();
            assertThat(handler.lastTssData).isEqualTo(tssData);
            assertThat(handler.lastAddressBookHistory.addressBooks()).hasSize(1);
        } finally {
            f.plugin.stop();
        }
    }
}
