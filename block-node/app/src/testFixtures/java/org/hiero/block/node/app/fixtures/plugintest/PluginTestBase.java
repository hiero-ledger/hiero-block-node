// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.fixtures.plugintest;

import com.hedera.hapi.block.stream.Block;
import com.hedera.hapi.node.base.NodeAddressBook;
import com.swirlds.config.api.Configuration;
import com.swirlds.config.api.ConfigurationBuilder;
import com.swirlds.config.api.converter.ConfigConverter;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Stream;
import org.hiero.block.api.BlockNodeVersions;
import org.hiero.block.api.BlockNodeVersions.PluginVersion;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.NetworkData;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.RangedNodeAddressBook;
import org.hiero.block.api.RangedTssData;
import org.hiero.block.api.RangedTssDataHistory;
import org.hiero.block.api.TssData;
import org.hiero.block.node.app.fixtures.async.TestThreadPoolManager;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.ServiceLoaderFunction;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.AvailableBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.BlockItemHandler;
import org.hiero.block.node.spi.blockmessaging.BlockNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockHandler;
import org.hiero.block.node.spi.health.HealthFacility;
import org.hiero.block.node.spi.historicalblocks.BlockProviderPlugin;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.historicalblocks.HistoricalBlockFacility;
import org.hiero.block.node.spi.module.SemanticVersionUtility;
import org.hiero.metrics.core.Metric;
import org.hiero.metrics.core.MetricKey;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.AfterEach;

/**
 * Base class for testing block node plugins. If you are testing a GRPC plugin, use {@link GrpcPluginTestBase} instead.
 * <p>
 * It mocks out all the base functionality of the block node, including the configuration, metrics, health,
 * block messaging, and historical block facilities.
 * <p>
 * The messaging services are mocked out with two concurrent queues, one for block items
 * {@link PluginTestBase :sentBlockBlockItems} and one for block notifications
 * {@link PluginTestBase :sentBlockNotifications}. You can look at these queues to see what was sent to the messaging
 * service by the plugin.
 * <p>
 * Implementations of this class should call one of the start() methods. This will start the plugin and initialize the
 * test fixture. This fixture uses start() methods vs. a constructor to allow for subclasses to do work before calling
 * start(). Such as computing the configuration or starting other things needed like minio.
 *
 * @param <P> the type of plugin being tested
 */
public abstract class PluginTestBase<
                P extends BlockNodePlugin, E extends ExecutorService, S extends ScheduledExecutorService>
        implements ApplicationStateFacility {
    /** The logger for this class. */
    protected final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** The test thread pool manager */
    protected final TestThreadPoolManager<E, S> testThreadPoolManager;
    /** The metrics provider for the test. */
    private MetricRegistry metricsRegistry;
    /** The block node context, for access to core facilities. */
    protected BlockNodeContext blockNodeContext;
    /** The test block messaging facility, for mocking out the messaging service. */
    protected TestBlockMessagingFacility blockMessaging = new TestBlockMessagingFacility();
    /** The plugin to be tested */
    protected P plugin;
    /** The historical block facility used by the current test, retained for doStart(). */
    private HistoricalBlockFacility activeHistoricalBlockFacility;
    /** The stored-block set backing {@link #addStoredBlockRange} and {@link #updateStoredBlocks}. */
    protected final ConcurrentBlockRangeSet appStoredBlocks = new ConcurrentBlockRangeSet();
    /** Every range a provider reported as newly available through the facility, in call order. */
    private final List<BlockRange> reportedAvailableRanges = new CopyOnWriteArrayList<>();
    /** Every range a provider reported as removed through the facility, in call order. */
    private final List<BlockRange> reportedRemovedRanges = new CopyOnWriteArrayList<>();

    protected List<BlockRange> storedBlocks = List.of();
    protected List<BlockRange> availableBlocks = List.of();
    protected volatile long nextExpectedBlock = -1L;
    protected volatile long nextExpectedPublisherBlock = -1L;
    /** Current address book history, updated via {@link #updateAddressBookHistory}. */
    protected volatile RangedAddressBookHistory currentAddressBookHistory;

    protected volatile TssData currentTssData;
    /** Every TSS data reported through {@link #updateTssData}, by the block it is valid from. */
    private final ConcurrentSkipListMap<Long, TssData> tssDataByStartBlock = new ConcurrentSkipListMap<>();

    protected PluginTestBase(@NonNull final E executorService, @NonNull final S scheduledExecutorService) {
        testThreadPoolManager = new TestThreadPoolManager<>(executorService, scheduledExecutorService);
    }

    /**
     * Start the test fixture.<br/>
     * This overload uses the default configuration and the default
     * test thread pool manager.
     *
     * @param plugin the plugin to be tested
     * @param historicalBlockFacility the historical block facility to be used
     */
    public void start(@NonNull final P plugin, @NonNull final HistoricalBlockFacility historicalBlockFacility) {
        start(plugin, historicalBlockFacility, null, null);
    }

    public void start(
            @NonNull final P plugin,
            @NonNull final HistoricalBlockFacility historicalBlockFacility,
            @Nullable final Map<String, String> configOverrides) {
        start(plugin, historicalBlockFacility, null, configOverrides);
    }

    public void start(
            @NonNull final P plugin,
            @NonNull final HistoricalBlockFacility historicalBlockFacility,
            @Nullable final List<BlockNodePlugin> additionalPlugins) {
        start(plugin, historicalBlockFacility, additionalPlugins, Map.of());
    }

    public void start(
            @NonNull final P plugin,
            @NonNull final HistoricalBlockFacility historicalBlockFacility,
            @Nullable final List<BlockNodePlugin> additionalPlugins,
            @Nullable final Map<String, String> configOverrides) {
        start(plugin, historicalBlockFacility, additionalPlugins, configOverrides, Map.of());
    }

    /**
     * Start the test fixture with the given plugin, historical block facility, additional plugins,
     * configuration overrides and converters. Equivalent to calling {@link #doInit} then
     * {@link #doStart}.
     *
     * @param plugin the plugin to be tested
     * @param historicalBlockFacility the historical block facility to be used
     * @param additionalPlugins additional test plugins to be initialized and started
     * @param configOverrides a map of configuration overrides to be applied to the loaded configuration
     * @param converters an optional map of custom converters to be used for the configuration
     */
    public void start(
            @NonNull final P plugin,
            @NonNull final HistoricalBlockFacility historicalBlockFacility,
            @Nullable final List<BlockNodePlugin> additionalPlugins,
            @Nullable final Map<String, String> configOverrides,
            @NonNull final Map<Class<?>, ConfigConverter<?>> converters) {
        doInit(plugin, historicalBlockFacility, additionalPlugins, configOverrides, converters);
        doStart();
    }

    /**
     * Creates the {@link ServiceBuilder} that the historical block facility, any additional plugins,
     * and the plugin under test are initialized against in {@link #doInit}. The default records every
     * registration in a {@link RecordingServiceBuilder}; override to supply a custom builder — for
     * example one that mounts the registered services on a real web server for socket-level tests.
     *
     * @return the ServiceBuilder passed to each {@code init(...)} call in {@link #doInit}
     */
    protected ServiceBuilder createServiceBuilder() {
        return new RecordingServiceBuilder();
    }

    /**
     * Initialise the test context and call {@code plugin.init()} without starting the plugin.
     *
     * <p>Use this together with {@link #doStart} when a
     * test needs to simulate {@code BlockNodeApp} loading application state files between
     * {@code plugin.init()} and {@code plugin.start()}:
     *
     * <pre>{@code
     * doInit(plugin, historicalFacility, null, null, Map.of());
     * doStart();
     * }</pre>
     *
     * @param plugin the plugin to be tested
     * @param historicalBlockFacility the historical block facility to be used
     * @param additionalPlugins additional test plugins to be initialized and started
     * @param configOverrides a map of configuration overrides to be applied to the loaded configuration
     * @param converters an optional map of custom converters to be used for the configuration
     */
    protected void doInit(
            @NonNull final P plugin,
            @NonNull final HistoricalBlockFacility historicalBlockFacility,
            @Nullable final List<BlockNodePlugin> additionalPlugins,
            @Nullable final Map<String, String> configOverrides,
            @NonNull final Map<Class<?>, ConfigConverter<?>> converters) {

        Objects.requireNonNull(plugin);
        Objects.requireNonNull(historicalBlockFacility);
        Objects.requireNonNull(converters);

        this.plugin = plugin;
        this.activeHistoricalBlockFacility = historicalBlockFacility;
        org.hiero.block.node.app.fixtures.logging.CleanColorfulFormatter.makeLoggingColorful();
        // Build the configuration; autoDiscoverExtensions() picks up the ConfigurationExtension of the plugin under
        // test (and any other module on the test classpath), the same source of truth BlockNodeApp uses in production.
        ConfigurationBuilder configurationBuilder =
                ConfigurationBuilder.create().autoDiscoverExtensions();
        if (configOverrides != null) {
            for (Entry<String, String> override : configOverrides.entrySet()) {
                configurationBuilder = configurationBuilder.withValue(override.getKey(), override.getValue());
            }
        }
        for (Entry<Class<?>, ConfigConverter<?>> entry : converters.entrySet()) {
            configurationBuilder = withConverter(configurationBuilder, entry.getKey(), entry.getValue());
        }
        final Configuration configuration = configurationBuilder.build();
        // create metrics
        metricsRegistry = MetricRegistry.builder().build();
        // mock health facility
        final HealthFacility healthFacility = new TestHealthFacility();

        // create block node context with no address book
        blockNodeContext = new BlockNodeContext(
                configuration,
                metricsRegistry,
                healthFacility,
                blockMessaging,
                historicalBlockFacility,
                this,
                new ServiceLoaderFunction(),
                testThreadPoolManager,
                buildBlockNodeVersions());
        final ServiceBuilder testServiceBuilder = createServiceBuilder();
        // initialize the block messaging facility
        historicalBlockFacility.init(blockNodeContext, testServiceBuilder);
        // if HistoricalBlockFacility is a BlockItemHandler, register it with the messaging facility
        if (historicalBlockFacility instanceof BlockItemHandler blockItemHandler) {
            blockMessaging.registerBlockItemHandler(
                    blockItemHandler, false, historicalBlockFacility.getClass().getSimpleName());
        }
        // if HistoricalBlockFacility is a BlockNotificationHandler, register it with the messaging facility
        if (historicalBlockFacility instanceof BlockNotificationHandler blockNotificationHandler) {
            blockMessaging.registerBlockNotificationHandler(
                    blockNotificationHandler,
                    false,
                    historicalBlockFacility.getClass().getSimpleName());
        }
        // if HistoricalBlockFacility is a VerifiedBlockHandler, register it with the messaging facility
        if (historicalBlockFacility instanceof VerifiedBlockHandler verifiedBlockHandler) {
            blockMessaging.registerVerifiedBlockHandler(
                    verifiedBlockHandler,
                    false,
                    historicalBlockFacility.getClass().getSimpleName());
        }
        if (additionalPlugins != null) {
            for (final BlockNodePlugin additionalPlugin : additionalPlugins) {
                additionalPlugin.init(blockNodeContext, testServiceBuilder);
                additionalPlugin.start();
            }
        }
        // init plugin (but do not start — caller decides when to start via doStart())
        plugin.init(blockNodeContext, testServiceBuilder);
    }

    /**
     * Start the historical block facility and the plugin under test. Call this after
     * {@link #doInit}.
     */
    protected void doStart() {
        activeHistoricalBlockFacility.start();
        plugin.start();
    }

    /**
     * Teardown after each.
     */
    @AfterEach
    public void tearDown() throws IOException {
        testThreadPoolManager.shutdownNow();
        if (metricsRegistry != null) metricsRegistry.close();
    }

    /**
     * Get a metric from the metrics registry.
     *
     * @param metricKey the key of the metric to get
     * @param <M> the type of the metric
     * @return the metric
     */
    @NonNull
    protected <M extends Metric> M getMetric(MetricKey<M> metricKey) {
        return metricsRegistry.getMetric(metricKey);
    }

    /**
     * Wildcard-capture helper: unifies the two independent {@code ?} wildcards from
     * {@code Map<Class<?>, ConfigConverter<?>>} into a single type parameter {@code T} so that
     * {@link ConfigurationBuilder#withConverter(Class, ConfigConverter)} can be called without
     * an "incompatible equality constraint" compile error.
     */
    @SuppressWarnings("unchecked")
    private static <T> ConfigurationBuilder withConverter(
            ConfigurationBuilder builder, Class<?> type, ConfigConverter<?> converter) {
        return builder.withConverter((Class<T>) type, (ConfigConverter<T>) converter);
    }

    /**
     * Build a BlockNodeVersions instance to be used for testing
     */
    private BlockNodeVersions buildBlockNodeVersions() {
        List<PluginVersion> pluginVersions = Stream.of(plugin.version()).toList();
        return BlockNodeVersions.newBuilder()
                .blockNodeVersion(SemanticVersionUtility.from(this.getClass()))
                .streamProtoVersion(SemanticVersionUtility.from(Block.class))
                .installedPluginVersions(pluginVersions)
                .build();
    }

    /**
     * Allow plugins to update the TssData for this BlockNodeApp
     *
     * @param tssData - The TssData to be updated on the `BlockNodeContext`
     */
    @Override
    public void updateTssData(TssData tssData) {
        if (tssData == null) return;
        this.currentTssData = tssData;
        tssDataByStartBlock.put(tssData.validFromBlock(), tssData);
        blockMessaging.sendTssDataUpdate(new TssDataNotification(tssData));
    }

    public boolean updateAddressBook(NodeAddressBook nodeAddressBook) {
        final RangedAddressBookHistory history = RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(org.hiero.block.api.RangedNodeAddressBook.newBuilder()
                        .addressBook(nodeAddressBook)
                        .startBlock(0)
                        .endBlock(-1)
                        .build()))
                .build();
        return updateAddressBookHistory(history);
    }

    @Override
    public boolean updateAddressBookHistory(RangedAddressBookHistory history) {
        this.currentAddressBookHistory = history;
        blockMessaging.sendAddressBookHistoryUpdate(new AddressBookHistoryNotification(history));
        return true;
    }

    @Override
    public NodeAddressBook getAddressBookForBlock(long blockNum) {
        final RangedAddressBookHistory history = currentAddressBookHistory;
        if (history == null) {
            return null;
        }
        for (final RangedNodeAddressBook entry : history.addressBooks()) {
            if (blockNum >= entry.startBlock() && (entry.endBlock() == -1 || blockNum <= entry.endBlock())) {
                return entry.addressBook();
            }
        }
        return null;
    }

    @Override
    public TssData tssData() {
        return currentTssData;
    }

    /**
     * The TSS data reported through {@link #updateTssData}, by block range: each entry is valid until the block before
     * the next one, and the last is open ended.
     */
    @Override
    public RangedTssDataHistory rangedTssDataHistory() {
        final List<TssData> updates = List.copyOf(tssDataByStartBlock.values());
        if (updates.isEmpty()) {
            return null;
        }
        final List<RangedTssData> ranges = new ArrayList<>();
        for (int i = 0; i < updates.size(); i++) {
            final TssData data = updates.get(i);
            final long end = i + 1 < updates.size() ? updates.get(i + 1).validFromBlock() - 1 : -1L;
            ranges.add(RangedTssData.newBuilder()
                    .tssData(data)
                    .startBlock(data.validFromBlock())
                    .endBlock(end)
                    .build());
        }
        return RangedTssDataHistory.newBuilder().tssData(ranges).build();
    }

    @Override
    public RangedAddressBookHistory rangedAddressBookHistory() {
        return currentAddressBookHistory;
    }

    @Override
    public List<BlockRange> storedBlocks() {
        return storedBlocks;
    }

    @Override
    public void addStoredBlockRange(final BlockRange blockRange) {
        appStoredBlocks.add(blockRange);
    }

    @Override
    public long nextExpectedBlock() {
        return nextExpectedBlock;
    }

    @Override
    public long nextExpectedPublisherBlock() {
        return nextExpectedPublisherBlock;
    }

    @Override
    public void updateExpectedBlock(final long updatedExpectedBlock) {
        nextExpectedBlock = updatedExpectedBlock;
    }

    public void replaceAvailableBlocks(final List<BlockRange> availableBlocks) {
        this.availableBlocks = Objects.requireNonNull(availableBlocks);
        blockMessaging.sendAvailableBlocksUpdate(new AvailableBlocksNotification(availableBlocks));
    }

    public void replaceStoredBlocks(final List<BlockRange> storedBlocks) {
        this.storedBlocks = Objects.requireNonNull(storedBlocks);
        blockMessaging.sendStoredBlocksUpdate(new StoredBlocksNotification(storedBlocks));
    }

    /**
     * Records a stored-block range and delivers the merged stored+available notification to the plugin,
     * mirroring how {@code BlockNodeApp} dispatches a {@code StoredBlocksNotification} whenever stored
     * blocks change. Use this (instead of touching {@link #appStoredBlocks} directly) when a test needs
     * the plugin to observe a stored-block update after {@link #doStart} has been called.
     *
     * @param blockRange the contiguous range of block numbers being reported as stored
     */
    public void updateStoredBlocks(BlockRange blockRange) {
        appStoredBlocks.add(blockRange);
        refreshContext();
    }

    /**
     * Recomputes the merged stored+available ranges from the current {@link #appStoredBlocks} and the
     * active {@link HistoricalBlockFacility}'s available blocks, and dispatches the corresponding
     * notifications. Mirrors how {@code BlockNodeApp}'s update methods re-merge the two sets and
     * dispatch directly on change. Call this after directly mutating the historical block facility's
     * available blocks (e.g. via block items sent through the test messaging facility) so the plugin
     * observes the change without waiting for a real notification.
     */
    protected void refreshContext() {
        final ConcurrentBlockRangeSet merged = new ConcurrentBlockRangeSet();
        merged.addAll(appStoredBlocks);
        merged.addAll(activeHistoricalBlockFacility.availableBlocks());
        final List<BlockRange> mergedRanges = merged.streamRanges().toList();
        final List<BlockRange> available =
                activeHistoricalBlockFacility.availableBlocks().streamRanges().toList();
        storedBlocks = mergedRanges;
        blockMessaging.sendStoredBlocksUpdate(new StoredBlocksNotification(mergedRanges));
        blockMessaging.sendAvailableBlocksUpdate(new AvailableBlocksNotification(available));
    }

    @Override
    public NetworkData knownPublishers() {
        return TestApplicationStateFacility.DEFAULT_NETWORK_DATA;
    }

    @Override
    public NetworkData inboundPartners() {
        return TestApplicationStateFacility.DEFAULT_NETWORK_DATA;
    }

    @Override
    public NetworkData outboundPartners() {
        return TestApplicationStateFacility.DEFAULT_NETWORK_DATA;
    }

    @Override
    public NetworkData backfillSources() {
        return TestApplicationStateFacility.DEFAULT_NETWORK_DATA;
    }

    @Override
    public void updateBackfillSources(NetworkData sources) {
        // Do nothing
    }

    @Override
    public void addAvailableBlockRange(final BlockProviderPlugin provider, final BlockRange blockRange) {
        // Available blocks are read live from the active historical block facility; only record as stored.
        appStoredBlocks.add(blockRange);
        reportedAvailableRanges.add(blockRange);
    }

    @Override
    public void removeAvailableBlockRange(final BlockProviderPlugin provider, final BlockRange blockRange) {
        // Available blocks are read live from the active historical block facility; only record the call.
        reportedRemovedRanges.add(blockRange);
    }

    /// The ranges providers have reported as available to the facility so far, in call order.
    protected List<BlockRange> reportedAvailableRanges() {
        return List.copyOf(reportedAvailableRanges);
    }

    /// The ranges providers have reported as removed from the facility so far, in call order.
    protected List<BlockRange> reportedRemovedRanges() {
        return List.copyOf(reportedRemovedRanges);
    }

    @Override
    public List<BlockRange> availableBlocks() {
        return availableBlockSet().streamRanges().toList();
    }

    @Override
    public BlockRangeSet availableBlockSet() {
        return activeHistoricalBlockFacility == null
                ? new ConcurrentBlockRangeSet()
                : activeHistoricalBlockFacility.availableBlocks();
    }

    @Override
    public Optional<BlockProviderPlugin> blockProvider(final long blockNumber) {
        return Optional.empty();
    }
}
