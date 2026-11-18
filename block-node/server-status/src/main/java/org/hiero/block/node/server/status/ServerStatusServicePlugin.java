// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.server.status;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.TRACE;
import static java.lang.System.Logger.Level.WARNING;
import static java.util.Objects.requireNonNull;

import com.hedera.hapi.node.base.NodeAddressBook;
import com.swirlds.config.api.Configuration;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.hiero.block.api.AddressBookRequest;
import org.hiero.block.api.AddressBookResponse;
import org.hiero.block.api.BlockNodeServiceInterface;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.ServerStatusDetailRequest;
import org.hiero.block.api.ServerStatusDetailResponse;
import org.hiero.block.api.ServerStatusRequest;
import org.hiero.block.api.ServerStatusResponse;
import org.hiero.block.api.TssData;
import org.hiero.block.api.TssDataRequest;
import org.hiero.block.api.TssDataResponse;
import org.hiero.block.node.app.config.GlobalThrottleConfig;
import org.hiero.block.node.app.config.node.NodeConfig;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.ApplicationStateNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.AvailableBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.throttle.PerClientThrottleSettings;
import org.hiero.block.node.spi.throttle.ThrottleSpec;
import org.hiero.metrics.LongCounter;
import org.hiero.metrics.core.MetricKey;
import org.hiero.metrics.core.MetricRegistry;

/**
 * Plugin that implements the BlockNodeService and provides the 'serverStatus' RPC.
 */
public class ServerStatusServicePlugin
        implements BlockNodePlugin, BlockNodeServiceInterface, ApplicationStateNotificationHandler, ThrottleSpec {
    /** Metric key for the number of server status requests */
    public static final MetricKey<LongCounter> METRIC_SERVER_STATUS_REQUESTS =
            MetricKey.of("server_status_requests", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of server status details requests */
    public static final MetricKey<LongCounter> METRIC_SERVER_STATUS_DETAILS_REQUESTS =
            MetricKey.of("server_status_details_requests", LongCounter.class).addCategory(METRICS_CATEGORY);

    /** The logger for this class. */
    private final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** The application state facility, the authority on stored and available blocks */
    private ApplicationStateFacility applicationState;
    /** The block node context, used to provide access to facilities */
    private volatile BlockNodeContext blockNodeContext;
    /** The earliest block number this node is configured to manage */
    private long earliestManagedBlock;
    /** Counter for the number of status requests */
    private LongCounter.Measurement requestStatusCounter;
    /** Counter for the number of detail requests */
    private LongCounter.Measurement requestDetailCounter;
    /** Scheduler for the periodic status heartbeat; null when the heartbeat is disabled. */
    private ScheduledExecutorService heartbeatExecutor;
    // Individual volatile state fields updated by ApplicationStateNotificationHandler
    private volatile List<BlockRange> storedBlocks = List.of();
    private volatile List<BlockRange> availableBlocks = List.of();
    private volatile TssData tssData = null;
    private volatile RangedAddressBookHistory rangedAddressBookHistory = null;
    /**
     * This service's per-client throttle settings, computed once in {@link #init}; see {@link ThrottleSpec}.
     * {@code serverStatus} and {@code serverStatusDetail} each have their own settings and client-state table.
     */
    private volatile Map<String, PerClientThrottleSettings> throttleSettings;
    /** This service's node-wide concurrency ceilings per method, computed once in {@link #init}; see {@link ThrottleSpec}. */
    private volatile Map<String, Integer> globalConcurrencyCeilings;

    /**
     * Handle a request for server status
     *
     * @param request the request containing the available blocks, state snapshot status and software version
     * @return the response containing the block or an error status
     */
    @Override
    @NonNull
    public ServerStatusResponse serverStatus(@NonNull final ServerStatusRequest request) {
        requestStatusCounter.increment();

        final ApplicationStateFacility stateFacility = blockNodeContext.applicationStateFacility();
        final ServerStatusResponse.Builder serverStatusResponseBuilder = ServerStatusResponse.newBuilder();
        // Read min and max from a single reference so both come from a consistent snapshot
        final BlockRangeSet availableBlocks = applicationState.availableBlockSet();
        final long firstAvailableBlock = availableBlocks.min();
        final long highestAvailableBlock = availableBlocks.max();
        final long nextExpectedBlock = resolveNextExpectedBlock(
                stateFacility.nextExpectedBlock(), stateFacility.nextExpectedPublisherBlock(), earliestManagedBlock);

        // TODO(#579) Should get from state config or status, which would be provided by
        //     calls to the responsible plugin.
        boolean onlyLatestState = true;

        // TODO(#1139) Should construct a block node version object from application config,
        //     which would be provided from the application state

        // Build the response
        ServerStatusResponse response = serverStatusResponseBuilder
                .firstAvailableBlock(firstAvailableBlock)
                .lastAvailableBlock(highestAvailableBlock)
                .nextExpectedBlock(nextExpectedBlock)
                .onlyLatestState(onlyLatestState)
                .build();

        // Log request and response
        LOGGER.log(
                TRACE, "Received server status request: {0}, and will respond with response: {1}", request, response);

        return response;
    }

    /**
     * Handle a request for server status details
     *
     * @param request the request, whose flags leave out the version information, the available ranges, the stored
     *     ranges, the address book or the TSS data
     * @return the response with the parts that were not excluded
     */
    @Override
    @NonNull
    @SuppressWarnings("deprecation")
    public ServerStatusDetailResponse serverStatusDetail(@NonNull final ServerStatusDetailRequest request) {
        requestDetailCounter.increment();

        // Capture volatile snapshots for a consistent read within this call.
        final List<BlockRange> localAvailable = availableBlocks;
        final List<BlockRange> localStored = storedBlocks;
        final TssData localTss = tssData;
        final RangedAddressBookHistory localHistory = rangedAddressBookHistory;

        // The TSS data and the address book are deprecated in favour of dedicated calls. They are still returned by
        // default for one release so that older clients keep working. The address book is the large part of the
        // response.
        final ServerStatusDetailResponse.Builder response = ServerStatusDetailResponse.newBuilder()
                .tssData(localTss)
                .nodeAddressBook(latestAddressBook(localHistory))
                .rangedAddressBookHistory(localHistory);

        if (!request.excludeVersions()) {
            response.versionInformation(blockNodeContext.blockNodeVersions());
        }
        if (!request.excludeAvailableRanges()) {
            response.availableRanges(localAvailable);
        }
        if (!request.excludeStoredRanges()) {
            response.storedRanges(localStored);
        }
        return response.build();
    }

    /**
     * Handle a request for the address book
     *
     * @param request the request, whose flag leaves out the address book history
     * @return the response with the most recent address book, and the history unless it was excluded
     */
    @Override
    @NonNull
    public AddressBookResponse getAddressBook(@NonNull final AddressBookRequest request) {
        // Capture a volatile snapshot for a consistent read within this call.
        final RangedAddressBookHistory localHistory = rangedAddressBookHistory;
        final AddressBookResponse.Builder response =
                AddressBookResponse.newBuilder().nodeAddressBook(latestAddressBook(localHistory));
        if (!request.excludeHistory()) {
            response.rangedAddressBookHistory(localHistory);
        }
        return response.build();
    }

    /**
     * Handle a request for the TSS data
     *
     * @param request the request, whose flag leaves out the TSS data history
     * @return the response with the most recent TSS data and, unless the request excludes it, the history of the TSS
     *     data by block range
     */
    @Override
    @NonNull
    public TssDataResponse getTssData(@NonNull final TssDataRequest request) {
        final TssDataResponse.Builder response = TssDataResponse.newBuilder().tssData(tssData);
        if (!request.excludeHistory()) {
            response.rangedTssDataHistory(
                    blockNodeContext.applicationStateFacility().rangedTssDataHistory());
        }
        return response.build();
    }

    /**
     * Derive the latest address book from the history: the address book of its last era.
     *
     * @param history the address book history, or null if none is known yet
     * @return the latest address book, or null if there is none
     */
    private static NodeAddressBook latestAddressBook(final RangedAddressBookHistory history) {
        return history != null && !history.addressBooks().isEmpty()
                ? history.addressBooks().getLast().addressBook()
                : null;
    }

    // ==== BlockNodePlugin Methods ====================================================================================
    @Override
    public String name() {
        return "ServerStatusServicePlugin";
    }

    @Override
    public void init(@NonNull final BlockNodeContext context, @NonNull final ServiceBuilder serviceBuilder) {
        requireNonNull(serviceBuilder);
        this.blockNodeContext = requireNonNull(context);
        this.applicationState = requireNonNull(context.applicationStateFacility());
        this.earliestManagedBlock =
                context.configuration().getConfigData(NodeConfig.class).earliestManagedBlock();

        final MetricRegistry metricRegistry = context.metricRegistry();

        // Create the metrics for server status
        requestStatusCounter = metricRegistry
                .register(LongCounter.builder(METRIC_SERVER_STATUS_REQUESTS)
                        .setDescription("Number of server status requests"))
                .getOrCreateNotLabeled();

        // Create the metrics for server status
        requestDetailCounter = metricRegistry
                .register(LongCounter.builder(METRIC_SERVER_STATUS_DETAILS_REQUESTS)
                        .setDescription("Number of server status details requests"))
                .getOrCreateNotLabeled();

        final Configuration configuration = context.configuration();
        this.throttleSettings = Map.of(
                BlockNodeServiceInterface.BlockNodeServiceMethod.serverStatus.name(),
                configuration.getConfigData(ServerStatusThrottleConfig.class).toSettings(),
                BlockNodeServiceInterface.BlockNodeServiceMethod.serverStatusDetail.name(),
                configuration
                        .getConfigData(ServerStatusDetailThrottleConfig.class)
                        .toSettings(),
                BlockNodeServiceInterface.BlockNodeServiceMethod.getAddressBook.name(),
                configuration
                        .getConfigData(ServerStatusAddressBookThrottleConfig.class)
                        .toSettings(),
                BlockNodeServiceInterface.BlockNodeServiceMethod.getTssData.name(),
                configuration
                        .getConfigData(ServerStatusTssDataThrottleConfig.class)
                        .toSettings());
        final GlobalThrottleConfig globalThrottleConfig = configuration.getConfigData(GlobalThrottleConfig.class);
        this.globalConcurrencyCeilings = Map.of(
                BlockNodeServiceInterface.BlockNodeServiceMethod.serverStatus.name(),
                globalThrottleConfig.serverStatusMaxConcurrent(),
                BlockNodeServiceInterface.BlockNodeServiceMethod.serverStatusDetail.name(),
                globalThrottleConfig.serverStatusDetailMaxConcurrent(),
                BlockNodeServiceInterface.BlockNodeServiceMethod.getAddressBook.name(),
                globalThrottleConfig.getAddressBookMaxConcurrent(),
                BlockNodeServiceInterface.BlockNodeServiceMethod.getTssData.name(),
                globalThrottleConfig.getTssDataMaxConcurrent());

        // Register this service; a null port (the default) shares server.port
        final Integer port =
                context.configuration().getConfigData(ServerStatusConfig.class).port();
        serviceBuilder.registerGrpcService(port, this);
        context.blockMessaging().registerApplicationStateNotificationHandler(this, false, name());
    }

    /// {@inheritDoc}
    @NonNull
    @Override
    public Map<String, PerClientThrottleSettings> perClientSettings() {
        return throttleSettings;
    }

    /// {@inheritDoc}
    @NonNull
    @Override
    public Map<String, Integer> globalConcurrencyCeilings() {
        return globalConcurrencyCeilings;
    }

    @Override
    public void start() {
        final int periodSeconds = blockNodeContext
                .configuration()
                .getConfigData(ServerStatusConfig.class)
                .heartbeatPeriodSeconds();
        if (periodSeconds <= 0) {
            LOGGER.log(DEBUG, "Server status heartbeat disabled (heartbeatPeriodSeconds={0})", periodSeconds);
            return;
        }
        heartbeatExecutor = blockNodeContext
                .threadPoolManager()
                .createSingleThreadScheduledExecutor("server-status-heartbeat", this::onHeartbeatThreadException);
        heartbeatExecutor.scheduleAtFixedRate(this::runHeartbeat, periodSeconds, periodSeconds, TimeUnit.SECONDS);
        LOGGER.log(DEBUG, "Server status heartbeat scheduled every {0}s", periodSeconds);
    }

    @Override
    public void stop() {
        blockNodeContext.blockMessaging().unregisterApplicationStateNotificationHandler(this);
        if (heartbeatExecutor == null) {
            return;
        }
        // Stop scheduling new runs and let an in-flight heartbeat finish before forcing termination,
        // so we do not interrupt logStatusHeartbeat() mid-emit.
        heartbeatExecutor.shutdown();
        try {
            if (!heartbeatExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                heartbeatExecutor.shutdownNow();
            }
        } catch (final InterruptedException e) {
            heartbeatExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /// Runs one heartbeat, guarding against exceptions so a single failure does not cancel the
    /// fixed-rate schedule.
    private void runHeartbeat() {
        try {
            logStatusHeartbeat();
        } catch (final RuntimeException e) {
            LOGGER.log(WARNING, "Failed to emit server status heartbeat", e);
        }
    }

    /// Resolves the `nextExpectedBlock` reported by `serverStatus`. The publisher manager value wins
    /// when it is set; until then the value the publisher plugin learned from a `BehindPublisher`
    /// response is used. A result below `earliestManagedBlock` means this node accepts any block up
    /// to it, so it is reported as unknown.
    ///
    /// @param managerExpectedBlock the next expected block set by the publisher manager, or `-1`
    /// @param publisherExpectedBlock the next expected block learned from `BehindPublisher`, or `-1`
    /// @param earliestManagedBlock the earliest block this node manages
    /// @return the next expected block, or `-1` when unknown
    static long resolveNextExpectedBlock(
            final long managerExpectedBlock, final long publisherExpectedBlock, final long earliestManagedBlock) {
        final long nextExpectedBlock =
                managerExpectedBlock != UNKNOWN_BLOCK_NUMBER ? managerExpectedBlock : publisherExpectedBlock;
        return nextExpectedBlock < earliestManagedBlock ? UNKNOWN_BLOCK_NUMBER : nextExpectedBlock;
    }

    /// Emits the single periodic `INFO` status line: the available block range and next expected
    /// block, with both of its sources. This is the one progression signal available to operators
    /// at `INFO` without enabling `DEBUG`; per-block progress is intentionally left to metrics.
    void logStatusHeartbeat() {
        if (!LOGGER.isLoggable(INFO)) {
            return;
        }
        final BlockRangeSet availableBlocks = applicationState.availableBlockSet();
        final ApplicationStateFacility stateFacility = blockNodeContext.applicationStateFacility();
        final long managerExpectedBlock = stateFacility.nextExpectedBlock();
        final long publisherExpectedBlock = stateFacility.nextExpectedPublisherBlock();
        LOGGER.log(
                INFO,
                "Status heartbeat: oldestBlock={0} newestBlock={1} nextExpected={2} managerNextExpected={3} publisherNextExpected={4}",
                availableBlocks.min(),
                availableBlocks.max(),
                resolveNextExpectedBlock(managerExpectedBlock, publisherExpectedBlock, earliestManagedBlock),
                managerExpectedBlock,
                publisherExpectedBlock);
    }

    /// Logs an uncaught exception escaping the heartbeat thread at `WARNING`: the heartbeat is a
    /// best-effort diagnostic signal, so a failed thread degrades observability but is not itself a
    /// node failure warranting `ERROR`.
    private void onHeartbeatThreadException(final Thread thread, final Throwable throwable) {
        LOGGER.log(WARNING, "Uncaught exception in server-status heartbeat thread", throwable);
    }

    @Override
    public void handleTssDataUpdate(final TssDataNotification notification) {
        this.tssData = notification.tssData();
    }

    @Override
    public void handleAddressBookHistoryUpdate(final AddressBookHistoryNotification notification) {
        this.rangedAddressBookHistory = notification.rangedAddressBookHistory();
    }

    @Override
    public void handleStoredBlocksUpdate(final StoredBlocksNotification notification) {
        this.storedBlocks = notification.storedBlocks();
    }

    @Override
    public void handleAvailableBlocksUpdate(final AvailableBlocksNotification notification) {
        this.availableBlocks = notification.availableBlocks();
    }
}
