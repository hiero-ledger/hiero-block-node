// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.state;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;
import static org.hiero.block.node.app.state.ApplicationStateUtility.filterToUniqueConnections;
import static org.hiero.block.node.app.state.ApplicationStateUtility.isNewerHistory;
import static org.hiero.block.node.app.state.ApplicationStateUtility.loadNetworkData;
import static org.hiero.block.node.app.state.ApplicationStateUtility.mergeDuplicateEras;
import static org.hiero.block.node.app.state.ApplicationStateUtility.mergeRanges;
import static org.hiero.block.node.app.state.ApplicationStateUtility.publisherConnectionsFrom;
import static org.hiero.block.node.app.state.ApplicationStateUtility.validateAddressBook;
import static org.hiero.block.node.base.ParseHelper.standardParse;

import com.hedera.hapi.node.base.NodeAddressBook;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.IOException;
import java.lang.System.Logger;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.NetworkConnection;
import org.hiero.block.api.NetworkData;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.RangedNodeAddressBook;
import org.hiero.block.api.RangedTssData;
import org.hiero.block.api.RangedTssDataHistory;
import org.hiero.block.api.TssData;
import org.hiero.block.internal.BlockRangesState;
import org.hiero.block.node.base.ranges.CombinedBlockRangeSet;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.base.ranges.ImmutableBlockRangeSet;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.AvailableBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.BlockNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.NextExpectedPublisherBlockNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.historicalblocks.BlockProviderPlugin;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.metrics.ObservableGauge;
import org.hiero.metrics.core.MetricKey;

/// The block node application state facility. This plugin owns the mutable application state
/// (TSS data, address book history, stored and available block ranges, and the connection sets
/// reported by the `/statusz` endpoints), persists it to disk, and dispatches changes to the other
/// plugins through the messaging facility.
///
/// The messaging facility must be started before this plugin, because loading the persisted state
/// dispatches notifications immediately. The plugin must also be initialized before any block
/// provider plugin, because providers may report blocks from their own `init()`.
///
/// ## Failure handling
/// The update methods (`updateTssData`, `updateAddressBookHistory`, `addStoredBlockRange`,
/// `addAvailableBlockRange`, `removeAvailableBlockRange`) install the new value in memory and hand the persist
/// and notification work to a single dispatcher thread. A failure in that work never reaches the calling plugin:
/// - a failed write of a state file is logged at WARNING and the notification is still sent, so the
///   plugins stay informed even when the file could not be written;
/// - any other exception thrown by a sync, for example from the messaging facility, goes to
///   `ApplicationStateUtility#uncaughtExceptionHandler`, which logs it at WARNING, and the dispatcher
///   keeps running for later updates;
/// - once the facility is stopped, syncs are dropped (see [#dispatch]), because the value is already
///   held in memory.
///
/// Exceptions from loading the persisted state in `start()` are the exception: they propagate to the
/// application, so a corrupt bootstrap file aborts startup.
public class ApplicationStateFacilityPlugin implements ApplicationStateFacility, BlockNotificationHandler {
    /// An address book history paired with the lookup index built from it, so both can be
    /// installed with one compare-and-set.
    ///
    /// @param history the current history, null until the first one is accepted
    /// @param index the index built from that history
    record AddressBookState(RangedAddressBookHistory history, NavigableMap<Long, RangedNodeAddressBook> index) {
        /// The state before any history has been accepted.
        static final AddressBookState EMPTY =
                new AddressBookState(null, Collections.unmodifiableNavigableMap(new TreeMap<>()));
    }

    /// The available blocks (union across all providers) and the stored blocks (the stored set merged with
    /// the available blocks), derived together from one view of the live state.
    ///
    /// @param available the available block ranges, in ascending order
    /// @param stored the stored block ranges, in ascending order
    /// @param availableSet the available blocks as an immutable set, built once so readers need no copy
    record BlockRangesSnapshot(List<BlockRange> available, List<BlockRange> stored, BlockRangeSet availableSet) {
        /// The state before any blocks have been reported.
        static final BlockRangesSnapshot EMPTY =
                new BlockRangesSnapshot(List.of(), List.of(), new ImmutableBlockRangeSet(List.of()));

        /// Creates a snapshot, building the immutable set from the available ranges.
        BlockRangesSnapshot(final List<BlockRange> available, final List<BlockRange> stored) {
            this(available, stored, new ImmutableBlockRangeSet(available));
        }
    }

    /// The logger for this class.
    private static final Logger LOGGER = System.getLogger(ApplicationStateFacilityPlugin.class.getCanonicalName());
    /// Metric key for the oldest historical block available
    public static final MetricKey<ObservableGauge> METRIC_APP_HISTORICAL_OLDEST_BLOCK =
            MetricKey.of("app_historical_oldest_block", ObservableGauge.class).addCategory(METRICS_CATEGORY);
    /// Metric key for the newest historical block available
    public static final MetricKey<ObservableGauge> METRIC_APP_HISTORICAL_NEWEST_BLOCK =
            MetricKey.of("app_historical_newest_block", ObservableGauge.class).addCategory(METRICS_CATEGORY);
    /// Number of stored blocks between automatic persistence of the block range sets
    private static final long BLOCK_RANGE_PERSIST_INTERVAL = 1000;

    /// The block node context, set in [#init]. Volatile because plugin threads read it.
    private volatile BlockNodeContext context;
    /// The configuration for the application state facility, set in [#init].
    private volatile ApplicationStateConfig appStateConfig;
    /// The current TSS data. Compare-and-set, not plainly assigned: verification threads and the
    /// TSS bootstrap scanner both update it, and check-then-assign lets older data win.
    final AtomicReference<TssData> currentTssData = new AtomicReference<>();
    /// Every TSS data this node has installed, by the block it is valid from. A candidate is installed only when it
    /// is valid from a later block than the current one, so the entries are exactly the installed values.
    final ConcurrentSkipListMap<Long, TssData> tssDataByStartBlock = new ConcurrentSkipListMap<>();
    /// The current RSA address-book history and its lookup index, installed together so a reader
    /// never sees an index built from a different history. Compare-and-set for the same reason as
    /// currentTssData: the RSA bootstrap plugin updates it from two independent executors.
    final AtomicReference<AddressBookState> addressBookState = new AtomicReference<>(AddressBookState.EMPTY);
    /// The current available and stored block lists, installed together so they always come from the same
    /// moment. Provider threads update it concurrently, so it is updated with `getAndUpdate` in
    /// `refreshBlockRanges` rather than plainly assigned.
    final AtomicReference<BlockRangesSnapshot> blockRanges = new AtomicReference<>(BlockRangesSnapshot.EMPTY);
    /// The blocks each provider plugin reports it provides. The available blocks are the union of these sets.
    final ConcurrentMap<BlockProviderPlugin, ConcurrentBlockRangeSet> providerBlocks = new ConcurrentHashMap<>();
    /// Blocks reported as stored, including those reported as available
    final ConcurrentBlockRangeSet storedBlocks = new ConcurrentBlockRangeSet();
    /// Known inbound publishers loaded from configuration on startup; exposed for /statusz/inbound.
    private final AtomicReference<NetworkData> knownPublishers = new AtomicReference<>(NetworkData.DEFAULT);
    /// Designated inbound partners loaded from configuration on startup; exposed for /statusz/inbound.
    private final AtomicReference<NetworkData> inboundPartners = new AtomicReference<>(NetworkData.DEFAULT);
    /// Designated outbound partners loaded from configuration on startup; exposed for /statusz/outbound.
    private final AtomicReference<NetworkData> outboundPartners = new AtomicReference<>(NetworkData.DEFAULT);
    /// Backfill source connections reported by the backfill plugin; exposed for both /statusz endpoints.
    private final AtomicReference<NetworkData> backfillSources = new AtomicReference<>(NetworkData.DEFAULT);
    /// Block count at the time of the last scheduled persist; only read/written by the dispatcher thread
    private long lastPersistedBlockCount = 0;
    /// The single thread executor that runs every persist and notification sync, so writes are
    /// serialized and notifications go out in order. Created in [#init], shut down in [#stop].
    private volatile ExecutorService dispatcher;
    /// A timer that submits the periodic block-range persist check to the dispatcher. Created in [#start].
    private volatile ScheduledExecutorService persistTimer;
    /// The next expected block for publishers, used by Server Status plugins
    /// and set by Publisher plugins
    private volatile long nextExpectedBlock = -1L;
    /// The next expected block for publishers as learned by the publisher plugin from a
    /// `BehindPublisher` response. Held in memory only, so it is `-1` at startup, and it only moves
    /// forward.
    private final AtomicLong nextExpectedPublisherBlock = new AtomicLong(-1L);

    /// {@inheritDoc}
    ///
    /// Captures the context and configuration and registers the oldest and newest block gauges.
    @Override
    public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
        this.context = context;
        this.appStateConfig = context.configuration().getConfigData(ApplicationStateConfig.class);
        this.dispatcher = context.threadPoolManager()
                .createSingleThreadExecutor(
                        "ApplicationStateDispatcher", ApplicationStateUtility::uncaughtExceptionHandler);
        context.metricRegistry()
                .register(ObservableGauge.builder(METRIC_APP_HISTORICAL_OLDEST_BLOCK)
                        .setDescription("The oldest block the BN has access to")
                        .observe(() -> availableBlockSet().min()));
        context.metricRegistry()
                .register(ObservableGauge.builder(METRIC_APP_HISTORICAL_NEWEST_BLOCK)
                        .setDescription("The newest block the BN has")
                        .observe(() -> availableBlockSet().max()));
        context.blockMessaging().registerBlockNotificationHandler(this, false, name());
    }

    /// {@inheritDoc}
    ///
    /// Loads the persisted state, handing the persist and notification of each state item to the
    /// ApplicationStateDispatcher thread as it is loaded. Then dispatches the available and stored
    /// blocks the providers loaded during `init()`. Finally schedules the block-range
    /// persist-interval check.
    @Override
    public void start() {
        loadApplicationState();

        // Anything dispatched during plugin init() was published before the messaging facility attached
        // any handler, so it was lost. Clear the snapshots so the startup available and stored blocks
        // (including the stored ranges just loaded) are dispatched now, whatever init() already recorded.
        blockRanges.set(BlockRangesSnapshot.EMPTY);
        refreshBlockRanges();

        // Periodically hand the persist-interval check to the dispatcher, so it never runs concurrently
        // with the other syncs.
        persistTimer = context.threadPoolManager()
                .createSingleThreadScheduledExecutor(
                        "ApplicationStatePersistTimer", ApplicationStateUtility::uncaughtExceptionHandler);
        persistTimer.scheduleAtFixedRate(
                () -> dispatch(this::persistBlockRangesIfDue),
                appStateConfig.updateInitialDelay(),
                appStateConfig.updateScanInterval(),
                TimeUnit.MILLISECONDS);
    }

    /// {@inheritDoc}
    ///
    /// Stops the dispatcher, letting queued syncs finish, then persists the current TSS data, address
    /// book history and block ranges (the block ranges regardless of the persist threshold). The
    /// messaging facility must still be running, and is stopped by the application after this plugin.
    @Override
    public void stop() {
        final BlockNodeContext currentContext = context;
        if (currentContext != null) {
            currentContext.blockMessaging().unregisterBlockNotificationHandler(this);
        }
        final ScheduledExecutorService timer = persistTimer;
        if (timer != null) {
            timer.shutdownNow();
        }
        final ExecutorService executor = dispatcher;
        if (executor == null) {
            // init() never completed, so there is no state to flush and no configuration to persist with.
            LOGGER.log(DEBUG, "Application state facility was not initialized, nothing to stop");
            return;
        }
        // shutdown() still runs the syncs already queued and lets a running write finish; any update
        // arriving afterwards is kept in memory but not synced, see dispatch().
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.log(INFO, "applicationStateDispatcher did not terminate in time");
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // Final flush, after the dispatcher has drained. A queued sync that did not finish in time, or an
        // update that arrived after the dispatcher shut down and so was dropped, is still in memory; write the
        // current TSS data, address book history and block ranges so none of it is lost. The block ranges
        // are persisted regardless of the persist threshold.
        final TssData tssData = currentTssData.get();
        if (tssData != null) {
            persistTssData(tssData);
            persistTssHistory();
        }
        final RangedAddressBookHistory history = addressBookState.get().history();
        if (history != null) {
            persistNodeAddressBookHistory(history);
        }
        persistBlockRanges();
    }

    /// Periodically persists block ranges when the running total crosses a boundary.
    private void persistBlockRangesIfDue() {
        final long current = storedBlocks.size();
        if (current / BLOCK_RANGE_PERSIST_INTERVAL > lastPersistedBlockCount / BLOCK_RANGE_PERSIST_INTERVAL) {
            persistBlockRanges();
            lastPersistedBlockCount = current;
        }
    }

    /// {@inheritDoc}
    ///
    /// Installs the data immediately if it carries a ledger id and is valid from a later block than the
    /// currently stored value, or nothing is stored yet; persisting it and dispatching the notification
    /// happen on the ApplicationStateDispatcher thread.
    @Override
    public void updateTssData(TssData tssData) {
        if (tssData == null) {
            return;
        }
        // getAndUpdate retries internally, so no loop is needed here. The update function is pure, so
        // whether this call installed tssData can be recomputed from the value it replaced. Concurrent
        // callers each publish the newest value because syncTssData re-reads it.
        final TssData previous =
                currentTssData.getAndUpdate(current -> shouldInstall(tssData, current) ? tssData : current);
        if (shouldInstall(tssData, previous)) {
            tssDataByStartBlock.put(tssData.validFromBlock(), tssData);
            dispatch(this::syncTssData);
        }
    }

    /// A candidate replaces the current TSS data only if it carries a ledger id (TSS data SHALL carry one,
    /// see `node_service.proto`) and is valid from a strictly later block, so neither a stale datum nor
    /// different data for the same block can overwrite what the node holds. With nothing stored, any
    /// candidate that carries a ledger id is installed.
    private static boolean shouldInstall(final TssData candidate, final TssData current) {
        return candidate.ledgerId().length() > 0
                && (current == null || candidate.validFromBlock() > current.validFromBlock());
    }

    /// Hands one of the sync methods to the dispatcher. Once [#stop] has shut the dispatcher down the
    /// sync is dropped rather than throwing [RejectedExecutionException] into the caller: plugins that
    /// are stopped after this facility may still report state. The update itself is already installed in
    /// memory by then.
    ///
    /// An exception thrown by the sync itself is not seen here: it happens later on the dispatcher thread
    /// and is logged by the uncaught exception handler, see the class documentation.
    ///
    /// @param sync the sync method to run on the dispatcher thread
    private void dispatch(final Runnable sync) {
        try {
            dispatcher.execute(sync);
        } catch (final RejectedExecutionException e) {
            if (!dispatcher.isShutdown()) {
                throw e;
            }
            LOGGER.log(DEBUG, "Application state facility is stopped, dropping sync");
        }
    }

    /// Persists the current TSS data and dispatches it to the plugins. Runs on the
    /// ApplicationStateDispatcher thread, so writes to the bootstrap file are serialized and a
    /// notification can never carry an older datum than one already dispatched. Reads the
    /// current value rather than taking one, so a queued run always publishes the newest.
    private void syncTssData() {
        final TssData tssData = currentTssData.get();
        if (tssData != null) {
            persistTssData(tssData);
            persistTssHistory();
            context.blockMessaging().sendTssDataUpdate(new TssDataNotification(tssData));
        }
    }

    /// {@inheritDoc}
    ///
    /// Built from the installed TSS data: each entry is valid from its own block up to the block before the
    /// next entry, and the last entry is open ended. Data is installed only when it is valid from a later
    /// block than the current data, so data this node first sees out of order (for example an older range
    /// backfilled after it caught up) is not recorded, and an entry's range can then be wider than the
    /// blocks its data really applied to.
    @Override
    public RangedTssDataHistory rangedTssDataHistory() {
        final List<TssData> installed = List.copyOf(tssDataByStartBlock.values());
        if (installed.isEmpty()) {
            return null;
        }
        final List<RangedTssData> ranges = new ArrayList<>(installed.size());
        for (int i = 0; i < installed.size(); i++) {
            final TssData data = installed.get(i);
            final long endBlock =
                    i + 1 < installed.size() ? installed.get(i + 1).validFromBlock() - 1 : -1L;
            ranges.add(RangedTssData.newBuilder()
                    .tssData(data)
                    .startBlock(data.validFromBlock())
                    .endBlock(endBlock)
                    .build());
        }
        return RangedTssDataHistory.newBuilder().tssData(ranges).build();
    }

    @Override
    public void addStoredBlockRange(BlockRange blockRange) {
        storedBlocks.add(blockRange);
        refreshBlockRanges();
    }

    @Override
    public NetworkData knownPublishers() {
        return knownPublishers.get();
    }

    @Override
    public NetworkData inboundPartners() {
        return inboundPartners.get();
    }

    @Override
    public NetworkData outboundPartners() {
        return outboundPartners.get();
    }

    @Override
    public NetworkData backfillSources() {
        return backfillSources.get();
    }

    @Override
    public long nextExpectedBlock() {
        return nextExpectedBlock;
    }

    @Override
    public long nextExpectedPublisherBlock() {
        return nextExpectedPublisherBlock.get();
    }

    /// {@inheritDoc}
    ///
    /// Keeps the highest value reported, so a late notification never moves the value backwards.
    @Override
    public void handleNextExpectedPublisherBlock(final NextExpectedPublisherBlockNotification notification) {
        nextExpectedPublisherBlock.accumulateAndGet(notification.blockNumber(), Math::max);
    }

    @Override
    public TssData tssData() {
        return currentTssData.get();
    }

    @Override
    public RangedAddressBookHistory rangedAddressBookHistory() {
        return addressBookState.get().history();
    }

    @Override
    public List<BlockRange> storedBlocks() {
        return blockRanges.get().stored();
    }

    @Override
    public void updateBackfillSources(NetworkData sources) {
        backfillSources.set(sources != null ? sources : NetworkData.DEFAULT);
    }

    @Override
    public void updateExpectedBlock(final long updatedExpectedBlock) {
        nextExpectedBlock = updatedExpectedBlock;
    }

    /// {@inheritDoc}
    ///
    /// Adjacent eras with the same address book are first merged into one (see
    /// [ApplicationStateUtility#mergeDuplicateEras]), keeping the stored, persisted and dispatched
    /// history small. Installs the history and its index immediately if the merged history is newer
    /// than the currently stored value; persisting it, deriving the known publishers and dispatching
    /// the notification happen on the ApplicationStateDispatcher thread.
    ///
    /// @param incoming the history to store; must not be {@code null}
    /// @return {@code true} if accepted, {@code false} if rejected
    @Override
    public boolean updateAddressBookHistory(final RangedAddressBookHistory incoming) {
        if (incoming == null) {
            return false;
        }
        // Merge before the newer check: the stored history is already merged, so an unmerged copy of
        // it would otherwise look newer (later last era start, or more eras) and be installed again.
        final RangedAddressBookHistory history = mergeDuplicateEras(incoming);
        if (history != incoming) {
            LOGGER.log(
                    DEBUG,
                    "Merged duplicate address book eras: {0} -> {1}",
                    incoming.addressBooks().size(),
                    history.addressBooks().size());
        }
        if (!shouldInstall(history, addressBookState.get().history())) {
            return false;
        }
        final AddressBookState candidate = new AddressBookState(history, AddressBookHistoryLookup.buildIndex(history));
        // getAndUpdate retries internally, so no loop is needed here. The update function is pure, so
        // whether this call installed the history can be recomputed from the state it replaced.
        final AddressBookState previous = addressBookState.getAndUpdate(
                current -> shouldInstall(history, current.history()) ? candidate : current);
        final boolean installed = shouldInstall(history, previous.history());
        if (installed) {
            // Update knownPublishers immediately on the caller's thread so that publisher
            // authentication reflects the new address book before this method returns.
            // The dispatcher also calls updateKnownPublishersFromAddressBook in
            // syncAddressBookHistory, where it reads the current (possibly newer) value.
            updateKnownPublishersFromAddressBook(history);
            dispatch(this::syncAddressBookHistory);
        }
        return installed;
    }

    /// A candidate history replaces the current one only if it differs and is newer, so a stale
    /// history can never overwrite a newer one.
    private static boolean shouldInstall(
            final RangedAddressBookHistory candidate, final RangedAddressBookHistory current) {
        return !candidate.equals(current) && isNewerHistory(candidate, current);
    }

    /// Persists the current address book history, derives the known publishers from it and
    /// dispatches it to the plugins. Runs on the ApplicationStateDispatcher thread, so writes to the
    /// bootstrap file are serialized and a notification can never carry an older history than one
    /// already dispatched. Reads the current value rather than taking one, so a queued run always
    /// publishes the newest.
    private void syncAddressBookHistory() {
        final RangedAddressBookHistory history = addressBookState.get().history();
        if (history != null) {
            persistNodeAddressBookHistory(history);
            updateKnownPublishersFromAddressBook(history);
            context.blockMessaging().sendAddressBookHistoryUpdate(new AddressBookHistoryNotification(history));
        }
    }

    /// {@inheritDoc}
    @Override
    public void addAvailableBlockRange(final BlockProviderPlugin provider, final BlockRange blockRange) {
        providerBlocks
                .computeIfAbsent(provider, p -> new ConcurrentBlockRangeSet())
                .add(blockRange);
        storedBlocks.add(blockRange);
        refreshBlockRanges();
    }

    /// {@inheritDoc}
    @Override
    public void removeAvailableBlockRange(final BlockProviderPlugin provider, final BlockRange blockRange) {
        final ConcurrentBlockRangeSet providerSet = providerBlocks.get(provider);
        if (providerSet != null) {
            providerSet.remove(blockRange);
            refreshBlockRanges();
        } else {
            LOGGER.log(
                    WARNING,
                    "Provider [{0}] removed block range [{1}] but never reported any available blocks",
                    provider,
                    blockRange);
        }
    }

    /// {@inheritDoc}
    @Override
    public List<BlockRange> availableBlocks() {
        return blockRanges.get().available();
    }

    /// {@inheritDoc}
    @Override
    public BlockRangeSet availableBlockSet() {
        return blockRanges.get().availableSet();
    }

    /// {@inheritDoc}
    @Override
    public Optional<BlockProviderPlugin> blockProvider(final long blockNumber) {
        return providerBlocks.entrySet().stream()
                .filter(entry -> entry.getValue().contains(blockNumber))
                .map(Map.Entry::getKey)
                .max(Comparator.comparingInt(BlockProviderPlugin::defaultPriority));
    }

    /// The union of the blocks reported by every provider, read live.
    private BlockRangeSet liveAvailableBlocks() {
        return new CombinedBlockRangeSet(providerBlocks.values().toArray(BlockRangeSet[]::new));
    }

    /// Recomputes the available and stored block lists from the live state and installs them together,
    /// then dispatches whichever of the two changed.
    ///
    /// The lists are rebuilt inside the update function from the live available blocks and the live stored
    /// set, so when another thread installs a value first and this call has to retry, it recomputes from
    /// fresh state rather than overwriting the newer value with one built from an older snapshot. Holding
    /// both lists in one reference means they always come from the same moment, preserving the invariant
    /// stored >= available. The function returns the very same pair when nothing changed.
    private void refreshBlockRanges() {
        final BlockRangesSnapshot previous = blockRanges.getAndUpdate(current -> {
            final BlockRangeSet liveAvailable = liveAvailableBlocks();
            final List<BlockRange> available = liveAvailable.streamRanges().toList();
            final List<BlockRange> stored = mergeRanges(storedBlocks, liveAvailable);
            return available.equals(current.available()) && stored.equals(current.stored())
                    ? current
                    : new BlockRangesSnapshot(available, stored);
        });
        final BlockRangesSnapshot installed = blockRanges.get();
        if (!installed.available().equals(previous.available())) {
            dispatch(this::syncAvailableBlocks);
        }
        if (!installed.stored().equals(previous.stored())) {
            dispatch(this::syncStoredBlocks);
        }
    }

    /// Dispatches the current available blocks to the plugins. Runs on the ApplicationStateDispatcher
    /// thread and reads the current value rather than taking one, so a notification can never
    /// carry an older snapshot than one already dispatched.
    private void syncAvailableBlocks() {
        context.blockMessaging()
                .sendAvailableBlocksUpdate(
                        new AvailableBlocksNotification(blockRanges.get().available()));
    }

    /// Dispatches the current stored blocks to the plugins. Runs on the ApplicationStateDispatcher
    /// thread and reads the current value rather than taking one, so a notification can never
    /// carry an older snapshot than one already dispatched.
    private void syncStoredBlocks() {
        context.blockMessaging()
                .sendStoredBlocksUpdate(
                        new StoredBlocksNotification(blockRanges.get().stored()));
    }

    /// Rebuilds the set of known publisher connections from the newest era in the supplied
    /// address-book history and merges it with the connections already tracked in
    /// [#knownPublishers].
    ///
    /// The "newest" era is chosen by streaming the [RangedNodeAddressBook] entries, sorting them
    /// with a [RangedAddressBookComparator], and taking the last (greatest) element. Its
    /// [NodeAddressBook] is transformed into publisher connections by
    /// [ApplicationStateUtility#publisherConnectionsFrom],
    /// which are then merged with the currently known publishers.
    ///
    /// @param history the address-book history to derive publisher connections from; may be null
    private void updateKnownPublishersFromAddressBook(final RangedAddressBookHistory history) {
        if (history == null
                || history.addressBooks() == null
                || history.addressBooks().isEmpty()) {
            return;
        }
        // Stream the eras, order them with the comparator, and keep the last (i.e. newest) one.
        // The last era's address book is non-null by the comparator's ordering contract.
        final NodeAddressBook latestBook = history.addressBooks().stream()
                .sorted(new RangedAddressBookComparator())
                .toList()
                .getLast()
                .addressBook();

        final List<NetworkConnection> connections = publisherConnectionsFrom(latestBook, appStateConfig);
        // Merge in the publishers already known, then publish the combined, de-duplicated set.
        connections.addAll(knownPublishers.get().activeEndpoints());
        final List<NetworkConnection> uniqueConnections = filterToUniqueConnections(connections);
        knownPublishers.set(new NetworkData(uniqueConnections));
    }

    /// Returns the {@link NodeAddressBook} whose block range covers {@code blockNum}, using the
    /// cached index built from the current {@link RangedAddressBookHistory}.
    ///
    /// @param blockNum the block number to look up
    /// @return the matching {@link NodeAddressBook}, or {@code null} if no era covers it
    @Override
    public NodeAddressBook getAddressBookForBlock(long blockNum) {
        return AddressBookHistoryLookup.findAddressBookForBlock(
                addressBookState.get().index(), blockNum);
    }

    /// Persist the TssData
    /// Persists the TssData to the file path specified in the ApplicationStateConfig class.
    ///
    /// @param tssData The TssData to persist
    private void persistTssData(TssData tssData) {
        final Path appStateDataFilePath = appStateConfig.tssBootstrapFilePath();
        try {
            replaceFile(appStateDataFilePath, TssData.JSON.toBytes(tssData));
        } catch (IOException e) {
            LOGGER.log(WARNING, "Failed to persist TssData to %s: %s".formatted(appStateDataFilePath, e), e);
        }
    }

    private void persistNodeAddressBookHistory(RangedAddressBookHistory history) {
        final Path filePath = appStateConfig.rsaBootstrapFilePath();
        try {
            replaceFile(filePath, RangedAddressBookHistory.JSON.toBytes(history));
        } catch (IOException e) {
            LOGGER.log(WARNING, "Failed to persist RSA address book history to %s".formatted(filePath), e);
        }
    }

    /// Persists both block range sets as JSON to the single file specified in the ApplicationStateConfig.
    private void persistBlockRanges() {
        final Path filePath = appStateConfig.blockRangesFilePath();
        try {
            replaceFile(filePath, BlockRangesState.JSON.toBytes(toBlockRangesState()));
        } catch (IOException e) {
            LOGGER.log(WARNING, "Failed to persist block ranges to {0}: {1}", filePath, e.getMessage());
        }
    }

    /// Writes the bytes to a uniquely named sibling `.tmp` file, then moves it over the target. The
    /// target is never deleted first, so a crash part way through leaves the previous file intact
    /// rather than a missing or half written one. Each call gets its own tmp file, so two threads
    /// replacing the same target (possible during shutdown) cannot corrupt each other's write; the
    /// last move wins. Falls back to a non-atomic replace on filesystems that do not support atomic
    /// moves.
    ///
    /// @param target the file to replace
    /// @param bytes the new content
    /// @throws IOException if the write or the move fails
    private static void replaceFile(final Path target, final Bytes bytes) throws IOException {
        final Path tmp =
                Files.createTempFile(target.getParent(), target.getFileName().toString(), ".tmp");
        try {
            Files.write(tmp, bytes.toByteArray());
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                LOGGER.log(DEBUG, "Atomic move not supported for {0}; falling back to non-atomic replace", target);
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            // No-op after a successful move; otherwise stops a failed write leaving a new orphan each time.
            Files.deleteIfExists(tmp);
        }
    }

    private BlockRangesState toBlockRangesState() {
        final List<BlockRange> stored = storedBlocks.streamRanges().toList();
        final List<BlockRange> available = liveAvailableBlocks().streamRanges().toList();
        return new BlockRangesState(stored, available);
    }

    /// Persists every installed TSS data to the history file path specified in the ApplicationStateConfig class.
    private void persistTssHistory() {
        final RangedTssDataHistory history = rangedTssDataHistory();
        if (history == null) {
            return;
        }
        final Path historyFilePath = appStateConfig.tssHistoryFilePath();
        try {
            replaceFile(historyFilePath, RangedTssDataHistory.JSON.toBytes(history));
        } catch (IOException e) {
            LOGGER.log(WARNING, "Failed to persist the TSS data history to %s: %s".formatted(historyFilePath, e), e);
        }
    }

    /// Loads all ApplicationState from file paths specified in the ApplicationStateConfig class.
    /// Must be called after the BlockNodeContext is available and the messaging facility is started.
    private void loadApplicationState() {
        // Load the connection-information sets (JSON-serialized NetworkData) used by the /statusz endpoints
        // first. These are read-only configuration; absent or unreadable files yield an empty set. Loading the
        // address book history below merges the publishers it derives into knownPublishers, so the file must
        // already be in place for that merge to land on top of it.
        knownPublishers.set(loadNetworkData(appStateConfig.knownPublishersFilePath()));
        inboundPartners.set(loadNetworkData(appStateConfig.inboundPartnersFilePath()));
        outboundPartners.set(loadNetworkData(appStateConfig.outboundPartnersFilePath()));
        loadTssDataAndHistory();
        loadAddressBookHistory();
        loadBlockRanges();
    }

    /// Loads the TSS bootstrap file and the TSS data history. The history file is read before the bootstrap data is
    /// installed, because installing it dispatches a write of the history file from memory, and that must not
    /// happen before the persisted entries are known.
    private void loadTssDataAndHistory() {
        final List<TssData> persisted = readTssHistory();
        loadTssData();
        mergeTssHistory(persisted);
    }

    /// Reads the TSS data history file (JSON format). Creates the parent directory for future writes when the file
    /// does not exist. An entry that carries no ledger id is skipped, and an unreadable file is logged and ignored,
    /// so a bad history file never stops the node.
    ///
    /// @return the persisted entries, empty when there are none
    private List<TssData> readTssHistory() {
        final Path historyFilePath = appStateConfig.tssHistoryFilePath();
        if (!Files.exists(historyFilePath)) {
            ensureParentDirectory(historyFilePath);
            return List.of();
        }
        try {
            final RangedTssDataHistory history =
                    standardParse(RangedTssDataHistory.JSON, Bytes.wrap(Files.readAllBytes(historyFilePath)));
            final List<TssData> entries = new ArrayList<>();
            for (final RangedTssData ranged : history.tssData()) {
                final TssData data = ranged.tssData();
                if (data != null && data.ledgerId().length() > 0) {
                    entries.add(data);
                } else {
                    LOGGER.log(WARNING, "Ignoring a TSS data entry in {0}: it carries no ledger id", historyFilePath);
                }
            }
            return entries;
        } catch (ParseException | IOException e) {
            LOGGER.log(WARNING, "Failed to read the TSS data history file: " + historyFilePath, e);
            return List.of();
        }
    }

    /// Keeps the persisted history entries that belong to the ledger of the current TSS data, which came from
    /// the bootstrap file. The bootstrap file decides which ledger the node follows, so:
    ///
    /// - the history is ignored when there is no bootstrap data (deleting that file resets the node, as
    ///   documented for a TSS library change)
    /// - the entries of any other ledger are dropped (the file was replaced with another network's TSS data)
    /// - the newest entry becomes the current TSS data when it is newer than the bootstrap data
    ///
    /// The merged history is written last, after the writes dispatched while loading.
    ///
    /// @param persisted the entries read from the history file
    private void mergeTssHistory(final List<TssData> persisted) {
        if (persisted.isEmpty()) {
            return;
        }
        final TssData current = currentTssData.get();
        if (current == null) {
            LOGGER.log(
                    INFO,
                    "Ignoring the TSS data history in {0}: there is no TSS bootstrap data to attach it to",
                    appStateConfig.tssHistoryFilePath());
            return;
        }
        int dropped = 0;
        for (final TssData data : persisted) {
            if (data.ledgerId().equals(current.ledgerId())) {
                tssDataByStartBlock.putIfAbsent(data.validFromBlock(), data);
            } else {
                dropped++;
            }
        }
        if (dropped > 0) {
            LOGGER.log(
                    WARNING,
                    "Dropped {0} TSS data history entries of another ledger than the TSS bootstrap data",
                    dropped);
        }
        updateTssData(tssDataByStartBlock.lastEntry().getValue());
        dispatch(this::persistTssHistory);
    }

    /// Loads the TssData (JSON format) if the file exists, otherwise creates its directory for future writes.
    /// Installing the data persists and dispatches it on the dispatcher thread. An unreadable file is logged
    /// and ignored.
    private void loadTssData() {
        final Path tssDataJsonPath = appStateConfig.tssBootstrapFilePath();
        if (Files.exists(tssDataJsonPath)) {
            try {
                TssData tssData = standardParse(TssData.JSON, Bytes.wrap(Files.readAllBytes(tssDataJsonPath)));
                if (tssData.ledgerId().length() == 0) {
                    LOGGER.log(WARNING, "Ignoring the TSS data in {0}: it carries no ledger id", tssDataJsonPath);
                } else {
                    updateTssData(tssData);
                }
            } catch (ParseException | IOException e) {
                LOGGER.log(WARNING, "Failed to read TssData file: " + tssDataJsonPath, e);
            }
        } else {
            ensureParentDirectory(tssDataJsonPath);
        }
    }

    /// Loads the RSA address book history (JSON format) if the file exists, otherwise creates its directory
    /// for future writes. An unreadable or corrupt file aborts startup.
    private void loadAddressBookHistory() {
        final Path historyFilePath = appStateConfig.rsaBootstrapFilePath();
        if (Files.exists(historyFilePath)) {
            final RangedAddressBookHistory history;
            try {
                history = readAddressBookHistory(historyFilePath);
            } catch (IOException e) {
                throw new IllegalStateException("Failed to read RSA address book history file: " + historyFilePath, e);
            } catch (ParseException e) {
                final String message =
                        "Corrupt RSA bootstrap file at %s — delete and restart to re-fetch from Mirror Node"
                                .formatted(historyFilePath);
                throw new IllegalStateException(message, e);
            }
            updateAddressBookHistory(history);
        } else {
            ensureParentDirectory(historyFilePath);
        }
    }

    /// Reads the address book history file. If it holds no history, the old single-book bootstrap format is
    /// tried and wrapped into a single open-ended era, so the rest of the application sees a consistent
    /// {@link RangedAddressBookHistory} regardless of which file is present (backward-compatibility bridge).
    ///
    /// @param historyFilePath the file to read
    /// @return the history read from the file
    /// @throws IOException if the file cannot be read
    /// @throws ParseException if the file content cannot be parsed
    /// @throws IllegalStateException if the single address book in the file is not valid
    private static RangedAddressBookHistory readAddressBookHistory(final Path historyFilePath)
            throws IOException, ParseException {
        final Bytes bytes = Bytes.wrap(Files.readAllBytes(historyFilePath));
        final RangedAddressBookHistory history = standardParse(RangedAddressBookHistory.JSON, bytes);
        if (!history.addressBooks().isEmpty()) {
            return history;
        }
        // Try the old bootstrap file format, standard parse swallows it and returns an empty history
        final NodeAddressBook book = standardParse(NodeAddressBook.JSON, bytes);
        if (!validateAddressBook(book, historyFilePath.toString())) {
            throw new IllegalStateException("Address book is not valid");
        }
        return RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(RangedNodeAddressBook.newBuilder()
                        .addressBook(book)
                        .startBlock(0L)
                        .endBlock(-1L)
                        .build()))
                .build();
    }

    /// Loads the block ranges (JSON format) if the file exists, restoring them directly into the in-memory
    /// range sets, otherwise creates the directory for future writes. An unreadable file, or one holding an
    /// invalid range, is logged and ignored as a whole, so no part of it is restored.
    private void loadBlockRanges() {
        final Path blockRangesPath = appStateConfig.blockRangesFilePath();
        if (Files.exists(blockRangesPath)) {
            try {
                final BlockRangesState rangeSet =
                        standardParse(BlockRangesState.JSON, Bytes.wrap(Files.readAllBytes(blockRangesPath)));
                restoreStoredBlocks(rangeSet.storedBlocks(), blockRangesPath);
            } catch (ParseException | IOException e) {
                LOGGER.log(WARNING, "Failed to read block ranges file: " + blockRangesPath, e);
            }
        } else {
            ensureParentDirectory(blockRangesPath);
        }
    }

    /// Adds the stored ranges read from the block ranges file to the in-memory set, but only if every one of
    /// them is a valid {@link BlockRange}.
    ///
    /// @param ranges the stored ranges read from the file
    /// @param source the file the ranges were read from, for logging
    private void restoreStoredBlocks(final List<BlockRange> ranges, final Path source) {
        if (ranges.stream().allMatch(r -> isValidRange(r.rangeStart(), r.rangeEnd()))) {
            ranges.forEach(r -> storedBlocks.add(BlockRangeSet.of(r.rangeStart(), r.rangeEnd())));
            LOGGER.log(INFO, "Loaded block ranges from file: {0}", source);
        } else {
            LOGGER.log(WARNING, "Ignoring block ranges file with an invalid range: {0}", source);
        }
    }

    /// Whether the values form a valid {@link BlockRange}: both within 0 to `Long.MAX_VALUE - 1`, with start
    /// not after end.
    private static boolean isValidRange(final long start, final long end) {
        return start >= 0 && end >= start && end < Long.MAX_VALUE;
    }

    /// Creates the parent directory of a state file so later writes can succeed. A failure is logged; the
    /// write that needs the directory reports its own failure.
    ///
    /// @param file the state file whose parent directory must exist
    private static void ensureParentDirectory(final Path file) {
        final Path parent = file.getParent();
        try {
            Files.createDirectories(parent);
        } catch (IOException e) {
            LOGGER.log(WARNING, "Failed to create state directory: " + parent, e);
        }
    }
}
