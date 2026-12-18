// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;

import com.hedera.hapi.block.stream.output.BlockHeader;
import com.hedera.hapi.node.base.BlockHashAlgorithm;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.hiero.block.api.BlockRange;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.base.ParseHelper;
import org.hiero.block.node.block.verification.metrics.MetricsHolder;
import org.hiero.block.node.block.verification.session.ActiveSessionsBuffer;
import org.hiero.block.node.block.verification.session.BlockSessionHandler;
import org.hiero.block.node.block.verification.session.OrderAwareEvictionPolicy;
import org.hiero.block.node.block.verification.session.SessionFailureType;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.ApplicationStateNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.BlockItemHandler;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.PublisherStatusUpdateNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockHandler;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;

/// Verification Service Plugin.
///
/// This plugin handles the verification of blocks received by any source.
/// The plugin is an unverified block handler and listens for
/// [UnverifiedBlockEvent], this is one of the places data is received
/// from. It is also a live items handler and listens for [BlockItems], another
/// place data is received from. The plugin also listens for application state
/// updates.
///
/// This plugin is effectively the implementation of the verification component
/// design as specified in the design documentation.
public final class VerificationServicePlugin
        implements BlockNodePlugin, BlockItemHandler, BlockNotificationHandler, UnverifiedBlockHandler {
    /// Logger for the plugin.
    private static final System.Logger LOGGER = System.getLogger(VerificationServicePlugin.class.getName());
    /// The value a block header must declare for the block to be admitted: `SHA2_256`, the
    /// algorithm the `BlockHasher` always hashes with. A header declaring any other value,
    /// including a value this node does not recognize, is refused before a session is started.
    /// A block from before the move to SHA-256 carries no algorithm in its header, because
    /// `SHA2_384` was the enumeration default then, so it decodes as `SHA2_256` and passes this
    /// check; the `BlockHasher` refuses it by the size of its footer hashes.
    private static final BlockHashAlgorithm DECLARED_HASH_ALGORITHM = BlockHashAlgorithm.SHA2_256;
    /// The last successfully verified block.
    private final AtomicLong lastVerifiedBlock;
    /// The set of recently verified blocks.
    private final ConcurrentLinkedDeque<Long> recentlyVerifiedBlocks;
    /// The number of publishers connected to the node, as the latest publisher status
    /// update reported it; 0 until the first update, and always 0 on a node without a
    /// publisher plugin. The active sessions buffer reads it to decide whether an
    /// admission waits for a publisher block that is still being streamed.
    private final AtomicInteger activePublishers;
    /// The block node context, for access to core facilities.
    private BlockNodeContext context;
    /// The metrics holder for all plugin metrics.
    @SuppressWarnings("FieldCanBeLocal")
    private MetricsHolder metricsHolder;
    /// The configuration for verification.
    @SuppressWarnings("FieldCanBeLocal")
    private VerificationConfig verificationConfig;
    /// The verification data provider.
    private VerificationDataProvider verificationDataProvider;
    /// The verification sessions handler.
    private BlockSessionHandler sessionHandler;
    /// The executor used for sessions.
    private ExecutorService executor;
    /// The outbox every notification of the plugin is sent through.
    private VerificationOutbox outbox;
    /// Dumps failing block bytes to disk for diagnostics.
    private BadBlockDumper badBlockDumper;
    /// Receives application-state notifications for this plugin. A separate object, because a handler's
    /// `isGating()` decides every registration it is used for: if this plugin implemented
    /// [ApplicationStateNotificationHandler], whose default is non-gating, its block item and block notification
    /// registrations would lose back pressure too, and the publisher could overwrite ring slots verification has
    /// not read yet.
    private final ApplicationStateNotificationHandler applicationStateHandler = new VerificationAsfHandler(this);

    /// Constructor.
    public VerificationServicePlugin() {
        this.lastVerifiedBlock = new AtomicLong(-1);
        this.recentlyVerifiedBlocks = new ConcurrentLinkedDeque<>();
        this.activePublishers = new AtomicInteger(0);
    }

    /// {@inheritDoc}
    /// ---
    /// Initialize the plugin.
    /// Get config, initialize the executor, metrics, the outbox, the active sessions
    /// buffer and the session handler.
    @Override
    public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
        this.context = context;
        this.verificationConfig = context.configuration().getConfigData(VerificationConfig.class);
        this.executor = context.threadPoolManager()
                .getVirtualThreadExecutor(
                        "VerificationSession", VerificationServicePlugin::getUncaughtExceptionHandler);
        this.metricsHolder = MetricsHolder.create(context.metricRegistry());
        this.verificationDataProvider = new VerificationDataProvider(context);
        this.badBlockDumper = new BadBlockDumper(verificationConfig, resolveHostname());
        this.outbox = new VerificationOutbox(context.blockMessaging());
        final ActiveSessionsBuffer activeSessions = new ActiveSessionsBuffer(
                verificationConfig,
                new OrderAwareEvictionPolicy(verificationConfig),
                lastVerifiedBlock,
                activePublishers,
                metricsHolder.sessionHandlerMetrics());
        this.sessionHandler = new BlockSessionHandler(
                metricsHolder,
                verificationConfig,
                verificationDataProvider,
                lastVerifiedBlock,
                recentlyVerifiedBlocks,
                executor,
                badBlockDumper,
                activeSessions,
                outbox);
        context.blockMessaging().registerApplicationStateNotificationHandler(applicationStateHandler, false, name());
    }

    /// Uncaught exception handler method handle for verification pool.
    private static void getUncaughtExceptionHandler(final Thread thread, final Throwable throwable) {
        LOGGER.log(WARNING, "Uncaught exception in verification executor", throwable);
    }

    /// {@inheritDoc}
    /// ---
    /// Start the plugin.
    /// Load the TSS library first, so the first TSS block does not pay for it and a
    /// library that cannot verify in this environment is noticed at start. Such a
    /// node cannot recover without a restart and would otherwise answer every valid
    /// TSS block proof with a failure that blames the publisher, so it shuts down.
    /// Otherwise register the plugin in messaging and determine a starting point for
    /// the last verified block, that is the same as the latest persisted block.
    @Override
    public void start() {
        final long warmUpStartNanos = System.nanoTime();
        if (NativeVerificationLibrary.warmUp()) {
            LOGGER.log(
                    INFO,
                    "TSS library {0} ready to verify block proofs, loaded in {1} ms",
                    NativeVerificationLibrary.libraryVersion(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - warmUpStartNanos));
            verificationDataProvider.safeUpdateTssData(
                    context.applicationStateFacility().tssData(), false);
            updateLastVerifiedBlock(context.applicationStateFacility().storedBlocks());
            this.context.blockMessaging().registerBlockNotificationHandler(this, true, name());
            this.context.blockMessaging().registerUnverifiedBlockHandler(this, true, name());
            this.context.blockMessaging().registerBlockItemHandler(this, true, name());
            badBlockDumper.start(context.threadPoolManager());
        } else {
            final String reason = "The TSS library %s cannot verify block proofs in this process"
                    .formatted(NativeVerificationLibrary.libraryVersion());
            LOGGER.log(ERROR, "{0}, shutting down", reason);
            context.serverHealth().shutdown(name(), reason);
        }
    }

    /// {@inheritDoc}
    @Override
    public String name() {
        return VerificationServicePlugin.class.getSimpleName();
    }

    /// {@inheritDoc}
    /// ---
    /// Stop the plugin.
    /// Unregister the plugin from messaging and shutdown sessions.
    @Override
    public void stop() {
        // unregister from listening to incoming block items
        context.blockMessaging().unregisterBlockItemHandler(this);
        context.blockMessaging().unregisterUnverifiedBlockHandler(this);
        context.blockMessaging().unregisterBlockNotificationHandler(this);
        context.blockMessaging().unregisterApplicationStateNotificationHandler(applicationStateHandler);
        // immediately shutdown the executor
        executor.shutdownNow();
        badBlockDumper.stop();
    }

    /// Take the TSS data from an application-state update.
    ///
    /// @param notification the TSS data update
    public void handleTssDataUpdate(final TssDataNotification notification) {
        try {
            verificationDataProvider.safeUpdateTssData(notification.tssData(), false);
        } catch (final RuntimeException e) {
            LOGGER.log(INFO, "handleTssDataUpdate failed", e);
        }
    }

    /// Take the stored block range from an application-state update.
    ///
    /// @param notification the stored blocks update
    public void handleStoredBlocksUpdate(final StoredBlocksNotification notification) {
        try {
            updateLastVerifiedBlock(notification.storedBlocks());
        } catch (final RuntimeException e) {
            LOGGER.log(INFO, "handleStoredBlocksUpdate failed", e);
        }
    }

    /// Update the last verified block.
    /// If the latest update from application state has a high watermark for stored blocks
    /// higher than what we last verified, we want to roll forward.
    /// We expect updates here to happen very infrequently.
    private void updateLastVerifiedBlock(final List<BlockRange> storedBlocks) {
        if (storedBlocks != null && !storedBlocks.isEmpty()) {
            final BlockRange lastRange = storedBlocks.getLast();
            final long highestStoredBlock = lastRange.rangeEnd();
            long localLastVerified = lastVerifiedBlock.get();
            boolean updateHappened = false;
            while (highestStoredBlock > localLastVerified) {
                updateHappened = lastVerifiedBlock.compareAndSet(localLastVerified, highestStoredBlock);
                localLastVerified = lastVerifiedBlock.get();
            }
            if (updateHappened) {
                final String message = "Updated last verified block from stored blocks to {0}";
                LOGGER.log(INFO, message, lastVerifiedBlock.get());
            }
        }
    }

    // ==== BlockItemHandler Methods ===================================================================================

    /// {@inheritDoc}
    /// ---
    /// This is where items that are on the live items ring buffer received
    /// from. These items are coming from publisher.
    /// A block could be received in multiple batches of [BlockItems].
    /// Publisher must guarantee that once a block starts forwarding, detectable
    /// by [BlockItems#isStartOfNewBlock()], items, received afterward will be
    /// in order as received from the publisher. Once the end of the block
    /// currently being forwarded is received, detectable by
    /// [BlockItems#isEndOfBlock()], we should expect the next block to start.
    /// It is possible, however, that a block will never complete. So we can,
    /// and must, expect that we can receive the start of a new block before
    /// the end of the previous block. In those cases the active session of the
    /// previous block must be canceled.
    ///
    /// @param blockItems the immutable list of block items to handle
    @Override
    public void handleBlockItemsReceived(final BlockItems blockItems) {
        final BlockSource source = BlockSource.PUBLISHER;
        try {
            if (blockItems != null) {
                validateAndProcess(blockItems, source);
            } else {
                LOGGER.log(INFO, "Received null block items on live items ring buffer");
            }
        } catch (final RuntimeException e) {
            LOGGER.log(INFO, "Failed to handle live block items in verification ", e);
            final long blockNumber = blockItems != null ? blockItems.blockNumber() : UNKNOWN_BLOCK_NUMBER;
            safeSendNotification(blockNumber, source, SessionFailureType.UNKNOWN_ERROR);
        }
    }

    /// {@inheritDoc}
    /// ---
    /// This is where we receive blocks from backfill and from cloud storage.
    /// We will always receive a complete block, one per event.
    /// We can safely wrap the block as [BlockItems] which is both the start
    /// and the end of the block. We then propagate the block to the session
    /// handler. Only the sources allowed on the unverified block ring buffer
    /// are verified, an event from any other source is dropped without any
    /// notification. A call without an event is skipped.
    ///
    /// @param event the [UnverifiedBlockEvent] received from the ring
    @Override
    public void handleUnverifiedBlock(final UnverifiedBlockEvent event) {
        if (event == null) {
            LOGGER.log(WARNING, "Received a call to handle an unverified block without an event");
        } else if (event.block().blockItems() == null
                || event.block().blockItems().isEmpty()) {
            LOGGER.log(INFO, "Received invalid unverified block event: {0}", event);
        } else if (!isAllowedOnUnverifiedRing(event.source())) {
            LOGGER.log(
                    WARNING,
                    "Rejected unverified block {0} with unsupported source {1}",
                    event.blockNumber(),
                    event.source());
        } else {
            final BlockSource source = event.source();
            try {
                final BlockItems blockItems =
                        new BlockItems(event.block().blockItems(), event.blockNumber(), true, true);
                validateAndProcess(blockItems, source);
            } catch (final RuntimeException e) {
                LOGGER.log(INFO, "Failed to handle unverified block event in verification ", e);
                safeSendNotification(event.blockNumber(), source, SessionFailureType.UNKNOWN_ERROR);
            }
        }
    }

    /// Whether blocks from the given source are accepted on the unverified
    /// block ring buffer. This is separate from the sources the session handler
    /// supports: here we only decide what this ring buffer lets through. A new
    /// source must be added here explicitly before its blocks are verified.
    ///
    /// @param source the source of an unverified block
    /// @return true if blocks from the source are accepted on this ring buffer
    private static boolean isAllowedOnUnverifiedRing(final BlockSource source) {
        return switch (source) {
            case BACKFILL, CLOUD_STORAGE -> true;
            case null, default -> false;
        };
    }

    /// {@inheritDoc}
    /// ---
    /// We want to handle persisted notification so that we can update our
    /// recently verified blocks. If a block, that was recently verified has
    /// failed to persist, we have to expect its reception again. We want, in
    /// those cases, to remove it from our set of recently verified blocks,
    /// because we want subsequent possible failures of verification to not
    /// be informational.
    /// Note that even if a subsequent failure happens before this update and
    /// an informational failure is propagated, this is still not disruptive
    /// because a failed persistence notification will inevitably follow
    /// immediately after.
    ///
    /// @param notification a [PersistedNotification] received as an event.
    @Override
    public void handlePersisted(final PersistedNotification notification) {
        try {
            if (notification != null && !notification.succeeded()) {
                recentlyVerifiedBlocks.remove(notification.blockNumber());
            }
        } catch (final RuntimeException e) {
            LOGGER.log(INFO, "Failed to handle persisted notification in verification ", e);
        }
    }

    /// {@inheritDoc}
    /// ---
    /// Keep the number of publishers connected to the node. While at least one is
    /// connected, a publisher block still being streamed is expected to be finished,
    /// so an admission to a full active sessions buffer waits for it when it is the
    /// next block. Once none is connected, nobody finishes it: such a block is only
    /// ever replaced, when a publisher connects again and starts it anew, so the
    /// admission makes room instead.
    ///
    /// @param notification the publisher status update received as an event
    @Override
    public void handlePublisherStatusUpdate(final PublisherStatusUpdateNotification notification) {
        if (notification != null) {
            activePublishers.set(notification.activePublishers());
        }
    }

    /// Send a failure notification to messaging. Any failure to send is logged
    /// and swallowed; this method never throws.
    ///
    /// @param blockNumber the number of the block the failure is for
    /// @param blockSource the source of the block
    /// @param sessionFailureType the failure type to report
    private void safeSendNotification(
            final long blockNumber, final BlockSource blockSource, final SessionFailureType sessionFailureType) {
        final VerificationNotification notification = new VerificationNotification(
                FailureInfo.standard(sessionFailureType.asFailureType()), blockNumber, blockSource);
        outbox.send(notification);
    }

    /// Validate the supplied items and hand them to the session handler. Items that
    /// start a new block are validated first: the first item must be a valid block
    /// header, and the header must declare the one algorithm this node hashes with,
    /// [#DECLARED_HASH_ALGORITHM]. The session started for the block hashes with SHA-256.
    /// The algorithm is never resolved from the header. Items that continue a block are
    /// handed over as they are. Items that fail validation end in a failure notification and
    /// no session is started for them.
    ///
    /// @param blockItems the block items to validate and process
    /// @param source the source the items were received from
    private void validateAndProcess(final BlockItems blockItems, final BlockSource source) {
        if (blockItems.isStartOfNewBlock()) {
            final BlockHeader header = validateStartOfBlock(blockItems);
            if (header == null) {
                safeSendNotification(blockItems.blockNumber(), source, SessionFailureType.MISSING_MANDATORY_ITEM);
            } else if (header.hashAlgorithm() != DECLARED_HASH_ALGORITHM) {
                LOGGER.log(
                        INFO,
                        "Block {0} from {1} declares hash algorithm {2}, this node hashes with {3} only",
                        blockItems.blockNumber(),
                        source,
                        header.hashAlgorithm(),
                        DECLARED_HASH_ALGORITHM);
                safeSendNotification(blockItems.blockNumber(), source, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
            } else {
                sessionHandler.processBlockItems(blockItems, source);
            }
        } else {
            sessionHandler.processBlockItems(blockItems, source);
        }
    }

    /// Validate the start of a block. The first item must be a block header and the
    /// header's number must match the block number announced with the items. The parsed
    /// header is returned so the caller can check the hash algorithm the block declares
    /// without parsing the header a second time.
    ///
    /// @param blockItems the block items starting a block
    /// @return the parsed block header when the items are valid to process, `null` otherwise
    private BlockHeader validateStartOfBlock(final BlockItems blockItems) {
        try {
            final BlockHeader result;
            final BlockItemUnparsed first = blockItems.blockItems().getFirst();
            if (first != null && first.hasBlockHeader()) {
                final Bytes bytes = first.blockHeaderOrThrow();
                final BlockHeader header = ParseHelper.standardParse(BlockHeader.PROTOBUF, bytes);
                if (header.number() == blockItems.blockNumber()) {
                    result = header;
                } else {
                    result = null;
                }
            } else {
                result = null;
            }
            return result;
        } catch (final ParseException e) {
            final String message = "Failed to parse block header";
            LOGGER.log(DEBUG, message, e);
            return null;
        }
    }

    /// Resolve the local hostname, used as the Block Node identity in bad block dumps.
    ///
    /// @return the local hostname, or `"unknown"` when it cannot be resolved
    private String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (final UnknownHostException e) {
            return "unknown";
        }
    }

    private class VerificationAsfHandler implements ApplicationStateNotificationHandler {
        private final VerificationServicePlugin owner;

        private VerificationAsfHandler(VerificationServicePlugin owner) {
            this.owner = owner;
        }

        @Override
        public void handleTssDataUpdate(final TssDataNotification notification) {
            owner.handleTssDataUpdate(notification);
        }

        @Override
        public void handleStoredBlocksUpdate(final StoredBlocksNotification notification) {
            owner.handleStoredBlocksUpdate(notification);
        }
    }
}
