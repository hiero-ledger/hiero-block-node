// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;
import static java.util.concurrent.locks.LockSupport.parkNanos;
import static org.hiero.block.api.PublishStreamResponse.EndOfStream.Code.TIMEOUT;
import static org.hiero.block.node.spi.BlockNodePlugin.UNKNOWN_BLOCK_NUMBER;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_BLOCKS_CLOSED_COMPLETE;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_BLOCK_BATCHES_MESSAGED;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_BLOCK_ITEMS_MESSAGED;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_FLOW_CONTROL_AGGREGATE_PAUSES;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_FLOW_CONTROL_PENALTIES_APPLIED;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_HIGHEST_BLOCK_NUMBER_INBOUND;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_LATEST_BLOCK_NUMBER_ACKNOWLEDGED;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_LOWEST_BLOCK_NUMBER_INBOUND;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_OPEN_CONNECTIONS;
import static org.hiero.block.node.stream.publisher.StreamPublisherPlugin.METRIC_PUBLISHER_STALL_TIMEOUTS_SENT;

import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.PublishStreamResponse.EndOfStream.Code;
import org.hiero.block.internal.BlockItemSetUnparsed;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.app.config.ServerConfig;
import org.hiero.block.node.app.config.node.NodeConfig;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockMessagingFacility;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.NewestBlockKnownToNetworkNotification;
import org.hiero.block.node.spi.blockmessaging.NextExpectedPublisherBlockNotification;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.PublisherStatusUpdateNotification;
import org.hiero.block.node.spi.blockmessaging.PublisherStatusUpdateNotification.UpdateType;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.threading.ThreadPoolManager;
import org.hiero.metrics.LongCounter;
import org.hiero.metrics.LongGauge;
import org.hiero.metrics.core.MetricRegistry;

/// todo(1420) add documentation
public final class LiveStreamPublisherManager implements StreamPublisherManager {
    private static final int DATA_READY_WAIT_MICROSECONDS = 5000;
    private static final String STALL_DETECTED_LOG_MESSAGE =
            "[{0}] Stall detected: handler {1} has not completed block {2}, another handler completed block {3}";
    private static final String BLOCK_ABANDONED_LOG_MESSAGE =
            "[{0}] Replacement persistence detected: handler {1} has not completed block {2}, but a different source persisted the same block {3}";
    private static final String RESEND_STALL_LOG_MESSAGE =
            "[{0}] Resend stall detected: handler {1} won RESEND slot for block {2} but the live tip advanced past the configured limit while streaming; last completion seen was block {3}. Reclaiming the slot.";
    /// Limit the maximum scheduled threads to 12, more than that is almost certainly excessive.
    private static final int MAX_SCHEDULE_THREADS = 12;
    /// Value assigned as a Handler message budget when that handler is being paused
    /// due to overload or other ill-advised behaviors.
    private static final long MESSAGE_BUDGET_PENALTY_FLAG_VALUE = -1L;
    /// Wait 10 microseconds per pause if a reset is in progress. A reset
    /// should generally take less than one microsecond, but waiting
    /// less than 10 microseconds is not completely reliable.
    private static final long RESET_WAIT_TIME_NANOS = 10_000L;
    private final System.Logger LOGGER = System.getLogger(LiveStreamPublisherManager.class.getName());
    private final MetricsHolder metrics;
    private final BlockNodeContext serverContext;
    private final PublisherConfig publisherConfig;
    private final ThreadPoolManager threadManager;
    private final ConcurrentNavigableMap<Long, PublisherHandler> handlers;
    private final AtomicLong nextHandlerId;
    private final ConcurrentNavigableMap<Long, Deque<BlockItemSetUnparsed>> queueByBlockMap;
    // @todo Replace this with a metric, once metric values can be read.
    private final AtomicLong blocksClosedComplete;
    private final Condition dataReadyLatch;
    private final ReentrantLock dataReadyLock;
    /// Flag indicating that the plugin is in the middle of a reset and must
    /// not accept new connections, create new Handlers, or forward data.
    private final AtomicBoolean resetIsActive;
    private final long earliestManagedBlock;
    private final int maxBlocksBeforeStalled;
    private final long staleResendPruneBuffer;
    private final int duplicateBlockSkipWindow;
    /// The server configuration, exposed to the handlers.
    private final ServerConfig serverConfig;
    private final ScheduledExecutorService scheduledExecutor;
    private volatile ScheduledFuture<Boolean> publisherUnavailabilityTimeoutFuture;
    /// nanoTime of the last penalty-count reset (tumbling window).
    private long lastPenaltyResetNanos;
    /// True when the previous flow-control refresh applied an aggregate pause. Only touched by
    /// the refresh task. The next refresh lifts the pause instead of counting the cleared budgets.
    private boolean aggregatePauseApplied;
    /// Scheduled handle for the flow-control refresh task. Visible for testing.
    volatile ScheduledFuture<?> flowControlRefreshFuture;
    /// The refresh body run by the scheduled task. Visible for testing, so tests can inject failures.
    volatile Runnable flowControlRefreshAction = this::refreshFlowControl;
    /// Held by the one caller that is currently rescheduling the flow-control refresh task.
    private final AtomicBoolean flowControlRescheduling = new AtomicBoolean(false);
    /// Number of consecutive failed flow-control refresh runs; only touched by the refresh task.
    private int consecutiveFlowControlRefreshFailures;
    /// Held by the one caller that is currently replacing a finished queue forwarder task.
    private final AtomicBoolean forwarderRestarting = new AtomicBoolean(false);
    /// Set once on shutdown so recovery checks never start tasks on a stopped manager.
    private volatile boolean stopped;
    /// Reference to application state facility, used to update the next
    /// expected block value.
    private final ApplicationStateFacility applicationState;

    /// Future tracking the queue forwarder task.
    ///
    /// This will run until it encounters an exception or reaches a reasonable
    /// run time limit. When handlers encounter a block proof, a method is called
    /// to check and restart the task if it is not yet running or has completed.
    ///
    /// This is initially null so that the first accepted block will initiate
    /// sending and each completed block provides a chance to restart the
    /// process, if needed.
    private final AtomicReference<Future<Long>> queueForwarderResult = new AtomicReference<>(null);

    private final AtomicLong lastForwardedBlockNumber;
    private final AtomicLong nextUnstreamedBlockNumber;
    private final AtomicLong lastPersistedBlockNumber;

    // Note, using concrete definitions here to avoid unnecessary virtual calls
    //    for these frequently accessed collections.
    private final ConcurrentSkipListMap<Long, BlockItemUnparsed> blockProofs;
    private final ConcurrentSkipListSet<Long> endBlocksReceived;
    private final ConcurrentSkipListSet<Long> blocksToResend;
    /// Blocks successfully persisted (by any source) that the acknowledgement tracker has not
    /// yet moved past. A verification failure or stall for one of these blocks concerns a block
    /// this node already holds, so no resend may be scheduled for it. Kept as ranges so a long
    /// run of blocks costs almost nothing. Entries are dropped once acknowledged, or when they
    /// fall more than {@link #staleResendPruneBuffer} behind.
    private final ConcurrentBlockRangeSet persistedAheadOfAck;
    private final ConcurrentSkipListMap<Long, Long> activeResendBlocks;
    /// Flow state per handler ID; created in addHandler, removed in removeHandler.
    private final ConcurrentSkipListMap<Long, HandlerFlowState> handlerFlowState;
    /// The latest acknowledged block together with its root hash, replaced as one value so a
    /// reader never pairs a hash with a different block number.
    private final AtomicReference<AckedBlock> latestAckedBlock;
    /// Maps block number to the ID of the handler that currently holds ACCEPT for that block.
    /// An entry is added when a handler wins ACCEPT via registerQueueForBlock().
    /// An entry is removed when endOfBlock() is called for that block, when blockIsEnding()
    /// fires for a mid-block drop, when stall detection removes it, or on shutdown.
    private final ConcurrentNavigableMap<Long, Long> activeStreamHandlerByBlock;

    /// todo(1420) add documentation
    public LiveStreamPublisherManager(
            @NonNull final BlockNodeContext context,
            @NonNull final MetricsHolder metricsHolder,
            @NonNull final List<BlockRange> storedBlocks) {
        resetIsActive = new AtomicBoolean(true);
        serverContext = Objects.requireNonNull(context);
        applicationState = serverContext.applicationStateFacility();
        metrics = Objects.requireNonNull(metricsHolder);
        threadManager = serverContext.threadPoolManager();
        handlers = new ConcurrentSkipListMap<>();
        nextHandlerId = new AtomicLong(0);
        blocksClosedComplete = new AtomicLong(0);
        queueByBlockMap = new ConcurrentSkipListMap<>();
        lastForwardedBlockNumber = new AtomicLong(-1);
        nextUnstreamedBlockNumber = new AtomicLong(-1);
        lastPersistedBlockNumber = new AtomicLong(-1);
        dataReadyLock = new ReentrantLock();
        dataReadyLatch = dataReadyLock.newCondition();
        NodeConfig nodeConfiguration = serverContext.configuration().getConfigData(NodeConfig.class);
        earliestManagedBlock = nodeConfiguration.earliestManagedBlock();
        scheduledExecutor = setupScheduledExecutor(threadManager);
        publisherConfig = serverContext.configuration().getConfigData(PublisherConfig.class);
        maxBlocksBeforeStalled = publisherConfig.MaxFutureBlocksBeforeStalled();
        staleResendPruneBuffer = publisherConfig.staleResendPruneBuffer();
        duplicateBlockSkipWindow = publisherConfig.duplicateBlockSkipWindow();
        serverConfig = serverContext.configuration().getConfigData(ServerConfig.class);
        publisherUnavailabilityTimeoutFuture = schedulePublisherUnavailabilityTimeout();
        blockProofs = new ConcurrentSkipListMap<>();
        endBlocksReceived = new ConcurrentSkipListSet<>();
        blocksToResend = new ConcurrentSkipListSet<>();
        persistedAheadOfAck = new ConcurrentBlockRangeSet();
        activeResendBlocks = new ConcurrentSkipListMap<>();
        activeStreamHandlerByBlock = new ConcurrentSkipListMap<>();
        handlerFlowState = new ConcurrentSkipListMap<>();
        latestAckedBlock = new AtomicReference<>(AckedBlock.NONE);
        initializeBlockNumbers(storedBlocks);
        scheduleFlowControlRefresh();
        resetIsActive.compareAndSet(true, false);
    }

    /// todo(1420) add documentation
    private ScheduledExecutorService setupScheduledExecutor(final ThreadPoolManager threadManager) {
        // start with half the available processors.
        int threadCount = Runtime.getRuntime().availableProcessors() / 2;
        // Ensure at least 2 threads for scheduled tasks so we do not have
        // excessive contention with the idle detector task.
        threadCount = threadCount > 2 ? threadCount : 2;
        threadCount = threadCount > MAX_SCHEDULE_THREADS ? MAX_SCHEDULE_THREADS : threadCount;
        return threadManager.createVirtualThreadScheduledExecutor(
                threadCount, null, this::uncaughtScheduledExecutorException);
    }

    @Override
    public PublisherHandler addHandler(
            @NonNull final Pipeline<? super PublishStreamResponse> replies,
            @NonNull final PublisherHandler.MetricsHolder handlerMetrics,
            final String correlationId) {
        awaitReset();
        ensureFlowControlRefreshScheduled();
        final long handlerId = nextHandlerId.getAndIncrement();
        final PublisherHandler newHandler =
                new PublisherHandler(handlerId, replies, handlerMetrics, this, correlationId);
        // If there is an active unavailability timeout task, cancel it
        // because we now have a new publisher.
        // The cancel of the existing future must happen immediately prior to updating the active handlers map!
        cancelExistingFuture();
        handlers.put(handlerId, newHandler);
        handlerFlowState.put(handlerId, new HandlerFlowState());
        // Now we can safely update the metrics and send the notification
        // for the new publisher.
        metrics.currentPublisherCount().set(handlers.size());
        sendPublisherStatusUpdate(UpdateType.PUBLISHER_CONNECTED, handlers);
        LOGGER.log(DEBUG, "Added new handler {0}", handlerId);
        return newHandler;
    }

    /// Method to wait for a boolean value to be false.
    /// We do _not_ want a lock here, a lock ensures a single entry
    /// at a time, while here we just do not want to proceed when this value is
    /// true. It's not quite a condition wait, and not quite a lock situation,
    /// it's more like a gate condition.
    private void awaitReset() {
        // Busy wait loop, but will almost always return immediately
        // when it does pause, it will almost always return after a single pause
        // because reset takes a few hundred nanoseconds.
        while (resetIsActive.get()) {
            parkNanos(RESET_WAIT_TIME_NANOS);
        }
    }

    @Override
    public void removeHandler(final long handlerId) {
        final PublisherHandler handlerRemoved = handlers.remove(handlerId);
        handlerFlowState.remove(handlerId);
        // If there are no more active publishers, schedule the
        // unavailability timeout task.
        if (handlerRemoved != null && handlers.isEmpty()) {
            publisherUnavailabilityTimeoutFuture = schedulePublisherUnavailabilityTimeout();
        }
        // Update metrics and publish the status update
        metrics.currentPublisherCount().set(handlers.size());
        sendPublisherStatusUpdate(UpdateType.PUBLISHER_DISCONNECTED, handlers);
        LOGGER.log(DEBUG, "Removed handler {0}", handlerId);
    }

    @Override
    public Bytes getLatestAckedBlockRootHash(final long blockNumber) {
        final AckedBlock acked = latestAckedBlock.get();
        return acked.blockNumber() == blockNumber ? acked.rootHash() : Bytes.EMPTY;
    }

    @Override
    public BlockAction getActionForBlock(
            final long blockNumber, final BlockAction previousAction, final long handlerId) {
        awaitReset();
        if (handlers.containsKey(handlerId)) {
            return switch (previousAction) {
                case null -> getActionForHeader(blockNumber);
                case ACCEPT -> getActionForCurrentlyStreaming(blockNumber);
                case END_ERROR, END_DUPLICATE ->
                    // This should not happen because the Handler should have shut down.
                    BlockAction.END_ERROR;
                case SKIP, SKIP_AND_ACK, RESEND, SEND_BEHIND ->
                    // This should not happen because the Handler should have reset the previous action.
                    BlockAction.END_ERROR;
            };
        } else {
            return BlockAction.END_ERROR;
        }
    }

    @Override
    public void registerQueueForBlock(
            final long handlerId, final Deque<BlockItemSetUnparsed> queue, final long blockNumber) {
        // A new queue always starts a fresh attempt at this block. Any proof or end-of-block marker
        // collected for an earlier attempt belongs to a different publisher stream and must not be
        // combined with this queue, whether or not the previous queue is still in the map. A stale
        // proof would otherwise hide the new queue from the forwarder and be sent on its own as the
        // end of a block whose header and body were never forwarded. Clear before publishing the
        // queue so the forwarder can never see the new queue together with stale state.
        clearCollectedBlockEnd(blockNumber);
        queueByBlockMap.put(blockNumber, queue);
        // Record which handler won ACCEPT for this block so stall detection
        // can identify and terminate a silent publisher.
        activeStreamHandlerByBlock.put(blockNumber, handlerId);
    }

    @Override
    public long getLatestBlockNumber() {
        return lastPersistedBlockNumber.get();
    }

    @Override
    public ActionForBlock endOfBlock(final long blockNumber) {
        if (queueByBlockMap.containsKey(blockNumber)) {
            endBlocksReceived.add(blockNumber);
        } else {
            // If the queue is not in the map, this means that the manager no longer
            // needs the block
            // Remove a proof in case it is collected
            blockProofs.remove(blockNumber);
        }
        // Remove from the active resend set, if it's present
        activeResendBlocks.remove(blockNumber);
        // The completing block is no longer an ACCEPT candidate for stall detection.
        activeStreamHandlerByBlock.remove(blockNumber);
        // After removing the completing block, check whether any remaining
        // ACCEPT holders are stalled relative to this completion.
        checkForStalledHandlers(blockNumber);
        // Check for new blocks to resend (previous method might have added one)
        // and send a resend response if there are blocks needing to resend.
        final long blockToResend = nextBlockToResend();
        if (blockToResend != UNKNOWN_BLOCK_NUMBER) {
            return new ActionForBlock(BlockAction.RESEND, blockToResend);
        } else {
            return new ActionForBlock(BlockAction.ACCEPT, blockNumber);
        }
    }

    @Override
    public void blockIsEnding(final long blockNumber, final long handlerId) {
        // @todo(2344) we can further improve this
        LOGGER.log(INFO, "Handler {0} is ending mid-block {1}", handlerId, blockNumber);
        final Deque<BlockItemSetUnparsed> deque = queueByBlockMap.remove(blockNumber);
        // Remove from the active resend set, if it's present (it should not be)
        activeResendBlocks.remove(blockNumber);
        // Remove this block from the ACCEPT winner tracking in all cases;
        // if the handler dropped mid-block there is no stall to detect here.
        activeStreamHandlerByBlock.remove(blockNumber);
        if (deque != null) {
            if (blockNumber > lastPersistedBlockNumber.get() && blockNumber < nextUnstreamedBlockNumber.get()) {
                final String message = "Block {0} will be resent due to handler {1} ending mid block";
                LOGGER.log(DEBUG, message, blockNumber, handlerId);
                scheduleResend(blockNumber);
            }
        }
    }

    @Override
    public void closeBlock(final long handlerId) {
        checkLogAndRestartForwarderTask();
        metrics.blocksClosedComplete.increment();
        // @todo(1415) Remove this log when the related tickets are done.
        LOGGER.log(DEBUG, "Completed blocks {0}", blocksClosedComplete.incrementAndGet());
    }

    @Override
    public void notifyTooFarBehind(final long newestKnownBlockNumber) {
        // create a NewestBlockKnownToNetwork and sent it to the messaging facility
        final NewestBlockKnownToNetworkNotification notification =
                new NewestBlockKnownToNetworkNotification(newestKnownBlockNumber);
        // send the notification
        serverContext.blockMessaging().sendNewestBlockKnownToNetwork(notification);
    }

    @Override
    public void notifyBehindPublisher(final long nextExpectedBlock, final long publisherOfferedBlock) {
        final NextExpectedPublisherBlockNotification notification =
                new NextExpectedPublisherBlockNotification(nextExpectedBlock, publisherOfferedBlock);
        serverContext.blockMessaging().sendNextExpectedPublisherBlock(notification);
    }

    @Override
    public void shutdown() {
        // Shut down all handlers and clear the queues.
        // Order is important here, we want to stop the handlers before
        // we stop the forwarding task and that must happen before we clear the
        // queue maps.
        for (final Long nextKey : handlers.keySet()) {
            final PublisherHandler value = handlers.remove(nextKey);
            if (value != null) {
                value.endStreamWithCode(Code.SUCCESS, false, 0L);
                value.onComplete();
            }
        }
        handlers.clear();
        // Set before cancelling anything so the recovery checks cannot restart a task we are stopping.
        stopped = true;
        // Cancel the queue forwarder task if it is running.
        final Future<Long> lastResult = queueForwarderResult.getAndSet(null);
        if (lastResult != null) {
            lastResult.cancel(true);
        }
        queueByBlockMap.clear();
        activeStreamHandlerByBlock.clear();
        // Cancel the flow control refresh task before executor shutdown.
        final ScheduledFuture<?> refreshFuture = flowControlRefreshFuture;
        if (refreshFuture != null) {
            refreshFuture.cancel(false);
        }
        // We can safely shut down the scheduled executor abruptly. The timeout
        // tasks can be ignored completely as we shut down the manager.
        scheduledExecutor.shutdownNow();
    }

    @Override
    public void signalDataReady() {
        dataReadyLock.lock();
        try {
            dataReadyLatch.signal();
        } finally {
            dataReadyLock.unlock();
        }
    }

    @Override
    public ScheduledFuture<?> scheduleAfterDelay(final Runnable taskToSchedule, final long delayInNanoseconds) {
        return scheduledExecutor.schedule(taskToSchedule, delayInNanoseconds, TimeUnit.NANOSECONDS);
    }

    @Override
    public PublisherConfig configuration() {
        return publisherConfig;
    }

    @Override
    public ServerConfig serverConfiguration() {
        return serverConfig;
    }

    /// {@inheritDoc}
    ///
    /// This method handles verification notifications from the block messaging
    /// facility. Only in cases of failed verification, given that the block
    /// number of the failed block satisfies the conditions of it being
    /// higher than the last persisted and lower than the next unstreamed block,
    /// we will attempt to handle that failure. Failures are classified by
    /// their failure type into three stream scopes: a proven publisher fault
    /// ends only the supplying handler's stream, malformed blocks with no
    /// indication of malice keep all streams open with a resend scheduled,
    /// and Block Node faults or capability limitations end every publisher
    /// stream and clear all block tracking, encouraging publishers to
    /// connect to a healthy Block Node. An incomplete session means the
    /// block was never fully received, so it is already handled elsewhere
    /// and no action is taken. An informational failure, meaning the same
    /// block was already verified successfully within reasonable recency,
    /// is handled the same as a standard one, except that no resend is
    /// scheduled.
    ///
    /// A scheduled resend goes to all connected publishers, so it does not
    /// matter which handler supplied the block that failed. Further
    /// improvements to the actions taken per failure type, like tailoring
    /// the response to the supplying handler, are captured by @todo(3436).
    @Override
    public void handleFailedVerification(@NonNull final VerificationNotification notification) {
        final long blockNumber = notification.blockNumber();
        // Critical note: verification notifications are failures only, blocks that
        // passed verification are never delivered here. If we ever handle successful
        // verifications, we must add conditions to handle if the block is the first
        // block received after a restart.
        final boolean shouldHandle = notification.source() == BlockSource.PUBLISHER
                && blockNumber > lastPersistedBlockNumber.get()
                && blockNumber < nextUnstreamedBlockNumber.get();
        if (shouldHandle) {
            resolveFailureAction(blockNumber, notification.failureInfo()).handle(this);
        }
    }

    /// Classifies a verification failure type and resolves the action the
    /// manager must perform for it. This is intentionally an exhaustive
    /// switch expression with no default branch so that adding a type to or
    /// removing a type from [FailureType] breaks compilation and forces this
    /// policy to be revisited.
    ///
    /// The policy per failure class is:
    /// - [FailureType#BAD_BLOCK_PROOF]: the proof is proven invalid, a clear
    ///   publisher fault, so a resend is scheduled and the supplying stream
    ///   ends with the dedicated code.
    /// - [FailureType#UNABLE_TO_PARSE], [FailureType#MISSING_MANDATORY_FIELD],
    ///   [FailureType#MISSING_MANDATORY_ITEM] and
    ///   [FailureType#UNSUPPORTED_STREAM_FORMAT]: the block is unparseable or
    ///   malformed, but not proven bad and with no indication of malice; a
    ///   retry may succeed, so a resend is scheduled and all streams stay
    ///   open. Ending a stream sends the publisher through an expensive
    ///   reconnect and blacklist loop, which is not worth it here. Repeated
    ///   failures from the same source will be penalized separately, see
    ///   @todo(3436).
    /// - [FailureType#MISSING_VERIFICATION_DATA], [FailureType#UNKNOWN_ERROR],
    ///   [FailureType#UNRECOGNIZED_PROOF_TYPE],
    ///   [FailureType#UNSUPPORTED_HAPI_VERSION] and
    ///   [FailureType#UNSUPPORTED_ITEM_TYPE]: Block Node faults or capability
    ///   limitations; this node cannot verify the block and the condition is
    ///   at least locally persistent, so no retry against this node can
    ///   succeed. Every publisher stream ends with [Code#ERROR] to encourage
    ///   the publishers to connect to a healthy Block Node. All block
    ///   tracking is cleared, so no resend is scheduled.
    /// - [FailureType#CANCELLED]: the complete block was received, but the
    ///   session was cancelled before producing a result (e.g. evicted from
    ///   the active sessions buffer). The publishers consider the block
    ///   delivered, so nothing else will supply it and a resend must be
    ///   scheduled, with all streams left open.
    /// - [FailureType#CANCELLED_INCOMPLETE]: the block was never fully
    ///   received, so it is already handled: either a resend was already
    ///   scheduled, or another source is supplying it. The failure is only
    ///   logged, as is typical for cancellations and other failures that
    ///   require no further action.
    ///
    /// @param blockNumber the block number that failed verification
    /// @param failureInfo the failure information of the verification
    /// @return the action to perform for the failed block
    private FailureActionResult resolveFailureAction(final long blockNumber, final FailureInfo failureInfo) {
        return switch (failureInfo.failureType()) {
            case BAD_BLOCK_PROOF ->
                new FailureActionResult(
                        blockNumber,
                        failureInfo,
                        true,
                        Code.BAD_BLOCK_PROOF,
                        FailureActionResult.StreamScope.END_SUPPLIER);
            case UNABLE_TO_PARSE, MISSING_MANDATORY_FIELD, MISSING_MANDATORY_ITEM, UNSUPPORTED_STREAM_FORMAT ->
                new FailureActionResult(
                        blockNumber, failureInfo, true, null, FailureActionResult.StreamScope.NO_STREAM_ACTION);
            case MISSING_VERIFICATION_DATA,
                    UNKNOWN_ERROR,
                    UNRECOGNIZED_PROOF_TYPE,
                    UNSUPPORTED_HAPI_VERSION,
                    UNSUPPORTED_ITEM_TYPE ->
                new FailureActionResult(
                        blockNumber, failureInfo, false, Code.ERROR, FailureActionResult.StreamScope.END_ALL);
            case CANCELLED ->
                new FailureActionResult(
                        blockNumber, failureInfo, true, null, FailureActionResult.StreamScope.NO_STREAM_ACTION);
            case CANCELLED_INCOMPLETE ->
                new FailureActionResult(
                        blockNumber, failureInfo, false, null, FailureActionResult.StreamScope.NO_STREAM_ACTION);
        };
    }

    /// {@inheritDoc}
    ///
    /// Here, we check the new persisted block number against the last persisted
    /// block number, and only send acknowledgements if the new persisted block
    /// number is greater than the last persisted block number. Otherwise, the
    /// block is already acknowledged and we can ignore this notification.
    ///
    /// This implementation uses fork/join processing to fork a task for each
    /// publisher handler to send acknowledgements for their connected publishers
    /// in parallel and then joins the tasks to ensure all are completed.
    ///
    /// The messaging handler thread is not released until all acknowledgements
    /// are sent.
    ///
    /// Note
    /// > It is OK to block here, but not overly long. What we
    /// need is a fork/join process that forks for each handler and sends acks
    /// for all in thread(s) then joins at the end. Fortunately the Streams API
    /// offers a convenient parallelStream() method that does exactly that. We
    /// further declare the set explicitly unordered to further limit
    /// unnecessary ties between handlers. The overall time blocked should not
    /// significantly exceed the time to send a single acknowledgement.
    @Override
    public void handlePersisted(@NonNull final PersistedNotification notification) {
        if (notification != null) {
            final long blockNumber = notification.blockNumber();
            if (notification.succeeded()) {
                // @todo(#1841) reconsider this conditional in light of other changes.
                // Persistence success (as from backfill) can also detect stalled handlers...
                checkForStalledHandlers(blockNumber);
                // Record the block as stored _before_ clearing any scheduled resend, so a
                // concurrent scheduleResend either sees it stored or is cleaned up below.
                // Blocks at or below the acknowledged number (such as historic backfill) are
                // not tracked, they cannot be scheduled for resend in the first place.
                if (blockNumber > lastPersistedBlockNumber.get()) {
                    persistedAheadOfAck.add(blockNumber);
                }
                // A block that is persisted no longer needs to be resent, whichever copy of it
                // was persisted (another publisher, or backfill). Left in place, the entry would
                // clamp every acknowledgement below it and keep asking publishers to resend a
                // block they may no longer hold. Only the exact block is removed; persisting a
                // block says nothing about the blocks before it.
                blocksToResend.remove(blockNumber);
                if (blockNumber > lastPersistedBlockNumber.get()) {
                    // Drop stale resend entries that no publisher could realistically still
                    // supply. Without this, an entry left behind by a TOCTOU race between
                    // blockIsEnding and a concurrent BACKFILL handlePersisted would clamp
                    // every future ack via correctForResendAndStreaming and force every
                    // fresh publisher to receive RESEND for an already-persisted block —
                    // killing the connection with TOO_FAR_BEHIND. The buffer keeps recent
                    // (still-fillable) entries intact.
                    pruneStaleResendEntries(blockNumber);
                    // Ensure we don't acknowledge past known gaps
                    final long blockToAcknowledge = correctForResendAndStreaming(blockNumber);
                    clearObsoleteQueueItems(blockToAcknowledge);
                    // Don't update values or notify publishers if the block to be
                    // acknowledged isn't greater than previous acknowledgement(s).
                    if (blockToAcknowledge >= 0 && blockToAcknowledge > lastPersistedBlockNumber.get()) {
                        // Update internal manager state before sending acknowledgement
                        // The hash belongs to the notified block, which is not necessarily the block
                        // acknowledged when a known gap clamps the acknowledgement.
                        final Bytes rootHash =
                                blockToAcknowledge == blockNumber ? notification.blockRootHash() : Bytes.EMPTY;
                        latestAckedBlock.set(new AckedBlock(blockToAcknowledge, rootHash));
                        lastPersistedBlockNumber.set(blockToAcknowledge);
                        handlers.values().parallelStream().unordered().forEach(handler -> {
                            // _Important_, we only need the last persisted block number
                            // all previous blocks are implicitly acknowledged.
                            handler.sendAcknowledgement(blockToAcknowledge, rootHash);
                        });
                        metrics.latestBlockNumberAcknowledged.set(blockToAcknowledge);
                    }
                    // Forget blocks the ack tracker has passed, and any that fell too far behind.
                    final long forgetThrough =
                            Math.max(lastPersistedBlockNumber.get(), blockNumber - staleResendPruneBuffer);
                    if (forgetThrough >= 0) {
                        persistedAheadOfAck.remove(0, forgetThrough);
                    }
                    // This needs to advance regardless, because we must handle that
                    // backfill might be _ahead_ of the current blocks...
                    // @todo We still need to work out a better way to handle this.
                    //    We might need to look for and add any gaps created by
                    //    this method call to the blocks to resend set.
                    ensureNextGreaterThanPersisted(blockNumber);
                }
            } else {
                if (notification.blockSource() == BlockSource.PUBLISHER) {
                    endAllHandlersAndClearTracking(blockNumber, Code.PERSISTENCE_FAILED);
                    // @todo(2240,2236) Mark the publisher plugin _unhealthy_
                    //     when the Health Plugin supports that.
                }
            }
        }
    }

    /// Made protected for testing purposes.
    protected long getNextUnstreamed() {
        return nextUnstreamedBlockNumber.get();
    }

    /// Method to reset internal tracking and close all active connections.
    /// This method sets a flag so that new connections are briefly paused
    /// to let the process complete; we avoid a lock because the rare brief
    /// delay is more efficient than frequent lock acquisition (even a Condition
    /// or Latch would be significantly more costly).
    /// This method does reset the flag in a finally block, however, to ensure
    /// that if an exception is thrown the flag is still cleared.
    ///
    /// @param blockNumber the block number the failure is proximate to
    /// @param endStreamCode the end of stream code to send to every handler
    private void endAllHandlersAndClearTracking(final long blockNumber, final Code endStreamCode) {
        resetIsActive.compareAndSet(false, true);
        try {
            nextUnstreamedBlockNumber.set(blockNumber);
            publishExpectedBlock(blockNumber);
            activeStreamHandlerByBlock.clear();
            Collection<PublisherHandler> handlersToClose = handlers.values();
            // Notify the handlers of the failure with the given code.
            handlersToClose.parallelStream()
                    .unordered()
                    .forEach((handler) -> handler.endStreamWithCode(endStreamCode, true, blockNumber));
            // Order matters here. Reordering these can lead to _extremely rare_
            // cases where we get unnecessary errors or a block is scheduled to be
            // resent that was never sent.
            blocksToResend.clear();
            activeResendBlocks.clear();
            blockProofs.clear();
            queueByBlockMap.clear();
            endBlocksReceived.clear();
            // Note, nothing stops another publisher from connecting immediately
            //     after clearing the maps, or while clearing them, and that is
            //     fine. If the failure was intermittent, then we will succeed
            //     storing that block. If the failure is permanent, then we will
            //     fail again.
        } finally {
            resetIsActive.compareAndSet(true, false);
        }
    }

    /// Given a proposed block to acknowledge, adjust it to take into account any
    /// blocks waiting to resend or currently resending, and any other necessary
    /// conditions.
    /// These adjustments ensure that we do not accidentally acknowledge a block
    /// due to out-of-order persistence when there are earlier blocks that this
    /// plugin _knows_ are not yet verified and persisted.
    ///
    /// @param blockNumber The block number that we are expecting to acknowledge.
    ///
    /// @return an adjusted (lower only) block number to actually acknowledge.
    ///     This value is adjusted lower than any blocks we know are not yet
    ///     stored successfully (including resends, active streams, etc...).
    ///
    private long correctForResendAndStreaming(final long blockNumber) {
        // get the lowest block number resending or scheduled to resend
        // Use block number + 1 as a default if something isn't set, because we'll reduce by one later.
        final long defaultValue = blockNumber + 1;
        final long earliestInFlight = queueByBlockMap.isEmpty() ? defaultValue : queueByBlockMap.firstKey();
        final long activeResend = activeResendBlocks.isEmpty() ? defaultValue : activeResendBlocks.firstKey();
        final long scheduledResend = blocksToResend.isEmpty() ? defaultValue : blocksToResend.first();
        final long earliestResend = Math.min(activeResend, scheduledResend);
        final long earliestKnownGap = Math.min(earliestInFlight, earliestResend);
        // Ensure we don't acknowledge blocks at or after the earliest block we
        // still have not persisted. Note, this is not perfect, it cannot account
        // for pre-existing gaps earlier than the last known persisted block.
        return (earliestKnownGap <= blockNumber) ? earliestKnownGap - 1 : blockNumber;
    }

    /// Removes queue entries for blocks that are incomplete and
    /// presumed already persisted.
    ///
    /// This method scans all entries in [#queueByBlockMap] whose block number
    /// is strictly less than `blockNumber` and removes any that are confirmed
    /// incomplete — meaning the block has not yet streamed a block proof.
    ///
    /// An entry is considered safe to remove only when _all_ conditions hold:
    /// - The block number is **not** present as a key in [#blockProofs], which
    ///    would indicate that the block is complete and awaiting dispatch
    /// - The last [BlockItemSetUnparsed] batch in the queue does **not** end
    ///   with a `BlockProof` item, which would indicate the proof arrived but
    ///   the block is not yet completed (this should be quite rare).
    /// - The block number is **not** present in current blocks being resent.
    ///   Blocks being actively resent would otherwise always be removed,
    ///   resulting in broken blocks and handler failures.
    ///
    /// Entries that fail either check are left in the map so that in-flight
    /// complete blocks are not lost before they can be forwarded to the
    /// messaging facility.
    ///
    /// This method is called any time the last persisted block is changed.
    /// This will discard buffered data for blocks that will never be forwarded
    /// and prevent the forwarder becoming "stuck" on an incomplete block.
    ///
    /// @param blockNumber the latest persisted block number. Queue entries
    ///     whose key is less than or equal to this value are candidates
    ///     for removal.
    private void clearObsoleteQueueItems(final long blockNumber) {
        if (queueByBlockMap != null && !queueByBlockMap.isEmpty()) {
            final NavigableSet<Long> keysBeforeBlock = new TreeSet<>();
            keysBeforeBlock.addAll(queueByBlockMap.headMap(blockNumber, true).keySet());
            for (final Long candidate : keysBeforeBlock) {
                if (!(blockProofs.containsKey(candidate)
                        || hasBlockProof(queueByBlockMap.get(candidate))
                        || isResendingLive(candidate))) {
                    queueByBlockMap.remove(candidate);
                    // possibly remove a just collected block proof and end-of-block marker
                    clearCollectedBlockEnd(candidate);
                    // remove from stall-detection tracking; this block is now obsolete
                    // This should not actually be needed, but it's here for a rare corner case
                    activeStreamHandlerByBlock.remove(candidate);
                }
            }
        }
    }

    /// Return `true` iff the provided queue of block item lists ends with
    /// a `BlockProof`.
    ///
    /// One or more block proofs are the final items in a complete block.
    /// The presence of a `BlockProof` signals that all content items for the
    /// block have been received and that the block is ready for verification
    /// and persistence. Callers that need to detect completed blocks — for
    /// example, to decide when to remove an incomplete queue — should use this
    /// method rather than inspecting the raw queue data directly.
    ///
    /// @param activeQueue a [Deque] of Block Item Sets to inspect for a
    ///     `BlockProof`.
    /// @return `true` iff the item list for the _last_ entry in the provided
    ///     queue ends with a `BlockProof` item.
    private boolean hasBlockProof(final Deque<BlockItemSetUnparsed> activeQueue) {
        final BlockItemSetUnparsed lastItem = getLastDequeItem(activeQueue);
        if (lastItem != null
                && lastItem.blockItems() != null
                && !lastItem.blockItems().isEmpty()) {
            return lastItem.blockItems().getLast().hasBlockProof();
        } else {
            return false;
        }
    }

    /// This method will return the last item of a [Deque].
    /// The method does not throw, but will return `null` in cases where the
    /// deque is null or empty.
    /// @param deque the deque to get the last item of
    /// @param <T> type of the items in the deque
    /// @return the last item of the deque or `null` if the deque provided is
    ///    `null` or empty
    @Nullable
    private <T> T getLastDequeItem(final Deque<T> deque) {
        return deque == null ? null : deque.peekLast();
    }

    /// Checks whether any currently accepted block is stalled relative to the
    /// block that just completed. A handler is considered stalled when it holds
    /// ACCEPT for block N, has not yet called endOfBlock(N), and another handler
    /// has just called endOfBlock(M) where M > N + `K`.
    ///
    /// The +`K` threshold respects the protocol requirement that a publisher may
    /// reasonably require up to `K` block times to complete a block due to
    /// signature gathering. The exact value, `K`, is configured.
    ///
    /// For each stalled block found:
    /// - Its queue and proof entries are removed so the forwarder can advance.
    /// - Its block number is added to blocksToResend.
    /// - The owning handler receives EndStream(TIMEOUT) and is shut down.
    /// - The stall-timeout metric is incremented.
    ///
    /// Thread safety: multiple handler threads may call this concurrently for
    /// different values of completedBlockNumber. The
    /// ConcurrentNavigableMap.remove(key, value) CAS ensures that only one
    /// caller acts on each stalled block even if two threads detect it
    /// simultaneously.
    ///
    /// @param completedBlockNumber the block number that just finished via endOfBlock()
    private void checkForStalledHandlers(final long completedBlockNumber) {
        for (final Map.Entry<Long, Long> entry : activeStreamHandlerByBlock.entrySet()) {
            final long candidateBlock = entry.getKey();
            final long handlerId = entry.getValue();
            // Discard the block entirely if we just completed that exact block
            // via another channel but do not discard _completed_ blocks.
            // Include the CAS check here so we don't do this in multiple threads
            if (completedBlockNumber == candidateBlock
                    && !endBlocksReceived.contains(candidateBlock)
                    && activeStreamHandlerByBlock.remove(candidateBlock, handlerId)) {
                endStalledBlock(completedBlockNumber, handlerId, candidateBlock, BLOCK_ABANDONED_LOG_MESSAGE);
                // Do not resend in this case.
            } else if (completedBlockNumber > candidateBlock + maxBlocksBeforeStalled
                    && !endBlocksReceived.contains(candidateBlock)
                    && !isResendingLive(candidateBlock)
                    && activeStreamHandlerByBlock.remove(candidateBlock, handlerId)) {
                // This thread won the CAS — execute the stall action.
                endStalledBlock(completedBlockNumber, handlerId, candidateBlock, STALL_DETECTED_LOG_MESSAGE);
                scheduleResend(candidateBlock);
            } else if (isResendingLive(candidateBlock)
                    && activeResendBlocks.containsKey(candidateBlock)
                    && completedBlockNumber > activeResendBlocks.get(candidateBlock) + maxBlocksBeforeStalled
                    && activeStreamHandlerByBlock.remove(candidateBlock, handlerId)) {
                activeResendBlocks.remove(candidateBlock);
                endStalledBlock(completedBlockNumber, handlerId, candidateBlock, RESEND_STALL_LOG_MESSAGE);
                scheduleResend(candidateBlock);
            }
        }
    }

    /// Given a known-stalled block, log a stall, remove the block from queues
    /// and tracking, end the stream for the responsible handler, and
    /// increment a metric.
    ///
    /// @param completedBlock The block that was _completed_ and resulted
    ///     in detecting the stall.
    /// @param handlerId the Handler that is stalled
    /// @param stalledBlock the block that is stalled
    /// @param logMessage a log message to send, this message will be logged
    ///     with correlation ID, handler ID, stalled block, and completed block,
    ///     in that order.
    private void endStalledBlock(
            final long completedBlock, final long handlerId, final long stalledBlock, final String logMessage) {
        PublisherHandler stalledHandler = handlers.get(handlerId);
        String correlationId = stalledHandler != null ? stalledHandler.getCorrelationId() : "";
        LOGGER.log(DEBUG, logMessage, correlationId, handlerId, stalledBlock, completedBlock);
        queueByBlockMap.remove(stalledBlock);
        clearCollectedBlockEnd(stalledBlock);
        if (stalledHandler != null) {
            stalledHandler.endStreamWithCode(TIMEOUT, true, stalledBlock);
        }
        metrics.stallTimeoutsSent().increment();
    }

    /// Check if the candidate block is being resent and is newer than the last
    /// persisted block. If both conditions are true, then this block should
    /// be considered a "live" resend and not eligible for stall detection.
    ///
    /// @param candidateBlock the block number to test
    ///
    /// @return true if, and only if, the candidate block is currently
    ///     streaming as a result of a resend request and is still needed by
    ///     this block node.
    ///
    private boolean isResendingLive(final long candidateBlock) {
        return activeResendBlocks.containsKey(candidateBlock) && candidateBlock > lastPersistedBlockNumber.get();
    }

    /// todo(1420) add documentation
    private void initializeBlockNumbers(final List<BlockRange> storedBlocks) {
        // The current streaming should be the next block to be
        // streamed, but _only_ on startup. After that there should always be
        // a delta (next unstreamed must always be strictly greater than the current
        // streaming block number).
        final long latestKnownBlock = (storedBlocks == null || storedBlocks.isEmpty())
                ? UNKNOWN_BLOCK_NUMBER
                : storedBlocks.getLast().rangeEnd();
        // Always set the last persisted block number, even if there are no
        // known blocks.
        lastPersistedBlockNumber.set(latestKnownBlock);
        if (UNKNOWN_BLOCK_NUMBER == latestKnownBlock) {
            // if we have entered here, then we have no blocks available.
            // treat anything up to the earliest managed block as the "next"
            // block.
            nextUnstreamedBlockNumber.set(earliestManagedBlock);
        } else if (latestKnownBlock < earliestManagedBlock) {
            // We haven't caught up to the earliest block the operator wants
            // to treat as the start of history, so accept anything up to that
            // block as the "next" block.
            nextUnstreamedBlockNumber.set(earliestManagedBlock);
        } else {
            // if we have entered here, we know what the latest known block is,
            // and we must prevent gaps after that block, so we can set the
            // next unstreamed block number to one greater pretend the next
            // unstreamed block is streaming initially, that ensures that the
            // first block accepted is correctly handled.
            nextUnstreamedBlockNumber.set(latestKnownBlock + 1L);
        }
    }

    /// This method schedules the publisher unavailability timeout task.
    ///
    /// @return the [ScheduledFuture] representing the scheduled task
    @NonNull
    private ScheduledFuture<Boolean> schedulePublisherUnavailabilityTimeout() {
        cancelExistingFuture();
        return scheduledExecutor.schedule(
                new PublisherUnavailabilityTimeoutCallable(serverContext.blockMessaging(), handlers),
                publisherConfig.publisherUnavailabilityTimeout(),
                TimeUnit.SECONDS);
    }

    /// This method sends a publisher status update notification.
    private synchronized void sendPublisherStatusUpdate(
            final UpdateType type, final ConcurrentMap<Long, PublisherHandler> activeHandlers) {
        final PublisherStatusUpdateNotification notification =
                new PublisherStatusUpdateNotification(type, activeHandlers.size());
        // send a publisher update
        serverContext.blockMessaging().sendPublisherStatusUpdate(notification);
    }

    /// This method cancels the publisher unavailability timeout
    /// [ScheduledFuture] task if it is not null or done. The method will
    /// gracefully handle the future if it is done.
    private void cancelExistingFuture() {
        final ScheduledFuture<Boolean> localFuture = publisherUnavailabilityTimeoutFuture;
        if (localFuture != null) {
            // Remove the main reference to this future.
            publisherUnavailabilityTimeoutFuture = null;
            // Cancel first, if possible
            if (!localFuture.isCancelled() && !localFuture.isDone()) {
                // If not canceled, we can cancel it.
                localFuture.cancel(true);
            }
            // If done and not cancelled, get the result so we can log
            // any exceptions
            else if (localFuture.isDone() && !localFuture.isCancelled()) {
                if (localFuture.state() == Future.State.FAILED) {
                    LOGGER.log(
                            INFO,
                            "Publisher unavailability timeout task completed exceptionally",
                            localFuture.exceptionNow());
                }
            }
        }
    }

    /// Schedules a resend of a block, unless this node already holds it. A failed copy of a
    /// block can arrive after another copy (for example from backfill) was persisted; asking
    /// publishers to resend it would be futile, and the entry would clamp every
    /// acknowledgement below it until pruned.
    ///
    /// The check follows the add on purpose. [#handlePersisted] records the block as stored
    /// before it clears the resend entry, so either that clear sees this entry or this check
    /// sees the block stored. No lock is needed.
    ///
    /// Callers check `blockNumber > lastPersistedBlockNumber` before calling, but
    /// [#handlePersisted] can persist and acknowledge the block between that check and the add.
    /// The block is then forgotten by `persistedAheadOfAck` and the add lands below the
    /// acknowledgement, where it would clamp acks until pruned. `lastPersistedBlockNumber` is
    /// set before `persistedAheadOfAck` is trimmed, so checking it after the add closes that window.
    ///
    /// Blocks below `earliestManagedBlock` are not managed by this node, so no resend is ever
    /// scheduled for them. Such a block can only be in flight right after a restart, via the
    /// pre-earliest-managed accept path in [#streamBeforeEmbOrElse].
    ///
    /// @param blockNumber the block to schedule for resend
    void scheduleResend(final long blockNumber) {
        if (blockNumber < earliestManagedBlock) {
            return;
        }
        blocksToResend.add(blockNumber);
        if (persistedAheadOfAck.contains(blockNumber) || blockNumber <= lastPersistedBlockNumber.get()) {
            blocksToResend.remove(blockNumber);
        }
    }

    /// Removes the block proof and the end-of-block marker collected for a block. Both belong to a
    /// single publisher's attempt at the block, so they must be discarded whenever that attempt is
    /// abandoned or a new attempt starts.
    ///
    /// @param blockNumber the block whose collected proof and end-of-block marker are discarded
    private void clearCollectedBlockEnd(final long blockNumber) {
        blockProofs.remove(blockNumber);
        endBlocksReceived.remove(blockNumber);
    }

    /// Discards a block whose collected end cannot be forwarded consistently and schedules it for
    /// resend. This is used when a proof and end-of-block marker are collected for a block while its
    /// own queue still holds batches that were never forwarded. Forwarding the proof alone would give
    /// messaging an end-of-block for a block whose header and body it never received, and the block
    /// would be lost without ever being retried.
    ///
    /// @param blockNumber the block to check, and to discard and schedule for resend if inconsistent
    /// @return true if the block was inconsistent and has been discarded, false otherwise
    private boolean discardIfInconsistent(final long blockNumber) {
        boolean discarded = false;
        final Deque<BlockItemSetUnparsed> unforwarded = queueByBlockMap.get(blockNumber);
        if (endBlocksReceived.contains(blockNumber)
                && unforwarded != null
                && !unforwarded.isEmpty()
                && blockProofs.containsKey(blockNumber)) {
            // The proof was collected for a different attempt than the queued batches. Sending it
            // alone would end a block that messaging never saw begin, so schedule a resend instead.
            LOGGER.log(
                    WARNING,
                    "Block {0} has a collected proof but unforwarded batches in its queue; discarding it and scheduling a resend",
                    blockNumber);
            queueByBlockMap.remove(blockNumber);
            clearCollectedBlockEnd(blockNumber);
            activeStreamHandlerByBlock.remove(blockNumber);
            activeResendBlocks.remove(blockNumber);
            scheduleResend(blockNumber);
            discarded = true;
        }
        return discarded;
    }

    /// Removes any entry in {@link #blocksToResend} whose block number is more than
    /// {@link #staleResendPruneBuffer} behind {@code proposedPersistedBlock}. Such entries
    /// cannot be filled by any current publisher (they would respond TOO_FAR_BEHIND and
    /// disconnect), so leaving them in the set would force every subsequent {@code endOfBlock}
    /// to ask publishers to resend a block they cannot supply.
    ///
    /// Entries within the buffer are intentionally preserved — they may still be fillable
    /// by a publisher that happens to have the recent history.
    private void pruneStaleResendEntries(final long proposedPersistedBlock) {
        final long staleCutoff = proposedPersistedBlock - staleResendPruneBuffer;
        if (staleCutoff < 0) {
            return;
        }
        // headSet(toElement, true) is the inclusive prefix view; clearing it drops every
        // entry <= staleCutoff in one shot. The view is backed by the set, so
        // ConcurrentSkipListSet's weakly-consistent semantics apply.
        final NavigableSet<Long> staleEntries = blocksToResend.headSet(staleCutoff, true);
        if (!staleEntries.isEmpty()) {
            // Snapshot before clear so the log message is meaningful. Pruning here is
            // an abnormal recovery path — under healthy operation no entry should ever
            // sit in blocksToResend long enough to fall this far behind lastPersistedBlockNumber.
            // Surfacing the dropped block numbers helps operators correlate with upstream
            // publisher / backfill timing issues.
            final List<Long> droppedSnapshot = new ArrayList<>(staleEntries);
            staleEntries.clear();
            LOGGER.log(
                    WARNING,
                    "Pruned stale resend entries beyond {0}-block buffer: dropped={1} (lastPersistedBlockNumber advancing to {2}). These blocks can no longer be supplied by any live publisher and the gap is owned by backfill.",
                    staleResendPruneBuffer,
                    droppedSnapshot,
                    proposedPersistedBlock);
        }
    }

    /// This method will return the next block number for the next block that must be resent.
    /// This method could also return {@link org.hiero.block.node.spi.BlockNodePlugin#UNKNOWN_BLOCK_NUMBER} if no
    /// more blocks are awaiting resend.
    private long nextBlockToResend() {
        // The blocksToResend set is sorted, so the first item is the lowest one. Reading it through an
        // iterator avoids a separate emptiness check that could race with a concurrent removal.
        final Iterator<Long> lowestFirst = blocksToResend.iterator();
        return lowestFirst.hasNext() ? lowestFirst.next() : UNKNOWN_BLOCK_NUMBER;
    }

    /// todo(1420) add documentation
    private BlockAction getActionForHeader(final long blockNumber) {
        if (blocksToResend.contains(blockNumber)) {
            // If we expect a block to be resent, we must check if this publisher is currently publishing that block
            if (blocksToResend.remove(blockNumber)) {
                // Only one publisher can enter here and start publishing the expected block to be resent.
                // Track the block as actively resending so gap detection in correctForResendAndStreaming
                // and stall detection in isResendingLive can see it. The set is cleared by endOfBlock /
                // blockIsEnding on completion, and by handleFailedVerification on failed re-verification.
                activeResendBlocks.put(blockNumber, lastPersistedBlockNumber.get());
                return BlockAction.ACCEPT;
            } else {
                return BlockAction.SKIP;
            }
        }
        final long lastPersisted = lastPersistedBlockNumber.get();
        final long nextUnstreamed = ensureNextGreaterThanPersisted(lastPersisted);
        if (blockNumber <= lastPersisted) {
            // Within the configured window, ask the publisher to skip ahead instead of
            // ending the stream so a slightly-behind publisher can fast-forward without
            // reconnecting.
            if ((lastPersisted - blockNumber) <= duplicateBlockSkipWindow) {
                return BlockAction.SKIP_AND_ACK;
            }
            return BlockAction.END_DUPLICATE;
        } else if (blockNumber < nextUnstreamed) {
            return streamBeforeEmbOrElse(blockNumber, BlockAction.SKIP);
        } else if (blockNumber == nextUnstreamed) {
            return resolveActionForHeader(blockNumber);
        } else {
            return BlockAction.SEND_BEHIND;
        }
    }

    /// todo(1420) add documentation
    private long ensureNextGreaterThanPersisted(final long lastPersisted) {
        long nextUnstreamed = nextUnstreamedBlockNumber.get();
        if (lastPersisted >= nextUnstreamed) {
            // potentially increment the next unstreamed
            final long newValue = lastPersisted + 1L;
            if (updateNextUnstreamedAndExpected(nextUnstreamed, newValue)) {
                // if cas was successful, we can update the local value as well
                nextUnstreamed = newValue;
            }
        }
        return nextUnstreamed;
    }

    /// Execute a compare-and-set for next unstreamed block number, and if
    /// that is successful, also update the application state next expected
    /// block vlaue.
    ///
    /// @param currentValue The expected current value.
    /// @param newValue The new value to set if the CAS check succeeds.
    /// @return true if, and only if, the CAS check succeeded.
    private boolean updateNextUnstreamedAndExpected(final long currentValue, final long newValue) {
        final boolean valueWasSet = nextUnstreamedBlockNumber.compareAndSet(currentValue, newValue);
        if (valueWasSet) {
            // if cas was successful, we can update the value in application
            // state as well.
            publishExpectedBlock(newValue);
        }
        return valueWasSet;
    }

    /// Publish the next expected block to application state. Values below
    /// `earliestManagedBlock` are published as `-1`, because this node
    /// accepts any block up to `earliestManagedBlock`.
    ///
    /// @param nextExpectedBlock the next block this manager will accept
    private void publishExpectedBlock(final long nextExpectedBlock) {
        applicationState.updateExpectedBlock(nextExpectedBlock >= earliestManagedBlock ? nextExpectedBlock : -1);
    }

    /// todo(1420) add documentation
    private BlockAction getActionForCurrentlyStreaming(final long blockNumber) {
        if (queueByBlockMap.containsKey(blockNumber)) {
            updateHighestBlockMetric(blockNumber);
            // We're one of the handlers currently streaming, keep going.
            return BlockAction.ACCEPT;
        } else {
            // The block is no longer needed by the manager, we can skip it
            return BlockAction.SKIP;
        }
    }

    /// Update the highest block metric.
    ///
    /// This method only updates the metric based on next unstreamed block
    /// number.
    ///
    /// For now, this means checking the block queue map, when we upgrade
    /// to a newer version of the metrics API, we will query the metric
    /// instead (which is more reliable).
    private void updateHighestBlockMetric(final long blockNumber) {
        final long candidateValue;
        if (blockNumber >= nextUnstreamedBlockNumber.get()) {
            candidateValue = blockNumber;
        } else {
            candidateValue = nextUnstreamedBlockNumber.get() - 1;
        }
        metrics.highestBlockNumber.set(candidateValue);
    }

    /// todo(1420) add documentation
    private BlockAction streamBeforeEmbOrElse(final long blockNumber, final BlockAction elseAction) {
        // current streaming number will always be within the range tested here.
        // Except when we're awaiting the first block after restart and earliest
        // managed block is higher than what the publisher offered here.
        if (blockNumber < earliestManagedBlock
                // Handle an edge case where we need to accept a block before the earliest
                // managed block right after the node (re)started.
                && lastForwardedBlockNumber.get() == UNKNOWN_BLOCK_NUMBER
                && updateNextUnstreamedAndExpected(earliestManagedBlock, blockNumber)) {
            metrics.lowestBlockNumber.set(blockNumber);
            return resolveActionForHeader(blockNumber);
        } else {
            return elseAction;
        }
    }

    /// todo(1420) add documentation
    private BlockAction resolveActionForHeader(final long blockNumber) {
        if (updateNextUnstreamedAndExpected(blockNumber, blockNumber + 1L)) {
            updateHighestBlockMetric(blockNumber + 1);
            return BlockAction.ACCEPT;
        } else {
            // If the CAS does not succeed, we have either a SKIP or SEND_BEHIND
            return blockNumber < nextUnstreamedBlockNumber.get() ? BlockAction.SKIP : BlockAction.SEND_BEHIND;
        }
    }

    /// Wait for data to be ready.
    ///
    /// This method will block until the data ready condition is signaled or
    /// the timeout is reached.
    /// This method is used (with [#signalDataReady()]) to limit spin
    /// cycles and still have a low impact on latency.
    ///
    /// When this method returns data _might_ be available to send to the
    /// messaging facility, but it is not guaranteed.
    ///
    /// Note
    /// > This method ignored interrupted exceptions as a specific
    /// optimization to avoid unnecessarily ending a thread or causing failures
    /// when interrupt is used as a signal rather than signaling the `Condition`
    /// variable.
    @SuppressWarnings("AwaitNotInLoop")
    private void waitForDataReady() {
        dataReadyLock.lock();
        try {
            dataReadyLatch.await(DATA_READY_WAIT_MICROSECONDS, TimeUnit.MICROSECONDS);
        } catch (InterruptedException e) {
            // just ignore interruption in this specific case.
        } finally {
            dataReadyLock.unlock();
        }
    }

    /// Check the queue forwarder task and start, or restart, if it is
    /// null or completed, respectively. A completed task is logged and replaced.
    /// This also checks that the flow control refresh task is still scheduled.
    /// Visible for testing.
    void checkLogAndRestartForwarderTask() {
        if (stopped) {
            return;
        }
        ensureFlowControlRefreshScheduled();
        // Only one caller replaces the forwarder, a caller that loses the race has nothing to do because the
        // winner is already restarting it.
        if (needsForwarderRestart() && forwarderRestarting.compareAndSet(false, true)) {
            try {
                restartForwarderTask();
            } finally {
                forwarderRestarting.set(false);
            }
        }
    }

    private boolean needsForwarderRestart() {
        final Future<Long> currentResult = queueForwarderResult.get();
        return currentResult == null || currentResult.isDone();
    }

    private void restartForwarderTask() {
        // Look again now that this caller owns the restart, another caller may have just finished it.
        final Future<Long> finishedResult = queueForwarderResult.get();
        if (finishedResult != null) {
            if (!finishedResult.isDone()) {
                return;
            }
            logForwarderOutcome(finishedResult);
        }
        queueForwarderResult.set(launchQueueForwarder());
        // The manager may have been stopped while the replacement was launched, make sure it does not outlive it.
        if (stopped) {
            final Future<Long> orphan = queueForwarderResult.getAndSet(null);
            if (orphan != null) {
                orphan.cancel(true);
            }
        }
    }

    private void logForwarderOutcome(final Future<Long> finishedResult) {
        switch (finishedResult.state()) {
            case SUCCESS -> {
                final long blocksForwarded = finishedResult.resultNow();
                metrics.blockBatchesMessaged().increment(blocksForwarded);
                LOGGER.log(
                        DEBUG, "Queue forwarder task completed normally after forwarding {0} blocks.", blocksForwarded);
            }
            case FAILED ->
                LOGGER.log(WARNING, "Queue forwarder task failed, restarting it.", finishedResult.exceptionNow());
            case CANCELLED -> LOGGER.log(INFO, "Queue forwarder task was cancelled, restarting it.");
            case RUNNING -> LOGGER.log(DEBUG, "Queue forwarder task is still running.");
        }
    }

    /// Launch the queue forwarder task.
    ///
    /// This method is called when the first block is accepted, or when a block
    /// proof is received and the forwarder task is not running.
    ///
    /// The task will run until it encounters an exception or reaches a reasonable
    /// run time limit. When handlers encounter a block proof, a method is called
    /// to check and restart the task if it is not yet running or has completed.
    ///
    /// @return a Future representing pending completion of the task
    private Future<Long> launchQueueForwarder() {
        try {
            return threadManager.getVirtualThreadExecutor().submit(new MessagingForwarderTask(this));
        } catch (final RejectedExecutionException e) {
            // Return no task so the reference stays empty and the next block proof tries again.
            LOGGER.log(WARNING, "Unable to launch the queue forwarder task, will retry.", e);
            return null;
        }
    }

    private void scheduleFlowControlRefresh() {
        startFlowControlRefreshTask();
        lastPenaltyResetNanos = System.nanoTime();
    }

    private void startFlowControlRefreshTask() {
        final long intervalNanos = publisherConfig.flowControlRefreshIntervalNanos();
        flowControlRefreshFuture = scheduledExecutor.scheduleAtFixedRate(
                this::refreshFlowControlSafely, intervalNanos, intervalNanos, TimeUnit.NANOSECONDS);
    }

    /// Reschedule the flow control refresh task if its future is gone or finished. A periodic
    /// task that throws is silently dropped by the executor, so without this check a single
    /// failure would stop all budget refills for the life of the process.
    /// Visible for testing.
    void ensureFlowControlRefreshScheduled() {
        if (stopped || isRunning(flowControlRefreshFuture)) {
            return;
        }
        // Only one caller reschedules, a caller that loses the race has nothing to do because the winner is
        // already rescheduling it.
        if (flowControlRescheduling.compareAndSet(false, true)) {
            try {
                // Look again now that this caller owns the reschedule, another caller may have just finished it.
                if (!stopped && !isRunning(flowControlRefreshFuture)) {
                    LOGGER.log(WARNING, "Flow control refresh task is not running, rescheduling it.");
                    startFlowControlRefreshTask();
                }
            } finally {
                flowControlRescheduling.set(false);
            }
        }
    }

    private static boolean isRunning(final ScheduledFuture<?> future) {
        return future != null && !future.isDone();
    }

    private void refreshFlowControlSafely() {
        try {
            // Closing a block only checks the forwarder when block traffic arrives. If the forwarder ended
            // while a block is still queued (for example after an exception), nothing else would restart it
            // until the next block closes or a handler connects, so check on the timer when work is pending.
            if (!stopped && !queueByBlockMap.isEmpty()) {
                checkLogAndRestartForwarderTask();
            }
            flowControlRefreshAction.run();
            consecutiveFlowControlRefreshFailures = 0;
        } catch (final RuntimeException e) {
            // Must not escape: the executor cancels a periodic task that throws, which stops all refills.
            if (consecutiveFlowControlRefreshFailures++ == 0) {
                LOGGER.log(WARNING, "Flow control refresh failed, will retry on the next interval.", e);
            } else {
                LOGGER.log(DEBUG, "Flow control refresh failed again.", e);
            }
        }
    }

    private void refreshFlowControl() {
        final long consecutiveIntervalsForPenalty = publisherConfig.consecutiveFullBudgetIntervalsForPenalty();
        final int penaltyDurationSeconds = publisherConfig.penaltyDurationSeconds();
        final long perHandlerBudget = publisherConfig.perHandlerMessageBudget();
        final long totalBudget = publisherConfig.totalMessageBudgetPerInterval();
        final long penaltyResetIntervalNanos = publisherConfig.penaltyResetIntervalSeconds() * 1_000_000_000L;
        final long nowNanos = System.nanoTime();

        // 1. Tumbling-window penalty reset check.
        if (nowNanos - lastPenaltyResetNanos >= penaltyResetIntervalNanos) {
            for (final HandlerFlowState state : handlerFlowState.values()) {
                state.penaltyCount = 0;
            }
            lastPenaltyResetNanos = nowNanos;
        }

        // 1b. Lift an aggregate pause applied on the previous interval. The budgets it cleared
        //     to 0 were withheld, not consumed, so counting them in step 2 would see every
        //     handler as fully used and re-apply the pause forever once there are at least
        //     totalBudget / perHandlerBudget handlers. Refill once and skip streak updates.
        if (aggregatePauseApplied) {
            aggregatePauseApplied = false;
            for (final Map.Entry<Long, PublisherHandler> entry : handlers.entrySet()) {
                final PublisherHandler handler = entry.getValue();
                final HandlerFlowState state = handlerFlowState.get(entry.getKey());
                final long currentBudget = handler.getMessageBudget();
                if (state == null || currentBudget == Long.MIN_VALUE) {
                    continue;
                }
                if (state.isPenalized(nowNanos)) {
                    handler.setMessageBudget(currentBudget, MESSAGE_BUDGET_PENALTY_FLAG_VALUE);
                } else {
                    handler.setMessageBudget(currentBudget, perHandlerBudget);
                }
            }
            return;
        }

        // 2. Single pass: snapshot budget values and compute aggregate consumed.
        //    Snapshot so that the aggregate check and per-handler decisions use
        //    a consistent view (budget values can only decrease between reads).
        final Map<Long, Long> budgetSnapshot = new HashMap<>();
        long totalConsumed = 0L;
        for (final Map.Entry<Long, PublisherHandler> entry : handlers.entrySet()) {
            final long budget = entry.getValue().getMessageBudget();
            budgetSnapshot.put(entry.getKey(), budget);
            // consumed = how far below perHandlerBudget the current budget is.
            // Clamp to [0, perHandlerBudget] to avoid negative or inflated contributions.
            final long handlerConsumed = Math.max(0L, perHandlerBudget - budget);
            totalConsumed += Math.min(perHandlerBudget, handlerConsumed);
        }

        // 3. Aggregate limit check.
        if (totalConsumed >= totalBudget) {
            // Aggregate limit exceeded: set all positive budgets to 0, withhold refresh.
            // Streaks are intentionally NOT updated — individual handlers must not be
            // penalized for aggregate behavior they might not control.
            for (final PublisherHandler handler : handlers.values()) {
                if (handler.getMessageBudget() > 0) {
                    handler.clearMessageBudget();
                }
            }
            aggregatePauseApplied = true;
            metrics.flowControlAggregatePauses().increment();
            LOGGER.log(
                    DEBUG,
                    "Aggregate message budget exceeded ({0} consumed, limit {1}); withholding refresh for all handlers",
                    totalConsumed,
                    totalBudget);
            return;
        }

        // 4. Per-handler streak, penalty update, and budget refresh.
        for (final Map.Entry<Long, PublisherHandler> entry : handlers.entrySet()) {
            final long handlerId = entry.getKey();
            final PublisherHandler handler = entry.getValue();
            final HandlerFlowState state = handlerFlowState.get(handlerId);
            // If the handler was removed, or is in a shutdown delay, skip it.
            if (state == null || handler.getMessageBudget() == Long.MIN_VALUE) {
                continue;
            }
            final long snapshotBudget = budgetSnapshot.getOrDefault(handlerId, perHandlerBudget);
            final boolean fullyConsumed = snapshotBudget <= 0L;
            // Handle fully consumed budgets, but skip currently penalized publishers.
            // There is no need to update counts or check penalty for publishers
            // currently on penalty hold.
            if (fullyConsumed && !state.isPenalized(nowNanos)) {
                state.consecutiveFullBudgetIntervals++;
                if (state.consecutiveFullBudgetIntervals >= consecutiveIntervalsForPenalty) {
                    state.penaltyCount++;
                    final int currentPenaltySeconds = penaltyDurationSeconds * state.penaltyCount;
                    final long penaltyNanos = currentPenaltySeconds * 1_000_000_000L;
                    state.penaltyEndNanos = nowNanos + penaltyNanos;
                    state.consecutiveFullBudgetIntervals = 0;
                    metrics.flowControlPenaltiesApplied().increment();
                    LOGGER.log(
                            INFO,
                            "[{0}] Handler {1} penalized (count {2}): paused for {3}s",
                            handler.getCorrelationId(),
                            handlerId,
                            state.penaltyCount,
                            currentPenaltySeconds);
                }
            } else {
                state.consecutiveFullBudgetIntervals = 0;
            }

            if (state.isPenalized(nowNanos)) {
                handler.setMessageBudget(snapshotBudget, MESSAGE_BUDGET_PENALTY_FLAG_VALUE);
            } else {
                handler.setMessageBudget(snapshotBudget, perHandlerBudget);
            }
        }
    }

    private void uncaughtScheduledExecutorException(Thread t, Throwable e) {
        final String message = "Scheduled task thread exception occurred in Live Stream Publisher Manager";
        LOGGER.log(WARNING, message, e);
    }

    /// Per-handler flow-control state owned exclusively by the refresh task thread.
    /// No synchronization is needed on these fields.
    static final class HandlerFlowState {
        int consecutiveFullBudgetIntervals = 0;
        int penaltyCount = 0;
        long penaltyEndNanos = 0L;

        boolean isPenalized(final long nowNanos) {
            return nowNanos < penaltyEndNanos;
        }
    }

    /// todo(1420) add documentation
    private static class MessagingForwarderTask implements Callable<Long> {
        private final System.Logger LOGGER = System.getLogger(MessagingForwarderTask.class.getName());
        private final LiveStreamPublisherManager publisherManager;

        /// todo(1420) add documentation
        public MessagingForwarderTask(final LiveStreamPublisherManager liveStreamPublisherManager) {
            publisherManager = Objects.requireNonNull(liveStreamPublisherManager);
        }

        // This needs more work, particularly handling the next block if it's already
        // queued up from a different handler, until we run out of queued up batches.
        /// todo(1420) add documentation
        @Override
        public Long call() {
            long batchesSent = 0L;
            boolean forwardingLimitReached = false;
            // End this thread after some number of batches, so we don't have
            // a thread that becomes overly "old" and experiences "senescence".
            while (!forwardingLimitReached) {
                final long currentBlockNumber = determineCurrentBlockNumber();
                publisherManager.awaitReset(); // Hold here if the manager is resetting
                final Deque<BlockItemSetUnparsed> queueToForward =
                        publisherManager.queueByBlockMap.get(currentBlockNumber);
                if (queueToForward != null && !publisherManager.blockProofs.containsKey(currentBlockNumber)) {
                    boolean moreToSend = queueToForward.peek() != null;
                    while (moreToSend) {
                        // We MUST remove each batch from the queue before sending, otherwise we end
                        // up sending the same block over and over, forever, while the queue grows
                        // without bounds.  Use `poll` not `remove` because `remove` throws a
                        // runtime exception if the queue is empty.
                        final BlockItemSetUnparsed currentBatch = queueToForward.poll();
                        if (currentBatch != null) {
                            final boolean hasBlockProof =
                                    currentBatch.blockItems().getLast().hasBlockProof();
                            final int itemsSent;
                            if (hasBlockProof) {
                                final List<BlockItemUnparsed> currentItems = currentBatch.blockItems();
                                publisherManager.blockProofs.put(currentBlockNumber, currentItems.getLast());
                                if (currentItems.size() > 1) {
                                    // send all but the block proof
                                    final List<BlockItemUnparsed> blocksToSend =
                                            new ArrayList<>(currentItems.subList(0, currentItems.size() - 1));
                                    final BlockItemSetUnparsed itemSetToSend = BlockItemSetUnparsed.newBuilder()
                                            .blockItems(blocksToSend)
                                            .build();
                                    sendBlockItems(itemSetToSend, currentBlockNumber, false);
                                    itemsSent = blocksToSend.size();
                                } else {
                                    itemsSent = 0;
                                }
                                // exit this while loop so we do not accidentally
                                // send a block out of order.
                                moreToSend = false;
                            } else {
                                sendBlockItems(currentBatch, currentBlockNumber, false);
                                itemsSent = currentBatch.blockItems().size();
                            }
                            if (itemsSent > 0) {
                                publisherManager.metrics.blockItemsMessaged().increment(itemsSent);
                            }
                            // limit how many batches we send in a single task.
                            batchesSent++;
                            forwardingLimitReached =
                                    batchesSent >= publisherManager.publisherConfig.batchForwardLimit();
                        } else {
                            moreToSend = false;
                        }
                    }
                    // If the current block number has no more batches to send,
                    // then block on a condition variable until more data is
                    // _probably_ available, or until a timeout elapses.
                    if (queueToForward.isEmpty()) {
                        publisherManager.waitForDataReady();
                    }
                } else {
                    if (publisherManager.endBlocksReceived.contains(currentBlockNumber)
                            && !publisherManager.discardIfInconsistent(currentBlockNumber)) {
                        // Send the proof
                        final BlockItemUnparsed proof = publisherManager.blockProofs.remove(currentBlockNumber);
                        if (proof != null) {
                            final BlockItemSetUnparsed itemSet = BlockItemSetUnparsed.newBuilder()
                                    .blockItems(proof)
                                    .build();
                            // Remove the queue of the block, this will now mark the block as no longer active
                            publisherManager.queueByBlockMap.remove(currentBlockNumber);
                            publisherManager.endBlocksReceived.remove(currentBlockNumber);
                            // Send the last item set to internal messaging
                            sendBlockItems(itemSet, currentBlockNumber, true);
                            // Finally, update metrics
                            publisherManager
                                    .metrics
                                    .blockItemsMessaged()
                                    .increment(itemSet.blockItems().size());
                            // Then potentially increment the current streaming
                            // block number.
                        }
                    }
                    // We have no queue for this block, so wait for an
                    // indication that more data might be available.
                    publisherManager.waitForDataReady();
                }
            }
            return batchesSent;
        }

        private long determineCurrentBlockNumber() {
            final long result;
            final long publisherLastForwardedBlockNumber = publisherManager.lastForwardedBlockNumber.get();
            if (publisherManager.queueByBlockMap.containsKey(publisherLastForwardedBlockNumber)) {
                // If we are still streaming the current block, we need to
                // continue.
                result = publisherLastForwardedBlockNumber;
            } else {
                // Else, we either continue with the next one in line or proceed to
                // supply a block that was resent.
                final Entry<Long, Deque<BlockItemSetUnparsed>> firstEntry =
                        publisherManager.queueByBlockMap.firstEntry();
                if (firstEntry != null) {
                    result = firstEntry.getKey();
                } else {
                    result = UNKNOWN_BLOCK_NUMBER;
                }
            }
            // Always set the latest streaming block number to the result here
            publisherManager.lastForwardedBlockNumber.set(result);
            return result;
        }

        private void sendBlockItems(
                final BlockItemSetUnparsed currentBatch, final long currentBlockNumber, final boolean endOfBLock) {
            final List<BlockItemUnparsed> items = currentBatch.blockItems();
            final BlockItems toSend =
                    new BlockItems(items, currentBlockNumber, items.getFirst().hasBlockHeader(), endOfBLock);
            publisherManager.serverContext.blockMessaging().sendBlockItems(toSend);
        }
    }

    /// A block number paired with the root hash it was acknowledged with.
    ///
    /// @param blockNumber the acknowledged block number
    /// @param rootHash the root hash of that block, or [Bytes#EMPTY] when unknown
    private record AckedBlock(long blockNumber, Bytes rootHash) {
        static final AckedBlock NONE = new AckedBlock(-1L, Bytes.EMPTY);
    }

    /// Metrics for tracking publisher handler activity:
    /// blockItemsMessaged - Number of block items delivered to the messaging service
    /// currentPublisherCount - Number of currently connected publishers
    /// lowestBlockNumber - Lowest incoming block number
    /// highestBlockNumber - Highest incoming block number
    /// latestBlockNumberAcknowledged - The latest block number acknowledged
    /// blocksClosedComplete - Number of blocks received complete (with both header and end of block)
    public record MetricsHolder(
            LongCounter.Measurement blockItemsMessaged,
            LongCounter.Measurement blockBatchesMessaged,
            LongGauge.Measurement currentPublisherCount,
            LongGauge.Measurement lowestBlockNumber,
            LongGauge.Measurement highestBlockNumber,
            LongGauge.Measurement latestBlockNumberAcknowledged,
            LongCounter.Measurement blocksClosedComplete,
            LongCounter.Measurement stallTimeoutsSent,
            LongCounter.Measurement flowControlAggregatePauses,
            LongCounter.Measurement flowControlPenaltiesApplied) {
        /// todo(1420) add documentation
        static MetricsHolder createMetrics(@NonNull final MetricRegistry metricRegistry) {
            final LongCounter.Measurement blockItemsMessaged = metricRegistry
                    .register(LongCounter.builder(METRIC_PUBLISHER_BLOCK_ITEMS_MESSAGED)
                            .setDescription("Live block items messaged to the messaging service"))
                    .getOrCreateLabeled();
            final LongCounter.Measurement blockBatchesMessaged = metricRegistry
                    .register(LongCounter.builder(METRIC_PUBLISHER_BLOCK_BATCHES_MESSAGED)
                            .setDescription("Live block batches processed and sent to the messaging service"))
                    .getOrCreateLabeled();
            final LongCounter.Measurement blocksClosedComplete = metricRegistry
                    .register(LongCounter.builder(METRIC_PUBLISHER_BLOCKS_CLOSED_COMPLETE)
                            .setDescription("Blocks received complete (with both header and proof) by any Handler"))
                    .getOrCreateLabeled();
            final LongCounter.Measurement stallTimeoutsSent = metricRegistry
                    .register(LongCounter.builder(METRIC_PUBLISHER_STALL_TIMEOUTS_SENT)
                            .setDescription("Publishers terminated due to stall detection (silent ACCEPT winner)"))
                    .getOrCreateNotLabeled();
            final LongCounter.Measurement flowControlAggregatePauses = metricRegistry
                    .register(
                            LongCounter.builder(METRIC_PUBLISHER_FLOW_CONTROL_AGGREGATE_PAUSES)
                                    .setDescription(
                                            "Intervals where aggregate message budget was exceeded and all handler budgets were withheld"))
                    .getOrCreateNotLabeled();
            final LongCounter.Measurement flowControlPenaltiesApplied = metricRegistry
                    .register(LongCounter.builder(METRIC_PUBLISHER_FLOW_CONTROL_PENALTIES_APPLIED)
                            .setDescription("Penalty pauses applied to handlers that repeatedly exhaust their budget"))
                    .getOrCreateNotLabeled();
            final LongGauge.Measurement numberOfProducers = metricRegistry
                    .register(
                            LongGauge.builder(METRIC_PUBLISHER_OPEN_CONNECTIONS).setDescription("Connected publishers"))
                    .getOrCreateNotLabeled();
            final LongGauge.Measurement lowestBlockNumber = metricRegistry
                    .register(LongGauge.builder(METRIC_PUBLISHER_LOWEST_BLOCK_NUMBER_INBOUND)
                            .setDescription("Oldest inbound block number"))
                    .getOrCreateNotLabeled();
            final LongGauge.Measurement highestBlockNumber = metricRegistry
                    .register(LongGauge.builder(METRIC_PUBLISHER_HIGHEST_BLOCK_NUMBER_INBOUND)
                            .setDescription("Newest inbound block number"))
                    .getOrCreateNotLabeled();
            final LongGauge.Measurement latestBlockNumberAcknowledged = metricRegistry
                    .register(LongGauge.builder(METRIC_PUBLISHER_LATEST_BLOCK_NUMBER_ACKNOWLEDGED)
                            .setDescription("Latest block number acknowledged"))
                    .getOrCreateNotLabeled();
            return new MetricsHolder(
                    blockItemsMessaged,
                    blockBatchesMessaged,
                    numberOfProducers,
                    lowestBlockNumber,
                    highestBlockNumber,
                    latestBlockNumberAcknowledged,
                    blocksClosedComplete,
                    stallTimeoutsSent,
                    flowControlAggregatePauses,
                    flowControlPenaltiesApplied);
        }
    }

    /// A simple callable to send a timeout notification to the node's messaging
    /// in case of publisher timeout, meaning no publishers have connected within
    /// the configured timeout period.
    private static final class PublisherUnavailabilityTimeoutCallable implements Callable<Boolean> {
        private final BlockMessagingFacility messaging;
        private final ConcurrentMap<Long, PublisherHandler> activePublishers;

        private PublisherUnavailabilityTimeoutCallable(
                final BlockMessagingFacility messaging, final ConcurrentMap<Long, PublisherHandler> activeHandlers) {
            this.messaging = Objects.requireNonNull(messaging);
            this.activePublishers = Objects.requireNonNull(activeHandlers);
        }

        /// Sends a [PublisherStatusUpdateNotification] indicating that no publishers are currently connected and
        /// active.
        ///
        /// @return `true` if the timeout notification was sent, `false` otherwise.
        @Override
        public Boolean call() {
            if (!Thread.currentThread().isInterrupted() && activePublishers.isEmpty()) {
                // last chance to send the notification if we are not interrupted and if we have no active publishers
                // note, activePublishers.size() can definitely change between the isEmpty check and the call below
                final PublisherStatusUpdateNotification notification = new PublisherStatusUpdateNotification(
                        UpdateType.PUBLISHER_UNAVAILABILITY_TIMEOUT, activePublishers.size());
                messaging.sendPublisherStatusUpdate(notification);
                return true;
            } else {
                return false;
            }
        }
    }

    /// The action the publisher manager must perform for a verification
    /// failure, as resolved by [#resolveFailureAction(long,FailureInfo)].
    ///
    /// @param blockNumber the block number that failed verification
    /// @param failureInfo the failure information of the verification
    /// @param shouldResend true if a resend must be scheduled for the failed
    /// block
    /// @param endStreamCode the end of stream code to send when streams end,
    /// null if the scope is [StreamScope#NO_STREAM_ACTION]
    /// @param scope the scope of publisher streams to end
    record FailureActionResult(
            long blockNumber, FailureInfo failureInfo, boolean shouldResend, Code endStreamCode, StreamScope scope) {
        /// The scope of publisher streams to end for a verification failure.
        enum StreamScope {
            /// All streams stay open.
            NO_STREAM_ACTION,
            /// Only the stream of the handler that supplied the failed block
            /// ends; every other stream stays open.
            END_SUPPLIER,
            /// Every connected publisher's stream ends and all block tracking
            /// is cleared.
            END_ALL
        }

        /// Logs the verification failure and performs the resolved action
        /// for the failed block on the given manager. A resend, unless the
        /// failure is informational, meaning the same block was already
        /// verified successfully within reasonable recency, is scheduled
        /// before any end of stream message is sent. Streams then end
        /// according to the resolved scope: none, only the supplying
        /// handler's stream, or every connected publisher's stream, the
        /// latter also clearing all block tracking.
        ///
        /// @param manager the manager to perform the action on
        void handle(final LiveStreamPublisherManager manager) {
            final String message =
                    switch (scope) {
                        case NO_STREAM_ACTION -> {
                            final String result;
                            if (shouldResend) {
                                result = "Verification of block {0} failed with {1}";
                            } else {
                                result = "Session for block {0} failed with {1}, no action needed";
                            }
                            yield result;
                        }
                        case END_SUPPLIER ->
                            "Verification of block {0} failed with {1}, ending the supplying stream with {2}";
                        case END_ALL ->
                            "Verification of block {0} failed with {1}, a Block Node fault, ending all publisher"
                                    + " streams";
                    };
            final System.Logger.Level level =
                    switch (scope) {
                        case NO_STREAM_ACTION -> INFO;
                        case END_SUPPLIER, END_ALL -> WARNING;
                    };
            manager.LOGGER.log(level, message, blockNumber, failureInfo, endStreamCode);
            // An informational failure happened after the same block was
            // already verified successfully within reasonable recency, so
            // no resend is scheduled for it.
            if (shouldResend && !failureInfo.isInformational()) {
                // Schedule a resend for the block before any end of stream message
                manager.scheduleResend(blockNumber);
            }
            switch (scope) {
                case NO_STREAM_ACTION -> {
                    // All streams stay open, nothing to end.
                }
                case END_SUPPLIER -> {
                    // Only the handler that supplied the failed block sends
                    // the end of stream message; every other stream stays
                    // open.
                    for (final PublisherHandler handler : manager.handlers.values()) {
                        if (handler.handleFailedVerification(blockNumber, endStreamCode)) {
                            break;
                        }
                    }
                }
                case END_ALL -> manager.endAllHandlersAndClearTracking(blockNumber, endStreamCode);
            }
        }
    }
}
