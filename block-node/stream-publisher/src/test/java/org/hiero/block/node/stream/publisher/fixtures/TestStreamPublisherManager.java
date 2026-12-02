// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher.fixtures;

import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.swirlds.config.api.Configuration;
import com.swirlds.config.api.ConfigurationBuilder;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.internal.BlockItemSetUnparsed;
import org.hiero.block.node.app.config.ServerConfig;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.spi.blockmessaging.NewestBlockKnownToNetworkNotification;
import org.hiero.block.node.spi.blockmessaging.NextExpectedPublisherBlockNotification;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.stream.publisher.PublisherConfig;
import org.hiero.block.node.stream.publisher.PublisherHandler;
import org.hiero.block.node.stream.publisher.PublisherHandler.MetricsHolder;
import org.hiero.block.node.stream.publisher.StreamPublisherManager;

/// A test fixture for the [StreamPublisherManager].
public class TestStreamPublisherManager implements StreamPublisherManager {
    /// The message to be used when the handlePersisted method is called in an illegal state.
    private static final String PERSISTED_NOTIFICATION_ILLEGAL_STATE_MESSAGE = """
    Illegal state for publisher manager test fixture.
    `handlePersisted` is called when `latestBlockNumber` is greater than the argument notification's end block number.
    This is not allowed in fixtures, the latest block number must always be set explicitly to a valid value before calling `handlePersisted` in order to mitigate false positives.
    latestBlockNumber: %d, notification end block number: %d
    """;
    /// The map of calls to closeBlock, with the handler id as key and the number of calls as value.
    final Map<Long, Integer> closeBlockCalls = new LinkedHashMap<>();
    /// The list of publisher handlers managed by this manager. This could be a map with handler id as key if needed
    private final List<PublisherHandler> publisherHandlers = new ArrayList<>();
    /// The test block messaging facility used by this manager.
    private final TestBlockMessagingFacility blockMessagingFacility;
    /// The BlockAction to return when querying for next action for a block.
    private BlockAction blockActionForBlock;
    /// The BlockAction to return when querying for next action for end of a block.
    private ActionForBlock blockActionForEndOfBlock;
    /// The latest block number to be returned.
    private long latestBlockNumber = -1L;
    private final ScheduledExecutorService scheduledExecutor;
    private final Configuration testConfiguration;

    private final NavigableSet<Long> endOfBlocksReceived = new ConcurrentSkipListSet<>();
    private final NavigableSet<Long> blocksEndedMidBlock = new ConcurrentSkipListSet<>();
    private final ConcurrentMap<Long, Deque<BlockItemSetUnparsed>> queueByBlockMap = new ConcurrentSkipListMap<>();
    private volatile long latestAckedBlock = -1L;
    private volatile Bytes latestAckedBlockRootHash = Bytes.EMPTY;

    public TestStreamPublisherManager(
            final TestBlockMessagingFacility testBlockMessagingFacility,
            final ScheduledBlockingExecutor scheduleExecutor) {
        this(testBlockMessagingFacility, scheduleExecutor, Map.of());
    }

    public TestStreamPublisherManager(
            final TestBlockMessagingFacility testBlockMessagingFacility,
            final ScheduledBlockingExecutor scheduleExecutor,
            final Map<String, String> configOverrides) {
        this.blockMessagingFacility = Objects.requireNonNull(testBlockMessagingFacility);
        scheduledExecutor = scheduleExecutor;
        testConfiguration = createTestConfiguration(configOverrides);
    }

    public static Configuration createTestConfiguration() {
        return createTestConfiguration(Map.of());
    }

    public static Configuration createTestConfiguration(final Map<String, String> overrides) {
        final ConfigurationBuilder builder =
                TestUtils.createTestConfiguration().withConfigDataType(PublisherConfig.class);
        overrides.forEach(builder::withValue);
        return builder.build();
    }

    @Override
    public PublisherHandler addHandler(
            @NonNull final Pipeline<? super PublishStreamResponse> replies,
            @NonNull final MetricsHolder handlerMetrics,
            final String correlationId) {
        // do nothing, implement when needed
        return null;
    }

    @Override
    public void removeHandler(final long handlerId) {
        // do nothing, implement when needed
    }

    @Override
    public BlockAction getActionForBlock(
            final long blockNumber, final BlockAction previousAction, final long handlerId) {
        return assertThat(blockActionForBlock)
                .withFailMessage("Action for block to be received at end of block was not set")
                .isNotNull()
                .actual();
    }

    public ConcurrentMap<Long, Deque<BlockItemSetUnparsed>> getQueueByBlockMap() {
        return queueByBlockMap;
    }

    public Deque<BlockItemSetUnparsed> getQueueForBlock(final long blockNumber) {
        return queueByBlockMap.get(blockNumber);
    }

    @Override
    public void registerQueueForBlock(
            final long handlerId, final Deque<BlockItemSetUnparsed> queue, final long blockNumber) {
        queueByBlockMap.put(blockNumber, queue);
    }

    @Override
    public void closeBlock(final long handlerId) {
        // Increment the number of calls for the handler id
        closeBlockCalls.merge(handlerId, 1, Integer::sum);
    }

    @Override
    public ActionForBlock endOfBlock(final long blockNumber) {
        endOfBlocksReceived.add(blockNumber);
        return assertThat(blockActionForEndOfBlock)
                .withFailMessage("Action for block to be received at end of block was not set")
                .isNotNull()
                .actual();
    }

    @Override
    public long getLatestBlockNumber() {
        return latestBlockNumber;
    }

    @Override
    public void notifyTooFarBehind(long newestKnownBlockNumber) {
        final NewestBlockKnownToNetworkNotification notification =
                new NewestBlockKnownToNetworkNotification(newestKnownBlockNumber);
        blockMessagingFacility.sendNewestBlockKnownToNetwork(notification);
    }

    @Override
    public void notifyBehindPublisher(final long nextExpectedBlock, final long publisherOfferedBlock) {
        final NextExpectedPublisherBlockNotification notification =
                new NextExpectedPublisherBlockNotification(nextExpectedBlock, publisherOfferedBlock);
        blockMessagingFacility.sendNextExpectedPublisherBlock(notification);
    }

    @Override
    public void blockIsEnding(final long blockNumber, final long handlerId) {
        blocksEndedMidBlock.add(blockNumber);
    }

    public NavigableSet<Long> getBlocksEndedMidBlock() {
        return blocksEndedMidBlock;
    }

    @Override
    public void shutdown() {
        throw new UnsupportedOperationException("implement shutdown in test fixture if needed");
    }

    @Override
    public void signalDataReady() {
        // do nothing
    }

    @Override
    public ScheduledFuture<?> scheduleAfterDelay(final Runnable taskToSchedule, final long delayInNanoseconds) {
        return scheduledExecutor.schedule(taskToSchedule, delayInNanoseconds, TimeUnit.NANOSECONDS);
    }

    @Override
    public PublisherConfig configuration() {
        return testConfiguration.getConfigData(PublisherConfig.class);
    }

    @Override
    public ServerConfig serverConfiguration() {
        return testConfiguration.getConfigData(ServerConfig.class);
    }

    @Override
    public void handleFailedVerification(final VerificationNotification notification) {
        throw new UnsupportedOperationException("implement handleFailedVerification in test fixture if needed");
    }

    /// Handle a persisted notification.
    ///
    /// Please note that this fixture implementation should be called only
    /// after explicitly setting the latest block number to a valid value. A
    /// valid value is a value that is lower than the end block number
    /// of the notification. This is done so that we can make a best effort to
    /// mitigate false positives in tests that use this fixture. Also, this
    /// method will NOT update the state of the manager (latestBlockNumber)! Any
    /// updates must be explicit!
    @Override
    public void handlePersisted(final PersistedNotification notification) {
        final long newLastPersistedBlock = notification.blockNumber();
        if (newLastPersistedBlock > latestBlockNumber) {
            publisherHandlers.forEach(h -> h.sendAcknowledgement(newLastPersistedBlock, notification.blockRootHash()));
        } else {
            throw new IllegalStateException(
                    PERSISTED_NOTIFICATION_ILLEGAL_STATE_MESSAGE.formatted(latestBlockNumber, newLastPersistedBlock));
        }
    }

    @Override
    public Bytes getLatestAckedBlockRootHash(final long blockNumber) {
        return blockNumber == latestAckedBlock ? latestAckedBlockRootHash : Bytes.EMPTY;
    }

    /// Fixture method. Sets the root hash retained for the latest acknowledged block.
    public void setLatestAckedBlockRootHash(final long blockNumber, final Bytes rootHash) {
        latestAckedBlock = blockNumber;
        latestAckedBlockRootHash = Objects.requireNonNull(rootHash);
    }

    /// Fixture method to get the number of calls to closeBlock for a handler.
    ///
    /// Returns the number of calls to [#closeBlock(long)]
    /// made by the handler with the given ID. If the handler ID is not found,
    /// returns -1.
    public int closeBlockCallsForHandler(final long handlerId) {
        return closeBlockCalls.getOrDefault(handlerId, -1);
    }

    /// Fixture method to add a handler.
    ///
    /// This method is used when we want to add an already initialized handler
    /// to the manager and not use the [#addHandler(Pipeline, MetricsHolder)]
    /// method.
    public void addHandler(@NonNull final PublisherHandler handler) {
        publisherHandlers.add(Objects.requireNonNull(handler));
    }

    /// Fixture method to set the block action.
    ///
    /// This method will set the action to be returned by
    /// [StreamPublisherManager#getActionForBlock(long, BlockAction, long)].
    /// Overwritable.
    /// If this method has not been called, the default return from getActionForBlock is null.
    /// We use null so as to always be explicit about the action to be returned in tests,
    /// otherwise we might think tests are covering cases that are not covered.
    ///
    /// @param blockAction The action to return. This value is returned until
    ///     this method is called again.
    public void setBlockActionForBlock(final BlockAction blockAction) {
        this.blockActionForBlock = blockAction;
    }

    public void setBlockActionForEndOfBlock(final BlockAction blockAction, final long blockNumber) {
        setBlockActionForEndOfBlock(new ActionForBlock(blockAction, blockNumber));
    }

    public void setBlockActionForEndOfBlock(final ActionForBlock action) {
        this.blockActionForEndOfBlock = action;
    }

    /// Fixture method. This method will set the latest block number to be returned
    /// by [#getLatestBlockNumber()]. Overwritable. If not set, it will
    /// return -1L, which is a best effort to ensure no false positives.
    ///
    /// @param latestBlockNumber to set
    public void setLatestBlockNumber(final long latestBlockNumber) {
        this.latestBlockNumber = latestBlockNumber;
    }

    /// Fixture method. Returns the internal block messaging facility used.
    ///
    /// @return the test block messaging facility used by this manager.
    public TestBlockMessagingFacility getBlockMessagingFacility() {
        return blockMessagingFacility;
    }

    /// Fixture method. Returns the end of blocks received set
    public NavigableSet<Long> getEndOfBlocksReceived() {
        return endOfBlocksReceived;
    }
}
