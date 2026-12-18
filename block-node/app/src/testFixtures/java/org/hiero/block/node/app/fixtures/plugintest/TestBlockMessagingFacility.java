// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.fixtures.plugintest;

import static java.util.concurrent.locks.LockSupport.parkNanos;

import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.RejectedExecutionException;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.ApplicationStateNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.AvailableBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.BlockItemHandler;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockMessagingFacility;
import org.hiero.block.node.spi.blockmessaging.BlockNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.NewestBlockKnownToNetworkNotification;
import org.hiero.block.node.spi.blockmessaging.NextExpectedPublisherBlockNotification;
import org.hiero.block.node.spi.blockmessaging.NoBackPressureBlockItemHandler;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.PublisherStatusUpdateNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockHandler;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockHandler;

/**
 * A test implementation of the {@link BlockMessagingFacility} interface.
 * <p>
 * This class is used to test things that need a super simple block messaging facility with no threading. It allows you
 * to send block items and notifications, and register and unregister handlers. All sent data is recorded in lists and
 * accessible for checking in tests. As well as the number of handlers registered.
 */
@SuppressWarnings("unused")
public class TestBlockMessagingFacility implements BlockMessagingFacility {
    private static final long NOTIFICATION_AWAIT_TIMEOUT = 5_000_000_000L; // 5 seconds
    /** The logger for this class. */
    private final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** set of block item handlers */
    private final Set<BlockItemHandler> blockItemHandlers =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));
    /** set of non-backpressure block item handlers */
    private final Set<BlockItemHandler> nonBackpressureBlockItemHandlers =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));
    /** set of block notification handlers */
    private final Set<BlockNotificationHandler> blockNotificationHandlers =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));
    /** set of unverified block handlers */
    private final Set<UnverifiedBlockHandler> unverifiedBlockHandlers =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));
    /** set of verified block handlers */
    private final Set<VerifiedBlockHandler> verifiedBlockHandlers =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));
    /** set of application state notification handlers */
    private final Set<ApplicationStateNotificationHandler> applicationStateNotificationHandlers =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));
    /** list of all sent TSS data update notifications */
    private final List<TssDataNotification> sentTssDataNotifications = new CopyOnWriteArrayList<>();
    /** list of all sent address book history update notifications */
    private final List<AddressBookHistoryNotification> sentAddressBookHistoryNotifications =
            new CopyOnWriteArrayList<>();
    /** list of all sent stored blocks update notifications */
    private final List<StoredBlocksNotification> sentStoredBlocksNotifications = new CopyOnWriteArrayList<>();
    /** list of all sent available blocks update notifications */
    private final List<AvailableBlocksNotification> sentAvailableBlocksNotifications = new CopyOnWriteArrayList<>();
    /** list of all sent block items */
    private final List<BlockItems> sentBlockBlockItems = new CopyOnWriteArrayList<>();
    /** list of all sent block verification notifications */
    private final List<VerificationNotification> sentVerificationNotifications = new CopyOnWriteArrayList<>();
    /** list of all sent verified blocks */
    private final List<VerifiedBlockEvent> sentVerifiedBlocks = new CopyOnWriteArrayList<>();
    /** list of all sent block persistence notifications */
    private final List<PersistedNotification> sentPersistedNotifications = new CopyOnWriteArrayList<>();
    /** List of all sent newest block known to network notifications */
    private final List<NewestBlockKnownToNetworkNotification> sentNewestBlockKnownToNetworkNotifications =
            new CopyOnWriteArrayList<>();
    /** List of all sent next expected publisher block notifications */
    private final List<NextExpectedPublisherBlockNotification> sentNextExpectedPublisherBlockNotifications =
            new CopyOnWriteArrayList<>();
    /** List of all sent publisher status update notifications */
    private final List<PublisherStatusUpdateNotification> sentPublisherStatusUpdateNotifications =
            new CopyOnWriteArrayList<>();
    /** Set of handlers for which we must simulate a handler that is behind and producing backpressure. */
    private final Set<BlockItemHandler> handlersWithBackpressure =
            new ConcurrentSkipListSet<>(Comparator.comparingInt(Object::hashCode));

    /**
     * Get all block items sent to the block messaging facility.
     *
     * @return the list of sent block items
     */
    public List<BlockItems> getSentBlockItems() {
        return sentBlockBlockItems;
    }

    /**
     * Get all block verification notifications sent to the block messaging facility.
     *
     * @return the list of sent block verification notifications
     */
    public List<VerificationNotification> getSentVerificationNotifications() {
        return sentVerificationNotifications;
    }

    /**
     * Get all block verification notifications sent to the block messaging facility.
     * Await for at least a given number of notifications to arrive.
     *
     * @return the list of sent block verification notifications
     */
    public List<VerificationNotification> getSentVerificationNotifications(final long awaitNotifications) {
        return getSentVerificationNotifications(awaitNotifications, Duration.ofNanos(NOTIFICATION_AWAIT_TIMEOUT));
    }

    /**
     * Get all block verification notifications sent to the block messaging facility.
     * Await for at least a given number of notifications to arrive, for at most the given time.
     * Meant for blocks whose verification is slow, such as a chain of TSS signed blocks.
     *
     * @param awaitNotifications the number of notifications to wait for
     * @param timeout the longest time to wait
     * @return the list of sent block verification notifications
     */
    public List<VerificationNotification> getSentVerificationNotifications(
            final long awaitNotifications, final Duration timeout) {
        final long deadline = System.nanoTime() + timeout.toNanos();
        while (sentVerificationNotifications.size() < awaitNotifications && System.nanoTime() < deadline) {
            parkNanos(1_000_000L);
        }
        return sentVerificationNotifications;
    }

    /**
     * Get all verified blocks sent to the block messaging facility.
     *
     * @return the list of sent verified blocks
     */
    public List<VerifiedBlockEvent> getSentVerifiedBlocks() {
        return sentVerifiedBlocks;
    }

    /**
     * Get all verified blocks sent to the block messaging facility.
     * Await for at least a given number of verified blocks to arrive.
     *
     * @param awaitVerifiedBlocks the number of verified blocks to wait for
     * @return the list of sent verified blocks
     */
    public List<VerifiedBlockEvent> getSentVerifiedBlocks(final long awaitVerifiedBlocks) {
        return getSentVerifiedBlocks(awaitVerifiedBlocks, Duration.ofNanos(NOTIFICATION_AWAIT_TIMEOUT));
    }

    /**
     * Get all verified blocks sent to the block messaging facility.
     * Await for at least a given number of verified blocks to arrive, for at most the given time.
     * Meant for blocks whose verification is slow, such as a chain of TSS signed blocks.
     *
     * @param awaitVerifiedBlocks the number of verified blocks to wait for
     * @param timeout the longest time to wait
     * @return the list of sent verified blocks
     */
    public List<VerifiedBlockEvent> getSentVerifiedBlocks(final long awaitVerifiedBlocks, final Duration timeout) {
        final long deadline = System.nanoTime() + timeout.toNanos();
        while (sentVerifiedBlocks.size() < awaitVerifiedBlocks && System.nanoTime() < deadline) {
            parkNanos(1_000_000L);
        }
        return sentVerifiedBlocks;
    }

    /**
     * Get all block persistence notifications sent to the block messaging facility.
     *
     * @return the list of sent block persistence notifications
     */
    public List<PersistedNotification> getSentPersistedNotifications() {
        return sentPersistedNotifications;
    }

    /**
     * Get all newest block known to network notifications sent to the block messaging facility.
     *
     * @return the list of sent newest block known to network notifications
     */
    public List<NewestBlockKnownToNetworkNotification> getSentNewestBlockKnownToNetworkNotifications() {
        return sentNewestBlockKnownToNetworkNotifications;
    }

    /**
     * Get all next expected publisher block notifications sent to the block messaging facility.
     *
     * @return the list of sent next expected publisher block notifications
     */
    public List<NextExpectedPublisherBlockNotification> getSentNextExpectedPublisherBlockNotifications() {
        return sentNextExpectedPublisherBlockNotifications;
    }

    /**
     * Get all publisher status update notifications sent to the block messaging facility.
     *
     * @return the list of sent publisher status update notifications
     */
    public List<PublisherStatusUpdateNotification> getSentPublisherStatusUpdateNotifications() {
        return sentPublisherStatusUpdateNotifications;
    }

    /**
     * Get the number of block item handlers registered.
     *
     * @return the number of block item handlers
     */
    public int getBlockItemHandlerCount() {
        return blockItemHandlers.size();
    }

    /**
     * Get the number of block notification handlers registered.
     *
     * @return the number of block notification handlers
     */
    public int getBlockNotificationHandlerCount() {
        return blockNotificationHandlers.size();
    }

    /**
     * Get the number of registered unverified block handlers.
     *
     * @return the number of registered unverified block handlers
     */
    public int getUnverifiedBlockHandlerCount() {
        return unverifiedBlockHandlers.size();
    }

    /**
     * Get the number of registered verified block handlers.
     *
     * @return the number of registered verified block handlers
     */
    public int getVerifiedBlockHandlerCount() {
        return verifiedBlockHandlers.size();
    }

    /**
     * Get the number of application state notification handlers registered.
     *
     * @return the number of application state notification handlers
     */
    public int getApplicationStateNotificationHandlerCount() {
        return applicationStateNotificationHandlers.size();
    }

    /**
     * Get all TSS data update notifications sent to the block messaging facility.
     *
     * @return the list of sent TSS data update notifications
     */
    public List<TssDataNotification> getSentTssDataNotifications() {
        return sentTssDataNotifications;
    }

    /**
     * Get all address book history update notifications sent to the block messaging facility.
     *
     * @return the list of sent address book history update notifications
     */
    public List<AddressBookHistoryNotification> getSentAddressBookHistoryNotifications() {
        return sentAddressBookHistoryNotifications;
    }

    /**
     * Get all stored blocks update notifications sent to the block messaging facility.
     *
     * @return the list of sent stored blocks update notifications
     */
    public List<StoredBlocksNotification> getSentStoredBlocksNotifications() {
        return sentStoredBlocksNotifications;
    }

    /**
     * Get all available blocks update notifications sent to the block messaging facility.
     *
     * @return the list of sent available blocks update notifications
     */
    public List<AvailableBlocksNotification> getSentAvailableBlocksNotifications() {
        return sentAvailableBlocksNotifications;
    }

    /**
     * Initiate "slow mode" for a handler.
     * Make the messaging facility act like a particular handler has
     * fallen behind when reading blocks, and either apply backpressure or
     * call the `onTooFarBehind` method for non-backpressure handlers.
     */
    public void setHandlerBehind(final BlockItemHandler handler) {
        if (handler instanceof NoBackPressureBlockItemHandler nonBlockingHandler) {
            unregisterBlockItemHandler(nonBlockingHandler);
            nonBlockingHandler.onTooFarBehindError();
        } else {
            handlersWithBackpressure.add(handler);
        }
    }

    public void clearBackpressure(final BlockItemHandler handler) {
        if (handlersWithBackpressure.contains(handler)) {
            handlersWithBackpressure.remove(handler);
        } else if (handler instanceof NoBackPressureBlockItemHandler nonBlockingHandler) {
            registerNoBackpressureBlockItemHandler(nonBlockingHandler, false, handler.toString());
        }
    }

    // ==== BlockMessagingFacility Methods =============================================================================

    /**
     * {@inheritDoc}
     * <p>
     * This implementation will throw a {@link RejectedExecutionException} if a handler is behind
     * and this causes backpressure.  This is <strong>different from the interface</strong> so that
     * unit tests can detect backpressure without having to handle threading and possible deadlock.
     * <p>
     * Important note:
     * <blockquote>
     * All handlers will receive the published block before the exception is thrown, to avoid leaving handlers
     * in inconsistent states.
     * </blockquote>
     */
    @Override
    public void sendBlockItems(BlockItems blockItems) {
        final int handlerCount = blockItemHandlers.size() + nonBackpressureBlockItemHandlers.size();
        LOGGER.log(
                Level.TRACE,
                "Sending next {0} block items for block {1} to {2} handlers.",
                blockItems.blockItems().size(),
                blockItems.blockNumber(),
                handlerCount);
        sentBlockBlockItems.add(blockItems);
        boolean handlerHasBackpressure = false;
        for (BlockItemHandler handler : blockItemHandlers) {
            if (handlersWithBackpressure.contains(handler)) {
                handlerHasBackpressure = true;
            }
            handler.handleBlockItemsReceived(blockItems);
        }
        for (BlockItemHandler handler : nonBackpressureBlockItemHandlers) {
            handler.handleBlockItemsReceived(blockItems);
        }
        LOGGER.log(Level.TRACE, "Sent block items for block {0}.", blockItems.blockNumber());
        if (handlerHasBackpressure) {
            throw new RejectedExecutionException();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void registerBlockItemHandler(BlockItemHandler handler, boolean cpuIntensiveHandler, String handlerName) {
        blockItemHandlers.add(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void registerNoBackpressureBlockItemHandler(
            NoBackPressureBlockItemHandler handler, boolean cpuIntensiveHandler, String handlerName) {
        nonBackpressureBlockItemHandlers.add(handler);
        LOGGER.log(
                Level.DEBUG,
                "Added handler %s as %sCPU intensive.".formatted(handlerName, cpuIntensiveHandler ? "" : "not "));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unregisterBlockItemHandler(BlockItemHandler handler) {
        if (blockItemHandlers.contains(handler)) {
            blockItemHandlers.remove(handler);
        } else if (nonBackpressureBlockItemHandlers.contains(handler)) {
            nonBackpressureBlockItemHandlers.remove(handler);
        } else {
            LOGGER.log(Level.TRACE, "Handler %s unregistered without being registered.".formatted(handler));
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendFailedBlockVerification(final VerificationNotification notification) {
        logNotification(notification);
        sentVerificationNotifications.add(notification);
        for (final BlockNotificationHandler handler : blockNotificationHandlers) {
            handler.handleFailedVerification(notification);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * As in production, verified blocks only reach the handlers registered with
     * {@link #registerVerifiedBlockHandler}.
     */
    @Override
    public void sendVerifiedBlock(final VerifiedBlockEvent event) {
        logNotification(event);
        sentVerifiedBlocks.add(event);
        for (final VerifiedBlockHandler handler : verifiedBlockHandlers) {
            handler.handleVerifiedBlock(event);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendBlockPersisted(final PersistedNotification notification) {
        logNotification(notification);
        sentPersistedNotifications.add(notification);
        for (final BlockNotificationHandler handler : blockNotificationHandlers) {
            handler.handlePersisted(notification);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendUnverifiedBlock(final UnverifiedBlockEvent event) {
        logNotification(event);
        for (final UnverifiedBlockHandler handler : unverifiedBlockHandlers) {
            handler.handleUnverifiedBlock(event);
        }
    }

    @Override
    public void sendNewestBlockKnownToNetwork(final NewestBlockKnownToNetworkNotification notification) {
        logNotification(notification);
        sentNewestBlockKnownToNetworkNotifications.add(notification);
        for (final BlockNotificationHandler handler : blockNotificationHandlers) {
            handler.handleNewestBlockKnownToNetwork(notification);
        }
    }

    @Override
    public void sendNextExpectedPublisherBlock(final NextExpectedPublisherBlockNotification notification) {
        logNotification(notification);
        sentNextExpectedPublisherBlockNotifications.add(notification);
        for (final BlockNotificationHandler handler : blockNotificationHandlers) {
            handler.handleNextExpectedPublisherBlock(notification);
        }
    }

    @Override
    public void sendPublisherStatusUpdate(final PublisherStatusUpdateNotification notification) {
        logNotification(notification);
        sentPublisherStatusUpdateNotifications.add(notification);
        for (final BlockNotificationHandler handler : blockNotificationHandlers) {
            handler.handlePublisherStatusUpdate(notification);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void registerBlockNotificationHandler(
            BlockNotificationHandler handler, boolean cpuIntensiveHandler, String handlerName) {
        blockNotificationHandlers.add(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unregisterBlockNotificationHandler(final BlockNotificationHandler handler) {
        blockNotificationHandlers.remove(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void registerUnverifiedBlockHandler(
            final UnverifiedBlockHandler handler, final boolean cpuIntensiveHandler, final String handlerName) {
        unverifiedBlockHandlers.add(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unregisterUnverifiedBlockHandler(final UnverifiedBlockHandler handler) {
        unverifiedBlockHandlers.remove(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void registerVerifiedBlockHandler(
            final VerifiedBlockHandler handler, final boolean cpuIntensiveHandler, final String handlerName) {
        verifiedBlockHandlers.add(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unregisterVerifiedBlockHandler(final VerifiedBlockHandler handler) {
        verifiedBlockHandlers.remove(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendTssDataUpdate(final TssDataNotification notification) {
        sentTssDataNotifications.add(notification);
        for (final ApplicationStateNotificationHandler handler : applicationStateNotificationHandlers) {
            handler.handleTssDataUpdate(notification);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendAddressBookHistoryUpdate(final AddressBookHistoryNotification notification) {
        sentAddressBookHistoryNotifications.add(notification);
        for (final ApplicationStateNotificationHandler handler : applicationStateNotificationHandlers) {
            handler.handleAddressBookHistoryUpdate(notification);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendStoredBlocksUpdate(final StoredBlocksNotification notification) {
        sentStoredBlocksNotifications.add(notification);
        for (final ApplicationStateNotificationHandler handler : applicationStateNotificationHandlers) {
            handler.handleStoredBlocksUpdate(notification);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void sendAvailableBlocksUpdate(final AvailableBlocksNotification notification) {
        sentAvailableBlocksNotifications.add(notification);
        for (final ApplicationStateNotificationHandler handler : applicationStateNotificationHandlers) {
            handler.handleAvailableBlocksUpdate(notification);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void registerApplicationStateNotificationHandler(
            final ApplicationStateNotificationHandler handler,
            final boolean cpuIntensiveHandler,
            final String handlerName) {
        applicationStateNotificationHandlers.add(handler);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void unregisterApplicationStateNotificationHandler(final ApplicationStateNotificationHandler handler) {
        applicationStateNotificationHandlers.remove(handler);
    }

    private void logNotification(final Record notification) {
        switch (notification) {
            case UnverifiedBlockEvent unverified ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending unverified block: UnverifiedBlockEvent[blockNumber={0}, source={1}]",
                        unverified.blockNumber(),
                        unverified.source());
            case VerificationNotification verification ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending block notification: VerificationNotification[failureInfo={0}, blockNumber={1}, source={2}]",
                        verification.failureInfo(),
                        verification.blockNumber(),
                        verification.source());
            case VerifiedBlockEvent verified ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending verified block: VerifiedBlockEvent[blockNumber={0}, blockHash={1}, source={2}]",
                        verified.blockNumber(),
                        verified.blockHash(),
                        verified.source());
            case PersistedNotification persisted ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending block notification: PersistedNotification[blockNumber={0}, succeeded={1}, blockProviderPriority={2}, blockSource={3}]",
                        persisted.blockNumber(),
                        persisted.succeeded(),
                        persisted.blockProviderPriority(),
                        persisted.blockSource());
            case NewestBlockKnownToNetworkNotification newest ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending block notification: NewestBlockKnownToNetworkNotification[blockNumber={0}]",
                        newest.blockNumber());
            case NextExpectedPublisherBlockNotification nextExpected ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending block notification: NextExpectedPublisherBlockNotification[blockNumber={0}, publisherOfferedBlock={1}]",
                        nextExpected.blockNumber(),
                        nextExpected.publisherOfferedBlock());
            case PublisherStatusUpdateNotification publisher ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending block notification: PublisherStatusUpdateNotification[type={0}, activePublishers={1}]",
                        publisher.type(),
                        publisher.activePublishers());
            default ->
                LOGGER.log(
                        Level.TRACE,
                        "Sending block notification: {0}",
                        notification.getClass().getSimpleName());
        }
    }
}
