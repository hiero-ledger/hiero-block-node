// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import org.hiero.block.node.spi.BlockNodePlugin;

/**
 * A special BlockNodePlugin that is the facility that handles the messaging between the different components of the
 * server. One implementation has to be available for the block node to operate. It is used to send block items and
 * block notifications to the different components. It is not meant to become a general purpose messaging service.
 * Implementations of this service are expected to be thread safe and to handle back pressure.
 */
public interface BlockMessagingFacility extends BlockNodePlugin {

    /**
     * Use this method to send block items to the service. The service will forward items to all registered block item
     * handlers. If the block item handlers are too slow, it will apply back pressure to this caller, by this call
     * taking a long time to return. This should be called by a single thread and the order of calls is significant and
     * preserved.
     *
     * @param blockItems the block items to send
     */
    void sendBlockItems(final BlockItems blockItems);

    /**
     * Use this method to register a block item handler. The handler will be called every time new block items arrive.
     * The calls will be on its own thread, every handler registered has its own thread. It can consume block items at
     * its own pace, if it is too slow then it will apply back pressure to block item producer. It is too slow by taking
     * too long in the handleBlockItemsReceived method. If handleBlockItemsReceived is non-blocking, then it will not
     * apply back pressure.
     *
     * @param handler             the block item handler to register
     * @param cpuIntensiveHandler hint to the service that this handler is CPU intensive vs IO intensive
     * @param handlerName         the name of the handler, used for thread name and logging
     * @throws IllegalStateException if the service is already started
     */
    void registerBlockItemHandler(
            final BlockItemHandler handler, final boolean cpuIntensiveHandler, final String handlerName);

    /**
     * Use this method to dynamically register a block item handler. The handler will be called every time new block
     * items arrive. It will be called on its own thread, every handler registered has its own thread. It can consume
     * block items at its own pace, if it is too slow then the
     * {@link NoBackPressureBlockItemHandler#onTooFarBehindError} method will be called and the handler will be
     * unregistered.
     * <p>
     * The handler only ever sees whole blocks: the facility starts delivery at the ring head and discards batches until
     * the first one with {@link BlockItems#isStartOfNewBlock()} true, so the first batch delivered is always a block
     * start (it begins with the block header). The remainder of a block that was already in flight at registration
     * time is never delivered; callers that need it must read it from history once persisted. This also applies to
     * a handler that is re-registered after {@link NoBackPressureBlockItemHandler#onTooFarBehindError}.
     *
     * @param handler             the block item handler to unregister
     * @param cpuIntensiveHandler hint to the service that this handler is CPU intensive vs IO intensive
     * @param handlerName         the name of the handler, used for thread name and logging
     */
    void registerNoBackpressureBlockItemHandler(
            final NoBackPressureBlockItemHandler handler, final boolean cpuIntensiveHandler, final String handlerName);

    /**
     * Use this method to unregister any block item handler. The handler will no longer be called when new block
     * items arrive. You only need to unregister handlers if they need to be unregistered before the service is
     * shutdown. Shutting down the service will unregister all handlers.
     *
     * @param handler the block item handler to unregister
     */
    void unregisterBlockItemHandler(final BlockItemHandler handler);

    /**
     * Use this method to send block verification notifications to all handlers registered with
     * {@link #registerVerifiedBlockHandler}. If those handlers are too slow, it will apply back pressure to this
     * caller, by this call taking a long time to return. Several threads may call this method at the same time.
     *
     * @param notification the block verification notification to send
     */
    void sendBlockVerification(final VerificationNotification notification);

    /**
     * Use this method to send block persisted notifications to all registered handlers.
     *
     * @param notification the block persisted notification to send
     */
    void sendBlockPersisted(final PersistedNotification notification);

    /**
     * Use this method to send backfilled block notifications to all handlers registered with
     * {@link #registerUnvalidatedBlockHandler}. If those handlers are too slow, it will apply back pressure to this
     * caller, by this call taking a long time to return. Several threads may call this method at the same time.
     *
     * @param notification the backfilled block notification to send
     */
    void sendBackfilledBlockNotification(final BackfilledBlockNotification notification);

    /**
     * Use this method to notify the system about a new block known to the network.
     * This is used to inform the system that a new block header is known to the network,
     * and our node should attempt to get up to date with the latest block.
     *
     * @param notification the notification containing the block number.
     */
    void sendNewestBlockKnownToNetwork(final NewestBlockKnownToNetworkNotification notification);

    /**
     * Use this method to notify the system about the next block expected from publishers.
     * This is sent after a publisher was told this node is behind it, so the value is known
     * before any block header has been accepted.
     *
     * @param notification the notification containing the next expected block number.
     */
    void sendNextExpectedPublisherBlock(final NextExpectedPublisherBlockNotification notification);

    /**
     * Use this method to send a publisher status update to all registered handlers.
     *
     * @param notification the publisher status update notification to send
     */
    void sendPublisherStatusUpdate(final PublisherStatusUpdateNotification notification);

    /**
     * Use this method to register a block notification handler. The handler will be called every time new block
     * notifications arrive. The calls will be on its own thread, every handler registered has its own thread. It can
     * consume block notifications at its own pace, if it is too slow then it will apply back pressure to block
     * notification producer. It is too slow by taking too long in the handleBlockNotificationReceived method. If
     * handleBlockNotificationReceived is non-blocking, then it will not apply back pressure. The block verification
     * notifications are not included: they only reach handlers registered with {@link #registerVerifiedBlockHandler}.
     *
     * @param handler             the block notification handler to register
     * @param cpuIntensiveHandler hint to the service that this handler is CPU intensive vs IO intensive
     * @param handlerName         the name of the handler, used for thread name and logging
     */
    void registerBlockNotificationHandler(
            BlockNotificationHandler handler, boolean cpuIntensiveHandler, String handlerName);

    /**
     * Use this method to dynamically unregister a block notification handler. The handler will no longer be called when
     * new block notifications arrive. You only need to unregister handlers if they need to be unregistered before the
     * service is shutdown. Shutting down the service will unregister all handlers.
     *
     * @param handler the block notification handler to unregister
     */
    void unregisterBlockNotificationHandler(BlockNotificationHandler handler);

    /**
     * Use this method to register an unvalidated block handler. Unvalidated blocks are whole blocks that are not
     * verified yet and do not come from the live publisher, for now the blocks sent with
     * {@link #sendBackfilledBlockNotification}. The {@link BlockNotificationHandler#handleBackfilled} method of the
     * handler will be called for every one of them, on its own thread. It can consume unvalidated blocks at its own
     * pace, if it is too slow then it will apply back pressure to the senders of unvalidated blocks, never to the
     * senders of block items or block notifications.
     *
     * @param handler             the unvalidated block handler to register
     * @param cpuIntensiveHandler hint to the service that this handler is CPU intensive vs IO intensive
     * @param handlerName         the name of the handler, used for thread name and logging
     */
    void registerUnvalidatedBlockHandler(
            BlockNotificationHandler handler, boolean cpuIntensiveHandler, String handlerName);

    /**
     * Use this method to dynamically unregister an unvalidated block handler. The handler will no longer be called when
     * new unvalidated blocks arrive. You only need to unregister handlers if they need to be unregistered before the
     * service is shutdown. Shutting down the service will unregister all handlers.
     *
     * @param handler the unvalidated block handler to unregister
     */
    void unregisterUnvalidatedBlockHandler(BlockNotificationHandler handler);

    /**
     * Use this method to register a verified block handler. Verified blocks are the results of block verification, sent
     * with {@link #sendBlockVerification}; a successful result carries the whole block. The
     * {@link BlockNotificationHandler#handleVerification} method of the handler will be called for every one of them,
     * on a messaging thread, see that method. It can consume verified blocks at its own pace, if it is too slow then
     * it will apply back pressure to the senders of verified blocks, never to the senders of block notifications.
     * Only handlers registered this way receive verified blocks, and a handler registered only this way receives no
     * other block notifications.
     *
     * @param handler             the verified block handler to register
     * @param cpuIntensiveHandler hint to the service that this handler is CPU intensive vs IO intensive
     * @param handlerName         the name of the handler, used for thread name and logging
     */
    void registerVerifiedBlockHandler(
            BlockNotificationHandler handler, boolean cpuIntensiveHandler, String handlerName);

    /**
     * Use this method to dynamically unregister a verified block handler. The handler will no longer be called when
     * new verified blocks arrive. You only need to unregister handlers if they need to be unregistered before the
     * service is shutdown. Shutting down the service will unregister all handlers.
     *
     * @param handler the verified block handler to unregister
     */
    void unregisterVerifiedBlockHandler(BlockNotificationHandler handler);

    /**
     * Use this method to send a TSS data update notification to all registered application notification handlers.
     *
     * @param notification the TSS data update notification to send
     */
    void sendTssDataUpdate(final TssDataNotification notification);

    /**
     * Use this method to send an address book history update notification to all registered application notification
     * handlers.
     *
     * @param notification the address book history update notification to send
     */
    void sendAddressBookHistoryUpdate(final AddressBookHistoryNotification notification);

    /**
     * Use this method to send a stored blocks update notification to all registered application notification handlers.
     *
     * @param notification the stored blocks update notification to send
     */
    void sendStoredBlocksUpdate(final StoredBlocksNotification notification);

    /**
     * Use this method to send an available blocks update notification to all registered application notification handlers.
     *
     * @param notification the available blocks update notification to send
     */
    void sendAvailableBlocksUpdate(final AvailableBlocksNotification notification);

    /**
     * Use this method to register a application notification handler. The handler will be called when node-level state
     * changes (TSS data, address book history, stored blocks, or available blocks). Each registered handler runs on
     * its own dedicated thread.
     *
     * @param handler             the application notification handler to register
     * @param cpuIntensiveHandler hint to the service that this handler is CPU intensive vs IO intensive
     * @param handlerName         the name of the handler, used for thread name and logging
     */
    void registerApplicationStateNotificationHandler(
            ApplicationStateNotificationHandler handler, boolean cpuIntensiveHandler, String handlerName);

    /**
     * Use this method to dynamically unregister a application notification handler. The handler will no longer be called
     * when application notifications arrive. You only need to unregister handlers if they need to be unregistered before
     * the service is shutdown. Shutting down the service will unregister all handlers.
     *
     * @param handler the application notification handler to unregister
     */
    void unregisterApplicationStateNotificationHandler(ApplicationStateNotificationHandler handler);
}
