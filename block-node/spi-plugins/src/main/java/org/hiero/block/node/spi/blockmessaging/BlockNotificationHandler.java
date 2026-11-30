// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

/**
 * Interface for handling block notifications.
 */
public interface BlockNotificationHandler extends GatingHandler {
    /**
     * Handle a block verification notification.
     * <p>
     * This is only called for handlers registered with
     * {@link BlockMessagingFacility#registerVerifiedBlockHandler}, always on a messaging thread. That thread may
     * be the one that calls the other methods of this handler or a separate one, so do not assume an order
     * between a verification notification and the other notifications about the same block, and do not wait in
     * one method of this handler for another of its methods to be called.
     *
     * @param notification the block verification notification to handle
     */
    default void handleVerification(final VerificationNotification notification) {}

    /**
     * Handle a block persisted notification.
     * <p>
     * This is always called on a messaging thread.
     * Each registered notification handler will have its own platform thread.
     *
     * @param notification the block persisted notification to handle
     */
    default void handlePersisted(final PersistedNotification notification) {}

    /**
     * Handle a backfilled block notification.
     * <p>
     * This is only called for handlers registered with
     * {@link BlockMessagingFacility#registerUnvalidatedBlockHandler}, always on a messaging thread of its own,
     * separate from the thread that calls the other methods of this handler.
     *
     * @param notification the backfilled block notification to handle
     */
    default void handleBackfilled(final BackfilledBlockNotification notification) {}

    /**
     * Handle a new block known to the network notification. Always called on handler thread. Each registered handler
     * will have its own platform thread.
     *
     * @param notification the new block known to the network notification to handle
     */
    default void handleNewestBlockKnownToNetwork(final NewestBlockKnownToNetworkNotification notification) {}

    /**
     * Handle a next expected publisher block notification. Always called on handler thread. Each registered
     * handler will have its own platform thread.
     *
     * @param notification the next expected publisher block notification to handle
     */
    default void handleNextExpectedPublisherBlock(final NextExpectedPublisherBlockNotification notification) {}

    /**
     * Handle a publisher status update notification. Always called on handler thread. Each registered handler
     * will have its own platform thread.
     *
     * @param notification the publisher status update notification to handle
     */
    default void handlePublisherStatusUpdate(final PublisherStatusUpdateNotification notification) {}
}
