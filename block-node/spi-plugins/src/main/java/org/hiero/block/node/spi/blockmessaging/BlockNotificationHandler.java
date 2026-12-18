// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

/**
 * Interface for handling block notifications.
 */
public interface BlockNotificationHandler extends GatingHandler {
    /**
     * Handle a block verification notification: a block that failed verification. Blocks that passed verification
     * are only delivered to {@link VerifiedBlockHandler}s.
     * <p>
     * This is always called on a messaging thread.
     * Each registered notification handler will have its own platform thread.
     *
     * @param notification the block verification notification to handle
     */
    default void handleFailedVerification(final VerificationNotification notification) {}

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
     * Handle an unvalidated block notification.
     * <p>
     * This is only called for handlers registered with
     * {@link BlockMessagingFacility#registerUnvalidatedBlockHandler}, always on a messaging thread of its own,
     * separate from the thread that calls the other methods of this handler.
     *
     * @param notification the unvalidated block notification to handle
     */
    default void handleUnvalidatedBlock(final UnvalidatedBlockNotification notification) {}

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
