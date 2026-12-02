// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

/// Interface for handling verified blocks, the blocks that passed verification. A handler
/// receives them only once it is registered with
/// [BlockMessagingFacility#registerVerifiedBlockHandler].
///
/// A verified block handler is always gating: every verified block must reach it, so a slow
/// handler holds back the senders of verified blocks once the ring is full. This interface
/// declares [#isGating()] itself, so a class that also implements
/// [ApplicationStateNotificationHandler], which is non-gating, does not compile until it
/// chooses. One object has one answer for every ring it is registered on, so such a plugin
/// keeps its application state handling in a separate object instead.
public interface VerifiedBlockHandler extends GatingHandler {
    /// Handle a verified block.
    ///
    /// This is always called on a messaging thread of its own, separate from the threads that
    /// deliver any other messages to the same object.
    ///
    /// @param event the verified block to handle
    void handleVerifiedBlock(final VerifiedBlockEvent event);

    /// Verified block handlers are always gating.
    @Override
    default boolean isGating() {
        return true;
    }
}
