// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

/// Interface for handling unverified blocks, the whole blocks that are not verified yet and do not
/// come from the live publisher. A handler receives them only once it is registered with
/// [BlockMessagingFacility#registerUnverifiedBlockHandler].
///
/// An unverified block handler is always gating: every unverified block must reach it, so a slow
/// handler holds back the senders of unverified blocks once the ring is full. This interface
/// declares [#isGating()] itself, so a class that also implements
/// [ApplicationStateNotificationHandler], which is non-gating, does not compile until it
/// chooses. One object has one answer for every ring it is registered on, so such a plugin
/// keeps its application state handling in a separate object instead.
public interface UnverifiedBlockHandler extends GatingHandler {
    /// Handle an unverified block.
    ///
    /// This is always called on a messaging thread of its own, separate from the threads that
    /// deliver any other messages to the same object.
    ///
    /// @param event the unverified block to handle
    void handleUnverifiedBlock(final UnverifiedBlockEvent event);

    /// Unverified block handlers are always gating.
    @Override
    default boolean isGating() {
        return true;
    }
}
