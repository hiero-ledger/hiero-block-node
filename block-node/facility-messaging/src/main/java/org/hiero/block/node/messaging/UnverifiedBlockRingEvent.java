// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.messaging;

import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockEvent;

/// Simple mutable container for an unverified block: a whole block that is not verified yet and
/// does not come from the live publisher. The unverified block ring buffer is made up of these
/// events.
public final class UnverifiedBlockRingEvent {
    /// The unverified block to be published to downstream subscribers through the LMAX Disruptor.
    private UnverifiedBlockEvent event;

    /// Sets the given unverified block to be published to downstream subscribers through the LMAX
    /// Disruptor.
    ///
    /// @param event the unverified block to set
    public void set(final UnverifiedBlockEvent event) {
        this.event = event;
    }

    /// Gets the unverified block of the event from the LMAX Disruptor on the consumer side.
    ///
    /// @return the unverified block of the event
    public UnverifiedBlockEvent get() {
        return event;
    }
}
