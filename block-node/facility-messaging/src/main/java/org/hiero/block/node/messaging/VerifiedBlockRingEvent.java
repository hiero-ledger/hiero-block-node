// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.messaging;

import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;

/// Simple mutable container for a verified block: a whole block that passed verification. The
/// verified block ring buffer is made up of these events.
public final class VerifiedBlockRingEvent {
    /// The verified block to be published to downstream subscribers through the LMAX Disruptor.
    private VerifiedBlockEvent event;

    /// Sets the given verified block to be published to downstream subscribers through the LMAX
    /// Disruptor.
    ///
    /// @param event the verified block to set
    public void set(final VerifiedBlockEvent event) {
        this.event = event;
    }

    /// Gets the verified block of the event from the LMAX Disruptor on the consumer side.
    ///
    /// @return the verified block of the event
    public VerifiedBlockEvent get() {
        return event;
    }
}
