// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import java.util.Objects;
import org.hiero.block.internal.BlockUnparsed;

/// A whole block that is not verified yet and does not come from the live publisher, for example
/// a block fetched by backfill or downloaded from cloud storage. Sent on the unverified block ring
/// to the handlers registered with [BlockMessagingFacility#registerUnverifiedBlockHandler].
///
/// Every field is always set: an unverified block without its number, block or source is a bug,
/// so construction fails at once and handlers never check for missing values.
///
/// @param blockNumber the number of the block, never negative
/// @param block the whole block, never `null`
/// @param source where the block came from, never `null`
public record UnverifiedBlockEvent(long blockNumber, BlockUnparsed block, BlockSource source) {
    /// Constructor, fails on a negative block number or any missing value.
    public UnverifiedBlockEvent {
        if (blockNumber < 0) {
            throw new IllegalArgumentException("An unverified block needs a block number, got " + blockNumber);
        }
        Objects.requireNonNull(block, "An unverified block needs its block");
        Objects.requireNonNull(source, "An unverified block needs its source");
    }
}
