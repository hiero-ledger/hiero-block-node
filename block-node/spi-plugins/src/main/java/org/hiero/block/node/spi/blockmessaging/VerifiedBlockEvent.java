// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.util.Objects;
import org.hiero.block.internal.BlockUnparsed;

/// A whole block that passed verification. Sent on the verified block ring to the handlers
/// registered with [BlockMessagingFacility#registerVerifiedBlockHandler]. A block that failed
/// verification is reported with a [VerificationNotification] on the block notification ring
/// instead.
///
/// Every field is always set: a verified block without its number, hash, block or source is a
/// bug, so construction fails at once and handlers never check for missing values.
///
/// @param blockNumber the number of the block, never negative
/// @param blockHash the verified root hash of the block, never `null`
/// @param block the whole block, never `null`
/// @param source where the block came from, never `null`
public record VerifiedBlockEvent(long blockNumber, Bytes blockHash, BlockUnparsed block, BlockSource source) {
    /// Constructor, fails on a negative block number or any missing value.
    public VerifiedBlockEvent {
        if (blockNumber < 0) {
            throw new IllegalArgumentException("A verified block needs a block number, got " + blockNumber);
        }
        Objects.requireNonNull(blockHash, "A verified block needs its hash");
        Objects.requireNonNull(block, "A verified block needs its block");
        Objects.requireNonNull(source, "A verified block needs its source");
    }
}
