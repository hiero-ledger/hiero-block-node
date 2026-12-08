// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.hedera.pbj.runtime.io.buffer.Bytes;
import org.hiero.block.internal.BlockUnparsed;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Tests for [VerifiedBlockEvent].
class VerifiedBlockEventTest {
    /// A hash for the tests.
    private static final Bytes HASH = Bytes.wrap(new byte[] {1, 2, 3});

    @Nested
    @DisplayName("Construction")
    class Construction {
        /// This test aims to assert that a verified block with every value set is created and keeps
        /// exactly the values it was given.
        @Test
        @DisplayName("A complete verified block keeps its values")
        void completeVerifiedBlockKeepsItsValues() {
            final VerifiedBlockEvent event =
                    new VerifiedBlockEvent(7L, HASH, BlockUnparsed.DEFAULT, BlockSource.PUBLISHER);

            assertEquals(7L, event.blockNumber());
            assertEquals(HASH, event.blockHash());
            assertEquals(BlockUnparsed.DEFAULT, event.block());
            assertEquals(BlockSource.PUBLISHER, event.source());
        }

        /// This test aims to assert that a verified block without a hash cannot be created: a
        /// missing hash is a bug in the sender, so construction fails instead of handing the
        /// handlers a value they would have to check.
        @Test
        @DisplayName("A verified block without a hash is rejected")
        void verifiedBlockWithoutAHashIsRejected() {
            assertThrows(
                    NullPointerException.class,
                    () -> new VerifiedBlockEvent(7L, null, BlockUnparsed.DEFAULT, BlockSource.PUBLISHER));
        }

        /// This test aims to assert that a verified block without its block cannot be created: a
        /// missing block is a bug in the sender, so construction fails instead of handing the
        /// handlers a value they would have to check.
        @Test
        @DisplayName("A verified block without its block is rejected")
        void verifiedBlockWithoutItsBlockIsRejected() {
            assertThrows(
                    NullPointerException.class, () -> new VerifiedBlockEvent(7L, HASH, null, BlockSource.PUBLISHER));
        }

        /// This test aims to assert that a verified block without a source cannot be created: a
        /// missing source is a bug in the sender, so construction fails instead of handing the
        /// handlers a value they would have to check.
        @Test
        @DisplayName("A verified block without a source is rejected")
        void verifiedBlockWithoutASourceIsRejected() {
            assertThrows(
                    NullPointerException.class, () -> new VerifiedBlockEvent(7L, HASH, BlockUnparsed.DEFAULT, null));
        }

        /// This test aims to assert that a verified block with a negative block number cannot be
        /// created: every verified block has a real number, so a negative one is a bug in the
        /// sender.
        @Test
        @DisplayName("A verified block with a negative block number is rejected")
        void verifiedBlockWithANegativeNumberIsRejected() {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new VerifiedBlockEvent(-1L, HASH, BlockUnparsed.DEFAULT, BlockSource.PUBLISHER));
        }
    }
}
