// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.hiero.block.internal.BlockUnparsed;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Tests for [UnverifiedBlockEvent].
class UnverifiedBlockEventTest {
    @Nested
    @DisplayName("Construction")
    class Construction {
        /// This test aims to assert that an unverified block with every value set is created and
        /// keeps exactly the values it was given.
        @Test
        @DisplayName("A complete unverified block keeps its values")
        void completeUnverifiedBlockKeepsItsValues() {
            final UnverifiedBlockEvent event =
                    new UnverifiedBlockEvent(7L, BlockUnparsed.DEFAULT, BlockSource.BACKFILL);

            assertEquals(7L, event.blockNumber());
            assertEquals(BlockUnparsed.DEFAULT, event.block());
            assertEquals(BlockSource.BACKFILL, event.source());
        }

        /// This test aims to assert that an unverified block without its block cannot be created:
        /// a missing block is a bug in the sender, so construction fails instead of handing the
        /// handlers a value they would have to check.
        @Test
        @DisplayName("An unverified block without its block is rejected")
        void unverifiedBlockWithoutItsBlockIsRejected() {
            assertThrows(NullPointerException.class, () -> new UnverifiedBlockEvent(7L, null, BlockSource.BACKFILL));
        }

        /// This test aims to assert that an unverified block without a source cannot be created: a
        /// missing source is a bug in the sender, so construction fails instead of handing the
        /// handlers a value they would have to check.
        @Test
        @DisplayName("An unverified block without a source is rejected")
        void unverifiedBlockWithoutASourceIsRejected() {
            assertThrows(NullPointerException.class, () -> new UnverifiedBlockEvent(7L, BlockUnparsed.DEFAULT, null));
        }

        /// This test aims to assert that an unverified block with a negative block number cannot
        /// be created: every unverified block has a real number, so a negative one is a bug in the
        /// sender.
        @Test
        @DisplayName("An unverified block with a negative block number is rejected")
        void unverifiedBlockWithANegativeNumberIsRejected() {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new UnverifiedBlockEvent(-1L, BlockUnparsed.DEFAULT, BlockSource.BACKFILL));
        }
    }
}
