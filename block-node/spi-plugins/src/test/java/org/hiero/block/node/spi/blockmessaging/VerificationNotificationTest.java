// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Tests for [VerificationNotification], the notification of a block that failed verification.
class VerificationNotificationTest {
    @Nested
    @DisplayName("Construction")
    class Construction {
        /// This test aims to assert that a complete verification failure is created and keeps
        /// exactly the values it was given.
        @Test
        @DisplayName("A complete verification failure keeps its values")
        void completeFailureKeepsItsValues() {
            final FailureInfo failureInfo = FailureInfo.informational(FailureType.BAD_BLOCK_PROOF);

            final VerificationNotification notification =
                    new VerificationNotification(failureInfo, 7L, BlockSource.BACKFILL);

            assertEquals(failureInfo, notification.failureInfo());
            assertEquals(7L, notification.blockNumber());
            assertEquals(BlockSource.BACKFILL, notification.source());
        }

        /// This test aims to assert that a verification failure without its failure info cannot be
        /// created: a missing failure info is a bug in the sender, so construction fails instead of
        /// handing the handlers a value they would have to check.
        @Test
        @DisplayName("A verification failure without its failure info is rejected")
        void failureWithoutFailureInfoIsRejected() {
            assertThrows(
                    NullPointerException.class, () -> new VerificationNotification(null, 7L, BlockSource.PUBLISHER));
        }

        /// This test aims to assert that a verification failure without a source cannot be created:
        /// a missing source is a bug in the sender, so construction fails instead of handing the
        /// handlers a value they would have to check.
        @Test
        @DisplayName("A verification failure without a source is rejected")
        void failureWithoutASourceIsRejected() {
            assertThrows(
                    NullPointerException.class,
                    () -> new VerificationNotification(FailureInfo.standard(FailureType.UNKNOWN_ERROR), 7L, null));
        }
    }
}
