// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.util.concurrent.atomic.AtomicBoolean;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Tests for the [VerificationOutbox].
@DisplayName("Verification Outbox Tests")
class VerificationOutboxTest {
    /// This test aims to assert that a notification given to the outbox is sent to
    /// messaging on the calling thread, unchanged, so it has been sent when the call
    /// returns, and that the outbox reports the notification as taken.
    @Test
    @DisplayName("send() sends the notification to messaging before it returns and reports it as taken")
    void testSendsTheNotificationBeforeItReturns() {
        final TestBlockMessagingFacility messaging = new TestBlockMessagingFacility();
        final VerificationNotification notification = failure(7L);
        final boolean sent = new VerificationOutbox(messaging).send(notification);
        assertThat(sent).isTrue();
        assertThat(messaging.getSentVerificationNotifications()).containsExactly(notification);
    }

    /// This test aims to assert that a failure to send is never thrown to the caller,
    /// so a session's result handling and the plugin's ingress threads carry on, and
    /// that the outbox reports the notification as not taken.
    @Test
    @DisplayName("send() never throws when messaging fails and reports the notification as not taken")
    void testNeverThrowsWhenMessagingFails() {
        final TestBlockMessagingFacility failingMessaging = new TestBlockMessagingFacility() {
            @Override
            public void sendFailedBlockVerification(final VerificationNotification notification) {
                throw new IllegalStateException("send failed");
            }
        };
        final VerificationOutbox toTest = new VerificationOutbox(failingMessaging);
        final AtomicBoolean sent = new AtomicBoolean(true);
        assertThatNoException().isThrownBy(() -> sent.set(toTest.send(failure(7L))));
        assertThat(sent).isFalse();
    }

    /// This test aims to assert that a verified block given to the outbox is sent to
    /// messaging on the calling thread, unchanged, as a verified block and not as a
    /// verification notification, so it has been sent when the call returns, and that
    /// the outbox reports the verified block as taken.
    @Test
    @DisplayName("send() sends a verified block to messaging before it returns and reports it as taken")
    void testSendsAVerifiedBlockBeforeItReturns() {
        final TestBlockMessagingFacility messaging = new TestBlockMessagingFacility();
        final VerifiedBlockEvent event = verified(7L);
        final boolean sent = new VerificationOutbox(messaging).send(event);
        assertThat(sent).isTrue();
        assertThat(messaging.getSentVerifiedBlocks()).containsExactly(event);
        assertThat(messaging.getSentVerificationNotifications()).isEmpty();
    }

    /// This test aims to assert that a failure to send a verified block is never thrown
    /// to the caller, so a session's result handling carries on, and that the outbox
    /// reports the verified block as not taken, so the caller can handle it.
    @Test
    @DisplayName("send() of a verified block never throws when messaging fails and reports it as not taken")
    void testVerifiedBlockSendNeverThrowsWhenMessagingFails() {
        final TestBlockMessagingFacility failingMessaging = new TestBlockMessagingFacility() {
            @Override
            public void sendVerifiedBlock(final VerifiedBlockEvent event) {
                throw new IllegalStateException("send failed");
            }
        };
        final VerificationOutbox toTest = new VerificationOutbox(failingMessaging);
        final AtomicBoolean sent = new AtomicBoolean(true);
        assertThatNoException().isThrownBy(() -> sent.set(toTest.send(verified(7L))));
        assertThat(sent).isFalse();
    }

    /// A verified block.
    private static VerifiedBlockEvent verified(final long blockNumber) {
        return new VerifiedBlockEvent(
                blockNumber, Bytes.wrap(new byte[] {1}), BlockUnparsed.DEFAULT, BlockSource.BACKFILL);
    }

    /// A failure notification for a block.
    private static VerificationNotification failure(final long blockNumber) {
        return new VerificationNotification(
                FailureInfo.standard(FailureType.BAD_BLOCK_PROOF), blockNumber, BlockSource.BACKFILL);
    }
}
