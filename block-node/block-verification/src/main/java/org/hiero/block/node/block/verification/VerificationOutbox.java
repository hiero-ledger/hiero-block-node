// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification;

import static java.lang.System.Logger.Level.WARNING;

import java.util.Objects;
import org.hiero.block.node.spi.blockmessaging.BlockMessagingFacility;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;

/// The one place the verification plugin sends its results from.
///
/// A send happens on the calling thread. A success is a [VerifiedBlockEvent] on
/// the verified block ring. It is only ever sent from a session thread, before
/// the session advances the last verified block, so when messaging has no room
/// for it, the send waits and every later block waits in the ordering stage of
/// its session. A failure, a cancellation included, is a
/// [VerificationNotification] and can be sent from an ingress thread of the
/// plugin; failures travel on the notifications channel, whose sender never
/// waits.
///
/// Every send tells its caller whether messaging took the result, so the caller
/// can act when it did not. A send never throws.
public final class VerificationOutbox {
    /// Logger for the outbox.
    private static final System.Logger LOGGER = System.getLogger(VerificationOutbox.class.getName());
    /// The messaging facility the notifications are sent to.
    private final BlockMessagingFacility blockMessaging;

    /// Constructor.
    ///
    /// @param blockMessaging the messaging facility to send to, must not be null
    public VerificationOutbox(final BlockMessagingFacility blockMessaging) {
        this.blockMessaging = Objects.requireNonNull(blockMessaging);
    }

    /// Send a failure notification. A failure to send is logged and reported to
    /// the caller; this method never throws.
    ///
    /// @param notification the failure notification to send, must not be null
    /// @return `true` if messaging took the notification, `false` if sending it failed
    public boolean send(final VerificationNotification notification) {
        try {
            blockMessaging.sendFailedBlockVerification(notification);
            return true;
        } catch (final RuntimeException e) {
            final String message = "Failed to send verification notification for block %d with source %s"
                    .formatted(notification.blockNumber(), notification.source());
            LOGGER.log(WARNING, message, e);
            return false;
        }
    }

    /// Send a verified block. While messaging has no room for it, this waits. A
    /// failure to send is logged and reported to the caller; this method never
    /// throws.
    ///
    /// @param event the verified block to send, must not be null
    /// @return `true` if messaging took the verified block, `false` if sending it failed
    public boolean send(final VerifiedBlockEvent event) {
        try {
            blockMessaging.sendVerifiedBlock(event);
            return true;
        } catch (final RuntimeException e) {
            final String message =
                    "Failed to send verified block %d with source %s".formatted(event.blockNumber(), event.source());
            LOGGER.log(WARNING, message, e);
            return false;
        }
    }
}
