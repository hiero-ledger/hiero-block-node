// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.cloud.storage.download;

import static java.lang.System.Logger.Level.DEBUG;

import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;

/// Waits for the fate of each block the poller submits: track the block, submit it, then await
/// it. A block persisted from another source, for example the publisher, also ends the wait.
/// The plugin forwards the block notifications to it.
class PersistenceAwaiter {
    private static final System.Logger LOGGER = System.getLogger(PersistenceAwaiter.class.getName());

    /// The verification failures caused by the content of the copy. Any other type, including
    /// one added later, does not count against the copy. `UNSUPPORTED_STREAM_FORMAT` also covers
    /// a block hashed with an algorithm other than SHA-256: every copy of such a block fails the
    /// same way, so the retry from another folder cannot help, and verification logs the
    /// algorithm.
    private static final Set<FailureType> COPY_FAULTS = EnumSet.of(
            FailureType.BAD_BLOCK_PROOF,
            FailureType.UNABLE_TO_PARSE,
            FailureType.MISSING_MANDATORY_ITEM,
            FailureType.MISSING_MANDATORY_FIELD,
            FailureType.UNRECOGNIZED_PROOF_TYPE,
            FailureType.UNSUPPORTED_STREAM_FORMAT);

    /// The fate of a submitted block.
    enum Outcome {
        /// Persisted from the block this plugin submitted.
        PERSISTED_BY_PULL,
        /// Persisted from another source, such as the publisher or backfill.
        PERSISTED_BY_OTHER,
        /// The block this plugin submitted failed verification because of its content.
        VERIFICATION_FAILED,
        /// Verification of the block this plugin submitted ended for a reason that says nothing
        /// about the copy, so another copy would not do better.
        NOT_VERIFIED,
        /// The block this plugin submitted passed verification but failed to persist.
        PERSISTENCE_FAILED,
        /// No outcome will come: the wait was interrupted, or every wait was released on stop.
        INTERRUPTED,
        /// No outcome before the timeout.
        TIMED_OUT
    }

    /// Tracked blocks by number.
    private final Map<Long, Pending> pending = new ConcurrentHashMap<>();

    /// Starts tracking a block. Call before submitting it, so an outcome that arrives at once is
    /// not missed.
    ///
    /// @param blockNumber the block about to be submitted
    void track(final long blockNumber) {
        pending.putIfAbsent(blockNumber, new Pending());
    }

    /// Waits for the outcome of a tracked block and stops tracking it.
    ///
    /// @param blockNumber the tracked block
    /// @param timeoutMs how long to wait, in milliseconds
    /// @return the outcome; [Outcome#INTERRUPTED] when the block is not tracked or the wait is
    ///     interrupted
    Outcome await(final long blockNumber, final long timeoutMs) {
        Outcome outcome = Outcome.INTERRUPTED;
        final Pending tracked = pending.get(blockNumber);
        if (tracked != null) {
            try {
                if (tracked.latch.await(timeoutMs, TimeUnit.MILLISECONDS)) {
                    outcome = tracked.outcome.get();
                } else {
                    outcome = Outcome.TIMED_OUT;
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                LOGGER.log(DEBUG, "Wait for block {0} interrupted", blockNumber);
            } finally {
                pending.remove(blockNumber);
            }
        }
        return outcome;
    }

    /// Ends the wait for a tracked block once it is persisted, or once our copy fails to persist.
    ///
    /// @param notification the persisted notification
    void handlePersisted(@NonNull final PersistedNotification notification) {
        final Pending tracked = pending.get(notification.blockNumber());
        final boolean ours = notification.blockSource() == BlockSource.CLOUD_STORAGE;
        // a failure of another source's copy leaves ours in flight, so keep waiting
        if (tracked != null && (notification.succeeded() || ours)) {
            final Outcome outcome;
            if (!notification.succeeded()) {
                outcome = Outcome.PERSISTENCE_FAILED;
            } else if (ours) {
                outcome = Outcome.PERSISTED_BY_PULL;
            } else {
                outcome = Outcome.PERSISTED_BY_OTHER;
            }
            tracked.complete(outcome);
        }
    }

    /// Ends the wait for a tracked block when verification of our copy fails. Only a failure
    /// caused by the content of the copy counts against it; any other failure, such as an
    /// evicted session, our own missing verification data, or a block already verified from
    /// another source, is [Outcome#NOT_VERIFIED].
    ///
    /// @param notification the verification notification
    void handleFailedVerification(@NonNull final VerificationNotification notification) {
        // verification notifications are failures only; only a failure of our own copy ends the wait
        if (notification.source() == BlockSource.CLOUD_STORAGE) {
            final Pending tracked = pending.get(notification.blockNumber());
            if (tracked != null) {
                final FailureInfo failure = notification.failureInfo();
                if (!failure.isInformational() && COPY_FAULTS.contains(failure.failureType())) {
                    tracked.complete(Outcome.VERIFICATION_FAILED);
                } else {
                    LOGGER.log(
                            DEBUG,
                            "Verification of block {0} ended without judging the copy: {1}{2}",
                            notification.blockNumber(),
                            failure.failureType(),
                            failure.isInformational() ? " (informational)" : "");
                    tracked.complete(Outcome.NOT_VERIFIED);
                }
            }
        }
    }

    /// Ends every wait as interrupted and stops tracking. Called on stop.
    void releaseAll() {
        for (final Pending tracked : pending.values()) {
            tracked.complete(Outcome.INTERRUPTED);
        }
        pending.clear();
    }

    /// A tracked block: the first outcome reported wins, later ones are ignored.
    private static final class Pending {
        private final CountDownLatch latch = new CountDownLatch(1);
        private final AtomicReference<Outcome> outcome = new AtomicReference<>();

        private void complete(final Outcome reported) {
            if (outcome.compareAndSet(null, reported)) {
                latch.countDown();
            }
        }
    }
}
