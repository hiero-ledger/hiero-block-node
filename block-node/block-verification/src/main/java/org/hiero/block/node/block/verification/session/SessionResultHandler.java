// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification.session;

import com.hedera.hapi.node.base.SemanticVersion;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.block.verification.BadBlockDumper;
import org.hiero.block.node.block.verification.VerificationConfig;
import org.hiero.block.node.block.verification.VerificationOutbox;
import org.hiero.block.node.block.verification.metrics.SessionResultMetrics;
import org.hiero.block.node.block.verification.session.BlockVerificationSession.SessionKey;
import org.hiero.block.node.block.verification.verifier.BlockVerificationResult;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;

/// The final stage of a [CompletableVerificationSession].
/// This stage handles the result of the verification process of a block.
public final class SessionResultHandler implements BiConsumer<BlockVerificationResult, Throwable> {
    /// Logger for the handler.
    private static final Logger LOGGER = System.getLogger(SessionResultHandler.class.getName());
    /// Message format for the informational log emitted for every cancelled session.
    private static final String CANCELLED_SESSION_MESSAGE =
            "Session for block {0} with source {1} was cancelled with type {2}";
    /// Message format for the warning log emitted for every session that failed
    /// with anything other than a cancellation.
    private static final String EXCEPTIONAL_SESSION_COMPLETION_MESSAGE =
            "Session for block %d with source %s completed exceptionally";
    /// The outbox the notification is sent through.
    private final VerificationOutbox outbox;
    /// The configuration for verification, source of the buffer sizes.
    private final VerificationConfig verificationConfig;
    /// Metrics recorded by this stage.
    private final SessionResultMetrics sessionResultMetrics;
    /// Dumps failing block bytes to disk for diagnostics.
    private final BadBlockDumper badBlockDumper;
    /// The last successfully verified block, shared across sessions.
    final AtomicLong lastVerifiedBlock;
    /// Wakes sessions waiting for the last verified block to move.
    final LastVerifiedBlockSignal lastVerifiedBlockSignal;
    /// The number of the block this session verified.
    final long blockNumber;
    /// The source of the block.
    final BlockSource blockSource;
    /// The set of recently verified blocks, used for the informational failure check.
    final ConcurrentLinkedDeque<Long> recentlyVerifiedBlocks;
    /// The composite key of the owning session.
    private final SessionKey sessionKey;
    /// Flag raised by the owning session when the batch ending the block has
    /// been received, used to discriminate a cancelled complete block from an
    /// incomplete one.
    private final AtomicBoolean endOfBlockReceived;
    /// Flag this stage raises once it has handled the result and sent the
    /// notification; the owning session is complete from then on.
    private final AtomicBoolean resultHandled;

    /// Constructor.
    ///
    /// @param outbox the outbox to send the notification through, must not be null
    /// @param verificationConfig the configuration for verification, must not be null
    /// @param sessionResultMetrics metrics recorded by this stage, must not be null
    /// @param badBlockDumper the bad block dumper for diagnostics, must not be null
    /// @param lastVerifiedBlock the last successfully verified block, must not be null
    /// @param lastVerifiedBlockSignal wakes sessions waiting for the last verified block to move, must not be null
    /// @param recentlyVerifiedBlocks the set of recently verified blocks, must not be null
    /// @param blockNumber the number of the block the session verified, must be non-negative
    /// @param blockSource the source of the block, must not be null
    /// @param sessionKey the composite key of the owning session, must not be null
    /// @param endOfBlockReceived flag raised by the owning session when the batch ending the
    ///     block has been received, must not be null
    /// @param resultHandled flag this stage raises once it has handled the result and sent the
    ///     notification, read by the owning session, must not be null
    public SessionResultHandler(
            final VerificationOutbox outbox,
            final VerificationConfig verificationConfig,
            final SessionResultMetrics sessionResultMetrics,
            final BadBlockDumper badBlockDumper,
            final AtomicLong lastVerifiedBlock,
            final LastVerifiedBlockSignal lastVerifiedBlockSignal,
            final ConcurrentLinkedDeque<Long> recentlyVerifiedBlocks,
            final long blockNumber,
            final BlockSource blockSource,
            final SessionKey sessionKey,
            final AtomicBoolean endOfBlockReceived,
            final AtomicBoolean resultHandled) {
        this.outbox = Objects.requireNonNull(outbox);
        this.verificationConfig = Objects.requireNonNull(verificationConfig);
        this.sessionResultMetrics = Objects.requireNonNull(sessionResultMetrics);
        this.badBlockDumper = Objects.requireNonNull(badBlockDumper);
        this.lastVerifiedBlock = Objects.requireNonNull(lastVerifiedBlock);
        this.lastVerifiedBlockSignal = Objects.requireNonNull(lastVerifiedBlockSignal);
        this.blockSource = Objects.requireNonNull(blockSource);
        this.recentlyVerifiedBlocks = Objects.requireNonNull(recentlyVerifiedBlocks);
        this.sessionKey = Objects.requireNonNull(sessionKey);
        this.endOfBlockReceived = Objects.requireNonNull(endOfBlockReceived);
        this.resultHandled = Objects.requireNonNull(resultHandled);
        if (blockNumber < 0) {
            throw new IllegalArgumentException("Block number must be non-negative");
        } else {
            this.blockNumber = blockNumber;
        }
    }

    /// Accept a [BlockVerificationResult] in case of successful verification of a block,
    /// or a [Throwable] in case of an error or failure.
    /// The end result is propagated to messaging. An unknown error, whether reported by
    /// the handling or thrown while handling, is reported here, in one place, see
    /// [#reportUnknownError()]. Once the result has been handled, its notification
    /// sent, the result handled flag is raised, whatever happened while handling it:
    /// the owning session is complete from then on.
    @Override
    public void accept(final BlockVerificationResult verificationResult, final Throwable throwable) {
        try {
            if (handle(verificationResult, throwable)) {
                reportUnknownError();
            }
        } catch (final RuntimeException e) {
            // @todo mark the plugin unhealthy if we have reached this catch block
            final String message = "Failed to handle verification session with id %d result for block %d with source %s"
                    .formatted(sessionKey.uniqueId(), blockNumber, blockSource);
            LOGGER.log(Level.WARNING, message, e);
            reportUnknownError();
        } finally {
            resultHandled.set(true);
        }
    }

    /// Report an unknown error for the block of this session: an
    /// [SessionFailureType#UNKNOWN_ERROR] failure is sent and the error metric is
    /// incremented.
    private void reportUnknownError() {
        final VerificationNotification notification = new VerificationNotification(
                getFailureInfo(blockNumber, SessionFailureType.UNKNOWN_ERROR), blockNumber, blockSource);
        outbox.send(notification);
        sessionResultMetrics.verificationBlocksError().increment();
    }

    /// Handle the result of the session, routing to the success or failure path.
    ///
    /// @param verificationResult the successful result, may be null when a failure occurred
    /// @param throwable the failure, may be null when verification succeeded
    /// @return `true` if an unknown error occurred, which the caller must report
    private boolean handle(final BlockVerificationResult verificationResult, final Throwable throwable) {
        final boolean hasUnknownErrorOccurred;
        if (throwable != null) {
            hasUnknownErrorOccurred = handleThrowable(throwable);
        } else if (verificationResult != null) {
            hasUnknownErrorOccurred = handleResult(verificationResult);
        } else {
            // This should not happen
            final String message =
                    "Received neither result, nor throwable for a verification session for block %d with source %s"
                            .formatted(blockNumber, blockSource);
            LOGGER.log(Level.WARNING, message);
            hasUnknownErrorOccurred = handleThrowable(
                    new VerificationSessionFailedException(blockNumber, SessionFailureType.UNKNOWN_ERROR, blockSource));
        }
        return hasUnknownErrorOccurred;
    }

    /// Handle a failed result. A failure notification carrying the appropriate
    /// failure type is sent, the failed metric is incremented, and a bad block
    /// dump is attempted when block items were captured at the failure site. An
    /// unknown error is not sent here: it is returned to the caller, which
    /// reports every unknown error in one place.
    /// Cancellations, whether observed as a direct cancellation of the stage
    /// chain or reported by a stage as a failure of a cancellation type, are
    /// expected lifecycle events and are logged at INFO; every other failure is
    /// logged at WARNING.
    ///
    /// @param throwable the failure to handle
    /// @return `true` if the failure type was [FailureType#UNKNOWN_ERROR], which the caller must report
    private boolean handleThrowable(final Throwable throwable) {
        SemanticVersion hapiVersion = null;
        List<BlockItemUnparsed> blockItems = null;
        VerificationNotification notification = null;
        final boolean isUnknownError;
        try {
            notification = switch (throwable) {
                case CancellationException ignored -> processCancellation();
                case CompletionException ce -> {
                    if (ce.getCause() instanceof VerificationSessionFailedException vfe) {
                        hapiVersion = vfe.getHapiVersion();
                        blockItems = vfe.getBlockItems();
                        yield processVerificationSessionFailedCompletion(vfe);
                    } else {
                        yield processUnknownExceptionalCompletion(ce);
                    }
                }
                default -> processUnknownExceptionalCompletion(throwable);
            };
            if (notification.failureInfo().failureType() == FailureType.UNKNOWN_ERROR) {
                // reported by the caller, see accept
                isUnknownError = true;
            } else {
                outbox.send(notification);
                isUnknownError = false;
            }
            sessionResultMetrics.verificationBlocksFailed().increment();
        } finally {
            if (notification != null) {
                badBlockDumper.attemptDump(notification, hapiVersion, blockItems);
            }
        }
        return isUnknownError;
    }

    /// Process a session that was stopped before producing a result, regardless of
    /// whether the stop was observed as a direct cancellation of the stage chain or
    /// reported by a stage as a failure of a cancellation type. A reported type is
    /// never trusted as is: only the owning session knows whether the batch ending
    /// the block was received, so this handler always resolves the type itself (see
    /// [#resolveCancellationType()]). A cancellation is an expected lifecycle event,
    /// e.g. an eviction from a full active sessions buffer, so it is logged at INFO.
    ///
    /// @return a failure notification carrying the resolved cancellation type
    private VerificationNotification processCancellation() {
        final SessionFailureType cancellationType = resolveCancellationType();
        LOGGER.log(Level.INFO, CANCELLED_SESSION_MESSAGE, blockNumber, blockSource, cancellationType);
        return new VerificationNotification(getFailureInfo(blockNumber, cancellationType), blockNumber, blockSource);
    }

    /// Process a session that failed with a known failure type, reported by one of
    /// its stages. Failures of a cancellation type are routed to
    /// [#processCancellation()]; any other known failure is logged at WARNING and
    /// reported with the failure type exactly as the stage supplied it.
    ///
    /// @param vfe the failure reported by the stage
    /// @return a failure notification carrying the resolved failure type
    private VerificationNotification processVerificationSessionFailedCompletion(
            final VerificationSessionFailedException vfe) {
        if (vfe.getFailureType() == SessionFailureType.CANCELLED
                || vfe.getFailureType() == SessionFailureType.CANCELLED_INCOMPLETE) {
            return processCancellation();
        } else {
            final String message = EXCEPTIONAL_SESSION_COMPLETION_MESSAGE.formatted(blockNumber, blockSource);
            LOGGER.log(Level.WARNING, message, vfe);
            return new VerificationNotification(
                    getFailureInfo(vfe.getBlockNumber(), vfe.getFailureType()),
                    vfe.getBlockNumber(),
                    vfe.getBlockSource());
        }
    }

    /// Process a session that completed with an unexpected throwable carrying no
    /// known failure type. The throwable is logged at WARNING and the failure is
    /// reported as [SessionFailureType#UNKNOWN_ERROR].
    ///
    /// @param throwable the unexpected throwable the session completed with
    /// @return a failure notification carrying the unknown error failure type
    private VerificationNotification processUnknownExceptionalCompletion(final Throwable throwable) {
        final String message = EXCEPTIONAL_SESSION_COMPLETION_MESSAGE.formatted(blockNumber, blockSource);
        LOGGER.log(Level.WARNING, message, throwable);
        return new VerificationNotification(
                getFailureInfo(blockNumber, SessionFailureType.UNKNOWN_ERROR), blockNumber, blockSource);
    }

    /// Message logged when the last verified block could not be advanced for a verified block.
    private static final String LAST_VERIFIED_NOT_ADVANCED_MESSAGE =
            "Failed to increment last verified block number from {0}, for block {1}, current value is {2}";

    /// Handle a successful verification result. The verified block is sent. Once
    /// messaging has taken it, the block is marked as recently verified, the last
    /// verified block is advanced and the verified metric is incremented.
    ///
    /// The plugins that receive the verified block are independent of this one, so
    /// no order is assumed between the notifications they send about the block and
    /// the mark set here.
    ///
    /// When messaging does not take the verified block, the block never reaches
    /// the plugins that store it, so it must be supplied again:
    /// - it is not marked as recently verified, so this attempt does not make the
    ///   failure reported for it informational;
    /// - the last verified block is not advanced, so every later block keeps
    ///   waiting in its ordering stage for this one instead of being stored with
    ///   a gap before it;
    /// - it is returned as an unknown error, which the caller reports as an
    ///   [SessionFailureType#UNKNOWN_ERROR] failure, the signal that makes its
    ///   supplier send the block again.
    ///
    /// @param verificationResult the successful result to handle
    /// @return `true` if the verified block could not be sent, an unknown error the caller must report
    private boolean handleResult(final BlockVerificationResult verificationResult) {
        final long verifiedBlockNumber = verificationResult.blockNumber();
        final VerifiedBlockEvent event = new VerifiedBlockEvent(
                verifiedBlockNumber,
                verificationResult.rootHash(),
                verificationResult.block(),
                verificationResult.source());
        // Sent before the last verified block advances: when messaging has no room
        // for the block, this waits, and every later block waits in ordering.
        final boolean hasUnknownErrorOccurred;
        if (outbox.send(event)) {
            markRecentlyVerified(verifiedBlockNumber);
            // Note that the below CAS has an interaction with the `allSourcesRequireOrdering` config.
            // If that is set to `false`, it is possible that gaps can happen, because sources, other than
            // publisher, can supply a valid block, much higher than last verified. This concern is understood
            // and accepted.
            final long lastVerified = lastVerifiedBlock.get();
            if (verifiedBlockNumber > lastVerified) {
                if (lastVerifiedBlock.compareAndSet(lastVerified, lastVerified + 1)) {
                    lastVerifiedBlockSignal.signalChanged();
                } else {
                    LOGGER.log(
                            Level.INFO,
                            LAST_VERIFIED_NOT_ADVANCED_MESSAGE,
                            lastVerified,
                            verifiedBlockNumber,
                            lastVerifiedBlock.get());
                }
            }
            sessionResultMetrics.verificationBlocksVerified().increment();
            hasUnknownErrorOccurred = false;
        } else {
            // @todo once we have the updates to the health plugin, mark the plugin
            //    unhealthy when a verified block could not be sent
            hasUnknownErrorOccurred = true;
        }
        return hasUnknownErrorOccurred;
    }

    /// Mark block as recently verified and keep the recently verified blocks
    /// deque size within limits.
    private void markRecentlyVerified(final long blockNumber) {
        recentlyVerifiedBlocks.offer(blockNumber);
        if (recentlyVerifiedBlocks.size() > verificationConfig.recentlyVerifiedBlocksBufferSize()) {
            recentlyVerifiedBlocks.pollFirst();
        }
    }

    /// Resolve the failure type for a session that was stopped before
    /// producing a result. [SessionFailureType#CANCELLED_INCOMPLETE] means that
    /// the supplier never finished the block: the publisher started the next
    /// block before ending this one, and the session handler cancelled it. A
    /// cancellation the plugin makes on its own reports
    /// [SessionFailureType#CANCELLED]: the eviction policy never selects the
    /// session still receiving its block, so an evicted session has always
    /// received its complete block, and the supplier considers the block
    /// delivered. The end of block mark tells the two apart. A plugin shutdown is
    /// the one case it cannot: the session still receiving its block then
    /// reports [SessionFailureType#CANCELLED_INCOMPLETE] as well.
    ///
    /// @return [SessionFailureType#CANCELLED] when the batch ending the block
    ///     was received, [SessionFailureType#CANCELLED_INCOMPLETE] otherwise
    private SessionFailureType resolveCancellationType() {
        return endOfBlockReceived.get() ? SessionFailureType.CANCELLED : SessionFailureType.CANCELLED_INCOMPLETE;
    }

    /// Construct a [FailureInfo] in case of a failed session.
    /// If the block that just failed was recently verified, the failure is considered `informational`.
    private FailureInfo getFailureInfo(final long blockNumber, final SessionFailureType sessionFailureType) {
        final FailureType failureType = sessionFailureType.asFailureType();
        return recentlyVerifiedBlocks.contains(blockNumber)
                ? FailureInfo.informational(failureType)
                : FailureInfo.standard(failureType);
    }
}
