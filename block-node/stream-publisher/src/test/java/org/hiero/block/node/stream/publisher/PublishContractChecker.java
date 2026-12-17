// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.PublishStreamResponse.EndOfStream;
import org.hiero.block.api.PublishStreamResponse.EndOfStream.Code;
import org.hiero.block.api.PublishStreamResponse.ResponseOneOfType;
import org.hiero.block.node.stream.publisher.PublishItfTrace.TraceMetadata;

/// Independent contract oracle for `publishBlockStream` acknowledgements and retries.
///
/// This checker deliberately inspects NO internal state of [LiveStreamPublisherManager] or
/// [PublisherHandler]. Its expected answers are derived solely from:
/// 1. the `publishBlockStream` protocol contract (`block_stream_publish_service.proto` and
///    `docs/design/communication-protocol/publish-block-stream.md`),
/// 2. explicitly marked implementation policy bounds (such as `MaxFutureBlocksBeforeStalled`),
/// 3. external ground-truth facts supplied to the fixture (verified blocks, stored blocks,
///    publisher connections/headers/completions), and
/// 4. the actual [PublishStreamResponse] messages emitted on each publisher's response pipeline.
final class PublishContractChecker {

    /// Classification of protocol contract and implementation-policy violations.
    enum ViolationKind {
        /// Cumulative `BlockAcknowledgement(N)` emitted while at least one block in the
        /// managed range `[baseBlock + 1 .. N]` is not both verified and stored.
        EARLY_ACK,
        /// A clean, connected publisher did not receive a covering `BlockAcknowledgement`
        /// for the contiguous verified+stored prefix after the test executors drained.
        MISSING_REQUIRED_ACK,
        /// `BlockAcknowledgement.block_number` decreased on a single stream.
        NON_MONOTONIC_ACK,
        /// `ResendBlock(b)` requested a block already covered by a prior acknowledgement.
        RESEND_OF_ACKNOWLEDGED_BLOCK,
        /// `ResendBlock(b)` was sent without a prior `SkipBlock(b)` for an unacknowledged block
        /// on that connection (`block_stream_publish_service.proto` lines 345-346).
        UNSOLICITED_RESEND,
        /// A healthy, connected publisher that received `SkipBlock(b)` received neither a
        /// covering `BlockAcknowledgement(>= b)` nor a permitted `ResendBlock(b)` by trace end.
        UNSETTLED_SKIP,
        /// Implementation policy (`MaxFutureBlocksBeforeStalled`): a publisher actively resending
        /// a requested block was ended with `EndOfStream(TIMEOUT)` before the live tip advanced
        /// more than `stallK` blocks past where the resend started.
        PREMATURE_RESEND_TIMEOUT,
        /// Another response (such as `BlockAcknowledgement` or a second `EndOfStream`) was
        /// emitted on a stream after `EndOfStream` had already been sent.
        RESPONSE_AFTER_END_OF_STREAM,
        /// `EndOfStream(BAD_BLOCK_PROOF)` terminated a publisher that did not supply the latest
        /// completed copy of the failed block.
        WRONG_SUPPLIER_TERMINATED,
        /// `SkipBlock(b)` did not match the most recent `BlockHeader` offered by that publisher
        /// (`block_stream_publish_service.proto` lines 331-332).
        SKIP_BLOCK_MISMATCH,
        /// A publisher expected to remain clean and connected was terminated with `EndOfStream`
        /// (for example `EndOfStream(ERROR)` replacing a required covering ACK).
        UNEXPECTED_STREAM_TERMINATION,
        /// The Java forwarder delivered a block to messaging at a step other than its designated
        /// `actForward` step in the trace.
        FORWARD_ORDER_MISMATCH
    }

    record ForwardedEvent(int stepIndex, long blockNumber) {}

    record ContractViolation(
            ViolationKind kind,
            int stepIndex,
            String publisher,
            long connectionId,
            long blockNumber,
            String unexpectedOrMissingReply,
            String detail) {}

    record ObservedReply(int stepIndex, PublishStreamResponse response) {
        String formatShort() {
            final ResponseOneOfType kind = response.response().kind();
            return switch (kind) {
                case ACKNOWLEDGEMENT ->
                    "BlockAcknowledgement("
                            + Objects.requireNonNull(response.acknowledgement()).blockNumber() + ")";
                case SKIP_BLOCK ->
                    "SkipBlock(" + Objects.requireNonNull(response.skipBlock()).blockNumber() + ")";
                case RESEND_BLOCK ->
                    "ResendBlock("
                            + Objects.requireNonNull(response.resendBlock()).blockNumber() + ")";
                case NODE_BEHIND_PUBLISHER ->
                    "BehindPublisher("
                            + Objects.requireNonNull(response.nodeBehindPublisher())
                                    .blockNumber()
                            + ")";
                case END_STREAM -> {
                    final EndOfStream eos = Objects.requireNonNull(response.endStream());
                    yield "EndOfStream(" + eos.status() + ", block=" + eos.blockNumber() + ", proximate="
                            + eos.proximateBlockNumber() + ")";
                }
                default -> kind.name();
            };
        }
    }

    private record ResendAttempt(long connectionId, long tipAtStart) {}

    private static final class ConnectionRecord {
        final long connectionId;
        final String publisher;
        boolean clientDisconnected;
        boolean endedWithEndOfStream;
        Code endOfStreamCode;
        long highestAckObserved;
        long mostRecentOfferedHeader = -1L;
        final Set<Long> offeredHeaders = new LinkedHashSet<>();
        final Set<Long> completedBlocks = new LinkedHashSet<>();
        final Set<Long> pendingResendRequests = new LinkedHashSet<>();
        final Set<Long> skippedUnackedBlocks = new LinkedHashSet<>();
        final Map<Long, Integer> unsettledSkips = new LinkedHashMap<>();
        final List<ObservedReply> replies = new ArrayList<>();
        boolean sawSkip;
        boolean sawResend;

        ConnectionRecord(final long connectionId, final String publisher, final long baseBlock) {
            this.connectionId = connectionId;
            this.publisher = publisher;
            this.highestAckObserved = baseBlock;
        }

        boolean isHealthyConnected() {
            return !clientDisconnected && !endedWithEndOfStream;
        }
    }

    /// Result of replaying a trace and checking all contract obligations.
    record ReplayReport(
            TraceMetadata metadata,
            List<String> executedSteps,
            Set<Long> verifiedBlocks,
            Set<Long> storedBlocks,
            List<Long> completionOrder,
            List<ForwardedEvent> observedForwards,
            Map<Long, String> connectionSummaries,
            boolean reachedSkip,
            boolean reachedResend,
            Map<Long, Long> latestSuppliers,
            List<ContractViolation> violations) {

        boolean passed() {
            return violations.isEmpty();
        }

        boolean hasViolation(final ViolationKind kind) {
            return violations.stream().anyMatch(v -> v.kind() == kind);
        }

        ContractViolation firstViolation() {
            return violations.isEmpty() ? null : violations.getFirst();
        }

        /// Produces a readable diagnostic report matching issue #4156's failure-record format.
        String formatReport() {
            final StringBuilder sb = new StringBuilder();
            sb.append("=== Publish Contract Replay Report ===\n");
            sb.append("Status:        ")
                    .append(passed() ? "PASS" : "FAIL (" + violations.size() + " violation(s))")
                    .append('\n');
            sb.append("Trace:         ").append(metadata.traceName()).append('\n');
            sb.append("Model rev:     ").append(metadata.modelRevision()).append('\n');
            sb.append("Quint version: ").append(metadata.quintVersion()).append('\n');
            sb.append("Instance:      ").append(metadata.instance()).append('\n');
            sb.append("Property:      ").append(metadata.property()).append('\n');
            sb.append("Bounds:        ").append(metadata.bounds()).append('\n');
            sb.append("Seed:          ").append(metadata.seed()).append('\n');
            sb.append("Storage mode:  ")
                    .append(metadata.inOrderStorage() ? "IN_ORDER" : "OUT_OF_ORDER")
                    .append('\n');
            sb.append("Verified set:  ").append(verifiedBlocks).append('\n');
            sb.append("Stored set:    ").append(storedBlocks).append('\n');
            sb.append("Completions:   ").append(completionOrder).append('\n');
            sb.append("Forwards:      ").append(observedForwards).append('\n');
            sb.append("Reached skip:  ")
                    .append(reachedSkip)
                    .append(", reached resend: ")
                    .append(reachedResend)
                    .append('\n');
            if (!violations.isEmpty()) {
                final ContractViolation first = violations.getFirst();
                sb.append("First failure: [")
                        .append(first.kind())
                        .append("] step #")
                        .append(first.stepIndex())
                        .append(" pub=")
                        .append(first.publisher())
                        .append(" conn=")
                        .append(first.connectionId())
                        .append(" block=")
                        .append(first.blockNumber())
                        .append('\n');
                sb.append("Reply fact:    ")
                        .append(first.unexpectedOrMissingReply())
                        .append('\n');
                sb.append("Detail:        ").append(first.detail()).append('\n');
                if (violations.size() > 1) {
                    sb.append("All violations:\n");
                    for (final ContractViolation v : violations) {
                        sb.append("  - [")
                                .append(v.kind())
                                .append("] step #")
                                .append(v.stepIndex())
                                .append(" ")
                                .append(v.publisher())
                                .append("(conn=")
                                .append(v.connectionId())
                                .append("): ")
                                .append(v.detail())
                                .append('\n');
                    }
                }
            }
            sb.append("Per-connection replies:\n");
            connectionSummaries.forEach((cid, summary) -> sb.append("  conn ")
                    .append(cid)
                    .append(": ")
                    .append(summary)
                    .append('\n'));
            sb.append("Executed steps (").append(executedSteps.size()).append("):\n");
            for (final String s : executedSteps) {
                sb.append("  ").append(s).append('\n');
            }
            return sb.toString();
        }
    }

    private final TraceMetadata metadata;
    private final long baseBlock;
    private final int stallK;
    private final Set<Long> verifiedBlocks = new TreeSet<>();
    private final Set<Long> storedBlocks = new TreeSet<>();
    private final List<Long> completionOrder = new ArrayList<>();
    private final List<ForwardedEvent> observedForwards = new ArrayList<>();
    private final Map<Long, ConnectionRecord> connections = new LinkedHashMap<>();
    private final Map<Long, Long> latestSupplierByBlock = new LinkedHashMap<>();
    private final Map<Long, ResendAttempt> activeResendByBlock = new LinkedHashMap<>();
    private final List<ContractViolation> violations = new ArrayList<>();
    private final List<String> executedSteps = new ArrayList<>();
    private long highestCompletedTip;
    private long globalHighestAckSent;

    PublishContractChecker(final TraceMetadata metadata) {
        this.metadata = Objects.requireNonNull(metadata);
        this.baseBlock = metadata.baseBlock();
        this.stallK = metadata.stallK();
        this.highestCompletedTip = baseBlock;
        this.globalHighestAckSent = baseBlock;
        for (long b = 0L; b <= baseBlock; b++) {
            verifiedBlocks.add(b);
            storedBlocks.add(b);
        }
    }

    void recordStep(final String stepDescription) {
        executedSteps.add(stepDescription);
    }

    void recordPublisherConnected(final long connectionId, final String publisher) {
        connections.put(connectionId, new ConnectionRecord(connectionId, publisher, baseBlock));
    }

    void recordPublisherDisconnected(final long connectionId) {
        final ConnectionRecord conn = connections.get(connectionId);
        if (conn != null) {
            conn.clientDisconnected = true;
        }
    }

    void recordHeaderOffered(final long connectionId, final long blockNumber, final boolean headerAccepted) {
        final ConnectionRecord conn = connections.get(connectionId);
        if (conn != null) {
            conn.mostRecentOfferedHeader = blockNumber;
            conn.offeredHeaders.add(blockNumber);
            if (headerAccepted && conn.pendingResendRequests.remove(blockNumber)) {
                activeResendByBlock.put(blockNumber, new ResendAttempt(connectionId, highestCompletedTip));
            }
        }
    }

    void recordBlockCompleted(final long connectionId, final long blockNumber) {
        final ConnectionRecord conn = connections.get(connectionId);
        if (conn != null) {
            conn.completedBlocks.add(blockNumber);
        }
        completionOrder.add(blockNumber);
        latestSupplierByBlock.put(blockNumber, connectionId);
        if (blockNumber > highestCompletedTip) {
            highestCompletedTip = blockNumber;
        }
        final ResendAttempt activeResend = activeResendByBlock.get(blockNumber);
        if (activeResend != null && activeResend.connectionId() == connectionId) {
            activeResendByBlock.remove(blockNumber);
        }
    }

    void recordBlockForwarded(final int stepIndex, final long blockNumber) {
        observedForwards.add(new ForwardedEvent(stepIndex, blockNumber));
    }

    void recordForwardOrderMismatch(final int stepIndex, final long blockNumber, final String detail) {
        violations.add(new ContractViolation(
                ViolationKind.FORWARD_ORDER_MISMATCH,
                stepIndex,
                "bn-forwarder",
                -1L,
                blockNumber,
                "unexpected forward of block " + blockNumber,
                detail));
    }

    void recordVerified(final long blockNumber) {
        verifiedBlocks.add(blockNumber);
    }

    void recordStored(final long blockNumber) {
        storedBlocks.add(blockNumber);
    }

    /// Inspects newly emitted replies on a connection's pipeline at the given trace step.
    void inspectReplies(final int stepIndex, final long connectionId, final List<PublishStreamResponse> newReplies) {
        final ConnectionRecord conn = connections.get(connectionId);
        if (conn == null || newReplies.isEmpty()) {
            return;
        }
        for (final PublishStreamResponse reply : newReplies) {
            final ObservedReply observed = new ObservedReply(stepIndex, reply);
            // Protocol rule (proto lines 229-231, 391-395): EndOfStream is final and sent at most once.
            if (conn.endedWithEndOfStream) {
                violations.add(new ContractViolation(
                        ViolationKind.RESPONSE_AFTER_END_OF_STREAM,
                        stepIndex,
                        conn.publisher,
                        connectionId,
                        extractBlockNumber(reply),
                        "unexpected reply after EndOfStream(" + conn.endOfStreamCode + "): " + observed.formatShort(),
                        "Stream already ended with EndOfStream(" + conn.endOfStreamCode + ") but later emitted "
                                + observed.formatShort()));
            }
            conn.replies.add(observed);

            switch (reply.response().kind()) {
                case ACKNOWLEDGEMENT ->
                    checkAcknowledgement(
                            stepIndex,
                            conn,
                            observed,
                            Objects.requireNonNull(reply.acknowledgement()).blockNumber());
                case SKIP_BLOCK ->
                    checkSkipBlock(
                            stepIndex,
                            conn,
                            observed,
                            Objects.requireNonNull(reply.skipBlock()).blockNumber());
                case RESEND_BLOCK ->
                    checkResendBlock(
                            stepIndex,
                            conn,
                            observed,
                            Objects.requireNonNull(reply.resendBlock()).blockNumber());
                case END_STREAM ->
                    checkEndOfStream(stepIndex, conn, observed, Objects.requireNonNull(reply.endStream()));
                default -> {
                    // BehindPublisher is informational; allowed when publisher is ahead.
                }
            }
        }
    }

    private void checkAcknowledgement(
            final int stepIndex, final ConnectionRecord conn, final ObservedReply observed, final long ackBlock) {
        // 1. Cumulative ACK soundness: every block in [baseBlock + 1 .. ackBlock] must be verified & stored.
        final List<Long> missingStored = new ArrayList<>();
        final List<Long> missingVerified = new ArrayList<>();
        for (long b = baseBlock + 1; b <= ackBlock; b++) {
            if (!storedBlocks.contains(b)) {
                missingStored.add(b);
            }
            if (!verifiedBlocks.contains(b)) {
                missingVerified.add(b);
            }
        }
        if (!missingStored.isEmpty() || !missingVerified.isEmpty()) {
            violations.add(new ContractViolation(
                    ViolationKind.EARLY_ACK,
                    stepIndex,
                    conn.publisher,
                    conn.connectionId,
                    ackBlock,
                    "unexpected " + observed.formatShort(),
                    "BlockAcknowledgement(" + ackBlock + ") covers blocks not yet verified/stored: "
                            + "missingStored=" + missingStored + ", missingVerified=" + missingVerified
                            + " (storedBlocks=" + storedBlocks + ")"));
        }

        // 2. Monotonicity on a single stream.
        if (ackBlock < conn.highestAckObserved) {
            violations.add(new ContractViolation(
                    ViolationKind.NON_MONOTONIC_ACK,
                    stepIndex,
                    conn.publisher,
                    conn.connectionId,
                    ackBlock,
                    "unexpected " + observed.formatShort(),
                    "ACK moved backwards on stream from " + conn.highestAckObserved + " to " + ackBlock));
        } else {
            conn.highestAckObserved = ackBlock;
        }
        if (ackBlock > globalHighestAckSent) {
            globalHighestAckSent = ackBlock;
        }

        // 3. Covering ACK settles all pending SkipBlock(b) with b <= ackBlock.
        conn.unsettledSkips.entrySet().removeIf(entry -> entry.getKey() <= ackBlock);
        conn.skippedUnackedBlocks.removeIf(b -> b <= ackBlock);
    }

    private void checkSkipBlock(
            final int stepIndex, final ConnectionRecord conn, final ObservedReply observed, final long skippedBlock) {
        // Proto lines 331-332: SkipBlock.block_number MUST match the most recently sent BlockHeader.
        if (conn.mostRecentOfferedHeader != skippedBlock) {
            violations.add(new ContractViolation(
                    ViolationKind.SKIP_BLOCK_MISMATCH,
                    stepIndex,
                    conn.publisher,
                    conn.connectionId,
                    skippedBlock,
                    "unexpected " + observed.formatShort(),
                    "SkipBlock(" + skippedBlock + ") does not match most recent BlockHeader offered on conn "
                            + conn.connectionId + " (mostRecentHeader=" + conn.mostRecentOfferedHeader
                            + ", allOffered=" + conn.offeredHeaders + ")"));
            return;
        }
        conn.sawSkip = true;
        if (skippedBlock > conn.highestAckObserved) {
            conn.unsettledSkips.putIfAbsent(skippedBlock, stepIndex);
            conn.skippedUnackedBlocks.add(skippedBlock);
        }
    }

    private void checkResendBlock(
            final int stepIndex, final ConnectionRecord conn, final ObservedReply observed, final long resendBlock) {
        // Proto lines 347-348: SHALL NOT send ResendBlock for any block already acknowledged.
        final boolean alreadyAcked = resendBlock <= globalHighestAckSent || resendBlock <= conn.highestAckObserved;
        if (alreadyAcked) {
            violations.add(new ContractViolation(
                    ViolationKind.RESEND_OF_ACKNOWLEDGED_BLOCK,
                    stepIndex,
                    conn.publisher,
                    conn.connectionId,
                    resendBlock,
                    "unexpected " + observed.formatShort(),
                    "ResendBlock(" + resendBlock + ") requested an already-acknowledged block "
                            + "(globalHighestAck=" + globalHighestAckSent
                            + ", connHighestAck=" + conn.highestAckObserved + ")"));
        }
        // Proto lines 345-346: SHALL only be sent following a SkipBlock for an unacknowledged block.
        final boolean hadPriorUnackedSkip =
                conn.unsettledSkips.containsKey(resendBlock) || conn.skippedUnackedBlocks.contains(resendBlock);
        if (!hadPriorUnackedSkip && !alreadyAcked) {
            violations.add(new ContractViolation(
                    ViolationKind.UNSOLICITED_RESEND,
                    stepIndex,
                    conn.publisher,
                    conn.connectionId,
                    resendBlock,
                    "unexpected " + observed.formatShort(),
                    "ResendBlock(" + resendBlock + ") sent to " + conn.publisher + " (conn=" + conn.connectionId
                            + ") without a prior SkipBlock(" + resendBlock + ") for an unacknowledged block"));
        }
        // Only a permitted resend (unacknowledged and preceded by a skip) counts as valid
        // skip-settlement evidence.
        if (!alreadyAcked && hadPriorUnackedSkip) {
            conn.sawResend = true;
            conn.unsettledSkips.remove(resendBlock);
            conn.pendingResendRequests.add(resendBlock);
        }
    }

    private void checkEndOfStream(
            final int stepIndex, final ConnectionRecord conn, final ObservedReply observed, final EndOfStream eos) {
        conn.endedWithEndOfStream = true;
        conn.endOfStreamCode = eos.status();
        final long proximate = eos.proximateBlockNumber();

        if (eos.status() == Code.TIMEOUT) {
            // Policy check: if this connection was actively resending `proximate`, verify tip advanced > stallK.
            final ResendAttempt attempt = activeResendByBlock.get(proximate);
            if (attempt != null && attempt.connectionId() == conn.connectionId) {
                activeResendByBlock.remove(proximate);
                if (highestCompletedTip <= attempt.tipAtStart() + stallK) {
                    violations.add(new ContractViolation(
                            ViolationKind.PREMATURE_RESEND_TIMEOUT,
                            stepIndex,
                            conn.publisher,
                            conn.connectionId,
                            proximate,
                            "unexpected " + observed.formatShort(),
                            "Resend holder for block " + proximate + " timed out at live tip "
                                    + highestCompletedTip + " after starting resend at tip "
                                    + attempt.tipAtStart() + " (policy allowance MaxFutureBlocksBeforeStalled="
                                    + stallK + ")"));
                }
            }
        } else if (eos.status() == Code.BAD_BLOCK_PROOF) {
            final Long actualSupplier = latestSupplierByBlock.get(proximate);
            if (actualSupplier != null && actualSupplier != conn.connectionId) {
                violations.add(new ContractViolation(
                        ViolationKind.WRONG_SUPPLIER_TERMINATED,
                        stepIndex,
                        conn.publisher,
                        conn.connectionId,
                        proximate,
                        "unexpected " + observed.formatShort(),
                        "EndOfStream(BAD_BLOCK_PROOF) for block " + proximate + " terminated conn "
                                + conn.connectionId + " (" + conn.publisher
                                + "), but the latest supplier of block " + proximate + " was conn "
                                + actualSupplier));
            }
        }
    }

    /// Evaluates end-of-trace settlement obligations after test executors have drained.
    ReplayReport finish(final boolean checkCoveringAck, final boolean checkUnsettledSkips) {
        return finish(Set.of(), Set.of(), checkCoveringAck, checkUnsettledSkips);
    }

    /// Evaluates end-of-trace settlement obligations, explicitly verifying named publishers
    /// expected to stay clean and receive a covering ACK (so an unexpected `EndOfStream(ERROR)`
    /// cannot silently exempt a connection from covering-ACK checks).
    ///
    /// @param expectedCleanPublishers publishers expected to keep all connections open (no
    ///        `EndOfStream`, no disconnect) and receive a covering ACK for `contiguousVerifiedStoredTip`
    /// @param expectedSettledPublishers publishers expected to have an open latest connection that
    ///        received a covering ACK for `contiguousVerifiedStoredTip` (allows earlier stall reconnects)
    /// @param checkCoveringAck whether to also enforce covering ACKs on all other open participating
    ///        connections
    /// @param checkUnsettledSkips whether to enforce that open connections have no unsettled skips
    ReplayReport finish(
            final Set<String> expectedCleanPublishers,
            final Set<String> expectedSettledPublishers,
            final boolean checkCoveringAck,
            final boolean checkUnsettledSkips) {
        final int finalStep = executedSteps.size();
        final long contiguousVerifiedStoredTip = computeContiguousVerifiedStoredTip();

        // 1. Explicitly check every publisher expected to remain clean and connected.
        for (final String pub : expectedCleanPublishers) {
            final List<ConnectionRecord> pubConns = connections.values().stream()
                    .filter(c -> pub.equals(c.publisher))
                    .toList();
            if (pubConns.isEmpty()) {
                violations.add(new ContractViolation(
                        ViolationKind.MISSING_REQUIRED_ACK,
                        finalStep,
                        pub,
                        -1L,
                        contiguousVerifiedStoredTip,
                        "missing connection and BlockAcknowledgement(>=" + contiguousVerifiedStoredTip + ")",
                        "Expected clean publisher " + pub + " never connected"));
                continue;
            }
            for (final ConnectionRecord conn : pubConns) {
                if (conn.endedWithEndOfStream) {
                    violations.add(new ContractViolation(
                            ViolationKind.UNEXPECTED_STREAM_TERMINATION,
                            finalStep,
                            pub,
                            conn.connectionId,
                            contiguousVerifiedStoredTip,
                            "unexpected EndOfStream(" + conn.endOfStreamCode + ") on clean publisher",
                            "Expected clean publisher " + pub + " (conn=" + conn.connectionId
                                    + ") to remain open, but it received EndOfStream(" + conn.endOfStreamCode + ")"));
                } else if (conn.clientDisconnected) {
                    violations.add(new ContractViolation(
                            ViolationKind.UNEXPECTED_STREAM_TERMINATION,
                            finalStep,
                            pub,
                            conn.connectionId,
                            contiguousVerifiedStoredTip,
                            "unexpected disconnect on clean publisher",
                            "Expected clean publisher " + pub + " (conn=" + conn.connectionId + ") to remain open"));
                }
                if (contiguousVerifiedStoredTip > baseBlock && conn.highestAckObserved < contiguousVerifiedStoredTip) {
                    violations.add(new ContractViolation(
                            ViolationKind.MISSING_REQUIRED_ACK,
                            finalStep,
                            pub,
                            conn.connectionId,
                            contiguousVerifiedStoredTip,
                            "missing BlockAcknowledgement(>=" + contiguousVerifiedStoredTip + ")",
                            "Expected clean publisher " + pub + " (conn=" + conn.connectionId
                                    + ") only observed ACK through " + conn.highestAckObserved
                                    + ", expected covering ACK >= " + contiguousVerifiedStoredTip
                                    + " for contiguous verified+stored prefix"));
                }
            }
        }

        // 2. Check publishers expected to be settled on their latest connection (e.g. after stall+reconnect).
        for (final String pub : expectedSettledPublishers) {
            final List<ConnectionRecord> pubConns = connections.values().stream()
                    .filter(c -> pub.equals(c.publisher))
                    .toList();
            final ConnectionRecord latest = pubConns.isEmpty() ? null : pubConns.getLast();
            if (latest == null || !latest.isHealthyConnected()) {
                violations.add(new ContractViolation(
                        ViolationKind.MISSING_REQUIRED_ACK,
                        finalStep,
                        pub,
                        latest == null ? -1L : latest.connectionId,
                        contiguousVerifiedStoredTip,
                        "missing open connection with BlockAcknowledgement(>=" + contiguousVerifiedStoredTip + ")",
                        "Expected settled publisher " + pub + " to have an open latest connection"));
            } else if (contiguousVerifiedStoredTip > baseBlock
                    && latest.highestAckObserved < contiguousVerifiedStoredTip) {
                violations.add(new ContractViolation(
                        ViolationKind.MISSING_REQUIRED_ACK,
                        finalStep,
                        pub,
                        latest.connectionId,
                        contiguousVerifiedStoredTip,
                        "missing BlockAcknowledgement(>=" + contiguousVerifiedStoredTip + ")",
                        "Settled publisher " + pub + " (conn=" + latest.connectionId
                                + ") only observed ACK through " + latest.highestAckObserved
                                + ", expected covering ACK >= " + contiguousVerifiedStoredTip));
            }
        }

        // 3. Check any remaining healthy connected participating connections.
        if (checkCoveringAck && contiguousVerifiedStoredTip > baseBlock) {
            for (final ConnectionRecord conn : connections.values()) {
                if (expectedCleanPublishers.contains(conn.publisher)
                        || expectedSettledPublishers.contains(conn.publisher)) {
                    continue;
                }
                if (conn.isHealthyConnected()
                        && (!conn.completedBlocks.isEmpty() || !conn.offeredHeaders.isEmpty() || conn.sawSkip)) {
                    if (conn.highestAckObserved < contiguousVerifiedStoredTip) {
                        violations.add(new ContractViolation(
                                ViolationKind.MISSING_REQUIRED_ACK,
                                finalStep,
                                conn.publisher,
                                conn.connectionId,
                                contiguousVerifiedStoredTip,
                                "missing BlockAcknowledgement(>=" + contiguousVerifiedStoredTip + ")",
                                "Healthy connected publisher " + conn.publisher + " (conn=" + conn.connectionId
                                        + ") only observed ACK through " + conn.highestAckObserved
                                        + ", expected covering ACK >= " + contiguousVerifiedStoredTip
                                        + " for contiguous verified+stored prefix"));
                    }
                }
            }
        }

        if (checkUnsettledSkips) {
            for (final ConnectionRecord conn : connections.values()) {
                if (conn.isHealthyConnected() && !conn.unsettledSkips.isEmpty()) {
                    for (final Map.Entry<Long, Integer> entry : conn.unsettledSkips.entrySet()) {
                        final long skippedBlock = entry.getKey();
                        final int skipStep = entry.getValue();
                        violations.add(new ContractViolation(
                                ViolationKind.UNSETTLED_SKIP,
                                finalStep,
                                conn.publisher,
                                conn.connectionId,
                                skippedBlock,
                                "missing covering BlockAcknowledgement(>=" + skippedBlock + ") or ResendBlock("
                                        + skippedBlock + ")",
                                "Healthy connected publisher " + conn.publisher + " (conn=" + conn.connectionId
                                        + ") received SkipBlock(" + skippedBlock + ") at step #" + skipStep
                                        + " and never received a covering ACK or ResendBlock(" + skippedBlock + ")"));
                    }
                }
            }
        }

        final Map<Long, String> summaries = new LinkedHashMap<>();
        boolean reachedSkip = false;
        boolean reachedResend = false;
        for (final ConnectionRecord conn : connections.values()) {
            reachedSkip |= conn.sawSkip;
            reachedResend |= conn.sawResend;
            final List<String> formatted =
                    conn.replies.stream().map(ObservedReply::formatShort).toList();
            summaries.put(
                    conn.connectionId,
                    conn.publisher + (conn.isHealthyConnected() ? " [OPEN]" : " [CLOSED]") + " -> " + formatted);
        }

        return new ReplayReport(
                metadata,
                List.copyOf(executedSteps),
                Collections.unmodifiableSet(new TreeSet<>(verifiedBlocks)),
                Collections.unmodifiableSet(new TreeSet<>(storedBlocks)),
                List.copyOf(completionOrder),
                List.copyOf(observedForwards),
                Collections.unmodifiableMap(summaries),
                reachedSkip,
                reachedResend,
                Collections.unmodifiableMap(new LinkedHashMap<>(latestSupplierByBlock)),
                List.copyOf(violations));
    }

    private long computeContiguousVerifiedStoredTip() {
        long tip = baseBlock;
        while (verifiedBlocks.contains(tip + 1) && storedBlocks.contains(tip + 1)) {
            tip++;
        }
        return tip;
    }

    private static long extractBlockNumber(final PublishStreamResponse reply) {
        return switch (reply.response().kind()) {
            case ACKNOWLEDGEMENT ->
                Objects.requireNonNull(reply.acknowledgement()).blockNumber();
            case SKIP_BLOCK -> Objects.requireNonNull(reply.skipBlock()).blockNumber();
            case RESEND_BLOCK -> Objects.requireNonNull(reply.resendBlock()).blockNumber();
            case NODE_BEHIND_PUBLISHER ->
                Objects.requireNonNull(reply.nodeBehindPublisher()).blockNumber();
            case END_STREAM -> Objects.requireNonNull(reply.endStream()).proximateBlockNumber();
            default -> -1L;
        };
    }
}
