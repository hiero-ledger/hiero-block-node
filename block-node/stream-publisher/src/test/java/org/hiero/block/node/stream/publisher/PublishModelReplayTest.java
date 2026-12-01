// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.PublishStreamResponse.BlockAcknowledgement;
import org.hiero.block.api.PublishStreamResponse.EndOfStream;
import org.hiero.block.api.PublishStreamResponse.EndOfStream.Code;
import org.hiero.block.api.PublishStreamResponse.ResendBlock;
import org.hiero.block.api.PublishStreamResponse.SkipBlock;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ForwardedEvent;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ReplayReport;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ViolationKind;
import org.hiero.block.node.stream.publisher.PublishItfTrace.Step;
import org.hiero.block.node.stream.publisher.PublishItfTrace.TraceMetadata;
import org.hiero.block.node.stream.publisher.PublishModelReplayHarness.GatedBlockMessagingFacility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/// Pilot JUnit 5 replay suite for the `publishBlockStream` Quint model
/// (issue `hiero-ledger/hiero-block-node#4156`).
///
/// This suite runs completely offline without Quint by loading committed ITF JSON traces under
/// `src/test/resources/publish-model/traces/` and replaying them through the real
/// [LiveStreamPublisherManager] and [PublisherHandler]s against the independent
/// [PublishContractChecker].
///
/// When `-DpublishModel.traceDir=<dir>` is provided (for example from `formal-model/run-pilot.sh`
/// or CI), freshly generated Quint traces and their per-file `manifest.json` are also replayed
/// and verified for their named witness outcomes.
@DisplayName("Publish protocol Quint model replay pilot (#4156)")
class PublishModelReplayTest {

    private static final Map<String, TraceMetadata> MANIFEST = PublishItfTrace.loadManifestFromClasspath();

    private static PublishItfTrace loadTrace(final String fileName) {
        final TraceMetadata meta = MANIFEST.get(fileName);
        assertThat(meta).as("manifest entry must exist for trace %s", fileName).isNotNull();
        return PublishItfTrace.loadFromClasspath(fileName, meta);
    }

    private static List<ForwardedEvent> expectedForwardEvents(final PublishItfTrace trace) {
        return trace.steps().stream()
                .filter(s -> "actForward".equals(s.action()))
                .map(s -> new ForwardedEvent(s.index(), s.blockNumber()))
                .toList();
    }

    private static PublishStreamResponse ackResponse(final long blockNumber) {
        return PublishStreamResponse.newBuilder()
                .acknowledgement(BlockAcknowledgement.newBuilder()
                        .blockNumber(blockNumber)
                        .build())
                .build();
    }

    private static PublishStreamResponse skipResponse(final long blockNumber) {
        return PublishStreamResponse.newBuilder()
                .skipBlock(SkipBlock.newBuilder().blockNumber(blockNumber).build())
                .build();
    }

    private static PublishStreamResponse resendResponse(final long blockNumber) {
        return PublishStreamResponse.newBuilder()
                .resendBlock(ResendBlock.newBuilder().blockNumber(blockNumber).build())
                .build();
    }

    private static PublishStreamResponse endOfStreamResponse(final Code code, final long block, final long proximate) {
        return PublishStreamResponse.newBuilder()
                .endStream(EndOfStream.newBuilder()
                        .status(code)
                        .blockNumber(block)
                        .proximateBlockNumber(proximate)
                        .build())
                .build();
    }

    // =========================================================================
    // 1. Independent Contract Checker Positive & Negative Self-Tests
    // =========================================================================

    @Nested
    @DisplayName("Independent contract checker self-tests")
    class ContractCheckerSelfTests {

        @Test
        @DisplayName("accepts a clean recording where covering ACK follows verification and storage")
        void acceptsCleanRecordingWithCoveringAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-clean", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(9L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).as(report.formatReport()).isTrue();
        }

        @Test
        @DisplayName("rejects an early ACK emitted before block 9 is stored")
        void rejectsSyntheticEarlyAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-early-ack", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordHeaderOffered(0L, 10L, true);
            checker.recordBlockCompleted(0L, 10L);
            checker.recordVerified(9L);
            checker.recordVerified(10L);
            // Block 10 stored, block 9 NOT stored.
            checker.recordStored(10L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(10L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.EARLY_ACK))
                    .as(report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("BlockAcknowledgement(10)");
        }

        @Test
        @DisplayName("rejects a recording with the required covering ACK removed")
        void rejectsRecordingWithRequiredAckRemoved() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-missing-ack", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            // Required BlockAcknowledgement(9) omitted.

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.MISSING_REQUIRED_ACK))
                    .as(report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply())
                    .contains("missing BlockAcknowledgement(>=9)");
        }

        @Test
        @DisplayName("rejects EndOfStream(ERROR) replacing the final required covering ACK on a clean publisher")
        void rejectsErrorTerminationReplacingRequiredCoveringAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-eos-replaces-ack", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            // Error termination in place of the required covering BlockAcknowledgement(9).
            checker.inspectReplies(1, 0L, List.of(endOfStreamResponse(Code.ERROR, 8L, 9L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.UNEXPECTED_STREAM_TERMINATION))
                    .as(report.formatReport())
                    .isTrue();
            assertThat(report.hasViolation(ViolationKind.MISSING_REQUIRED_ACK))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects a ResendBlock for an already-acknowledged block")
        void rejectsResendOfAlreadyAcknowledgedBlock() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-resend-acked", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(9L)));
            checker.inspectReplies(2, 0L, List.of(resendResponse(9L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.RESEND_OF_ACKNOWLEDGED_BLOCK))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects an unsettled SkipBlock on a healthy connected publisher")
        void rejectsUnsettledSkipOnHealthyConnection() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-unsettled-skip", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubB");
            checker.recordHeaderOffered(0L, 9L, false);
            checker.inspectReplies(1, 0L, List.of(skipResponse(9L)));

            final ReplayReport report = checker.finish(Set.of("pubB"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.UNSETTLED_SKIP))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects any reply emitted after EndOfStream on the same connection")
        void rejectsResponseAfterEndOfStream() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-after-eos", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.inspectReplies(1, 0L, List.of(endOfStreamResponse(Code.BAD_BLOCK_PROOF, 8L, 9L)));
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(2, 0L, List.of(ackResponse(9L)));

            final ReplayReport report = checker.finish(false, false);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.RESPONSE_AFTER_END_OF_STREAM))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects a non-monotonic ACK on the same stream")
        void rejectsNonMonotonicAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-non-mono", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordVerified(9L);
            checker.recordVerified(10L);
            checker.recordStored(9L);
            checker.recordStored(10L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(10L), ackResponse(9L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.NON_MONOTONIC_ACK))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects SkipBlock for an older header (9) after offering a newer header (10)")
        void rejectsSkipForOlderHeader() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-skip-older-header", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordHeaderOffered(0L, 10L, true);
            // SkipBlock(9) does not match most recently offered header 10.
            checker.inspectReplies(3, 0L, List.of(skipResponse(9L)));
            checker.recordVerified(9L);
            checker.recordVerified(10L);
            checker.recordStored(9L);
            checker.recordStored(10L);
            checker.inspectReplies(4, 0L, List.of(ackResponse(10L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.violations()).as(report.formatReport()).anySatisfy(v -> {
                assertThat(v.kind()).isEqualTo(ViolationKind.SKIP_BLOCK_MISMATCH);
                assertThat(v.stepIndex()).isEqualTo(3);
                assertThat(v.blockNumber()).isEqualTo(9L);
            });
        }

        @Test
        @DisplayName("accepts SkipBlock matching the most recently offered header (10) followed by covering ACK")
        void acceptsSkipForMostRecentHeaderFollowedByCoveringAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-skip-latest-header", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordHeaderOffered(0L, 10L, false);
            checker.inspectReplies(2, 0L, List.of(skipResponse(10L)));
            checker.recordVerified(9L);
            checker.recordVerified(10L);
            checker.recordStored(9L);
            checker.recordStored(10L);
            checker.inspectReplies(3, 0L, List.of(ackResponse(10L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).isTrue();
        }

        @Test
        @DisplayName(
                "rejects unsolicited ResendBlock(9) without a prior SkipBlock(9) and excludes it from skip settlement")
        void rejectsUnsolicitedResendWithoutPriorSkip() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-unsolicited-resend", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            // No publisher was told to skip 9, yet pubA receives ResendBlock(9).
            checker.inspectReplies(2, 0L, List.of(resendResponse(9L)));
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(3, 0L, List.of(ackResponse(9L)));

            final ReplayReport report = checker.finish(Set.of("pubA"), Set.of(), true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.reachedResend())
                    .as("unsolicited resend must be excluded from successful skip-settlement evidence")
                    .isFalse();
            assertThat(report.violations()).as(report.formatReport()).anySatisfy(v -> {
                assertThat(v.kind()).isEqualTo(ViolationKind.UNSOLICITED_RESEND);
                assertThat(v.stepIndex()).isEqualTo(2);
                assertThat(v.blockNumber()).isEqualTo(9L);
            });
        }

        @Test
        @DisplayName("accepts ResendBlock(9) following a prior SkipBlock(9) before acknowledgement")
        void acceptsResendFollowingPriorSkipBeforeAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-skip-then-resend", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubB");
            checker.recordHeaderOffered(0L, 9L, false);
            checker.inspectReplies(1, 0L, List.of(skipResponse(9L)));
            checker.inspectReplies(2, 0L, List.of(resendResponse(9L)));
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(3, 0L, List.of(ackResponse(9L)));

            final ReplayReport report = checker.finish(Set.of("pubB"), Set.of(), true, true);
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).isTrue();
            assertThat(report.reachedResend()).isTrue();
        }
    }

    // =========================================================================
    // 1b. Deterministic Forwarder Gate Tests Across Same-Number Retries
    // =========================================================================

    @Nested
    @DisplayName("Forwarder gate same-number retry isolation tests")
    class ForwarderGateTests {

        @Test
        @DisplayName("parked batch from an abandoned attempt cannot forward or consume a same-number retry's permit")
        void parkedFirstAttemptCannotForwardOrConsumeRetryPermitForSameBlockNumber() throws InterruptedException {
            for (int iteration = 0; iteration < 20; iteration++) {
                final GatedBlockMessagingFacility gate = new GatedBlockMessagingFacility();
                final Bytes stalePayload = Bytes.wrap("stale-attempt-1-iter-" + iteration);
                final Bytes retryPayload = Bytes.wrap("retry-attempt-2-iter-" + iteration);
                final BlockItems staleBatch = new BlockItems(
                        List.of(BlockItemUnparsed.newBuilder()
                                .blockHeader(stalePayload)
                                .build()),
                        9L,
                        true,
                        true);
                final BlockItems retryBatch = new BlockItems(
                        List.of(BlockItemUnparsed.newBuilder()
                                .blockHeader(retryPayload)
                                .build()),
                        9L,
                        true,
                        true);

                final Thread staleWorker = new Thread(() -> gate.sendBlockItems(staleBatch), "stale-worker");
                staleWorker.start();
                assertThat(gate.awaitParkedSenders(1, 3_000L))
                        .as("stale worker must park inside gate before abandon (iter %d)", iteration)
                        .isTrue();

                // Abandon attempt 1 while staleWorker is parked on block 9.
                gate.abandonParkedAttempts();

                // Immediately open a permit for retry attempt 2 on the SAME block number (9).
                final Thread retryWorker = new Thread(() -> gate.sendBlockItems(retryBatch), "retry-worker");
                final boolean forwarded = gate.permitAndAwaitBlockEnd(9L, retryWorker::start);

                staleWorker.join(3_000L);
                retryWorker.join(3_000L);
                gate.releaseForShutdown();

                assertThat(staleWorker.isAlive()).isFalse();
                assertThat(retryWorker.isAlive()).isFalse();
                assertThat(forwarded)
                        .as("retry attempt 2 must complete using its own permit (iter %d)", iteration)
                        .isTrue();
                assertThat(gate.getSentBlockItems())
                        .as("only retry attempt 2's batch may cross the messaging boundary (iter %d)", iteration)
                        .hasSize(1);
                assertThat(gate.getSentBlockItems()
                                .getFirst()
                                .blockItems()
                                .getFirst()
                                .blockHeader())
                        .isEqualTo(retryPayload);
            }
        }
    }

    // =========================================================================
    // 2. Clean & Multi-Publisher Replay Scenarios (Acceptance Criteria 1 & 2)
    // =========================================================================

    @Nested
    @DisplayName("Clean and multi-publisher model-generated trace replays")
    class CleanAndMultiPublisherReplayTests {

        @Test
        @DisplayName("clean single-publisher Quint trace receives covering ACK after verify + store + drain")
        void cleanSinglePublisherReceivesCoveringAck() {
            final PublishItfTrace trace = loadTrace("clean_1pub.itf.json");
            assertThat(trace.metaStatus()).isEqualTo("violation");

            final ReplayReport report = PublishModelReplayHarness.replayClean(trace, List.of("pubA"));
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.storedBlocks()).contains(9L, 10L);
            assertThat(report.verifiedBlocks()).contains(9L, 10L);
            assertThat(report.observedForwards()).isEqualTo(expectedForwardEvents(trace));
        }

        @Test
        @DisplayName("two-publisher Quint trace reaches SkipBlock and settles with covering ACK")
        void twoPublisherSkipAndAckSettle() {
            final PublishItfTrace trace = loadTrace("clean_2pub_skip_settle.itf.json");
            assertThat(trace.metaStatus()).isEqualTo("violation");

            final ReplayReport report = PublishModelReplayHarness.replayClean(trace, List.of("pubA", "pubB"));
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip())
                    .as("scenario must actually reach SkipBlock: %s", report.formatReport())
                    .isTrue();
            assertThat(report.storedBlocks()).contains(9L, 10L);
            assertThat(report.observedForwards()).isEqualTo(expectedForwardEvents(trace));
        }

        @Test
        @DisplayName("two-publisher Quint trace genuinely finishes block 10 before block 9 and settles cleanly")
        void twoPublisherBlock10FinishesBeforeBlock9Settled() {
            final PublishItfTrace trace = loadTrace("clean_2pub_split_suppliers.itf.json");
            assertThat(trace.metaStatus()).isEqualTo("violation");

            final ReplayReport report = PublishModelReplayHarness.replayClean(trace, List.of("pubA", "pubB"));
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).as(report.formatReport()).isTrue();
            assertThat(report.latestSuppliers().get(9L))
                    .as("blocks 9 and 10 must be supplied by distinct publishers")
                    .isNotEqualTo(report.latestSuppliers().get(10L));
            assertThat(report.completionOrder().indexOf(10L))
                    .as("block 10 must actually finish before block 9: completions=%s", report.completionOrder())
                    .isGreaterThanOrEqualTo(0)
                    .isLessThan(report.completionOrder().indexOf(9L));
            assertThat(report.observedForwards()).isEqualTo(expectedForwardEvents(trace));
        }

        @Test
        @DisplayName("two-publisher Quint trace reaches SkipBlock -> stall -> ResendBlock and settles cleanly")
        void twoPublisherSkipStallResendAndSettle() {
            final PublishItfTrace trace = loadTrace("clean_2pub_skip_resend_settle.itf.json");
            assertThat(trace.metaStatus()).isEqualTo("violation");

            final ReplayReport report = PublishModelReplayHarness.replaySettled(trace, List.of("pubA", "pubB"));
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).as(report.formatReport()).isTrue();
            assertThat(report.reachedResend()).as(report.formatReport()).isTrue();
            assertThat(report.storedBlocks()).contains(9L, 10L, 11L, 12L, 13L, 14L);
            assertThat(report.observedForwards()).isEqualTo(expectedForwardEvents(trace));
        }

        @ParameterizedTest(name = "winner of block 9 = {0}, winner of block 10 = {1}")
        @CsvSource({"pubA, pubB", "pubB, pubA"})
        @DisplayName("blocks 9 and 10 design-doc race allows either publisher to win and settles cleanly")
        void designDocBlocks9And10EitherPublisherMayWin(final String winner9, final String winner10) {
            final PublishItfTrace trace = new PublishItfTrace(
                    TraceMetadata.handwritten("blocks-9-10-" + winner9 + "-vs-" + winner10, 8L, 10L, 3),
                    List.of(
                            Step.sendHeader(1, winner9, 9L),
                            Step.sendHeader(2, winner10, 9L), // gets SkipBlock(9)
                            Step.sendHeader(3, winner10, 10L),
                            Step.sendEnd(4, winner10, 10L), // 10 completes before 9 finishes
                            Step.sendEnd(5, winner9, 9L),
                            Step.forward(6, 9L),
                            Step.forward(7, 10L),
                            Step.verifyOk(8, 9L),
                            Step.verifyOk(9, 10L),
                            Step.persistOk(10, 9L),
                            Step.persistOk(11, 10L)));

            final ReplayReport report = PublishModelReplayHarness.replayClean(trace, List.of("pubA", "pubB"));
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).as(report.formatReport()).isTrue();
            assertThat(report.latestSuppliers().get(9L))
                    .isNotEqualTo(report.latestSuppliers().get(10L));
            assertThat(report.completionOrder().indexOf(10L))
                    .isLessThan(report.completionOrder().indexOf(9L));
            assertThat(report.observedForwards()).isEqualTo(expectedForwardEvents(trace));
        }
    }

    // =========================================================================
    // 3. Optional External Trace Directory Replay (used by run-pilot.sh & CI)
    // =========================================================================

    @Nested
    @DisplayName("Optional live-generated Quint trace directory replay")
    class ExternalTraceDirectoryReplayTests {

        @Test
        @DisplayName("replays freshly generated traces from -DpublishModel.traceDir and asserts named outcomes")
        void replaysExternalCleanTracesIfConfigured() {
            final String dirProp = System.getProperty("publishModel.traceDir");
            if (dirProp == null || dirProp.isBlank()) {
                return;
            }
            final Path dir = Path.of(dirProp);
            assertThat(dir).isDirectory();
            final Path manifestPath = dir.resolve("manifest.json");
            assertThat(manifestPath)
                    .as("run-pilot.sh must write per-file metadata to %s", manifestPath)
                    .isRegularFile();

            final Map<String, TraceMetadata> manifest = PublishItfTrace.loadManifestFromPath(manifestPath);
            assertThat(manifest)
                    .as("manifest in %s must contain generated traces", manifestPath)
                    .isNotEmpty();

            for (final Map.Entry<String, TraceMetadata> entry : manifest.entrySet()) {
                final String fileName = entry.getKey();
                final TraceMetadata meta = entry.getValue();
                final PublishItfTrace trace = PublishItfTrace.loadFromPath(dir.resolve(fileName), meta);

                // Witness properties are negated invariants: `#meta.status` MUST be `"violation"`,
                // never `"ok"` (which would indicate search exhaustion without reaching the outcome).
                assertThat(trace.metaStatus())
                        .as(
                                "Generated trace %s (seed=%s) must reach witness status=violation, not search exhaustion",
                                fileName, meta.seed())
                        .isEqualTo("violation");
                assertThat(trace.steps())
                        .as("Generated trace %s must have non-empty steps", fileName)
                        .isNotEmpty();

                final List<String> pubs =
                        "clean_1pub".equals(meta.category()) ? List.of("pubA") : List.of("pubA", "pubB");
                final ReplayReport report = PublishModelReplayHarness.replayClean(trace, pubs);
                assertThat(report.passed()).as(report.formatReport()).isTrue();
                assertThat(report.observedForwards())
                        .as("Gated forward order must match trace for %s:\n%s", fileName, report.formatReport())
                        .isEqualTo(expectedForwardEvents(trace));

                // Assert the named outcome for every generated trace category.
                switch (meta.category()) {
                    case "clean_1pub" ->
                        assertThat(report.storedBlocks())
                                .as(report.formatReport())
                                .contains(9L, 10L);
                    case "clean_2pub_skip_settle" -> {
                        assertThat(report.reachedSkip())
                                .as(report.formatReport())
                                .isTrue();
                        assertThat(report.storedBlocks())
                                .as(report.formatReport())
                                .contains(9L, 10L);
                    }
                    case "clean_2pub_block10_before_9" -> {
                        assertThat(report.reachedSkip())
                                .as(report.formatReport())
                                .isTrue();
                        assertThat(report.storedBlocks())
                                .as(report.formatReport())
                                .contains(9L, 10L);
                        assertThat(report.latestSuppliers().get(9L))
                                .as(report.formatReport())
                                .isNotEqualTo(report.latestSuppliers().get(10L));
                        assertThat(report.completionOrder().indexOf(10L))
                                .as("block 10 must finish before block 9 in %s:\n%s", fileName, report.formatReport())
                                .isGreaterThanOrEqualTo(0)
                                .isLessThan(report.completionOrder().indexOf(9L));
                    }
                    default -> throw new IllegalArgumentException("Unexpected trace category: " + meta.category());
                }
            }
        }
    }
}
