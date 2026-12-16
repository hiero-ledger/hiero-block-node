// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.app.fixtures.TestConfigurationBuilder;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.app.fixtures.async.BlockingExecutor;
import org.hiero.block.node.app.fixtures.blocks.TestBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.block.verification.BadBlockDumper;
import org.hiero.block.node.block.verification.VerificationConfig;
import org.hiero.block.node.block.verification.VerificationDataProvider;
import org.hiero.block.node.block.verification.VerificationOutbox;
import org.hiero.block.node.block.verification.metrics.MetricsHolder;
import org.hiero.block.node.block.verification.session.BlockVerificationSession.SessionKey;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// Tests for the [BlockSessionHandler] together with the [ActiveSessionsBuffer] it
/// admits sessions to.
/// Sessions run on a [BlockingExecutor] and therefore never progress on their own:
/// a session ends only when it is cancelled, or when a test runs its queued task, and a
/// cancellation reports synchronously through the [TestBlockMessagingFacility] behind
/// the outbox. Every test runs at the limit of 7, the smallest the configuration
/// accepts.
@DisplayName("Block Session Handler Tests")
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class BlockSessionHandlerTest {
    /// The limit of every test, the smallest the configuration accepts.
    private static final int BUFFER_SIZE = 7;
    /// The executor the sessions are submitted to; it runs them only when a test says so,
    /// and most tests never do.
    private BlockingExecutor executor;
    /// The queue holding the tasks of the started sessions, in the order they were
    /// started, so a test can run the task of one session.
    private LinkedBlockingQueue<Runnable> sessionTasks;
    /// Captures the notifications the sessions send.
    private TestBlockMessagingFacility blockMessaging;
    /// The metrics of the handler under test.
    private MetricsHolder metrics;
    /// The buffer of the handler under test, set when the handler is built.
    private ActiveSessionsBuffer activeSessions;
    /// The context the verification data provider is built from.
    private BlockNodeContext context;
    /// The verification data provider handed to the handler under test.
    private VerificationDataProvider verificationDataProvider;
    /// The last verified block handed to the handler under test.
    private AtomicLong lastVerifiedBlock;
    /// The number of connected publishers handed to the buffer under test, 0 unless a
    /// test sets it.
    private AtomicInteger activePublishers;
    /// The recently verified blocks handed to the handler under test.
    private ConcurrentLinkedDeque<Long> recentlyVerifiedBlocks;

    /// Setup before each test.
    @BeforeEach
    void setUp() {
        blockMessaging = new TestBlockMessagingFacility();
        context = new BlockNodeContext(null, null, null, null, null, null, null, null, null);
        metrics = MetricsHolder.create(TestUtils.createMetrics());
        verificationDataProvider = new VerificationDataProvider(context);
        lastVerifiedBlock = new AtomicLong(-1L);
        activePublishers = new AtomicInteger(0);
        recentlyVerifiedBlocks = new ConcurrentLinkedDeque<>();
        sessionTasks = new LinkedBlockingQueue<>();
        executor = new BlockingExecutor(sessionTasks);
    }

    /// This test aims to assert that when the session handler expects to start a new block on the publisher
    /// source, but the publisher supplies [BlockItems] that do not flag a new block starting, the items are
    /// discarded and no session is started.
    @Test
    @DisplayName(
            "processBlockItems() ignores items, supplied by publisher, when we expect a new block, but receive items that do not flag new block starting")
    void testShouldIgnoreBlockItemsWhenNewBlockIsExpectedButWeReceiveItemsThatDoNotStartABlock() {
        final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
        // First, generate a block.
        final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0L);
        // Now, send the block to the handler, which is in a state that it is expecting the start of a new block,
        // but modify the BlockItems record to mark this as not a start of new block, even if we have a full complete
        // block
        toTest.processBlockItems(
                new BlockItems(block.blockUnparsed().blockItems(), block.number(), false, true), BlockSource.PUBLISHER);
        // Assert no session started
        assertThat(executor.wasAnyTaskSubmitted()).isFalse();
        // Now, send the block to the handler, which is in a state that it is expecting the start of a new block,
        // but this time mark the BlockItems record as a start of new block
        toTest.processBlockItems(block.asBlockItems(), BlockSource.PUBLISHER);
        // Assert a session started
        assertThat(executor.wasAnyTaskSubmitted()).isTrue();
    }

    /// This test aims to assert that a whole block from a source that supplies
    /// whole blocks gets a session of its own.
    @ParameterizedTest
    @EnumSource(
            value = BlockSource.class,
            names = {"BACKFILL", "CLOUD_STORAGE"})
    @DisplayName("processBlockItems() starts a session for a whole block from a supported source")
    void testStartsASessionForAWholeBlockFromASupportedSource(final BlockSource source) {
        final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
        toTest.processBlockItems(TestBlockBuilder.generateBlockWithNumber(0L).asBlockItems(), source);
        assertThat(executor.wasAnyTaskSubmitted()).isTrue();
    }

    /// This test aims to assert that items from a source the handler does not
    /// support are discarded and no session is started. Any source added later
    /// is covered here until the handler supports it.
    @ParameterizedTest
    @EnumSource(
            value = BlockSource.class,
            mode = EnumSource.Mode.EXCLUDE,
            names = {"PUBLISHER", "BACKFILL", "CLOUD_STORAGE"})
    @DisplayName("processBlockItems() ignores items from an unsupported source")
    void testIgnoresItemsFromAnUnsupportedSource(final BlockSource source) {
        final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
        toTest.processBlockItems(TestBlockBuilder.generateBlockWithNumber(0L).asBlockItems(), source);
        assertThat(executor.wasAnyTaskSubmitted()).isFalse();
    }

    /// This test aims to assert that items without a source are discarded and no
    /// session is started.
    @Test
    @DisplayName("processBlockItems() ignores items without a source")
    void testIgnoresItemsWithoutASource() {
        final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
        toTest.processBlockItems(TestBlockBuilder.generateBlockWithNumber(0L).asBlockItems(), null);
        assertThat(executor.wasAnyTaskSubmitted()).isFalse();
    }

    /// Tests for the integration between the handler, its buffer and the production
    /// eviction policy, observed through a recording wrapper.
    @Nested
    @DisplayName("Eviction Policy Integration Tests")
    class EvictionPolicyIntegrationTests {
        /// This test aims to assert that the eviction policy is only consulted when an
        /// admission finds the buffer full: seven sessions admitted to a buffer of seven
        /// each find room and leave the policy untouched.
        @Test
        @DisplayName("processBlockItems() does not consult the policy while the buffer has room")
        void testDoesNotConsultThePolicyWhileTheBufferIsWithinItsLimit() {
            final RecordingEvictionPolicy policy = recordingProductionPolicy();
            final BlockSessionHandler toTest = newHandler(policy);
            publishRun(toTest, 2L, 8L);
            assertThat(policy.snapshots()).isEmpty();
            assertThat(gauge()).isEqualTo(7L);
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(2L, 8L));
        }

        /// This test aims to assert that when the admission of the eighth session, the
        /// backfilled block 9, finds the buffer of seven full, the policy receives
        /// exactly one snapshot carrying the high priority lane, the low priority lane
        /// without the session being admitted, no active high priority session (the
        /// publisher block was complete) and the last verified block. No block is verified
        /// yet, so no session waits for order, and the policy selects the backfilled block
        /// 8, the highest backfilled session and above every publisher block, as the first
        /// backup candidate.
        @Test
        @DisplayName("processBlockItems() hands the policy a snapshot of both lanes")
        void testConsultsThePolicyWithASnapshotOfBothLanesWhenTheBufferIsFull() {
            final RecordingEvictionPolicy policy = recordingProductionPolicy();
            final BlockSessionHandler toTest = newHandler(policy);
            publish(toTest, TestBlockBuilder.generateBlockWithNumber(2L));
            backfillRun(toTest, 3L, 9L);
            assertThat(policy.snapshots()).hasSize(1);
            final ActiveSessionsSnapshot snapshot = policy.snapshots().getFirst();
            assertThat(snapshot.highPrioritySessions()).containsExactly(key(2L, 0L));
            assertThat(snapshot.lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(3L, 8L));
            assertThat(snapshot.activeHighPrioritySession()).isNull();
            assertThat(snapshot.lastVerifiedBlock()).isEqualTo(-1L);
            assertThat(policy.selections()).containsExactly(key(8L, 6L));
        }

        /// This test aims to assert that the session the policy selects is removed from its
        /// lane, cancelled, reported once through messaging as a cancellation of a complete
        /// block, counted in the evictions counter of its lane, and that the gauge reflects
        /// the combined count afterwards: with the last verified block 0 and block 1
        /// missing, every session is stuck, and the complete publisher block 20 is the
        /// highest, above the backfilled blocks 2 to 8.
        @Test
        @DisplayName("processBlockItems() evicts what the policy selects")
        void testRemovesCancelsAndReportsTheSelectedSession() {
            lastVerifiedBlock.set(0L);
            final BlockSessionHandler toTest = newHandler(recordingProductionPolicy());
            publish(toTest, TestBlockBuilder.generateBlockWithNumber(20L));
            backfillRun(toTest, 2L, 8L);
            assertThat(highPriorityKeys()).isEmpty();
            assertThat(lowPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(2L, 8L));
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(20L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledPublisherBlock);
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority()).isEqualTo(1L);
            assertThat(evictedLowPriority()).isEqualTo(0L);
        }

        /// This test aims to assert that a session cancelled by supersession in the
        /// same call is cleared under the eviction lock before the policy is consulted,
        /// so clearing it makes room and no eviction takes place: the complete publisher
        /// blocks 10 to 15 and the block 30 the publisher is streaming fill the buffer, the
        /// header of block 31 supersedes 30, and when the admission of 31 finds the buffer
        /// full, 30 is cleared first.
        @Test
        @DisplayName("processBlockItems() clears completed sessions before evicting")
        void testClearsCompletedSessionsBeforeConsultingThePolicy() {
            final RecordingEvictionPolicy policy = recordingProductionPolicy();
            final BlockSessionHandler toTest = newHandler(policy);
            publishRun(toTest, 10L, 15L);
            final List<TestBlock> blocks = TestBlockBuilder.generateBlocksInRange(30L, 31L);
            toTest.processBlockItems(headerOnly(blocks.get(0)), BlockSource.PUBLISHER);
            toTest.processBlockItems(headerOnly(blocks.get(1)), BlockSource.PUBLISHER);
            assertThat(policy.snapshots()).isEmpty();
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(
                            FailureInfo.standard(FailureType.CANCELLED_INCOMPLETE),
                            VerificationNotification::failureInfo)
                    .returns(30L, VerificationNotification::blockNumber);
            final List<Long> kept = new ArrayList<>(blockNumbers(10L, 15L));
            kept.add(31L);
            assertThat(highPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(kept);
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority()).isEqualTo(0L);
        }
    }

    /// Tests for the handler managing the lifecycle of its sessions.
    @Nested
    @DisplayName("Session Lifecycle Tests")
    class SessionLifecycleTests {
        /// This test aims to assert that a publisher session cancelled by supersession is
        /// cleared by the admission of the block that superseded it: the handler cancels it
        /// before it admits the next block, so it is complete by then, and the admission
        /// clears it before it adds the new session. Its cancellation is reported once as an
        /// incomplete block and counted once as superseded, not as evicted, and only the
        /// session of block 3 remains, as the active publisher session.
        @Test
        @DisplayName("processBlockItems() counts a superseded session, cleared by the admission that follows")
        void testHasASupersededSessionClearedByTheAdmissionThatFollows() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            final List<TestBlock> blocks = TestBlockBuilder.generateBlocksInRange(2L, 3L);
            toTest.processBlockItems(headerOnly(blocks.get(0)), BlockSource.PUBLISHER);
            toTest.processBlockItems(headerOnly(blocks.get(1)), BlockSource.PUBLISHER);
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(
                            FailureInfo.standard(FailureType.CANCELLED_INCOMPLETE),
                            VerificationNotification::failureInfo)
                    .returns(2L, VerificationNotification::blockNumber);
            assertThat(superseded()).isEqualTo(1L);
            assertThat(evictedHighPriority()).isZero();
            assertThat(evictedLowPriority()).isZero();
            assertThat(highPriorityKeys()).containsExactly(key(3L, 1L));
            assertThat(activeSessions.activePublisherSession().sessionKey()).isEqualTo(key(3L, 1L));
            assertThat(gauge()).isEqualTo(1L);
        }

        /// This test aims to assert that a publisher session that already failed on its own
        /// is not counted as superseded when the next block starts. The first batch of
        /// block 2 carries its header and a corrupted item, but not the end of the block,
        /// and the session's stages run: the session fails to parse the item and reports
        /// `UNABLE_TO_PARSE` while it is still the active publisher session. The header of
        /// block 3 then supersedes it, but cancelling it returns false: nothing is counted
        /// as superseded, no cancellation is reported, and the session of block 3 becomes
        /// the active publisher session.
        @Test
        @DisplayName("processBlockItems() does not count a superseded session that had already failed on its own")
        void testDoesNotCountASupersededSessionThatHadAlreadyFailed() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            final List<TestBlock> blocks = TestBlockBuilder.generateBlocksInRange(2L, 3L);
            final TestBlock block2 = blocks.get(0);
            final List<BlockItemUnparsed> headerAndCorruptedItem =
                    List.of(block2.getHeaderUnparsed(), TestBlockBuilder.sampleBrokenProofUnparsed(block2.number()));
            toTest.processBlockItems(
                    new BlockItems(headerAndCorruptedItem, block2.number(), true, false), BlockSource.PUBLISHER);
            executor.executeSerially();
            toTest.processBlockItems(headerOnly(blocks.get(1)), BlockSource.PUBLISHER);
            assertThat(superseded()).isZero();
            assertThat(notifications())
                    .singleElement()
                    .returns(FailureInfo.standard(FailureType.UNABLE_TO_PARSE), VerificationNotification::failureInfo)
                    .returns(2L, VerificationNotification::blockNumber);
            assertThat(activeSessions.activePublisherSession().sessionKey()).isEqualTo(key(3L, 1L));
        }

        /// This test aims to assert that a new publisher block does not cancel the session
        /// of the previous block once that session has received its whole block, even
        /// though it is still being verified: block 2 arrives as a header batch followed
        /// by the batch ending it, then the header of block 3 arrives. No session is
        /// cancelled, nothing is reported or counted as superseded, both sessions stay in
        /// the buffer, and the session of block 3 becomes the active publisher session.
        @Test
        @DisplayName("processBlockItems() does not cancel a publisher session that received its whole block")
        void testDoesNotCancelAPublisherSessionThatReceivedItsWholeBlock() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            final List<TestBlock> blocks = TestBlockBuilder.generateBlocksInRange(2L, 3L);
            toTest.processBlockItems(headerOnly(blocks.get(0)), BlockSource.PUBLISHER);
            toTest.processBlockItems(restOfBlock(blocks.get(0)), BlockSource.PUBLISHER);
            toTest.processBlockItems(headerOnly(blocks.get(1)), BlockSource.PUBLISHER);
            assertThat(notifications()).isEmpty();
            assertThat(superseded()).isZero();
            assertThat(highPriorityKeys()).containsExactly(key(2L, 0L), key(3L, 1L));
            assertThat(activeSessions.activePublisherSession().sessionKey()).isEqualTo(key(3L, 1L));
        }

        /// This test aims to assert that a publisher batch that does not start a block and
        /// arrives after the batch that ended the previous block is disregarded: it is not
        /// added to the session of the block that already ended, which keeps exactly the
        /// two batches of its block, and no session is started for it.
        @Test
        @DisplayName("processBlockItems() disregards a publisher batch that arrives after the end of the block")
        void testDisregardsAPublisherBatchThatArrivesAfterTheEndOfTheBlock() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(2L);
            final BlockItems header = headerOnly(block);
            final BlockItems rest = restOfBlock(block);
            toTest.processBlockItems(header, BlockSource.PUBLISHER);
            final BlockVerificationSession session = activeSessions.activePublisherSession();
            toTest.processBlockItems(rest, BlockSource.PUBLISHER);
            final BlockItems stray =
                    new BlockItems(block.blockUnparsed().blockItems().subList(1, 2), block.number(), false, false);
            toTest.processBlockItems(stray, BlockSource.PUBLISHER);
            assertThat(session.getBlockItemsDeque()).containsExactly(header, rest);
            assertThat(activeSessions.activePublisherSession()).isNull();
            assertThat(highPriorityKeys()).containsExactly(key(2L, 0L));
            assertThat(notifications()).isEmpty();
        }
    }

    /// Tests for the handler driving the production policy.
    @Nested
    @DisplayName("Production Policy Tests")
    class ProductionPolicyTests {
        /// This test aims to assert that blocks backfilled in descending order are handled
        /// correctly and never take the buffer over its limit: with the last verified block
        /// 100, the blocks 130 down to 102 wait above the missing block 101, so every
        /// admission into the full buffer evicts the highest stuck session. When block 101
        /// arrives, the held sessions 102 to 108 still wait above it, so the highest, 108,
        /// is evicted before 101 is added. The buffer keeps the seven lowest blocks, 101
        /// to 107, which verify as a run; every evicted block is reported once as a
        /// cancelled complete backfilled block, highest first, and the gauge stays at the
        /// limit.
        @Test
        @DisplayName(
                "processBlockItems() keeps the lowest blocks of a descending backfilled delivery and evicts the rest highest first")
        void testKeepsTheLowestBlocksOfADescendingBackfilledDelivery() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            for (final TestBlock block :
                    TestBlockBuilder.generateBlocksInRange(101L, 130L).reversed()) {
                backfill(toTest, block);
            }
            assertThat(lowPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(101L, 107L));
            assertThat(notifications())
                    .extracting(VerificationNotification::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(108L, 130L).reversed());
            assertThat(notifications()).allSatisfy(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedLowPriority()).isEqualTo(23L);
        }

        /// This test aims to assert that the highest stuck session is evicted whatever
        /// its lane: with the last verified block 100 and block 101 missing, the publisher
        /// blocks 102 to 107 and the backfilled blocks 150 and 108 are all stuck, and the
        /// backfilled block 150 is the highest, so it is evicted when the admission of 108
        /// finds the buffer full, while the publisher sessions below it are kept.
        @Test
        @DisplayName(
                "processBlockItems() evicts the highest stuck session, here a backfilled block above the publisher blocks")
        void testEvictsTheHighestStuckSessionWhateverItsLane() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 102L, 107L);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(150L));
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(108L));
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(150L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(102L, 107L));
            assertThat(lowPriorityKeys()).containsExactly(key(108L, 7L));
        }

        /// This test aims to assert that a far-ahead high priority session is evicted
        /// rather than the backfilled sessions below it: with the last verified block 100
        /// and block 101 missing, the complete publisher block 200 is the highest stuck
        /// session, while the backfilled blocks 102 to 108 are lower and are kept, so the
        /// catch-up they carry can proceed.
        @Test
        @DisplayName(
                "processBlockItems() evicts a far-ahead high priority session rather than the backfilled sessions it waits for")
        void testEvictsAFarAheadHighPrioritySessionRatherThanTheBackfilledSessionsBelowIt() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publish(toTest, TestBlockBuilder.generateBlockWithNumber(200L));
            backfillRun(toTest, 102L, 108L);
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(200L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledPublisherBlock);
            assertThat(highPriorityKeys()).isEmpty();
            assertThat(lowPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(102L, 108L));
        }

        /// This test aims to assert that the high priority session still receiving its items
        /// is never evicted, whatever the other lane holds: the publisher streams block 150
        /// above the missing block 101 and the backfilled blocks 102 to 107 fill the buffer,
        /// so when the backfilled block 108 is admitted, the highest stuck session other
        /// than the streaming one, the backfilled 107, makes room for it, and the end of
        /// the publisher block is still accepted afterwards.
        @Test
        @DisplayName("processBlockItems() never evicts the high priority session still receiving items")
        void testNeverEvictsTheHighPrioritySessionStillReceivingItems() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            final TestBlock streamed = TestBlockBuilder.generateBlockWithNumber(150L);
            toTest.processBlockItems(headerOnly(streamed), BlockSource.PUBLISHER);
            backfillRun(toTest, 102L, 108L);
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(107L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            final List<Long> keptBackfilled = new ArrayList<>(blockNumbers(102L, 106L));
            keptBackfilled.add(108L);
            assertThat(highPriorityKeys()).containsExactly(key(150L, 0L));
            assertThat(lowPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(keptBackfilled);
            toTest.processBlockItems(restOfBlock(streamed), BlockSource.PUBLISHER);
            assertThat(notifications()).hasSize(1);
            assertThat(highPriorityKeys()).containsExactly(key(150L, 0L));
            assertThat(lowPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(keptBackfilled);
            assertThat(gauge()).isEqualTo(7L);
        }

        /// This test aims to assert that in a publisher only burst behind a missing block,
        /// every held session is stuck and the highest of them makes room for the next
        /// block: with the last verified block 100 and block 101 missing, the admission of
        /// block 109 finds the buffer full, and block 108, which has received its whole
        /// block, is evicted before 109 is added, while the lower blocks are kept.
        @Test
        @DisplayName(
                "processBlockItems() evicts the highest stuck session to admit the next block in a publisher only burst")
        void testEvictsTheHighestStuckSessionToAdmitTheNextBlockInAPublisherOnlyBurst() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 102L, 109L);
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(108L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledPublisherBlock);
            final List<Long> kept = new ArrayList<>(blockNumbers(102L, 107L));
            kept.add(109L);
            assertThat(highPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(kept);
            assertThat(evictedHighPriority()).isEqualTo(1L);
        }

        /// This test aims to assert that held backfill goes before any publisher block when
        /// no session is stuck: no block is verified yet, so no session waits for order and
        /// none holds the next block, block 0. The publisher blocks 101 to 106 and the
        /// backfilled block 50 fill the buffer. The admissions of the backfilled blocks 51
        /// and 52 each evict the held backfilled block below them, 50 and then 51, as the
        /// highest low priority session, while every publisher session is kept.
        @Test
        @DisplayName("processBlockItems() evicts held backfill before any publisher block when no session is stuck")
        void testEvictsHeldBackfillBeforeAnyPublisherBlockWhenNoSessionIsStuck() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 101L, 106L);
            backfillRun(toTest, 50L, 52L);
            assertThat(notifications())
                    .extracting(VerificationNotification::blockNumber)
                    .containsExactly(50L, 51L);
            assertThat(notifications()).allSatisfy(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(101L, 106L));
            assertThat(lowPriorityKeys()).extracting(SessionKey::blockNumber).containsExactly(52L);
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority()).isZero();
            assertThat(evictedLowPriority()).isEqualTo(2L);
        }

        /// This test aims to assert that a backfilled block admitted to a buffer full of
        /// publisher sessions, with no session stuck and no backfilled session held, gets
        /// its place at the cost of the publisher session at the backup position, since the
        /// policy chooses among the held sessions only: no block is verified yet, so no
        /// session waits for order and none holds the next block, block 0. The publisher
        /// blocks 101 to 107 fill the buffer, and the admission of the backfilled block 50
        /// evicts the third held session from the top, 105, which is reported as a cancelled
        /// complete publisher block for the publisher to resend.
        @Test
        @DisplayName(
                "processBlockItems() evicts the publisher session at the backup position to admit a backfilled block when none is held")
        void testEvictsThePublisherSessionAtTheBackupPositionToAdmitABackfilledBlockWhenNoneIsHeld() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 101L, 107L);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(50L));
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(105L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledPublisherBlock);
            final List<Long> keptPublished = new ArrayList<>(blockNumbers(101L, 104L));
            keptPublished.add(106L);
            keptPublished.add(107L);
            assertThat(highPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(keptPublished);
            assertThat(lowPriorityKeys()).containsExactly(key(50L, 7L));
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority()).isEqualTo(1L);
            assertThat(evictedLowPriority()).isZero();
        }

        /// This test aims to assert that the next expected block is admitted to a full
        /// buffer and a stuck session makes room instead: with the last verified block
        /// 100, the publisher blocks 103 to 109 wait above the missing blocks 101 and 102
        /// and fill the buffer; when the backfilled block 101 arrives, every held session
        /// waits above the missing 101, and the highest, block 109, which has received its
        /// whole block and is not the active publisher session any more, is evicted and
        /// reported as a cancelled complete publisher block before 101 is added and kept.
        @Test
        @DisplayName("processBlockItems() admits the next expected block to a full buffer and evicts a stuck session")
        void testAdmitsTheNextExpectedBlockToAFullBufferAndEvictsAStuckSession() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 103L, 109L);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(101L));
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(109L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledPublisherBlock);
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(103L, 108L));
            assertThat(lowPriorityKeys()).containsExactly(key(101L, 7L));
            assertThat(evictedHighPriority()).isEqualTo(1L);
        }

        /// This test aims to assert that the backfilled block that closes the gap below a full
        /// publisher run always gets its place, so the run can drain: with the last verified
        /// block 100, the publisher blocks 102 to 107 and the block 109 the publisher is
        /// streaming fill the buffer above the missing block 101. When backfill delivers 101,
        /// the policy chooses among the held sessions, all of which but the streaming one wait
        /// above the missing 101, so the highest stuck session, the publisher's 107, is
        /// evicted and reported as a cancelled complete publisher block, and 101 is added: 101
        /// to 106 can then verify as a run, while the streaming 109 is kept.
        @Test
        @DisplayName("processBlockItems() admits the backfilled block that closes the gap below a full publisher run")
        void testAdmitsTheBackfilledBlockThatClosesTheGapBelowAFullPublisherRun() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 102L, 107L);
            toTest.processBlockItems(headerOnly(TestBlockBuilder.generateBlockWithNumber(109L)), BlockSource.PUBLISHER);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(101L));
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(107L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledPublisherBlock);
            assertThat(lowPriorityKeys()).containsExactly(key(101L, 7L));
            final List<Long> kept = new ArrayList<>(blockNumbers(102L, 106L));
            kept.add(109L);
            assertThat(highPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(kept);
            assertThat(activeSessions.activePublisherSession().sessionKey()).isEqualTo(key(109L, 6L));
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority()).isEqualTo(1L);
            assertThat(evictedLowPriority()).isZero();
        }

        /// This test aims to assert that a backfilled block that arrives stuck far ahead of
        /// a run still gets its place, and goes on the next admission: with the last
        /// verified block 100 and block 101 missing, the backfilled blocks 102 to 108 fill
        /// the buffer, all stuck, so the admission of 500 evicts the highest of them, 108.
        /// 500 is then the highest stuck session, so when backfill delivers 108 again, 500
        /// is evicted to make room, and the run 102 to 108 is whole again.
        @Test
        @DisplayName("processBlockItems() admits a backfilled block stuck far ahead of the run and evicts it next")
        void testAdmitsABackfilledBlockStuckFarAheadOfTheRunAndEvictsItNext() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            backfillRun(toTest, 102L, 108L);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(500L));
            assertThat(notifications())
                    .extracting(VerificationNotification::blockNumber)
                    .containsExactly(108L);
            final List<Long> withTheFarAheadBlock = new ArrayList<>(blockNumbers(102L, 107L));
            withTheFarAheadBlock.add(500L);
            assertThat(lowPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(withTheFarAheadBlock);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(108L));
            assertThat(notifications())
                    .extracting(VerificationNotification::blockNumber)
                    .containsExactly(108L, 500L);
            assertThat(notifications()).allSatisfy(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            assertThat(lowPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(102L, 108L));
            assertThat(evictedLowPriority()).isEqualTo(2L);
        }

        /// This test aims to assert that when sessions of both lanes hold the highest stuck
        /// block, the backfilled session is evicted and the publisher's copy is kept: with
        /// the last verified block 100, block 108 is held by a publisher session and by a
        /// backfilled session, both stuck above the missing 101 when the admission of the
        /// backfilled block 101 finds the buffer full, and the backfilled 108 is evicted
        /// before 101 is added.
        @Test
        @DisplayName("processBlockItems() evicts the backfilled session when both lanes hold the highest stuck block")
        void testEvictsTheBackfilledSessionWhenBothLanesHoldTheHighestStuckBlock() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 103L, 108L);
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(108L));
            backfill(toTest, TestBlockBuilder.generateBlockWithNumber(101L));
            assertThat(notifications())
                    .hasSize(1)
                    .first()
                    .returns(108L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(103L, 108L));
            assertThat(lowPriorityKeys()).containsExactly(key(101L, 7L));
            assertThat(evictedLowPriority()).isEqualTo(1L);
        }
    }

    /// Tests for the admissions that wait for room: a full buffer while the session of
    /// the next block, the block right after the last verified block, has its whole
    /// block. Each waiting admission runs on an ingress thread of its own.
    @Nested
    @DisplayName("Back Pressure Tests")
    class BackPressureTests {
        /// This test aims to assert that an admission into a full buffer waits, without
        /// evicting anything, while the session of the next block has its whole block, and
        /// is admitted once that session completes: with the last verified block 100, the
        /// whole blocks 101 to 107 fill the buffer, so the ingress thread admitting block
        /// 108 keeps waiting, nothing is reported or evicted, and the lanes stay as they
        /// were. The test then runs the task of the session of 101, the first one started,
        /// which completes it (its block does not verify in this test, which has no
        /// verification data, and that is reported as a failure, not as a cancellation).
        /// The waiting admission then clears 101, finds room and adds 108, still without
        /// evicting anything.
        @ParameterizedTest
        @EnumSource(
                value = BlockSource.class,
                names = {"PUBLISHER", "BACKFILL"})
        @DisplayName("processBlockItems() waits for room, then admits once the session of the next block completes")
        void testWaitsForRoomThenAdmitsOnceTheSessionOfTheNextBlockCompletes(final BlockSource source)
                throws Exception {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            supplyRun(toTest, 101L, 107L, source);
            final ExecutorService ingressThread = Executors.newVirtualThreadPerTaskExecutor();
            try {
                final Future<Void> admission = ingressThread.submit(
                        () -> supply(toTest, TestBlockBuilder.generateBlockWithNumber(108L), source));
                assertThatThrownBy(() -> admission.get(300L, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                assertThat(notifications()).isEmpty();
                assertThat(laneKeys(source))
                        .extracting(SessionKey::blockNumber)
                        .containsExactlyElementsOf(blockNumbers(101L, 107L));
                sessionTasks.poll().run();
                admission.get(10L, TimeUnit.SECONDS);
            } finally {
                ingressThread.shutdownNow();
            }
            assertThat(laneKeys(source))
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(102L, 108L));
            assertThat(notifications())
                    .singleElement()
                    .returns(101L, VerificationNotification::blockNumber)
                    .satisfies(notification -> assertThat(notification.failureInfo())
                            .isNotEqualTo(FailureInfo.standard(FailureType.CANCELLED)));
            assertThat(evictedHighPriority() + evictedLowPriority()).isZero();
            assertThat(gauge()).isEqualTo(7L);
        }

        /// This test aims to assert that interrupting a waiting ingress thread ends the
        /// wait, as the messaging facility does when it unregisters the handler or stops:
        /// with the last verified block 100, the whole backfilled blocks 101 to 107 fill the
        /// buffer and the ingress thread admitting block 108 waits. Once it is interrupted,
        /// it returns without admitting 108, nothing is evicted or reported, and the lanes
        /// and the gauge stay as they were. The session of 108 still receives its block and
        /// reports its result once it runs, which the executor of this test never does.
        @Test
        @DisplayName("processBlockItems() stops waiting for room when the ingress thread is interrupted")
        void testStopsWaitingForRoomWhenTheIngressThreadIsInterrupted() throws Exception {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            backfillRun(toTest, 101L, 107L);
            final ExecutorService ingressThread = Executors.newVirtualThreadPerTaskExecutor();
            try {
                final Future<Void> admission = ingressThread.submit(
                        () -> supply(toTest, TestBlockBuilder.generateBlockWithNumber(108L), BlockSource.BACKFILL));
                assertThatThrownBy(() -> admission.get(300L, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
            } finally {
                ingressThread.shutdownNow();
            }
            assertThat(ingressThread.awaitTermination(10L, TimeUnit.SECONDS)).isTrue();
            assertThat(lowPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(101L, 107L));
            assertThat(notifications()).isEmpty();
            assertThat(evictedHighPriority() + evictedLowPriority()).isZero();
            assertThat(gauge()).isEqualTo(7L);
        }

        /// This test aims to assert that a backfilled block waits behind the next block while
        /// a connected publisher is still streaming it, and stops waiting once the last
        /// publisher disconnects, since nobody finishes the block then: with the last
        /// verified block 100 and one publisher connected, only the header of block 101 has
        /// arrived, and the backfilled blocks 102 to 107 fill the buffer. The ingress thread
        /// admitting the backfilled block 108 keeps waiting, and nothing is reported or
        /// evicted. Once the number of connected publishers drops to 0, the admission evicts
        /// the highest backfilled session, 107, reported as a cancelled complete backfilled
        /// block, adds 108, and keeps 101 as the active publisher session.
        @Test
        @DisplayName("processBlockItems() waits behind a streamed publisher block until no publisher is connected")
        void testWaitsBehindAStreamedPublisherBlockUntilNoPublisherIsConnected() throws Exception {
            lastVerifiedBlock.set(100L);
            activePublishers.set(1);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            toTest.processBlockItems(headerOnly(TestBlockBuilder.generateBlockWithNumber(101L)), BlockSource.PUBLISHER);
            backfillRun(toTest, 102L, 107L);
            final ExecutorService ingressThread = Executors.newVirtualThreadPerTaskExecutor();
            try {
                final Future<Void> admission = ingressThread.submit(
                        () -> supply(toTest, TestBlockBuilder.generateBlockWithNumber(108L), BlockSource.BACKFILL));
                assertThatThrownBy(() -> admission.get(300L, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                assertThat(notifications()).isEmpty();
                activePublishers.set(0);
                admission.get(10L, TimeUnit.SECONDS);
            } finally {
                ingressThread.shutdownNow();
            }
            assertThat(notifications())
                    .singleElement()
                    .returns(107L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            final List<Long> kept = new ArrayList<>(blockNumbers(102L, 106L));
            kept.add(108L);
            assertThat(lowPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(kept);
            assertThat(activeSessions.activePublisherSession().sessionKey().blockNumber())
                    .isEqualTo(101L);
        }

        /// This test aims to assert that a backfilled block does not wait behind a publisher
        /// block that is still being streamed when no publisher is connected, since nobody
        /// finishes that block: with the last verified block 100, only the header of block
        /// 101 has arrived, and the backfilled blocks 102 to 107 fill the buffer. The
        /// admission of the backfilled block 108 returns at once: it evicts the highest
        /// backfilled session, 107, reported as a cancelled complete backfilled block, adds
        /// 108, and keeps 101 as the active publisher session.
        @Test
        @DisplayName(
                "processBlockItems() does not wait behind a streamed publisher block when no publisher is connected")
        void testDoesNotWaitBehindAStreamedPublisherBlockWhenNoPublisherIsConnected() throws Exception {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            toTest.processBlockItems(headerOnly(TestBlockBuilder.generateBlockWithNumber(101L)), BlockSource.PUBLISHER);
            backfillRun(toTest, 102L, 107L);
            final ExecutorService ingressThread = Executors.newVirtualThreadPerTaskExecutor();
            try {
                ingressThread
                        .submit(() ->
                                supply(toTest, TestBlockBuilder.generateBlockWithNumber(108L), BlockSource.BACKFILL))
                        .get(10L, TimeUnit.SECONDS);
            } finally {
                ingressThread.shutdownNow();
            }
            assertThat(notifications())
                    .singleElement()
                    .returns(107L, VerificationNotification::blockNumber)
                    .satisfies(BlockSessionHandlerTest::assertCancelledBackfilledBlock);
            final List<Long> kept = new ArrayList<>(blockNumbers(102L, 106L));
            kept.add(108L);
            assertThat(lowPriorityKeys()).extracting(SessionKey::blockNumber).containsExactlyElementsOf(kept);
            assertThat(activeSessions.activePublisherSession().sessionKey().blockNumber())
                    .isEqualTo(101L);
            assertThat(evictedLowPriority()).isEqualTo(1L);
        }
    }

    /// Tests for admissions arriving from both ingress threads at the same time.
    @Nested
    @DisplayName("Concurrent Admission Tests")
    class ConcurrentAdmissionTests {
        /// The number of blocks each ingress thread admits.
        private static final long BLOCKS_PER_THREAD = 300L;

        /// This test aims to assert that when both ingress threads admit sessions at the
        /// same time into a full buffer, with sessions that never finish on their own so
        /// that evictions are the only removals, the combined count is exactly the buffer
        /// size once both threads are done: with the last verified block 0, no block is
        /// ever verified and block 1 never arrives, so every session is stuck and every
        /// admission into the full buffer evicts one.
        /// Every admitted block ended either as an active session or as exactly one
        /// cancellation notification, no block was reported twice, and the evictions
        /// counters add up to the number of cancellations.
        @Test
        @DisplayName(
                "processBlockItems() keeps the combined count within the limit under concurrent admissions while every session is stuck")
        void testConcurrentAdmissionsKeepTheCombinedCountWithinTheLimit() throws Exception {
            lastVerifiedBlock.set(0L);
            admitConcurrentlyAndAssertTheBufferIsAtItsLimit(
                    TestBlockBuilder.generateBlocksInRange(1000L, 1000L + BLOCKS_PER_THREAD - 1L),
                    TestBlockBuilder.generateBlocksInRange(2L, BLOCKS_PER_THREAD + 1L));
        }

        /// This test aims to assert that when both ingress threads admit blocks in descending
        /// order at the same time, the eviction pass still finds a session to give up on every
        /// admission into the full buffer: with the last verified block 0, no block is ever
        /// verified and block 1 never arrives, so every session is stuck. The combined count is
        /// exactly the buffer size once both threads are
        /// done, every admitted block ended either as an active session or as exactly one
        /// cancellation notification, no block was reported twice, and the evictions counters
        /// add up to the number of cancellations.
        @Test
        @DisplayName(
                "processBlockItems() keeps the combined count within the limit when both threads admit blocks in descending order while every session is stuck")
        void testConcurrentDescendingAdmissionsKeepTheCombinedCountWithinTheLimit() throws Exception {
            lastVerifiedBlock.set(0L);
            admitConcurrentlyAndAssertTheBufferIsAtItsLimit(
                    TestBlockBuilder.generateBlocksInRange(1000L, 1000L + BLOCKS_PER_THREAD - 1L)
                            .reversed(),
                    TestBlockBuilder.generateBlocksInRange(2L, BLOCKS_PER_THREAD + 1L)
                            .reversed());
        }

        /// This test aims to assert that both ingress threads wait on a full buffer at the
        /// same time without evicting anything while the session of the next block has its
        /// whole block, and that an interrupt ends both waits: with the last verified block
        /// 1000, the whole publisher block 1001 is admitted first and never completes. Then
        /// one thread admits the publisher blocks from 1002 and another the backfilled
        /// blocks from 1, far more than the buffer holds, so both fill it and then wait.
        /// While both wait, the combined count and the gauge stay at the limit, block 1001
        /// is held, and nothing is evicted or reported. Once both threads are interrupted,
        /// every remaining admission stops waiting, so both finish, and still nothing has
        /// been evicted.
        @Test
        @DisplayName(
                "processBlockItems() makes both ingress threads wait on a full buffer without evicting while the next block is held whole")
        void testBothIngressThreadsWaitWithoutEvictingWhileTheNextBlockIsHeldWhole() throws Exception {
            lastVerifiedBlock.set(1000L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publish(toTest, TestBlockBuilder.generateBlockWithNumber(1001L));
            final CountDownLatch start = new CountDownLatch(1);
            final ExecutorService ingressThreads = Executors.newVirtualThreadPerTaskExecutor();
            try {
                final Future<Void> publisherRun = ingressThreads.submit(new Admissions(
                        toTest,
                        TestBlockBuilder.generateBlocksInRange(1002L, 1001L + BLOCKS_PER_THREAD),
                        BlockSource.PUBLISHER,
                        start));
                final Future<Void> backfillRun = ingressThreads.submit(new Admissions(
                        toTest,
                        TestBlockBuilder.generateBlocksInRange(1L, BLOCKS_PER_THREAD),
                        BlockSource.BACKFILL,
                        start));
                start.countDown();
                assertThatThrownBy(() -> publisherRun.get(500L, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                assertThatThrownBy(() -> backfillRun.get(500L, TimeUnit.MILLISECONDS))
                        .isInstanceOf(TimeoutException.class);
                assertThat(combinedSize()).isEqualTo(BUFFER_SIZE);
                assertThat(gauge()).isEqualTo(BUFFER_SIZE);
                assertThat(highPriorityKeys())
                        .extracting(SessionKey::blockNumber)
                        .contains(1001L);
                assertThat(notifications()).isEmpty();
            } finally {
                ingressThreads.shutdownNow();
            }
            assertThat(ingressThreads.awaitTermination(10L, TimeUnit.SECONDS)).isTrue();
            assertThat(combinedSize()).isEqualTo(BUFFER_SIZE);
            assertThat(notifications()).isEmpty();
            assertThat(evictedHighPriority() + evictedLowPriority()).isZero();
        }

        /// Admits the publisher blocks from one thread and the backfilled blocks from another,
        /// both in the order given, then asserts the invariants of the active sessions buffer.
        private void admitConcurrentlyAndAssertTheBufferIsAtItsLimit(
                final List<TestBlock> publisherBlocks, final List<TestBlock> backfilledBlocks) throws Exception {
            final int bufferSize = BUFFER_SIZE;
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            admitConcurrently(toTest, publisherBlocks, backfilledBlocks);
            final int admitted = publisherBlocks.size() + backfilledBlocks.size();
            assertThat(combinedSize()).isEqualTo(bufferSize);
            assertThat(gauge()).isEqualTo(bufferSize);
            final List<VerificationNotification> notifications = notifications();
            assertThat(notifications).hasSize(admitted - bufferSize);
            assertThat(notifications).allSatisfy(BlockSessionHandlerTest::assertCancelledCompleteBlock);
            assertThat(notifications)
                    .extracting(VerificationNotification::blockNumber)
                    .doesNotHaveDuplicates();
            final Set<Long> accountedFor = new HashSet<>();
            for (final VerificationNotification notification : notifications) {
                accountedFor.add(notification.blockNumber());
            }
            for (final SessionKey key : highPriorityKeys()) {
                accountedFor.add(key.blockNumber());
            }
            for (final SessionKey key : lowPriorityKeys()) {
                accountedFor.add(key.blockNumber());
            }
            final Set<Long> expected = new HashSet<>();
            for (final TestBlock block : publisherBlocks) {
                expected.add(block.number());
            }
            for (final TestBlock block : backfilledBlocks) {
                expected.add(block.number());
            }
            assertThat(accountedFor).isEqualTo(expected);
            assertThat(evictedHighPriority() + evictedLowPriority()).isEqualTo(admitted - bufferSize);
        }

        /// Admits the publisher blocks from one ingress thread and the backfilled blocks from
        /// another, both in the order given and released by a common start signal, and waits
        /// until both are done.
        private void admitConcurrently(
                final BlockSessionHandler toTest,
                final List<TestBlock> publisherBlocks,
                final List<TestBlock> backfilledBlocks)
                throws Exception {
            final CountDownLatch start = new CountDownLatch(1);
            final ExecutorService ingressThreads = Executors.newVirtualThreadPerTaskExecutor();
            try {
                final Future<Void> publisherRun =
                        ingressThreads.submit(new Admissions(toTest, publisherBlocks, BlockSource.PUBLISHER, start));
                final Future<Void> backfillRun =
                        ingressThreads.submit(new Admissions(toTest, backfilledBlocks, BlockSource.BACKFILL, start));
                start.countDown();
                publisherRun.get();
                backfillRun.get();
            } finally {
                ingressThreads.shutdownNow();
            }
        }
    }

    /// Admits every block of a list from one ingress thread, after a common start signal.
    private static final class Admissions implements Callable<Void> {
        /// The handler to admit into.
        private final BlockSessionHandler handler;
        /// The blocks to admit, in order.
        private final List<TestBlock> blocks;
        /// The source the blocks are admitted as.
        private final BlockSource source;
        /// The signal both ingress threads wait for before their first admission.
        private final CountDownLatch start;

        /// Constructor.
        private Admissions(
                final BlockSessionHandler handler,
                final List<TestBlock> blocks,
                final BlockSource source,
                final CountDownLatch start) {
            this.handler = handler;
            this.blocks = blocks;
            this.source = source;
            this.start = start;
        }

        /// {@inheritDoc}
        @Override
        public Void call() throws InterruptedException {
            start.await();
            for (final TestBlock block : blocks) {
                handler.processBlockItems(block.asBlockItems(), source);
            }
            return null;
        }
    }

    /// Tests for the gauge that reflects the live size of the active sessions buffer.
    @Nested
    @DisplayName("Active Sessions Gauge Tests")
    class ActiveSessionsGaugeTests {
        /// This test aims to assert that the active sessions gauge grows together with
        /// the active sessions buffer while new sessions are activated and the buffer
        /// limit is not yet reached.
        @Test
        @DisplayName("gauge grows as new sessions are activated")
        void testGaugeGrowsWithActivatedSessions() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            // Create two blocks, well below the limit
            final List<TestBlock> blocks = TestBlockBuilder.generateBlocksInRange(2L, 3L);
            // Supply the first block and assert the gauge reflects one active session
            publish(toTest, blocks.get(0));
            assertThat(gauge()).isEqualTo(1L);
            // Supply the second block and assert the gauge reflects two active sessions
            publish(toTest, blocks.get(1));
            assertThat(gauge()).isEqualTo(2L);
        }

        /// This test aims to assert that the active sessions gauge stays at the buffer
        /// limit when the buffer is full and a new session evicts the highest stuck
        /// session other than the active one, mirroring the combined size of both lanes:
        /// with the last verified block 100 and block 101 missing, the admission of the
        /// eighth publisher block, 109, evicts 108.
        @Test
        @DisplayName("gauge stays at buffer size when a new session evicts a session")
        void testGaugeStaysAtBufferSizeOnEviction() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 102L, 109L);
            assertThat(gauge()).isEqualTo(7L).isEqualTo(combinedSize());
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .doesNotContain(108L)
                    .hasSize(7);
        }

        /// This test aims to assert that the gauge stays at the configured size when
        /// blocks arrive in descending order: with the last verified block 100 and block
        /// 101 missing, every session is stuck, and the admission of the eighth block,
        /// 102, evicts the highest stuck session, 109, before 102 is added.
        @Test
        @DisplayName("gauge stays at buffer size when blocks arrive in descending order")
        void testGaugeStaysAtBufferSizeWhenBlocksArriveInDescendingOrder() {
            lastVerifiedBlock.set(100L);
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            for (final TestBlock block :
                    TestBlockBuilder.generateBlocksInRange(102L, 109L).reversed()) {
                publish(toTest, block);
            }
            assertThat(gauge()).isEqualTo(7L).isEqualTo(combinedSize());
            assertThat(highPriorityKeys())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blockNumbers(102L, 108L));
        }

        /// This test aims to assert that the gauge stays at the limit when no session is
        /// stuck: no block is verified yet, so no session waits for order and none holds the
        /// next block, block 0. The publisher blocks 101 to 109 fill the buffer, each
        /// admission into the full buffer evicts one session, and the gauge reports the
        /// limit, matching the combined size of both lanes.
        @Test
        @DisplayName("gauge stays at the limit when no session is stuck")
        void testGaugeStaysAtTheLimitWhenNoSessionIsStuck() {
            final BlockSessionHandler toTest = newHandlerWithProductionPolicy();
            publishRun(toTest, 101L, 109L);
            assertThat(gauge()).isEqualTo(7L).isEqualTo(combinedSize());
        }
    }

    /// Build a handler with the given policy and the configuration of every test.
    private BlockSessionHandler newHandler(final SessionEvictionPolicy policy) {
        return newHandler(policy, config());
    }

    /// Build a handler with the production policy and the configuration of every test.
    private BlockSessionHandler newHandlerWithProductionPolicy() {
        final VerificationConfig verificationConfig = config();
        return newHandler(new OrderAwareEvictionPolicy(verificationConfig), verificationConfig);
    }

    /// The production policy built from the configuration of every test, wrapped to
    /// record every snapshot it is handed and every key it selects.
    private static RecordingEvictionPolicy recordingProductionPolicy() {
        return RecordingEvictionPolicy.recording(new OrderAwareEvictionPolicy(config()));
    }

    /// Build a handler with the given policy and configuration, and keep its buffer.
    private BlockSessionHandler newHandler(final SessionEvictionPolicy policy, final VerificationConfig config) {
        activeSessions = new ActiveSessionsBuffer(
                config, policy, lastVerifiedBlock, activePublishers, metrics.sessionHandlerMetrics());
        return new BlockSessionHandler(
                metrics,
                config,
                verificationDataProvider,
                lastVerifiedBlock,
                recentlyVerifiedBlocks,
                executor,
                new BadBlockDumper(config, "test"),
                activeSessions,
                new VerificationOutbox(blockMessaging));
    }

    /// The verification configuration of every test: the defaults, with the limit of
    /// [#BUFFER_SIZE].
    private static VerificationConfig config() {
        return new TestConfigurationBuilder()
                .withConfigDataType(VerificationConfig.class)
                .withValue("verification.activeSessionsBufferSize", String.valueOf(BUFFER_SIZE))
                .getOrCreateConfig()
                .getConfigData(VerificationConfig.class);
    }

    /// Supply a complete block as a single publisher batch.
    private static void publish(final BlockSessionHandler handler, final TestBlock block) {
        handler.processBlockItems(block.asBlockItems(), BlockSource.PUBLISHER);
    }

    /// Supply a complete block as a backfilled batch.
    private static void backfill(final BlockSessionHandler handler, final TestBlock block) {
        handler.processBlockItems(block.asBlockItems(), BlockSource.BACKFILL);
    }

    /// Supply each block from the first block to the last, in ascending order, as a
    /// complete block in a single publisher batch.
    private static void publishRun(final BlockSessionHandler handler, final long firstBlock, final long lastBlock) {
        for (final TestBlock block : TestBlockBuilder.generateBlocksInRange(firstBlock, lastBlock)) {
            publish(handler, block);
        }
    }

    /// Supply a complete block as a single batch from the given source.
    private static Void supply(final BlockSessionHandler handler, final TestBlock block, final BlockSource source) {
        handler.processBlockItems(block.asBlockItems(), source);
        return null;
    }

    /// Supply each block from the first block to the last, in ascending order, as a
    /// complete block in a single batch from the given source.
    private static void supplyRun(
            final BlockSessionHandler handler, final long firstBlock, final long lastBlock, final BlockSource source) {
        for (final TestBlock block : TestBlockBuilder.generateBlocksInRange(firstBlock, lastBlock)) {
            supply(handler, block, source);
        }
    }

    /// Supply each block from the first block to the last, in ascending order, as a
    /// backfilled batch.
    private static void backfillRun(final BlockSessionHandler handler, final long firstBlock, final long lastBlock) {
        for (final TestBlock block : TestBlockBuilder.generateBlocksInRange(firstBlock, lastBlock)) {
            backfill(handler, block);
        }
    }

    /// The block numbers from the first block to the last, ascending.
    private static List<Long> blockNumbers(final long firstBlock, final long lastBlock) {
        final List<Long> blockNumbers = new ArrayList<>();
        for (long blockNumber = firstBlock; blockNumber <= lastBlock; blockNumber++) {
            blockNumbers.add(blockNumber);
        }
        return blockNumbers;
    }

    /// A batch carrying only the header of a block, starting the block without ending it.
    private static BlockItems headerOnly(final TestBlock block) {
        return new BlockItems(List.of(block.getHeaderUnparsed()), block.number(), true, false);
    }

    /// A batch carrying every item after the header of a block, ending the block.
    private static BlockItems restOfBlock(final TestBlock block) {
        return new BlockItems(
                block.blockUnparsed().blockItems().subList(1, block.blockSize()), block.number(), false, true);
    }

    /// A session key.
    private static SessionKey key(final long blockNumber, final long uniqueId) {
        return new SessionKey(blockNumber, uniqueId);
    }

    /// Asserts that a notification reports a cancelled complete block of either source.
    private static void assertCancelledCompleteBlock(final VerificationNotification notification) {
        assertThat(notification)
                .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo);
    }

    /// Asserts that a notification reports a cancelled complete publisher block.
    private static void assertCancelledPublisherBlock(final VerificationNotification notification) {
        assertThat(notification)
                .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo)
                .returns(BlockSource.PUBLISHER, VerificationNotification::source);
    }

    /// Asserts that a notification reports a cancelled complete backfilled block.
    private static void assertCancelledBackfilledBlock(final VerificationNotification notification) {
        assertThat(notification)
                .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo)
                .returns(BlockSource.BACKFILL, VerificationNotification::source);
    }

    /// The notifications sent so far.
    private List<VerificationNotification> notifications() {
        return blockMessaging.getSentVerificationNotifications();
    }

    /// The keys of the high priority lane.
    private NavigableSet<SessionKey> highPriorityKeys() {
        return activeSessions.snapshot().highPrioritySessions();
    }

    /// The keys of the low priority lane.
    private NavigableSet<SessionKey> lowPriorityKeys() {
        return activeSessions.snapshot().lowPrioritySessions();
    }

    /// The keys of the lane the sessions of the given source are admitted to.
    private NavigableSet<SessionKey> laneKeys(final BlockSource source) {
        return switch (source) {
            case PUBLISHER -> highPriorityKeys();
            case BACKFILL, CLOUD_STORAGE, HISTORY, UNKNOWN -> lowPriorityKeys();
        };
    }

    /// The combined size of both lanes.
    private long combinedSize() {
        return activeSessions.size();
    }

    /// Reads the current value of the active sessions gauge.
    private long gauge() {
        return metrics.sessionHandlerMetrics().verificationActiveSessions().get();
    }

    /// Reads the evictions counter of the high priority lane.
    private long evictedHighPriority() {
        return metrics.sessionHandlerMetrics()
                .verificationSessionsEvictedHighPriority()
                .get();
    }

    /// Reads the evictions counter of the low priority lane.
    private long evictedLowPriority() {
        return metrics.sessionHandlerMetrics()
                .verificationSessionsEvictedLowPriority()
                .get();
    }

    /// Reads the counter of the publisher sessions cancelled by supersession.
    private long superseded() {
        return metrics.sessionHandlerMetrics().verificationSessionsSuperseded().get();
    }
}
