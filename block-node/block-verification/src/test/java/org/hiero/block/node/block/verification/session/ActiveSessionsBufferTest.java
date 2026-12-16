// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification.session;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.hiero.block.node.app.fixtures.TestConfigurationBuilder;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.block.verification.VerificationConfig;
import org.hiero.block.node.block.verification.metrics.MetricsHolder;
import org.hiero.block.node.block.verification.session.BlockVerificationSession.SessionKey;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/// Tests for the [ActiveSessionsBuffer].
/// The buffer is exercised with stand-in sessions that run nothing and never touch
/// the buffer: a test decides when a stand-in is complete, when it has received the
/// end of its block, and when the buffer is cleared. The buffer applies the
/// production eviction policy, observed through a recording wrapper. Nothing is ever
/// verified, so the last verified block stays where a test puts it, -1 unless a test
/// sets it. While it is -1, no session waits for order, as before the first success
/// in production, so no session is stuck and the policy selects backup candidates.
@DisplayName("Active Sessions Buffer Tests")
class ActiveSessionsBufferTest {
    /// The buffer limit of every test, the smallest the configuration accepts.
    private static final int BUFFER_SIZE = 7;
    /// The metrics the buffer under test records.
    private MetricsHolder metrics;
    /// The last verified block handed to the buffer under test.
    private AtomicLong lastVerifiedBlock;
    /// The number of connected publishers handed to the buffer under test, 0 unless a
    /// test sets it.
    private AtomicInteger activePublishers;
    /// The policy of the buffer under test: the production policy, wrapped to record
    /// every snapshot it is handed and every key it selects.
    private RecordingEvictionPolicy policy;
    /// The instance under test.
    private ActiveSessionsBuffer toTest;
    /// The source of unique ids for stand-in sessions.
    private long nextUniqueId;

    /// Setup before each test.
    @BeforeEach
    void setUp() {
        metrics = MetricsHolder.create(TestUtils.createMetrics());
        lastVerifiedBlock = new AtomicLong(-1L);
        activePublishers = new AtomicInteger(0);
        policy = RecordingEvictionPolicy.recording(productionPolicy());
        nextUniqueId = 0L;
        toTest = newBuffer();
    }

    /// Tests for admitting sessions to their lanes.
    @Nested
    @DisplayName("Admission Tests")
    class AdmissionTests {
        /// This test aims to assert that a publisher session is admitted to the high
        /// priority lane and becomes the active publisher session, and that the gauge
        /// follows.
        @Test
        @DisplayName("tryAdmit() puts a publisher session in the high priority lane as the active publisher session")
        void testAdmitsAPublisherSessionToTheHighPriorityLaneAsTheActivePublisherSession() {
            final StandInSession session = publisherSession(5L);
            admit(session);
            assertThat(toTest.snapshot().highPrioritySessions()).containsExactly(session.sessionKey());
            assertThat(toTest.snapshot().lowPrioritySessions()).isEmpty();
            assertThat(toTest.activePublisherSession()).isSameAs(session);
            assertThat(gauge()).isEqualTo(1L);
        }

        /// This test aims to assert that a session of any source other than the
        /// publisher is admitted to the low priority lane and never becomes the active
        /// publisher session. Every such source is exercised.
        @ParameterizedTest
        @EnumSource(
                value = BlockSource.class,
                names = {"PUBLISHER"},
                mode = EnumSource.Mode.EXCLUDE)
        @DisplayName("tryAdmit() puts a session of any other source in the low priority lane")
        void testAdmitsASessionOfAnyOtherSourceToTheLowPriorityLane(final BlockSource source) {
            final StandInSession session = newSession(5L, source);
            admit(session);
            assertThat(toTest.snapshot().lowPrioritySessions()).containsExactly(session.sessionKey());
            assertThat(toTest.snapshot().highPrioritySessions()).isEmpty();
            assertThat(toTest.activePublisherSession()).isNull();
        }

        /// This test aims to assert that admitting a publisher session makes it the active
        /// publisher session in place of the previous one, and that the buffer leaves the
        /// previous one alone: cancelling it is up to the session handler, so it is not
        /// cancelled and stays in its lane.
        @Test
        @DisplayName("tryAdmit() makes a new publisher session the active one without cancelling the previous")
        void testANewPublisherSessionBecomesTheActiveOneWithoutCancellingThePrevious() {
            final StandInSession first = publisherSession(5L);
            final StandInSession second = publisherSession(6L);
            admit(first);
            admit(second);
            assertThat(toTest.activePublisherSession()).isSameAs(second);
            assertThat(first.cancelCalls()).isZero();
            assertThat(toTest.snapshot().highPrioritySessions())
                    .containsExactly(first.sessionKey(), second.sessionKey());
        }

        /// This test aims to assert that an admission into a full buffer makes room before
        /// it adds its session, so the policy never sees the session being admitted and
        /// never evicts it: the backfilled sessions 1 to 7 fill the buffer, and when the
        /// publisher session 20 is admitted, the snapshot handed to the policy holds only
        /// the backfilled sessions, no active publisher session yet. No block is verified,
        /// so no session waits for order, and the policy selects the highest backfilled
        /// session, 7, as the first backup candidate, although 20 is higher. 20 is then
        /// added as the active publisher session.
        @Test
        @DisplayName(
                "tryAdmit() makes room before adding a session, so the policy never sees the session being admitted")
        void testMakesRoomBeforeAddingASessionSoThePolicyNeverSeesTheSessionBeingAdmitted() {
            final List<StandInSession> backfilled = admitRun(1L, 7L, BlockSource.BACKFILL);
            final StandInSession published = publisherSession(20L);
            admit(published);
            assertThat(policy.snapshots()).hasSize(1);
            final ActiveSessionsSnapshot snapshot = policy.snapshots().getFirst();
            assertThat(snapshot.highPrioritySessions()).isEmpty();
            assertThat(snapshot.lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blocks(1L, 7L));
            assertThat(snapshot.activeHighPrioritySession()).isNull();
            assertThat(policy.selections()).containsExactly(backfilled.getLast().sessionKey());
            assertThat(published.cancelCalls()).isZero();
            assertThat(toTest.snapshot().highPrioritySessions()).containsExactly(published.sessionKey());
            assertThat(toTest.activePublisherSession()).isSameAs(published);
            assertThat(gauge()).isEqualTo(7L);
        }
    }

    /// Tests for the active publisher session.
    @Nested
    @DisplayName("Active Publisher Session Tests")
    class ActivePublisherSessionTests {
        /// This test aims to assert that the latest publisher session stops being active
        /// once it has received the end of its block, while it stays in its lane, and
        /// that the policy may select it from then on.
        @Test
        @DisplayName("activePublisherSession() is empty once the session received the end of its block")
        void testPublisherSessionIsNotActiveOnceItReceivedTheEndOfItsBlock() {
            final StandInSession session = publisherSession(5L);
            admit(session);
            session.markEndOfBlockReceived();
            assertThat(toTest.activePublisherSession()).isNull();
            assertThat(toTest.snapshot().activeHighPrioritySession()).isNull();
            assertThat(toTest.snapshot().highPrioritySessions()).containsExactly(session.sessionKey());
        }

        /// This test aims to assert that a publisher session that completed on its own,
        /// for example because its block failed verification, stays the active publisher
        /// session until the next admission clears it: once the backfilled block 3 is
        /// admitted, the complete session has left its lane and there is no active
        /// publisher session any more.
        @Test
        @DisplayName("activePublisherSession() is empty once the next admission clears the session")
        void testPublisherSessionIsNotActiveOnceTheNextAdmissionClearsIt() {
            final StandInSession session = publisherSession(5L);
            admit(session);
            session.completeOnItsOwn();
            assertThat(toTest.activePublisherSession()).isSameAs(session);
            admit(newSession(3L, BlockSource.BACKFILL));
            assertThat(toTest.activePublisherSession()).isNull();
            assertThat(toTest.snapshot().highPrioritySessions()).isEmpty();
        }
    }

    /// Tests for clearing the sessions that are complete.
    @Nested
    @DisplayName("Clearing Tests")
    class ClearingTests {
        /// This test aims to assert that a complete session stays in the buffer until the
        /// next admission clears it: the buffer never removes a session on its own.
        @Test
        @DisplayName("a complete session stays in the buffer until the next admission")
        void testACompleteSessionStaysUntilTheNextAdmission() {
            final StandInSession session = newSession(3L, BlockSource.BACKFILL);
            admit(session);
            session.completeOnItsOwn();
            assertThat(toTest.snapshot().lowPrioritySessions()).containsExactly(session.sessionKey());
            assertThat(gauge()).isEqualTo(1L);
        }

        /// This test aims to assert that an admission first clears every complete session,
        /// in either lane, keeps the sessions that are still running, then adds its own
        /// session, and that the gauge follows: the publisher session 5 and the backfilled
        /// session 3 complete, and the admission of the backfilled session 4 clears both,
        /// keeping the running publisher session 6.
        @Test
        @DisplayName("tryAdmit() clears the complete sessions of both lanes first")
        void testAdmissionClearsTheCompleteSessionsOfBothLanesFirst() {
            final StandInSession published = publisherSession(5L);
            final StandInSession running = publisherSession(6L);
            final StandInSession backfilled = newSession(3L, BlockSource.BACKFILL);
            admit(published);
            admit(running);
            admit(backfilled);
            published.completeOnItsOwn();
            backfilled.completeOnItsOwn();
            final StandInSession admitted = newSession(4L, BlockSource.BACKFILL);
            admit(admitted);
            assertThat(toTest.snapshot().highPrioritySessions()).containsExactly(running.sessionKey());
            assertThat(toTest.snapshot().lowPrioritySessions()).containsExactly(admitted.sessionKey());
            assertThat(gauge()).isEqualTo(2L);
        }

        /// This test aims to assert that a session that completed before it was admitted
        /// is added like any other and cleared by the next admission, so the order of
        /// completing and admitting can never leave a session in the buffer for good.
        @Test
        @DisplayName("tryAdmit() clears a session that completed before it was admitted on the next admission")
        void testAdmissionClearsASessionThatCompletedBeforeItWasAdmitted() {
            final StandInSession session = newSession(3L, BlockSource.BACKFILL);
            session.completeOnItsOwn();
            admit(session);
            assertThat(toTest.size()).isEqualTo(1);
            final StandInSession next = newSession(4L, BlockSource.BACKFILL);
            admit(next);
            assertThat(toTest.snapshot().lowPrioritySessions()).containsExactly(next.sessionKey());
            assertThat(gauge()).isEqualTo(1L);
        }
    }

    /// Tests for the eviction of the sessions the policy selects.
    @Nested
    @DisplayName("Eviction Tests")
    class EvictionTests {
        /// This test aims to assert that the session the policy selects is removed from its
        /// lane, cancelled once and counted in the evictions counter of its lane when its
        /// cancellation stopped it, and that the session being admitted is added after it:
        /// the backfilled sessions 2 to 8 fill the buffer, no block is verified, so no
        /// session waits for order, and the admission of 9 evicts the highest backfilled
        /// session, 8, as the first backup candidate, then adds 9, which is never
        /// cancelled although it is higher.
        @Test
        @DisplayName("tryAdmit() evicts, cancels and counts what the policy selects, then adds the new session")
        void testEvictsCancelsAndCountsTheSelectedSession() {
            final List<StandInSession> admitted = admitRun(2L, 8L, BlockSource.BACKFILL);
            final StandInSession newcomer = newSession(9L, BlockSource.BACKFILL);
            admit(newcomer);
            final StandInSession highestHeld = admitted.getLast();
            assertThat(policy.selections()).containsExactly(highestHeld.sessionKey());
            assertThat(highestHeld.cancelCalls()).isEqualTo(1);
            assertThat(newcomer.cancelCalls()).isZero();
            final List<Long> kept = new ArrayList<>(blocks(2L, 7L));
            kept.add(9L);
            assertThat(toTest.snapshot().lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(kept);
            assertThat(evictedLowPriority()).isEqualTo(1L);
            assertThat(gauge()).isEqualTo(7L);
        }

        /// This test aims to assert that complete sessions are cleared before the policy
        /// is consulted: the session for block 2 of the full buffer completes, and when the
        /// admission of 9 finds the buffer full, clearing it first makes room, so nothing
        /// is evicted and the policy is not consulted.
        @Test
        @DisplayName("tryAdmit() clears complete sessions before consulting the policy")
        void testClearsCompleteSessionsBeforeConsultingThePolicy() {
            final List<StandInSession> admitted = admitRun(2L, 8L, BlockSource.BACKFILL);
            admitted.getFirst().completeOnItsOwn();
            admit(newSession(9L, BlockSource.BACKFILL));
            assertThat(policy.snapshots()).isEmpty();
            assertThat(admitted)
                    .allSatisfy(session -> assertThat(session.cancelCalls()).isZero());
            assertThat(toTest.snapshot().lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blocks(3L, 9L));
            assertThat(evictedLowPriority()).isZero();
        }

        /// This test aims to assert that a selected session whose result was already
        /// produced when it was cancelled (its cancellation returns false while its result
        /// handling is still running) is removed but not counted as evicted: the session
        /// for block 20 has produced its result, and when the admission of 8 finds the
        /// buffer full, the policy selects 20, the highest backfilled session.
        @Test
        @DisplayName("tryAdmit() does not count a selected session that had already produced its result")
        void testDoesNotCountASelectedSessionThatHadAlreadyProducedItsResult() {
            final StandInSession highest = newSession(20L, BlockSource.BACKFILL);
            admit(highest);
            highest.produceResultWhileItIsStillBeingHandled();
            admitRun(2L, 8L, BlockSource.BACKFILL);
            assertThat(policy.selections()).containsExactly(highest.sessionKey());
            assertThat(highest.cancelCalls()).isEqualTo(1);
            assertThat(toTest.snapshot().lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blocks(2L, 8L));
            assertThat(evictedLowPriority()).isZero();
        }

        /// This test aims to assert that every admission into a full buffer that holds no
        /// session for the next block evicts one of the sessions already held, even when no
        /// session is stuck, so the count never exceeds the limit: no block is verified yet,
        /// so the next block is block 0, which no session holds, and no session waits for
        /// order. The backfilled sessions 2 to 8 fill the buffer. The admission of 9 evicts
        /// the highest held backfilled session, 8, as the first backup candidate, and the
        /// admission of 10 evicts 9. Each is cancelled and counted, no session is evicted
        /// by its own admission, and the gauge reports the limit.
        @Test
        @DisplayName(
                "tryAdmit() evicts one held session on every admission into a full buffer, even when no session is stuck")
        void testEvictsOneHeldSessionOnEveryAdmissionIntoAFullBufferEvenWhenNoSessionIsStuck() {
            final List<StandInSession> admitted = admitRun(2L, 10L, BlockSource.BACKFILL);
            assertThat(policy.snapshots()).hasSize(2);
            assertThat(policy.selections())
                    .containsExactly(
                            admitted.get(6).sessionKey(), admitted.get(7).sessionKey());
            assertThat(admitted.get(6).cancelCalls()).isEqualTo(1);
            assertThat(admitted.get(7).cancelCalls()).isEqualTo(1);
            assertThat(admitted.get(8).cancelCalls()).isZero();
            final List<Long> kept = new ArrayList<>(blocks(2L, 7L));
            kept.add(10L);
            assertThat(toTest.snapshot().lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(kept);
            assertThat(evictedLowPriority()).isEqualTo(2L);
            assertThat(gauge()).isEqualTo(7L);
        }

        /// This test aims to assert that when the lanes hold publisher sessions only and
        /// none is stuck, the publisher session at the backup position is evicted and
        /// counted in the high priority lane, never the session being admitted: no block is
        /// verified yet, so no session waits for order and none holds the next block, block
        /// 0. The complete publisher blocks 101 to 107 fill the buffer and the publisher
        /// starts block 108, which is added once room is made, so the third held session
        /// from the top, 105, is evicted.
        @Test
        @DisplayName(
                "tryAdmit() evicts the publisher session at the backup position when the lanes hold publisher sessions only")
        void testEvictsThePublisherSessionAtTheBackupPositionWhenTheLanesHoldPublisherSessionsOnly() {
            final List<StandInSession> admitted = admitPublisherRun(101L, 107L);
            final StandInSession streaming = publisherSession(108L);
            admit(streaming);
            final StandInSession atBackupPosition = admitted.get(4);
            assertThat(policy.selections()).containsExactly(atBackupPosition.sessionKey());
            assertThat(atBackupPosition.cancelCalls()).isEqualTo(1);
            assertThat(streaming.cancelCalls()).isZero();
            assertThat(toTest.snapshot().highPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .doesNotContain(105L)
                    .hasSize(7)
                    .contains(108L);
            assertThat(toTest.activePublisherSession()).isSameAs(streaming);
            assertThat(evictedHighPriority()).isEqualTo(1L);
            assertThat(gauge()).isEqualTo(7L);
        }
    }

    /// Tests for the admissions that report failure instead of making room: a full
    /// buffer while a session that has received the whole next block, the block right
    /// after the last verified block, is still running.
    @Nested
    @DisplayName("Back Pressure Tests")
    class BackPressureTests {
        /// This test aims to assert that an admission into a full buffer adds nothing,
        /// evicts nothing and reports failure while a session that has received the whole
        /// next block is still running, in either lane: with the last verified block 100,
        /// the sessions for blocks 101 to 107, each with its whole block, fill the buffer,
        /// so the admission of 108 does not consult the policy, cancels no session, leaves
        /// the lanes as they were, does not make 108 the active publisher session, and
        /// keeps the gauge at the limit.
        @ParameterizedTest
        @EnumSource(
                value = BlockSource.class,
                names = {"PUBLISHER", "BACKFILL"})
        @DisplayName("tryAdmit() reports failure and changes nothing while a session has the whole next block")
        void testReportsFailureAndChangesNothingWhileASessionHasTheWholeNextBlock(final BlockSource source) {
            lastVerifiedBlock.set(100L);
            final List<StandInSession> held = admitWholeRun(101L, 107L, source);
            final StandInSession waiting = newSession(108L, source);
            assertThat(toTest.tryAdmit(waiting)).isFalse();
            assertThat(policy.snapshots()).isEmpty();
            assertThat(held)
                    .allSatisfy(session -> assertThat(session.cancelCalls()).isZero());
            assertThat(waiting.cancelCalls()).isZero();
            assertThat(laneKeys(source))
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blocks(101L, 107L));
            assertThat(toTest.activePublisherSession()).isNull();
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority() + evictedLowPriority()).isZero();
        }

        /// This test aims to assert that an admission that reported failure succeeds,
        /// without evicting anything, once the session of the next block completes on its
        /// own: with the last verified block 100, the whole blocks 101 to 107 fill the
        /// buffer and the admission of 108 fails. The session of 101 then completes, so the
        /// next attempt to admit 108 clears it first, finds room and adds 108, without
        /// consulting the policy or cancelling any session.
        @ParameterizedTest
        @EnumSource(
                value = BlockSource.class,
                names = {"PUBLISHER", "BACKFILL"})
        @DisplayName("tryAdmit() admits without evicting once the session of the next block completes")
        void testAdmitsWithoutEvictingOnceTheSessionOfTheNextBlockCompletes(final BlockSource source) {
            lastVerifiedBlock.set(100L);
            final List<StandInSession> held = admitWholeRun(101L, 107L, source);
            final StandInSession waiting = newSession(108L, source);
            assertThat(toTest.tryAdmit(waiting)).isFalse();
            held.getFirst().completeOnItsOwn();
            assertThat(toTest.tryAdmit(waiting)).isTrue();
            assertThat(policy.snapshots()).isEmpty();
            assertThat(held)
                    .allSatisfy(session -> assertThat(session.cancelCalls()).isZero());
            assertThat(laneKeys(source))
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blocks(102L, 108L));
            assertThat(gauge()).isEqualTo(7L);
            assertThat(evictedHighPriority() + evictedLowPriority()).isZero();
        }

        /// This test aims to assert that a full buffer reports failure while the next block
        /// is held only by the active publisher session, still receiving its block, as long
        /// as a publisher is connected to finish it, and makes room once none is: with the
        /// last verified block 100 and one publisher connected, the publisher streams block
        /// 101 and the backfilled blocks 102 to 107 fill the buffer. The admission of the
        /// backfilled block 108 adds nothing and evicts nothing. Once the last publisher
        /// disconnects, nobody finishes 101, so the next attempt evicts the highest
        /// backfilled session, 107, as the first backup candidate, adds 108, and keeps 101
        /// as the active publisher session.
        @Test
        @DisplayName(
                "tryAdmit() reports failure while a connected publisher streams the next block, and makes room once none is connected")
        void testReportsFailureWhileAConnectedPublisherStreamsTheNextBlockAndMakesRoomOnceNoneIsConnected() {
            lastVerifiedBlock.set(100L);
            activePublishers.set(1);
            final StandInSession streaming = publisherSession(101L);
            admit(streaming);
            final List<StandInSession> backfilled = admitRun(102L, 107L, BlockSource.BACKFILL);
            final StandInSession newcomer = newSession(108L, BlockSource.BACKFILL);
            assertThat(toTest.tryAdmit(newcomer)).isFalse();
            assertThat(policy.snapshots()).isEmpty();
            assertThat(backfilled)
                    .allSatisfy(session -> assertThat(session.cancelCalls()).isZero());
            assertThat(toTest.activePublisherSession()).isSameAs(streaming);
            activePublishers.set(0);
            assertThat(toTest.tryAdmit(newcomer)).isTrue();
            assertThat(policy.selections()).containsExactly(backfilled.getLast().sessionKey());
            assertThat(backfilled.getLast().cancelCalls()).isEqualTo(1);
            assertThat(streaming.cancelCalls()).isZero();
            assertThat(toTest.activePublisherSession()).isSameAs(streaming);
            assertThat(evictedLowPriority()).isEqualTo(1L);
        }

        /// This test aims to assert that a full buffer makes room, rather than reporting
        /// failure, while the next block is held only by the active publisher session, which
        /// has not received its whole block, and no publisher is connected: nobody finishes
        /// that block, so waiting for it could last indefinitely. With the last verified
        /// block 100, the publisher streamed the start of block 101 and the backfilled
        /// blocks 102 to 107 fill the buffer. The admission of the backfilled block 108
        /// evicts the highest backfilled session, 107, as the first backup candidate, adds
        /// 108, and keeps 101 as the active publisher session.
        @Test
        @DisplayName("tryAdmit() makes room while the next block is still being streamed and no publisher is connected")
        void testMakesRoomWhileTheNextBlockIsStillBeingStreamedAndNoPublisherIsConnected() {
            lastVerifiedBlock.set(100L);
            final StandInSession streaming = publisherSession(101L);
            admit(streaming);
            final List<StandInSession> backfilled = admitRun(102L, 107L, BlockSource.BACKFILL);
            final StandInSession newcomer = newSession(108L, BlockSource.BACKFILL);
            assertThat(toTest.tryAdmit(newcomer)).isTrue();
            assertThat(policy.selections()).containsExactly(backfilled.getLast().sessionKey());
            assertThat(backfilled.getLast().cancelCalls()).isEqualTo(1);
            assertThat(streaming.cancelCalls()).isZero();
            assertThat(toTest.activePublisherSession()).isSameAs(streaming);
            final List<Long> kept = new ArrayList<>(blocks(102L, 106L));
            kept.add(108L);
            assertThat(toTest.snapshot().lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(kept);
            assertThat(evictedLowPriority()).isEqualTo(1L);
            assertThat(gauge()).isEqualTo(7L);
        }

        /// This test aims to assert that a whole copy of the next block makes a full buffer
        /// report failure even while another copy of it is still being streamed: with the
        /// last verified block 100, the publisher streams block 101, a backfilled copy of
        /// 101 has arrived whole, and the backfilled blocks 102 to 106 fill the buffer, so
        /// the admission of 107 adds nothing and evicts nothing.
        @Test
        @DisplayName("tryAdmit() reports failure while a whole copy of the next block is held beside a streamed copy")
        void testReportsFailureWhileAWholeCopyOfTheNextBlockIsHeldBesideAStreamedCopy() {
            lastVerifiedBlock.set(100L);
            admit(publisherSession(101L));
            admit(newSession(101L, BlockSource.BACKFILL));
            admitRun(102L, 106L, BlockSource.BACKFILL);
            assertThat(toTest.tryAdmit(newSession(107L, BlockSource.BACKFILL))).isFalse();
            assertThat(policy.snapshots()).isEmpty();
            assertThat(toTest.size()).isEqualTo(7);
            assertThat(evictedHighPriority() + evictedLowPriority()).isZero();
        }

        /// This test aims to assert that the buffer never exceeds its limit, even with a
        /// policy that selects nothing: the production policy always selects a session from
        /// a full buffer, but should any policy select none, the admission makes no room,
        /// adds nothing and reports failure. With no block verified yet, the backfilled
        /// blocks 1 to 7 fill a buffer whose policy selects nothing, and the admission of 8
        /// fails and leaves the lanes and the gauge at the limit.
        @Test
        @DisplayName("tryAdmit() never exceeds the limit when the policy selects nothing")
        void testNeverExceedsTheLimitWhenThePolicySelectsNothing() {
            toTest = new ActiveSessionsBuffer(
                    config(), snapshot -> null, lastVerifiedBlock, activePublishers, metrics.sessionHandlerMetrics());
            admitRun(1L, 7L, BlockSource.BACKFILL);
            final StandInSession newcomer = newSession(8L, BlockSource.BACKFILL);
            assertThat(toTest.tryAdmit(newcomer)).isFalse();
            assertThat(toTest.snapshot().lowPrioritySessions())
                    .extracting(SessionKey::blockNumber)
                    .containsExactlyElementsOf(blocks(1L, 7L));
            assertThat(gauge()).isEqualTo(7L);
        }
    }

    /// Tests for finding the sessions of the next block, the block right after the last
    /// verified block: a lane is ordered by block number first and unique id second, and
    /// may hold several sessions for one block, so the buffer must consider every session
    /// of the next block and no session of any other block, whatever the unique ids.
    @Nested
    @DisplayName("Next Block Lookup Tests")
    class NextBlockLookupTests {
        /// This test aims to assert that the buffer considers every session of the next
        /// block in a lane, not only the first, including sessions whose unique ids are the
        /// lowest and the highest possible: with the last verified block 100 and no
        /// publisher connected, two publisher sessions hold block 101 in the high priority
        /// lane, with the unique ids `Long.MIN_VALUE` and `Long.MAX_VALUE`, each with its
        /// whole block or not as given, and the backfilled blocks 102 to 106 fill the
        /// buffer. The admission of the backfilled block 107 reports failure when either
        /// session of 101 has its whole block, the first or the last of the block in the
        /// lane, and makes room only when neither has.
        @ParameterizedTest
        @CsvSource({"true, false, false", "false, true, false", "true, true, false", "false, false, true"})
        @DisplayName(
                "tryAdmit() considers every session of the next block in a lane, from the lowest to the highest unique id")
        void testConsidersEverySessionOfTheNextBlockInALane(
                final boolean firstIsWhole, final boolean lastIsWhole, final boolean expectedAdmitted) {
            lastVerifiedBlock.set(100L);
            final StandInSession first = sessionWithId(101L, Long.MIN_VALUE, BlockSource.PUBLISHER);
            final StandInSession last = sessionWithId(101L, Long.MAX_VALUE, BlockSource.PUBLISHER);
            admit(first);
            if (firstIsWhole) {
                first.markEndOfBlockReceived();
            }
            admit(last);
            if (lastIsWhole) {
                last.markEndOfBlockReceived();
            }
            admitRun(102L, 106L, BlockSource.BACKFILL);
            assertThat(toTest.snapshot().highPrioritySessions()).containsExactly(first.sessionKey(), last.sessionKey());
            assertThat(toTest.tryAdmit(newSession(107L, BlockSource.BACKFILL))).isEqualTo(expectedAdmitted);
        }

        /// This test aims to assert that the sessions of the blocks right below and right
        /// above the next block never count as sessions of the next block, even in the same
        /// lane and with the unique ids closest to it in the lane's order: with the last
        /// verified block 100 and no publisher connected, the high priority lane holds the
        /// whole publisher blocks 100, with the unique id `Long.MAX_VALUE`, and 102, with
        /// the unique id `Long.MIN_VALUE`, around the publisher session still receiving
        /// block 101, and the backfilled blocks 103 to 106 fill the buffer. Only the
        /// session still receiving 101 holds the next block, and nobody finishes it, so the
        /// admission of the backfilled block 107 makes room: it evicts the highest
        /// backfilled session, 106, and keeps 101 as the active publisher session.
        @Test
        @DisplayName(
                "tryAdmit() never counts the sessions of the blocks around the next block, whatever their unique ids")
        void testNeverCountsTheSessionsOfTheBlocksAroundTheNextBlock() {
            lastVerifiedBlock.set(100L);
            final StandInSession below = sessionWithId(100L, Long.MAX_VALUE, BlockSource.PUBLISHER);
            final StandInSession above = sessionWithId(102L, Long.MIN_VALUE, BlockSource.PUBLISHER);
            final StandInSession streaming = publisherSession(101L);
            admit(below);
            below.markEndOfBlockReceived();
            admit(above);
            above.markEndOfBlockReceived();
            admit(streaming);
            final List<StandInSession> backfilled = admitRun(103L, 106L, BlockSource.BACKFILL);
            assertThat(toTest.snapshot().highPrioritySessions())
                    .containsExactly(below.sessionKey(), streaming.sessionKey(), above.sessionKey());
            assertThat(toTest.tryAdmit(newSession(107L, BlockSource.BACKFILL))).isTrue();
            assertThat(policy.selections()).containsExactly(backfilled.getLast().sessionKey());
            assertThat(toTest.activePublisherSession()).isSameAs(streaming);
        }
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

    /// The production eviction policy, built from the configuration of every test.
    private static OrderAwareEvictionPolicy productionPolicy() {
        return new OrderAwareEvictionPolicy(config());
    }

    /// Build a buffer with the recording policy and the configuration of every test.
    private ActiveSessionsBuffer newBuffer() {
        return new ActiveSessionsBuffer(
                config(), policy, lastVerifiedBlock, activePublishers, metrics.sessionHandlerMetrics());
    }

    /// Admit a stand-in session of the given source for each block from the first block
    /// to the last, in ascending order.
    ///
    /// @return the admitted sessions, in order
    private List<StandInSession> admitRun(final long firstBlock, final long lastBlock, final BlockSource source) {
        final List<StandInSession> admitted = new ArrayList<>();
        for (long blockNumber = firstBlock; blockNumber <= lastBlock; blockNumber++) {
            final StandInSession session = newSession(blockNumber, source);
            admit(session);
            admitted.add(session);
        }
        return admitted;
    }

    /// Admit a stand-in publisher session for each block from the first block to the
    /// last, in ascending order, each receiving the end of its block once admitted, as
    /// a block that comes in one batch does.
    ///
    /// @return the admitted sessions, in order
    private List<StandInSession> admitPublisherRun(final long firstBlock, final long lastBlock) {
        final List<StandInSession> admitted = new ArrayList<>();
        for (long blockNumber = firstBlock; blockNumber <= lastBlock; blockNumber++) {
            final StandInSession session = publisherSession(blockNumber);
            admit(session);
            session.markEndOfBlockReceived();
            admitted.add(session);
        }
        return admitted;
    }

    /// Admit a stand-in session of the given source for each block from the first block
    /// to the last, in ascending order, each with its whole block once admitted.
    ///
    /// @return the admitted sessions, in order
    private List<StandInSession> admitWholeRun(final long firstBlock, final long lastBlock, final BlockSource source) {
        final List<StandInSession> admitted;
        if (source == BlockSource.PUBLISHER) {
            admitted = admitPublisherRun(firstBlock, lastBlock);
        } else {
            admitted = admitRun(firstBlock, lastBlock, source);
        }
        return admitted;
    }

    /// The keys of the lane the sessions of the given source are admitted to.
    private NavigableSet<SessionKey> laneKeys(final BlockSource source) {
        return switch (source) {
            case PUBLISHER -> toTest.snapshot().highPrioritySessions();
            case BACKFILL, CLOUD_STORAGE, HISTORY, UNKNOWN -> toTest.snapshot().lowPrioritySessions();
        };
    }

    /// The block numbers from the first block to the last, ascending.
    private static List<Long> blocks(final long firstBlock, final long lastBlock) {
        final List<Long> blocks = new ArrayList<>();
        for (long blockNumber = firstBlock; blockNumber <= lastBlock; blockNumber++) {
            blocks.add(blockNumber);
        }
        return blocks;
    }

    /// A stand-in session for a publisher block.
    private StandInSession publisherSession(final long blockNumber) {
        return newSession(blockNumber, BlockSource.PUBLISHER);
    }

    /// A stand-in session for a block of the given source. A session of any source
    /// other than the publisher has received its whole block, as the handler marks such
    /// a session before it admits it.
    private StandInSession newSession(final long blockNumber, final BlockSource source) {
        return sessionWithId(blockNumber, nextUniqueId++, source);
    }

    /// A stand-in session for a block of the given source with the given unique id. A
    /// session of any source other than the publisher has received its whole block, as
    /// the handler marks such a session before it admits it.
    private static StandInSession sessionWithId(final long blockNumber, final long uniqueId, final BlockSource source) {
        final StandInSession session = new StandInSession(new SessionKey(blockNumber, uniqueId), source);
        if (source != BlockSource.PUBLISHER) {
            session.markEndOfBlockReceived();
        }
        return session;
    }

    /// Admit a stand-in session, asserting that the buffer added it.
    private void admit(final StandInSession session) {
        assertThat(toTest.tryAdmit(session)).isTrue();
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

    /// A session that runs nothing and never touches the buffer. Cancelling it while it
    /// is running makes it complete, as the result handling of a real session does on
    /// the cancelling thread; a test can also make it complete on its own, or produce
    /// its result while its result handling is still running.
    private static final class StandInSession implements BlockVerificationSession {
        /// The key of the session.
        private final SessionKey sessionKey;
        /// The source of the session's block.
        private final BlockSource blockSource;
        /// Raised once the session has produced its result; a cancellation after that stops nothing.
        private final AtomicBoolean resultProduced;
        /// Raised once the session's result has been handled.
        private final AtomicBoolean complete;
        /// Raised once the end of the session's block has been marked.
        private final AtomicBoolean endOfBlockReceived;
        /// The number of calls to [#cancel()].
        private final AtomicInteger cancelCalls;

        /// Constructor.
        private StandInSession(final SessionKey sessionKey, final BlockSource blockSource) {
            this.sessionKey = sessionKey;
            this.blockSource = blockSource;
            this.resultProduced = new AtomicBoolean(false);
            this.complete = new AtomicBoolean(false);
            this.endOfBlockReceived = new AtomicBoolean(false);
            this.cancelCalls = new AtomicInteger(0);
        }

        /// {@inheritDoc}
        @Override
        public SessionKey sessionKey() {
            return sessionKey;
        }

        /// {@inheritDoc}
        @Override
        public BlockSource blockSource() {
            return blockSource;
        }

        /// {@inheritDoc}
        @Override
        public void start() {
            // nothing runs
        }

        /// {@inheritDoc}
        /// ---
        /// Stops a running stand-in, which makes it complete.
        @Override
        public boolean cancel() {
            cancelCalls.incrementAndGet();
            final boolean stopped = resultProduced.compareAndSet(false, true);
            if (stopped) {
                complete.set(true);
            }
            return stopped;
        }

        /// {@inheritDoc}
        @Override
        public void markEndOfBlockReceived() {
            endOfBlockReceived.set(true);
        }

        /// {@inheritDoc}
        @Override
        public boolean isEndOfBlockReceived() {
            return endOfBlockReceived.get();
        }

        /// {@inheritDoc}
        @Override
        public boolean isComplete() {
            return complete.get();
        }

        /// {@inheritDoc}
        @Override
        public ConcurrentLinkedDeque<BlockItems> getBlockItemsDeque() {
            return new ConcurrentLinkedDeque<>();
        }

        /// Produce a result and handle it, as a session whose verification ended on its
        /// own does.
        private void completeOnItsOwn() {
            resultProduced.set(true);
            complete.set(true);
        }

        /// Produce a result while its result handling is still running: a cancellation
        /// stops nothing any more, and the session is not complete yet.
        private void produceResultWhileItIsStillBeingHandled() {
            resultProduced.set(true);
        }

        /// The number of calls to [#cancel()] so far.
        private int cancelCalls() {
            return cancelCalls.get();
        }
    }
}
