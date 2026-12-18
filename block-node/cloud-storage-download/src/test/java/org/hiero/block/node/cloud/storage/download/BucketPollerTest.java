// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.cloud.storage.download;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.matches;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.hedera.bucky.S3Client;
import com.hedera.bucky.S3ResponseException;
import com.hedera.hapi.block.stream.output.BlockHeader;
import com.hedera.hapi.node.base.NodeAddress;
import com.hedera.hapi.node.base.NodeAddressBook;
import com.hedera.hapi.node.base.Timestamp;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.RangedNodeAddressBook;
import org.hiero.block.api.RosterEntry;
import org.hiero.block.api.TssData;
import org.hiero.block.api.TssRoster;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.base.CompressionType;
import org.hiero.block.node.cloud.storage.download.CloudStorageDownloadPlugin.MetricsHolder;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockHandler;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;

@Timeout(value = 30, unit = TimeUnit.SECONDS)
class BucketPollerTest {

    private static final String PREFIX = "blocks";
    private static final long THRESHOLD = 10L;

    private final S3Client s3Client = mock(S3Client.class);
    private final TestBlockMessagingFacility messaging = new TestBlockMessagingFacility();
    private final ExecutorService downloader = Executors.newVirtualThreadPerTaskExecutor();
    private final MetricsHolder metrics =
            MetricsHolder.createMetrics(MetricRegistry.builder().build());
    private final Persistence persistence = new Persistence();
    private RecordingPoller recordingPoller;

    /// The download deadline of the next [#pullingPoller(int, int, long)].
    private long downloadDeadlineMs = 60_000L;

    /// The consensus timestamp in the header of the blocks put in the bucket; none when `null`.
    private Timestamp consensusTimestamp = Timestamp.newBuilder().seconds(1L).build();

    @BeforeEach
    void setUp() throws Exception {
        // no block is in the bucket unless a test lists it
        when(s3Client.listObjectsPage(anyString(), any(), any(), anyInt()))
                .thenReturn(new S3Client.ListPage(List.of(), null));
        messaging.registerUnverifiedBlockHandler(persistence, false, "persistence");
        recordingPoller = new RecordingPoller(config(10, 50, 3_600_000L), s3Client, messaging, downloader, metrics);
    }

    @AfterEach
    void tearDown() {
        downloader.shutdownNow();
    }

    private static CloudStorageDownloadConfig config(
            final int downloadWindow, final int maxBlocksInFlight, final long pollIntervalMs) {
        return new CloudStorageDownloadConfig(
                "http://localhost:9000",
                "us-east-1",
                "blocks",
                "access",
                "secret",
                PREFIX,
                pollIntervalMs,
                THRESHOLD,
                downloadWindow,
                maxBlocksInFlight,
                10_000L);
    }

    /// A poller that really pulls, with no bound on the blocks in flight to speak of.
    private BucketPoller pullingPoller(final int downloadWindow) {
        return pullingPoller(downloadWindow, 50, 3_600_000L);
    }

    /// A poller that really pulls, its submissions recorded by [#persistence].
    private BucketPoller pullingPoller(
            final int downloadWindow, final int maxBlocksInFlight, final long pollIntervalMs) {
        final BucketPoller poller = new BucketPoller(
                config(downloadWindow, maxBlocksInFlight, pollIntervalMs),
                s3Client,
                messaging,
                downloader,
                metrics,
                downloadDeadlineMs);
        persistence.poller = poller;
        return poller;
    }

    /// Makes the probe of a block in a node folder find it.
    private void probeFinds(final long nodeId, final long block) throws Exception {
        final String key = BlockKeys.blockKey(PREFIX, nodeId, block);
        when(s3Client.listObjectsPage(key, null, null, 1)).thenReturn(new S3Client.ListPage(List.of(key), null));
    }

    private void verifyProbed(final long nodeId, final long block) throws Exception {
        verify(s3Client).listObjectsPage(BlockKeys.blockKey(PREFIX, nodeId, block), null, null, 1);
    }

    private void blocksPresent(final long nodeId, final long first, final long last) throws Exception {
        for (long blockNumber = first; blockNumber <= last; blockNumber++) {
            blockPresent(nodeId, blockNumber, blockNumber);
        }
    }

    /// Puts a block file under the key of `blockNumber` whose header says `headerNumber`.
    private void blockPresent(final long nodeId, final long blockNumber, final long headerNumber) throws Exception {
        final BlockUnparsed block = BlockUnparsed.newBuilder()
                .blockItems(BlockItemUnparsed.newBuilder()
                        .blockHeader(BlockHeader.PROTOBUF.toBytes(BlockHeader.newBuilder()
                                .number(headerNumber)
                                .blockTimestamp(consensusTimestamp)
                                .build()))
                        .build())
                .build();
        final byte[] file = CompressionType.ZSTD.compress(
                BlockUnparsed.PROTOBUF.toBytes(block).toByteArray());
        when(s3Client.openObjectStream(BlockKeys.blockKey(PREFIX, nodeId, blockNumber)))
                .thenReturn(new ByteArrayInputStream(file));
    }

    /// Polls until a pull submits a block. With three or more roster nodes the probe looks in only
    /// two random folders, so it can miss the one folder the test made it find; a miss changes
    /// nothing, so the next poll simply probes again.
    private void pollUntilPulled(final BucketPoller poller) {
        for (int attempt = 0; attempt < 100 && persistence.submitted.isEmpty(); attempt++) {
            poller.poll();
        }
    }

    private void assertCounts(final long pulled, final long alreadyStored) {
        assertThat(metrics.blocksSubmitted().get()).as("submitted").isEqualTo(pulled);
        assertThat(metrics.blocksAlreadyStored().get()).as("already stored").isEqualTo(alreadyStored);
    }

    private static BlockRange range(final long start, final long end) {
        return BlockRange.newBuilder().rangeStart(start).rangeEnd(end).build();
    }

    private static StoredBlocksNotification stored(final BlockRange... ranges) {
        return new StoredBlocksNotification(List.of(ranges));
    }

    private static List<Long> blocks(final long first, final long last) {
        final List<Long> numbers = new ArrayList<>();
        for (long blockNumber = first; blockNumber <= last; blockNumber++) {
            numbers.add(blockNumber);
        }
        return numbers;
    }

    /// A TSS data notification whose current roster holds the given node IDs.
    private static TssDataNotification roster(final long... nodeIds) {
        final List<RosterEntry> entries = new ArrayList<>();
        for (final long nodeId : nodeIds) {
            entries.add(RosterEntry.newBuilder().nodeId(nodeId).build());
        }
        return new TssDataNotification(TssData.newBuilder()
                .currentRoster(TssRoster.newBuilder().rosterEntries(entries).build())
                .build());
    }

    @Test
    @DisplayName("The node IDs come from the current roster; no TSS data means none")
    void nodeIdsFromRoster() {
        recordingPoller.handleTssDataUpdate(roster(3L, 4L));
        assertThat(recordingPoller.nodeIds()).containsExactly(3L, 4L);
        recordingPoller.handleTssDataUpdate(new TssDataNotification(null));
        assertThat(recordingPoller.nodeIds()).isEmpty();
    }

    /// An address book holding the given node IDs, in effect from `startBlock` to `endBlock`
    /// (`-1` for open-ended).
    private static RangedNodeAddressBook addressBook(
            final long startBlock, final long endBlock, final long... nodeIds) {
        final List<NodeAddress> addresses = new ArrayList<>();
        for (final long nodeId : nodeIds) {
            addresses.add(NodeAddress.newBuilder().nodeId(nodeId).build());
        }
        return RangedNodeAddressBook.newBuilder()
                .addressBook(NodeAddressBook.newBuilder().nodeAddress(addresses).build())
                .startBlock(startBlock)
                .endBlock(endBlock)
                .build();
    }

    private static AddressBookHistoryNotification history(final RangedNodeAddressBook... addressBooks) {
        return new AddressBookHistoryNotification(RangedAddressBookHistory.newBuilder()
                .addressBooks(List.of(addressBooks))
                .build());
    }

    @Test
    @DisplayName("Without a TSS roster the node IDs come from the address book; a later roster replaces them")
    void nodeIdsFromAddressBookUntilRoster() {
        recordingPoller.handleAddressBookHistoryUpdate(history(addressBook(0, -1, 3L, 4L, 5L)));
        assertThat(recordingPoller.nodeIds()).containsExactly(3L, 4L, 5L);
        recordingPoller.handleTssDataUpdate(roster(7L));
        assertThat(recordingPoller.nodeIds()).containsExactly(7L);
        recordingPoller.handleAddressBookHistoryUpdate(history(addressBook(0, -1, 3L, 4L, 5L, 6L)));
        assertThat(recordingPoller.nodeIds()).containsExactly(7L);
    }

    @Test
    @DisplayName("A TSS roster with no entries leaves the node IDs to the address book")
    void emptyRosterFallsBackToAddressBook() {
        recordingPoller.handleAddressBookHistoryUpdate(history(addressBook(0, -1, 3L, 4L)));
        recordingPoller.handleTssDataUpdate(roster());
        assertThat(recordingPoller.nodeIds()).containsExactly(3L, 4L);
    }

    @Test
    @DisplayName("The address book in effect for the next block to store is used, the newest one past every range")
    void addressBookForNextBlock() {
        recordingPoller.handleStoredBlocksUpdate(stored(range(0, 99)));
        recordingPoller.handleAddressBookHistoryUpdate(
                history(addressBook(0, 99, 3L), addressBook(100, 199, 4L), addressBook(250, 299, 5L)));
        assertThat(recordingPoller.nodeIds()).containsExactly(4L);
        recordingPoller.handleStoredBlocksUpdate(stored(range(0, 209)));
        assertThat(recordingPoller.nodeIds()).containsExactly(5L);
    }

    @Test
    @DisplayName("With nothing stored the probe looks for the block of the threshold minus one")
    void probeWithNothingStored() throws Exception {
        recordingPoller.handleTssDataUpdate(roster(3L));
        recordingPoller.poll();
        verifyProbed(3L, THRESHOLD - 1);
    }

    @Test
    @DisplayName("The probe follows the last stored block")
    void probeFollowsStoredBlocks() throws Exception {
        recordingPoller.handleTssDataUpdate(roster(3L));
        recordingPoller.handleStoredBlocksUpdate(stored(range(0, 49), range(60, 99)));
        assertThat(recordingPoller.lastStored()).isEqualTo(99L);
        recordingPoller.poll();
        verifyProbed(3L, 99L + THRESHOLD);
    }

    @Test
    @DisplayName("No roster node IDs: the probe does nothing")
    void noNodeIdsNoProbe() {
        recordingPoller.poll();
        verifyNoInteractions(s3Client);
        assertThat(recordingPoller.pulls).isEmpty();
    }

    @Test
    @DisplayName("Probe block absent in two folders: no pull and exactly two probe requests")
    void probeBlockAbsentInTwoFolders() throws Exception {
        recordingPoller.handleTssDataUpdate(roster(3L, 4L, 5L));
        recordingPoller.poll();
        verify(s3Client, times(2)).listObjectsPage(anyString(), any(), any(), anyInt());
        verify(s3Client, never()).openObjectStream(anyString());
        assertThat(recordingPoller.pulls).isEmpty();
    }

    @Test
    @DisplayName("Probe block only in the second folder probed: pull from that node")
    void probeBlockInSecondFolder() throws Exception {
        recordingPoller.handleTssDataUpdate(roster(3L, 4L));
        probeFinds(4L, THRESHOLD - 1);
        recordingPoller.poll();
        assertThat(recordingPoller.pulls).containsExactly(new Pull(-1L, THRESHOLD - 1, 4L));
    }

    @Test
    @DisplayName("Behind by the threshold: the range is submitted in order, only from the source node's folder")
    void pullsRangeInOrderFromSourceNode() throws Exception {
        final BucketPoller poller = pullingPoller(3);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(4L, 4 + THRESHOLD);
        blocksPresent(4L, 5, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertCounts(THRESHOLD, 0);
        verify(s3Client, never()).openObjectStream(matches("blocks/3/.*\\.blk\\.zstd"));
        // the completed pull probes again at once, from the last submitted block
        verifyProbed(4L, 4 + 2 * THRESHOLD);
    }

    @Test
    @DisplayName("The whole range is submitted without any persisted notification, and the poll returns")
    void submitsWholeRangeWithoutWaiting() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        assertTimeoutPreemptively(Duration.ofSeconds(10), poller::poll);
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertCounts(THRESHOLD, 0);
    }

    @Test
    @DisplayName(
            "A completed pull probes again at once and does not repeat its range before the stored blocks catch up")
    void completedPullProbesAgainWithoutRepeating() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        probeFinds(3L, THRESHOLD - 1);
        probeFinds(3L, 2 * THRESHOLD - 1);
        blocksPresent(3L, 0, 2 * THRESHOLD - 1);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(0, 2 * THRESHOLD - 1));
        assertCounts(2 * THRESHOLD, 0);
    }

    @Test
    @DisplayName("The next poll does not submit the blocks already submitted, and probes after the last of them")
    void nextPollDoesNotResubmit() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertCounts(THRESHOLD, 0);
        // each poll probed after the last submitted block, not after the last stored one
        verify(s3Client, times(2)).listObjectsPage(BlockKeys.blockKey(PREFIX, 3L, 4 + 2 * THRESHOLD), null, null, 1);
    }

    @Test
    @DisplayName("A pull ends once the blocks in flight reach the bound")
    void inFlightBoundEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10, 3, 3_600_000L);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
        assertCounts(3, 0);
        // nothing is stored yet, so the next poll submits nothing either
        probeFinds(3L, 7 + THRESHOLD);
        blocksPresent(3L, 8, 7 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
        assertCounts(3, 0);
    }

    @Test
    @DisplayName("A stored blocks update releases the blocks in flight and the next pull goes on after the last one")
    void storedBlocksUpdateReleasesInFlight() throws Exception {
        final BucketPoller poller = pullingPoller(10, 3, 3_600_000L);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
        poller.handleStoredBlocksUpdate(stored(range(0, 6)));
        probeFinds(3L, 7 + THRESHOLD);
        blocksPresent(3L, 8, 7 + THRESHOLD);
        poller.poll();
        // blocks 8 and 9 fill the bound again, the pull neither repeats 7 nor starts before it
        assertThat(persistence.submitted).containsExactly(5L, 6L, 7L, 8L, 9L);
        assertCounts(5, 0);
    }

    @Test
    @DisplayName(
            "Submissions that neither a stored block nor a new submission follows for a few polls are submitted again")
    void stalledSubmissionsAreSubmittedAgain() throws Exception {
        final BucketPoller poller = pullingPoller(10, 50, 20L);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        // more than four poll intervals with no progress
        Thread.sleep(300L);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
        expected.addAll(blocks(5, 4 + THRESHOLD));
        assertThat(persistence.submitted).containsExactlyElementsOf(expected);
        assertCounts(2 * THRESHOLD, 0);
    }

    @Test
    @DisplayName("A block stored by another source before its window starts is not downloaded")
    void blockStoredBeforeItsWindowIsNotDownloaded() throws Exception {
        final BucketPoller poller = pullingPoller(2);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        persistence.storeOnSubmit.put(5L, stored(range(0, 5), range(7, 7)));
        poller.poll();
        assertThat(persistence.submitted).doesNotContain(7L).contains(5L, 6L, 8L, 4 + THRESHOLD);
        assertCounts(THRESHOLD - 1, 1);
        verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L));
    }

    @Test
    @DisplayName("A block stored by another source while it downloads is not submitted")
    void blockStoredDuringDownloadIsNotSubmitted() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        persistence.storeOnSubmit.put(5L, stored(range(0, 6)));
        poller.poll();
        assertThat(persistence.submitted).doesNotContain(6L).contains(5L, 7L, 4 + THRESHOLD);
        assertCounts(THRESHOLD - 1, 1);
    }

    @ParameterizedTest
    @EnumSource(
            value = FailureType.class,
            names = {
                "BAD_BLOCK_PROOF",
                "UNABLE_TO_PARSE",
                "MISSING_MANDATORY_ITEM",
                "MISSING_MANDATORY_FIELD",
                "UNRECOGNIZED_PROOF_TYPE",
                "UNSUPPORTED_STREAM_FORMAT"
            })
    @DisplayName("A copy that fails verification for its content is rejected, and the next poll takes the block from"
            + " another folder")
    void copyFaultIsTakenFromAnotherFolderNextPoll(final FailureType failureType) throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        verifyFailed(poller, 6L, FailureInfo.standard(failureType));
        assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
        blockPresent(4L, 6L, 6L);
        poller.poll();
        // only block 6 is submitted again, now from node 4
        final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
        expected.add(6L);
        assertThat(persistence.submitted).containsExactlyElementsOf(expected);
        assertThat(metrics.blocksVerificationFailed().get()).isZero();
        assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
        verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 6L));
        verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 7L));
    }

    @Test
    @DisplayName("When every folder's copy of a block failed verification the pull ends as verification failed")
    void everyFolderRejectedEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
        blocksPresent(3L, 6, 5 + THRESHOLD);
        blockPresent(4L, 6L, 6L);
        poller.poll();
        final int submittedBefore = persistence.submitted.size();
        verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
        blocksPresent(3L, 6, 5 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).hasSize(submittedBefore);
        assertThat(metrics.blocksVerificationFailed().get()).isEqualTo(1L);
        assertThat(metrics.copiesRejected().get()).isEqualTo(2L);
    }

    @Test
    @DisplayName("With one node in the roster a failed verification ends the next pull, since there is no other copy")
    void failedVerificationWithOneNodeEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
        blocksPresent(3L, 6, 5 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertThat(metrics.blocksVerificationFailed().get()).isEqualTo(1L);
        assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
    }

    @Test
    @DisplayName("A failed verification with no copy in the other folders ends the next pull as not present")
    void failedVerificationWithNoOtherCopyEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
        blocksPresent(3L, 6, 5 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertThat(metrics.blocksNotPresent().get()).isEqualTo(1L);
        assertThat(metrics.blocksVerificationFailed().get()).isZero();
        verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 6L));
    }

    @Test
    @DisplayName("A fallback copy that fails verification is not read again, the folders before it are")
    void failedVerificationOfFallbackCopyIsNotReadAgain() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        corruptPresent(3L, 6L);
        blockPresent(4L, 6L, 6L);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
        blocksPresent(3L, 6, 5 + THRESHOLD);
        corruptPresent(3L, 6L);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        // the corrupt source copy twice, and the fallback copy that failed verification
        assertThat(metrics.copiesRejected().get()).isEqualTo(3L);
        assertThat(metrics.blocksDownloadFailed().get()).isEqualTo(1L);
        verify(s3Client, times(1)).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 6L));
        verify(s3Client, times(2)).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 6L));
    }

    @Test
    @DisplayName("A block whose persistence failed is submitted again on its own by the next poll")
    void failedPersistenceIsSubmittedAgain() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        poller.handlePersisted(new PersistedNotification(6L, false, 0, BlockSource.CLOUD_STORAGE));
        blockPresent(3L, 6L, 6L);
        poller.poll();
        final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
        expected.add(6L);
        assertThat(persistence.submitted).containsExactlyElementsOf(expected);
        assertThat(metrics.blocksVerificationFailed().get()).isZero();
        assertThat(metrics.copiesRejected().get()).isZero();
    }

    @Test
    @DisplayName("A failed persistence of a block another source submitted changes nothing")
    void failedPersistenceOfOtherSourceChangesNothing() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        poller.handlePersisted(new PersistedNotification(6L, false, 0, BlockSource.PUBLISHER));
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
    }

    @ParameterizedTest
    @EnumSource(
            value = FailureType.class,
            names = {
                "CANCELLED",
                "CANCELLED_INCOMPLETE",
                "MISSING_VERIFICATION_DATA",
                "UNSUPPORTED_HAPI_VERSION",
                "UNSUPPORTED_ITEM_TYPE",
                "UNKNOWN_ERROR"
            })
    @DisplayName("A verification failure not caused by the copy submits the block again without rejecting the folder")
    void verificationFailureNotCausedByTheCopySubmitsAgain(final FailureType failureType) throws Exception {
        assertNotRejected(FailureInfo.standard(failureType));
    }

    /// Block 6 of a pull from node 3 fails verification with the given failure: the next poll
    /// submits only it again, from any folder since none is rejected.
    private void assertNotRejected(final FailureInfo failure) throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        probeFinds(3L, 5 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        blockPresent(4L, 6L, 6L);
        poller.poll();
        verifyFailed(poller, 6L, failure);
        assertThat(metrics.copiesRejected().get()).isZero();
        blockPresent(3L, 6L, 6L);
        blockPresent(4L, 6L, 6L);
        poller.poll();
        final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
        expected.add(6L);
        assertThat(persistence.submitted).containsExactlyElementsOf(expected);
        assertThat(metrics.copiesRejected().get()).isZero();
        assertThat(metrics.blocksVerificationFailed().get()).isZero();
    }

    /// Reports that the copy of a block submitted from the bucket failed verification.
    private void verifyFailed(final BucketPoller poller, final long blockNumber, final FailureInfo failure) {
        poller.handleFailedVerification(new VerificationNotification(failure, blockNumber, BlockSource.CLOUD_STORAGE));
    }

    @Test
    @DisplayName("A block in no folder ends the pull as not present; the blocks before it are submitted")
    void missingBlockEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 6);
        blocksPresent(3L, 8, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L);
        assertCounts(2, 0);
        assertThat(metrics.blocksNotPresent().get()).isEqualTo(1L);
        assertThat(metrics.blocksDownloadFailed().get()).isZero();
        assertThat(metrics.copiesRejected().get()).isZero();
        assertThat(metrics.requestFailures().get()).isZero();
        verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 7L));
    }

    @Test
    @DisplayName(
            "An error response or a network error on the probe counts one request failure and probes no other folder")
    void probeStorageFaultIsCounted() throws Exception {
        recordingPoller.handleTssDataUpdate(roster(3L, 4L));
        when(s3Client.listObjectsPage(anyString(), any(), any(), anyInt()))
                .thenThrow(new S3ResponseException(500, null, null))
                .thenThrow(new IOException("connection reset"));
        recordingPoller.poll();
        assertThat(metrics.requestFailures().get()).isEqualTo(1L);
        recordingPoller.poll();
        assertThat(metrics.requestFailures().get()).isEqualTo(2L);
        verify(s3Client, times(2)).listObjectsPage(anyString(), any(), any(), anyInt());
        assertThat(recordingPoller.pulls).isEmpty();
    }

    @Test
    @DisplayName("An error response on a download counts one request failure and ends the pull")
    void downloadErrorResponseEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        blocksPresent(4L, 5, 4 + THRESHOLD);
        when(s3Client.openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L)))
                .thenThrow(new S3ResponseException(500, null, null));
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L);
        assertCounts(2, 0);
        assertThat(metrics.requestFailures().get()).isEqualTo(1L);
        verify(s3Client, never()).openObjectStream(matches("blocks/4/.*"));
    }

    @Test
    @DisplayName("A network error while reading a download counts one request failure and ends the pull")
    void downloadReadErrorEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        blocksPresent(4L, 5, 4 + THRESHOLD);
        when(s3Client.openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L))).thenReturn(new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("connection reset");
            }
        });
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L);
        assertThat(metrics.requestFailures().get()).isEqualTo(1L);
        verify(s3Client, never()).openObjectStream(matches("blocks/4/.*"));
    }

    @Test
    @DisplayName("A download whose body stalls is abandoned at the deadline and counted as a request failure")
    void stalledDownloadIsAbandonedAtTheDeadline() throws Exception {
        downloadDeadlineMs = 200L;
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        final CountDownLatch released = new CountDownLatch(1);
        when(s3Client.openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L))).thenReturn(new InputStream() {
            @Override
            public int read() throws IOException {
                try {
                    // blocks until the download is cancelled
                    released.await();
                } catch (final InterruptedException e) {
                    throw new InterruptedIOException("cancelled");
                }
                return -1;
            }
        });
        assertTimeoutPreemptively(Duration.ofSeconds(10), poller::poll);
        assertThat(persistence.submitted).containsExactly(5L, 6L);
        assertThat(metrics.requestFailures().get()).isEqualTo(1L);
    }

    @Test
    @DisplayName("A corrupt source copy is taken from another folder for that block only")
    void corruptSourceCopyFallsBack() throws Exception {
        final BucketPoller poller = sourceNode3WithBlock7InNode4();
        corruptPresent(3L, 7L);
        poller.poll();
        assertFallbackForBlock7Only();
        assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
        // the corrupt copy was read in full too
        assertThat(metrics.copiesDownloaded().get()).isEqualTo(THRESHOLD + 1);
        assertThat(metrics.copyLatencyNs().get()).isPositive();
    }

    @Test
    @DisplayName("A source copy with another block number is taken from another folder for that block only")
    void wrongNumberSourceCopyFallsBack() throws Exception {
        final BucketPoller poller = sourceNode3WithBlock7InNode4();
        blockPresent(3L, 7L, 8L);
        poller.poll();
        assertFallbackForBlock7Only();
        assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
    }

    @Test
    @DisplayName("A source copy whose header has no timestamp is taken from another folder without being submitted")
    void noTimestampSourceCopyFallsBack() throws Exception {
        final BucketPoller poller = sourceNode3WithBlock7InNode4();
        consensusTimestamp = null;
        blockPresent(3L, 7L, 7L);
        poller.poll();
        assertFallbackForBlock7Only();
        assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
        assertThat(metrics.blocksVerificationFailed().get()).isZero();
    }

    @Test
    @DisplayName("A missing source copy is taken from another folder for that block only and is not a rejected copy")
    void missingSourceCopyFallsBack() throws Exception {
        final BucketPoller poller = sourceNode3WithBlock7InNode4();
        when(s3Client.openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L))).thenReturn(null);
        poller.poll();
        assertFallbackForBlock7Only();
        assertThat(metrics.copiesRejected().get()).isZero();
        // a missing object is not a downloaded copy
        assertThat(metrics.copiesDownloaded().get()).isEqualTo(THRESHOLD);
    }

    @Test
    @DisplayName("The persisted notification of the probe block sets its latency from its consensus timestamp")
    void probeBlockLatency() throws Exception {
        final Instant consensusTime = Instant.now().minusSeconds(60);
        consensusTimestamp = Timestamp.newBuilder()
                .seconds(consensusTime.getEpochSecond())
                .nanos(consensusTime.getNano())
                .build();
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertThat(metrics.probeBlockLatencyMs().get()).isZero();
        // another block persisting does not set it
        poller.handlePersisted(new PersistedNotification(5L, true, 0, BlockSource.CLOUD_STORAGE));
        assertThat(metrics.probeBlockLatencyMs().get()).isZero();
        poller.handlePersisted(new PersistedNotification(4 + THRESHOLD, true, 0, BlockSource.CLOUD_STORAGE));
        assertThat(metrics.probeBlockLatencyMs().get()).isBetween(60_000L, 120_000L);
    }

    @Test
    @DisplayName("A pull that ends before the probe block leaves its latency unchanged")
    void probeBlockLatencyUnchangedByEarlyEnd() throws Exception {
        consensusTimestamp = Timestamp.newBuilder()
                .seconds(Instant.now().minusSeconds(60).getEpochSecond())
                .build();
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 6);
        blocksPresent(3L, 8, 4 + THRESHOLD);
        poller.poll();
        assertThat(persistence.submitted).containsExactly(5L, 6L);
        poller.handlePersisted(new PersistedNotification(6L, true, 0, BlockSource.CLOUD_STORAGE));
        assertThat(metrics.probeBlockLatencyMs().get()).isZero();
    }

    @Test
    @DisplayName("No usable copy in any folder: a download failure ends the pull, the blocks before it are submitted")
    void noUsableCopyEndsThePull() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(3L, 4L, 5L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        corruptPresent(3L, 7L);
        blockPresent(4L, 7L, 8L);
        pollUntilPulled(poller);
        assertThat(persistence.submitted).containsExactly(5L, 6L);
        assertCounts(2, 0);
        assertThat(metrics.blocksDownloadFailed().get()).isEqualTo(1L);
        assertThat(metrics.blocksNotPresent().get()).isZero();
        assertThat(metrics.copiesRejected().get()).isEqualTo(2L);
        assertThat(metrics.requestFailures().get()).isZero();
        // the source node's folder first, then every other folder, in an order that is random
        for (final long other : List.of(4L, 5L)) {
            final InOrder inOrder = inOrder(s3Client);
            inOrder.verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L));
            inOrder.verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, other, 7L));
        }
    }

    /// A pull of blocks 5 to 14 from node 3, with a good block 7 in node 4's folder as well.
    private BucketPoller sourceNode3WithBlock7InNode4() throws Exception {
        final BucketPoller poller = pullingPoller(10);
        poller.handleTssDataUpdate(roster(4L, 3L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        blockPresent(4L, 7L, 7L);
        return poller;
    }

    /// Every block is submitted, block 7 from node 4's folder and every other one from node 3's.
    private void assertFallbackForBlock7Only() throws Exception {
        assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
        assertCounts(THRESHOLD, 0);
        verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 7L));
        verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 8L));
        verify(s3Client).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 8L));
        assertThat(metrics.blocksDownloadFailed().get()).isZero();
        assertThat(metrics.blocksNotPresent().get()).isZero();
    }

    /// Puts an object under the key of a block that is not valid zstd.
    private void corruptPresent(final long nodeId, final long blockNumber) throws Exception {
        when(s3Client.openObjectStream(BlockKeys.blockKey(PREFIX, nodeId, blockNumber)))
                .thenReturn(new ByteArrayInputStream("not zstd".getBytes(StandardCharsets.UTF_8)));
    }

    /// A pull of blocks 5 to 14 from node 3 of a roster of nodes 3 and 4, with the given download
    /// window and bound of blocks in flight, and nothing in the bucket past block 14.
    private BucketPoller pulledFiveToFourteen(final int downloadWindow, final int maxBlocksInFlight) throws Exception {
        final BucketPoller poller = pullingPoller(downloadWindow, maxBlocksInFlight, 3_600_000L);
        poller.handleTssDataUpdate(roster(3L, 4L));
        poller.handleStoredBlocksUpdate(stored(range(0, 4)));
        probeFinds(3L, 4 + THRESHOLD);
        blocksPresent(3L, 5, 4 + THRESHOLD);
        poller.poll();
        return poller;
    }

    @Nested
    @DisplayName("Failed blocks are submitted again on their own")
    class FailedBlockRetry {

        @Test
        @DisplayName("A verification failure after later blocks were submitted resubmits only the failed block")
        void lateVerificationFailureResubmitsOnlyTheFailedBlock() throws Exception {
            final BucketPoller poller = pulledFiveToFourteen(10, 50);
            assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
            verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
            blockPresent(4L, 6L, 6L);
            poller.poll();
            final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
            expected.add(6L);
            assertThat(persistence.submitted).containsExactlyElementsOf(expected);
            // the later blocks were neither downloaded nor sent again
            verify(s3Client, times(1)).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L));
            verify(s3Client, times(1)).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 6L));
            verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 7L));
            // the submitted mark did not move back: each poll probed after block 14 only
            verify(s3Client, times(2))
                    .listObjectsPage(BlockKeys.blockKey(PREFIX, 3L, 4 + 2 * THRESHOLD), null, null, 1);
            verify(s3Client, times(2))
                    .listObjectsPage(BlockKeys.blockKey(PREFIX, 4L, 4 + 2 * THRESHOLD), null, null, 1);
            assertThat(metrics.copiesRejected().get()).isEqualTo(1L);
        }

        @Test
        @DisplayName("An informational verification failure does not resubmit the block")
        void informationalFailureDoesNotResubmit() throws Exception {
            final BucketPoller poller = pulledFiveToFourteen(10, 50);
            verifyFailed(poller, 6L, FailureInfo.informational(FailureType.BAD_BLOCK_PROOF));
            blockPresent(4L, 6L, 6L);
            poller.poll();
            assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
            assertThat(metrics.copiesRejected().get()).isZero();
        }

        @Test
        @DisplayName("A retry does not count against the blocks in flight bound")
        void retryIsNotBoundedByInFlight() throws Exception {
            final BucketPoller poller = pulledFiveToFourteen(10, 3);
            assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
            verifyFailed(poller, 6L, FailureInfo.standard(FailureType.CANCELLED));
            blockPresent(3L, 6L, 6L);
            poller.poll();
            // the bound is still reached, so nothing new goes out, but the failed block does
            assertThat(persistence.submitted).containsExactly(5L, 6L, 7L, 6L);
        }

        @Test
        @DisplayName("At the in flight limit a poll downloads nothing and submits nothing")
        void atTheLimitAPollDownloadsNothing() throws Exception {
            final BucketPoller poller = pulledFiveToFourteen(10, 3);
            assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
            clearInvocations(s3Client);
            probeFinds(3L, 7 + THRESHOLD);
            blocksPresent(3L, 8, 7 + THRESHOLD);
            poller.poll();
            verify(s3Client, never()).openObjectStream(anyString());
            verifyNoInteractions(s3Client);
            assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
        }

        @Test
        @DisplayName("The bound is checked before each window, so a window past it is not downloaded")
        void boundIsCheckedBeforeEachWindow() throws Exception {
            final BucketPoller poller = pullingPoller(2, 3, 3_600_000L);
            poller.handleTssDataUpdate(roster(3L));
            poller.handleStoredBlocksUpdate(stored(range(0, 4)));
            probeFinds(3L, 4 + THRESHOLD);
            blocksPresent(3L, 5, 4 + THRESHOLD);
            poller.poll();
            assertThat(persistence.submitted).containsExactly(5L, 6L, 7L);
            verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 9L));
            verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 10L));
        }

        @Test
        @DisplayName("The probe block latency is set when the stored blocks update comes before the persisted one")
        void probeLatencyWhenStoredUpdateComesFirst() throws Exception {
            final Instant consensusTime = Instant.now().minusSeconds(60);
            consensusTimestamp = Timestamp.newBuilder()
                    .seconds(consensusTime.getEpochSecond())
                    .nanos(consensusTime.getNano())
                    .build();
            final BucketPoller poller = pulledFiveToFourteen(10, 50);
            assertThat(metrics.probeBlockLatencyMs().get()).isZero();
            poller.handleStoredBlocksUpdate(stored(range(0, 4 + THRESHOLD)));
            assertThat(metrics.probeBlockLatencyMs().get()).isZero();
            poller.handlePersisted(new PersistedNotification(4 + THRESHOLD, true, 0, BlockSource.CLOUD_STORAGE));
            assertThat(metrics.probeBlockLatencyMs().get()).isBetween(60_000L, 120_000L);
        }

        @Test
        @DisplayName("A failed persistence of our block queues only that block")
        void failedPersistenceQueuesOnlyThatBlock() throws Exception {
            final BucketPoller poller = pulledFiveToFourteen(10, 50);
            poller.handlePersisted(new PersistedNotification(8L, false, 0, BlockSource.CLOUD_STORAGE));
            blockPresent(3L, 8L, 8L);
            blockPresent(4L, 8L, 8L);
            poller.poll();
            final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
            expected.add(8L);
            assertThat(persistence.submitted).containsExactlyElementsOf(expected);
            verify(s3Client, times(1)).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 7L));
            verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 7L));
        }

        @Test
        @DisplayName("A stall reset drops the queued retries, so the failed block is submitted once with the range")
        void stallResetClearsRetries() throws Exception {
            final BucketPoller poller = pullingPoller(10, 50, 20L);
            poller.handleTssDataUpdate(roster(3L));
            poller.handleStoredBlocksUpdate(stored(range(0, 4)));
            probeFinds(3L, 4 + THRESHOLD);
            blocksPresent(3L, 5, 4 + THRESHOLD);
            poller.poll();
            verifyFailed(poller, 6L, FailureInfo.standard(FailureType.CANCELLED));
            // more than four poll intervals with no progress
            Thread.sleep(300L);
            blocksPresent(3L, 5, 4 + THRESHOLD);
            poller.poll();
            final List<Long> expected = new ArrayList<>(blocks(5, 4 + THRESHOLD));
            expected.addAll(blocks(5, 4 + THRESHOLD));
            assertThat(persistence.submitted).containsExactlyElementsOf(expected);
        }

        @Test
        @DisplayName("A queued retry for a block stored by another source meanwhile is dropped")
        void retryOfStoredBlockIsDropped() throws Exception {
            final BucketPoller poller = pulledFiveToFourteen(10, 50);
            verifyFailed(poller, 6L, FailureInfo.standard(FailureType.BAD_BLOCK_PROOF));
            poller.handleStoredBlocksUpdate(stored(range(0, 6)));
            blockPresent(4L, 6L, 6L);
            poller.poll();
            assertThat(persistence.submitted).containsExactlyElementsOf(blocks(5, 4 + THRESHOLD));
            verify(s3Client, never()).openObjectStream(BlockKeys.blockKey(PREFIX, 4L, 6L));
            verify(s3Client, times(1)).openObjectStream(BlockKeys.blockKey(PREFIX, 3L, 6L));
        }
    }

    private record Pull(long last, long target, long sourceNode) {}

    /// Records each pull instead of performing it, and reports it as not completed so one
    /// poll makes at most one pull.
    private static final class RecordingPoller extends BucketPoller {
        private final List<Pull> pulls = new ArrayList<>();

        private RecordingPoller(
                final CloudStorageDownloadConfig config,
                final S3Client s3Client,
                final TestBlockMessagingFacility messaging,
                final ExecutorService downloader,
                final MetricsHolder metrics) {
            super(config, s3Client, messaging, downloader, metrics, 60_000L);
        }

        @Override
        boolean pull(final long last, final long target, final long sourceNode, final List<Long> nodes) {
            pulls.add(new Pull(last, target, sourceNode));
            return false;
        }
    }

    /// Stands in for verification and persistence: records each submitted block, and tells the
    /// poller about a stored block when a test asks for it. It reports nothing else; a test
    /// reports a persisted block or a failure to the poller itself.
    private final class Persistence implements UnverifiedBlockHandler {
        private final List<Long> submitted = new CopyOnWriteArrayList<>();
        private final Map<Long, StoredBlocksNotification> storeOnSubmit = new HashMap<>();
        private BucketPoller poller;

        @Override
        public void handleUnverifiedBlock(final UnverifiedBlockEvent event) {
            final long blockNumber = event.blockNumber();
            submitted.add(blockNumber);
            final StoredBlocksNotification storedUpdate = storeOnSubmit.get(blockNumber);
            if (storedUpdate != null) {
                poller.handleStoredBlocksUpdate(storedUpdate);
            }
        }
    }
}
