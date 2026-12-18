// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.cloud.storage.download;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;

import com.hedera.bucky.S3Client;
import com.hedera.bucky.S3ResponseException;
import com.hedera.hapi.block.stream.output.BlockHeader;
import com.hedera.hapi.node.base.NodeAddress;
import com.hedera.hapi.node.base.NodeAddressBook;
import com.hedera.hapi.node.base.Timestamp;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.RangedNodeAddressBook;
import org.hiero.block.api.RosterEntry;
import org.hiero.block.api.TssData;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.base.CompressionType;
import org.hiero.block.node.base.ParseHelper;
import org.hiero.block.node.cloud.storage.download.CloudStorageDownloadPlugin.MetricsHolder;
import org.hiero.block.node.spi.blockmessaging.AddressBookHistoryNotification;
import org.hiero.block.node.spi.blockmessaging.BlockMessagingFacility;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.StoredBlocksNotification;
import org.hiero.block.node.spi.blockmessaging.TssDataNotification;
import org.hiero.block.node.spi.blockmessaging.UnverifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;

/// The scheduled poll of the bucket: probes it for the block the bucket must hold before a pull
/// is worth it, and pulls the missing range when it does. A pull downloads the range, submits it in
/// block order and returns without waiting for the blocks to persist: verification holds each
/// result until its turn, so the order needs no wait. Only the poll thread runs the poll; the
/// plugin forwards the stored blocks, the roster and the address book from the application state
/// notifications, and the persisted and verification notifications of the submitted blocks.
class BucketPoller implements Runnable {
    private static final System.Logger LOGGER = System.getLogger(BucketPoller.class.getName());

    /// Returned by [#probeAndPull(long)] when no pull completed.
    private static final long NO_PULL = -1L;

    /// Stands for no node; node IDs are never negative.
    private static final long NO_NODE = -1L;

    /// The most blocks with rejected folders kept; the record is cleared when it grows past this.
    private static final int MAX_REJECTED_BLOCKS = 10_000;

    /// How many poll intervals the submitted blocks may go without a new stored block or a new
    /// submission before the poller submits them again.
    private static final long STALL_POLL_INTERVALS = 4L;

    /// The verification failures caused by the content of the copy. Any other type, including
    /// one added later, does not count against the copy.
    private static final Set<FailureType> COPY_FAULTS = EnumSet.of(
            FailureType.BAD_BLOCK_PROOF,
            FailureType.UNABLE_TO_PARSE,
            FailureType.MISSING_MANDATORY_ITEM,
            FailureType.MISSING_MANDATORY_FIELD,
            FailureType.UNRECOGNIZED_PROOF_TYPE,
            FailureType.UNSUPPORTED_STREAM_FORMAT);

    private final CloudStorageDownloadConfig config;
    private final S3Client s3Client;
    private final BlockMessagingFacility messaging;

    /// Runs the downloads of one window in parallel.
    private final ExecutorService downloader;

    private final MetricsHolder metrics;

    /// How long the poll thread waits for one download, including its fallback to other folders,
    /// in milliseconds, before it abandons it.
    private final long downloadDeadlineMs;

    /// Stored block ranges in ascending order, as last reported.
    private volatile List<BlockRange> storedBlocks = List.of();

    /// The last block this poller submitted in order, [#NO_PULL] when none is in flight. It only
    /// moves forward, except when a stall drops the submissions.
    private final AtomicLong submittedUpTo = new AtomicLong(NO_PULL);

    /// The submitted blocks whose copy failed verification or persistence, to be submitted again
    /// on their own. The blocks submitted after them stay in verification, held until their turn.
    private final NavigableSet<Long> retryBlocks = new ConcurrentSkipListSet<>();

    /// When the last stored block or the last submission last moved, in nanoseconds.
    private volatile long lastProgressNanos = System.nanoTime();

    /// The probe block of the pull in progress, [#NO_PULL] when none.
    private volatile long probeBlock = NO_PULL;

    /// The probe block the pull in progress has submitted, until its persisted notification is
    /// seen; `null` when none. Held apart from the submitted copies, which a stored blocks update
    /// can drop before the persisted notification arrives.
    private volatile ProbeCopy probeCopy;

    /// The copies submitted whose verification or persistence is not reported yet, by block.
    private final Map<Long, Submitted> submitted = new ConcurrentHashMap<>();

    /// The node folders whose copy of a block failed verification, by block. The next download
    /// of the block skips them.
    private final Map<Long, Set<Long>> rejectedFolders = new ConcurrentHashMap<>();

    /// Node IDs of the current TSS roster, empty when there is none.
    private volatile List<Long> rosterNodeIds = List.of();

    /// The address book history, as last reported; `null` when none is known.
    private volatile RangedAddressBookHistory addressBookHistory;

    /// Creates a poller with no stored blocks and no roster, until the first notifications.
    ///
    /// @param config the plugin configuration
    /// @param s3Client the bucket client
    /// @param messaging where pulled blocks are submitted
    /// @param downloader runs the downloads of one window in parallel
    /// @param metrics the plugin's counters
    /// @param downloadDeadlineMs how long to wait for one download once its turn comes, in
    ///     milliseconds, before abandoning it as a storage fault
    BucketPoller(
            final CloudStorageDownloadConfig config,
            final S3Client s3Client,
            final BlockMessagingFacility messaging,
            final ExecutorService downloader,
            final MetricsHolder metrics,
            final long downloadDeadlineMs) {
        this.config = config;
        this.s3Client = s3Client;
        this.messaging = messaging;
        this.downloader = downloader;
        this.metrics = metrics;
        this.downloadDeadlineMs = downloadDeadlineMs;
    }

    /// Records the stored block ranges.
    ///
    /// @param notification the stored blocks notification
    void handleStoredBlocksUpdate(final StoredBlocksNotification notification) {
        storedBlocks = notification.storedBlocks();
        lastProgressNanos = System.nanoTime();
        // a stored block needs no more tracking
        submitted.keySet().removeIf(this::isStored);
        rejectedFolders.keySet().removeIf(this::isStored);
        retryBlocks.removeIf(this::isStored);
    }

    /// Ends the tracking of a submitted block once it is persisted, and sets the probe block
    /// latency when it is the probe block of the pull in progress. A copy that fails to persist
    /// is submitted again on its own by the next poll, since it verified and the failure says
    /// nothing about another copy.
    ///
    /// @param notification the persisted notification
    void handlePersisted(final PersistedNotification notification) {
        final long blockNumber = notification.blockNumber();
        final Submitted copy = submitted.remove(blockNumber);
        final ProbeCopy probe = probeCopy;
        if (notification.succeeded() && probe != null && probe.blockNumber() == blockNumber) {
            probeCopy = null;
            metrics.probeBlockLatencyMs()
                    .set(Duration.between(probe.consensusTime(), Instant.now()).toMillis());
        }
        if (copy != null && !notification.succeeded() && notification.blockSource() == BlockSource.CLOUD_STORAGE) {
            LOGGER.log(DEBUG, "Block {0} submitted from the bucket failed to persist", blockNumber);
            retryBlocks.add(blockNumber);
        }
    }

    /// Records a submitted copy that failed verification. Only a failure caused by the content of
    /// the copy counts against the folder it came from, and the next download of the block skips
    /// that folder. Any failure queues the block to be submitted again on its own by the next
    /// poll; the blocks submitted after it stay in verification until it passes. An informational
    /// failure, reported after the block verified, is ignored.
    ///
    /// @param notification the verification notification
    void handleFailedVerification(final VerificationNotification notification) {
        final FailureInfo failure = notification.failureInfo();
        // an informational failure came after the block verified, so persistence still answers for it
        if (notification.source() == BlockSource.CLOUD_STORAGE && (failure == null || !failure.isInformational())) {
            final long blockNumber = notification.blockNumber();
            final Submitted copy = submitted.remove(blockNumber);
            if (copy != null) {
                if (failure != null && COPY_FAULTS.contains(failure.failureType())) {
                    metrics.copiesRejected().increment();
                    if (rejectedFolders.size() >= MAX_REJECTED_BLOCKS) {
                        rejectedFolders.clear();
                    }
                    rejectedFolders
                            .computeIfAbsent(blockNumber, key -> ConcurrentHashMap.newKeySet())
                            .add(copy.nodeId());
                    LOGGER.log(
                            DEBUG,
                            "Copy of block {0} from the folder of node {1} failed verification: {2}",
                            blockNumber,
                            copy.nodeId(),
                            failure.failureType());
                } else {
                    LOGGER.log(
                            DEBUG,
                            "Verification of block {0} ended without judging the copy: {1}",
                            blockNumber,
                            failure == null ? null : failure.failureType());
                }
                retryBlocks.add(blockNumber);
            }
        }
    }

    /// Records the node IDs of the current roster.
    ///
    /// @param notification the TSS data notification
    void handleTssDataUpdate(final TssDataNotification notification) {
        rosterNodeIds = nodeIdsOf(notification.tssData());
    }

    /// Records the address book history.
    ///
    /// @param notification the address book history notification
    void handleAddressBookHistoryUpdate(final AddressBookHistoryNotification notification) {
        addressBookHistory = notification.rangedAddressBookHistory();
    }

    /// Stored block ranges, as last reported.
    ///
    /// @return the ranges in ascending order
    List<BlockRange> storedBlocks() {
        return storedBlocks;
    }

    /// Node IDs whose bucket folders are read: the TSS roster's, else the address book's.
    /// Computed on every call; a poll reads it once per pull.
    ///
    /// @return the node IDs, empty when neither is known
    List<Long> nodeIds() {
        List<Long> ids = rosterNodeIds;
        if (ids.isEmpty()) {
            ids = nodeIdsOf(addressBookFor(addressBookHistory, lastStored() + 1));
        }
        return ids;
    }

    /// Extracts the node IDs of the current roster of the given TSS data.
    private static List<Long> nodeIdsOf(final TssData tssData) {
        final List<Long> ids = new ArrayList<>();
        if (tssData != null && tssData.hasCurrentRoster()) {
            for (final RosterEntry entry : tssData.currentRosterOrThrow().rosterEntries()) {
                ids.add(entry.nodeId());
            }
        }
        return List.copyOf(ids);
    }

    /// Extracts the node IDs of the given address book.
    private static List<Long> nodeIdsOf(final NodeAddressBook addressBook) {
        final List<Long> ids = new ArrayList<>();
        if (addressBook != null) {
            for (final NodeAddress address : addressBook.nodeAddress()) {
                ids.add(address.nodeId());
            }
        }
        return List.copyOf(ids);
    }

    /// The address book whose block range holds the given block; the newest one when no range
    /// holds it.
    ///
    /// @return the address book, `null` when the history is unknown or empty
    private static NodeAddressBook addressBookFor(final RangedAddressBookHistory history, final long block) {
        NodeAddressBook book = null;
        if (history != null && !history.addressBooks().isEmpty()) {
            for (final RangedNodeAddressBook ranged : history.addressBooks()) {
                // an end block of -1 leaves the range open
                if (ranged.startBlock() <= block && (ranged.endBlock() == -1L || block <= ranged.endBlock())) {
                    book = ranged.addressBook();
                }
            }
            if (book == null) {
                book = history.addressBooks().getLast().addressBook();
            }
        }
        return book;
    }

    /// One scheduled run. Catches every runtime exception, since one escaping would cancel all
    /// later runs.
    @Override
    public void run() {
        try {
            poll();
        } catch (final RuntimeException e) {
            LOGGER.log(WARNING, "Cloud storage download poll failed", e);
        }
    }

    /// Probes the bucket, and probes again at once after every pull that completed its whole range.
    void poll() {
        boolean pullCompleted = true;
        // a completed pull leaves the bucket possibly still ahead: probe again without waiting
        while (pullCompleted) {
            pullCompleted = probeAndPull();
        }
    }

    /// The last block stored or submitted: the pull starts after it. Submissions that neither a
    /// stored block nor a new submission has followed for a few poll intervals are dropped, so a
    /// lost notification cannot park the pull for good.
    private long resumePoint() {
        final long stored = lastStored();
        final long submittedTo = submittedUpTo.get();
        if (submittedTo > stored) {
            final long idleMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastProgressNanos);
            if (idleMs > STALL_POLL_INTERVALS * config.pollIntervalMs()) {
                LOGGER.log(
                        INFO,
                        "Blocks {0} to {1} are not stored after {2} ms, submitting them again",
                        stored + 1,
                        submittedTo,
                        idleMs);
                submittedUpTo.set(NO_PULL);
                retryBlocks.clear();
            }
        }
        return Math.max(stored, submittedUpTo.get());
    }

    /// The last stored block.
    ///
    /// @return the end of the last stored range, `-1` when nothing is stored
    long lastStored() {
        final List<BlockRange> ranges = storedBlocks;
        return ranges.isEmpty() ? -1L : ranges.getLast().rangeEnd();
    }

    /// Whether a block is in the stored ranges.
    ///
    /// @param blockNumber the block
    /// @return `true` when the block is stored
    boolean isStored(final long blockNumber) {
        boolean stored = false;
        for (final BlockRange range : storedBlocks) {
            stored = stored || (range.rangeStart() <= blockNumber && blockNumber <= range.rangeEnd());
        }
        return stored;
    }

    /// Probes the bucket for the probe block and pulls the missing range when the bucket is far
    /// enough ahead.
    ///
    /// The probe starts after the last block submitted, since the stored blocks do not report it
    /// yet, or it would pull the same range again.
    ///
    /// @return `true` when the pull completed its whole range
    private boolean probeAndPull() {
        boolean completed = false;
        final List<Long> nodes = nodeIds();
        if (nodes.isEmpty()) {
            LOGGER.log(DEBUG, "No roster node IDs known, skipping the bucket probe");
        } else {
            final long last = resumePoint();
            // the bucket is far enough ahead to pull once this block is complete in it
            final long target = last + config.aheadThresholdBlocks();
            try {
                if (submitRetries(nodes) && !inFlightLimitReached(last)) {
                    final long sourceNode = findBlock(nodes, target);
                    completed = sourceNode >= 0 && pull(last, target, sourceNode, nodes);
                }
            } catch (final IOException | S3ResponseException e) {
                // the client reports an interrupt, as on stop, as an IOException
                if (Thread.currentThread().isInterrupted()) {
                    LOGGER.log(DEBUG, "Bucket probe for block " + target + " interrupted", e);
                } else {
                    metrics.requestFailures().increment();
                    LOGGER.log(WARNING, "Bucket probe for block " + target + " failed", e);
                }
            }
        }
        return completed;
    }

    /// Whether the blocks submitted and not stored have reached `maxBlocksInFlight`. The check
    /// comes before any download, so a node at the limit does not download windows it would drop.
    ///
    /// @param lastSubmittedOrStored the last block stored or submitted
    private boolean inFlightLimitReached(final long lastSubmittedOrStored) {
        return lastSubmittedOrStored - lastStored() >= config.maxBlocksInFlight();
    }

    /// Submits again, on their own, the submitted blocks whose copy failed verification or
    /// persistence, from folders that did not fail for them. The blocks submitted after them are
    /// still in verification and go on once these pass, so they are not submitted again.
    ///
    /// @param nodes the node IDs whose folders are read
    /// @return `false` when a block could not be submitted, which ends the poll
    private boolean submitRetries(final List<Long> nodes) {
        final PullProgress progress = new PullProgress();
        final List<Long> blocks = new ArrayList<>();
        for (final long blockNumber : retryBlocks) {
            if (!isStored(blockNumber)) {
                blocks.add(blockNumber);
            }
        }
        for (int from = 0; progress.endReason == null && from < blocks.size(); from += config.downloadWindow()) {
            final int to = Math.min(blocks.size(), from + config.downloadWindow());
            pullWindow(blocks.subList(from, to), NO_NODE, nodes, progress, true);
        }
        if (!blocks.isEmpty()) {
            LOGGER.log(
                    INFO,
                    "Submitted {0} of {1} blocks again after a failed copy{2}",
                    progress.submitted,
                    blocks.size(),
                    progress.endReason == null ? "" : "; ended early: " + progress.endReason);
        }
        return progress.endReason == null;
    }

    /// Looks for a block in the folder of a random roster node, then in the folder of one more
    /// random node, different from the first when there is more than one.
    ///
    /// @return the ID of the node whose folder holds the block, `-1` when neither does
    private long findBlock(final List<Long> nodes, final long block) throws IOException, S3ResponseException {
        final int size = nodes.size();
        final int first = ThreadLocalRandom.current().nextInt(size);
        long sourceNode = hasBlock(nodes.get(first), block) ? nodes.get(first) : -1L;
        if (sourceNode < 0 && size > 1) {
            final int second = (first + 1 + ThreadLocalRandom.current().nextInt(size - 1)) % size;
            if (hasBlock(nodes.get(second), block)) {
                sourceNode = nodes.get(second);
            }
        }
        return sourceNode;
    }

    /// Whether the block object exists in a node folder. The uploader writes each block with a
    /// single PUT, so an object at the key is always complete. The check lists the key instead of
    /// opening the object, so it does not start a download of the whole block.
    private boolean hasBlock(final long nodeId, final long block) throws IOException, S3ResponseException {
        final String key = BlockKeys.blockKey(config.objectKeyPrefix(), nodeId, block);
        // the listing matches by prefix and returns keys in ascending order, so the exact key, when
        // it exists, is always the first; any other key returned is not the block
        return s3Client.listObjectsPage(key, null, null, 1).keys().contains(key);
    }

    /// Pulls the blocks after the last stored block up to the target from the folder of the
    /// source node, in windows of `downloadWindow` blocks downloaded in parallel. Each window is
    /// submitted in block order, without waiting for the blocks to persist, until `maxBlocksInFlight`
    /// blocks are submitted and not stored. A block whose copy in the source node's folder is
    /// missing or unusable is taken from the other node folders, skipping the folders whose copy
    /// of it failed verification. The first block with no usable copy in any folder, or whose
    /// download fails or times out, ends the pull.
    ///
    /// @param last the last stored block
    /// @param target the last block to pull
    /// @param sourceNode the node whose folder holds the blocks
    /// @param nodes the node IDs whose folders are read, the same for the whole pull
    /// @return `true` when the whole range was pulled
    boolean pull(final long last, final long target, final long sourceNode, final List<Long> nodes) {
        LOGGER.log(INFO, "Pulling blocks {0} to {1} from the folder of node {2}", last + 1, target, sourceNode);
        final long started = System.nanoTime();
        probeBlock = target;
        final PullProgress progress = new PullProgress();
        long windowStart = last + 1;
        while (progress.endReason == null && windowStart <= target) {
            if (inFlightLimitReached(Math.max(last, submittedUpTo.get()))) {
                progress.end(config.maxBlocksInFlight() + " blocks are in flight");
            } else {
                final long windowEnd = Math.min(target, windowStart + config.downloadWindow() - 1);
                final List<Long> blocks = new ArrayList<>();
                for (long blockNumber = windowStart; blockNumber <= windowEnd; blockNumber++) {
                    blocks.add(blockNumber);
                }
                pullWindow(blocks, sourceNode, nodes, progress, false);
                windowStart = windowEnd + 1;
            }
        }
        LOGGER.log(
                INFO,
                "Pull from the folder of node {0} ended after block {1}: {2} submitted, {3} already stored, in {4} ms{5}",
                sourceNode,
                progress.lastHandled,
                progress.submitted,
                progress.alreadyStored,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                progress.endReason == null ? "" : "; ended early: " + progress.endReason);
        return progress.endReason == null;
    }

    /// Downloads one window of blocks in parallel, then submits them in order. The blocks of a
    /// retry window are submitted again after a failed copy, and are already counted in flight.
    private void pullWindow(
            final List<Long> blocks,
            final long sourceNode,
            final List<Long> nodes,
            final PullProgress progress,
            final boolean retry) {
        // only the blocks not stored yet are downloaded, each from the folders whose copy of it
        // did not fail verification
        final Map<Long, Future<Copy>> downloads = new HashMap<>();
        final Set<Long> noFolderLeft = new HashSet<>();
        for (final long blockNumber : blocks) {
            if (!isStored(blockNumber)) {
                final Set<Long> rejected = rejectedFolders.getOrDefault(blockNumber, Set.of());
                final long firstNode = rejected.contains(sourceNode) ? NO_NODE : sourceNode;
                // the folders to fall back to when the first copy is missing or unusable
                final List<Long> otherNodes = new ArrayList<>();
                for (final long nodeId : nodes) {
                    if (nodeId != sourceNode && !rejected.contains(nodeId)) {
                        otherNodes.add(nodeId);
                    }
                }
                if (firstNode == NO_NODE && otherNodes.isEmpty()) {
                    noFolderLeft.add(blockNumber);
                } else {
                    downloads.put(blockNumber, downloader.submit(new Download(blockNumber, firstNode, otherNodes)));
                }
            }
        }
        for (final long blockNumber : blocks) {
            final Future<Copy> download = downloads.get(blockNumber);
            if (progress.endReason != null || Thread.currentThread().isInterrupted()) {
                if (download != null) {
                    download.cancel(true);
                }
                if (Thread.currentThread().isInterrupted()) {
                    progress.end("interrupted");
                }
            } else if (noFolderLeft.contains(blockNumber)) {
                progress.verificationFailed(blockNumber);
            } else if (download == null) {
                progress.alreadyStored(blockNumber);
            } else {
                final Copy copy = downloaded(download, blockNumber, progress);
                if (copy != null && isStored(blockNumber)) {
                    // stored by another source while it downloaded
                    progress.alreadyStored(blockNumber);
                } else if (copy != null && copy.block() == null) {
                    progress.noUsableCopy(blockNumber, copy.present());
                } else if (copy != null) {
                    submit(blockNumber, copy, progress, retry);
                }
            }
        }
    }

    /// The outcome of a download, or `null` when it failed. In that case the pull ends, with
    /// the reason. A storage fault, an error response or a download that does not finish within
    /// the deadline counts as a request failure; the bucket is then likely failing as a whole, so
    /// no other folder is tried. The deadline covers the whole walk through the folders, so on a
    /// very slow bucket a long walk also ends as a request failure. The deadline is counted from
    /// when the block's turn comes, not from when its download started, so a block late in a
    /// window, which kept downloading while earlier blocks were awaited, has a longer budget.
    private Copy downloaded(final Future<Copy> download, final long blockNumber, final PullProgress progress) {
        Copy copy = null;
        try {
            copy = download.get(downloadDeadlineMs, TimeUnit.MILLISECONDS);
        } catch (final ExecutionException e) {
            if (Thread.currentThread().isInterrupted()) {
                // on stop, the download is interrupted along with this thread
                LOGGER.log(DEBUG, "Download of block " + blockNumber + " interrupted", e.getCause());
                progress.end("interrupted");
            } else {
                metrics.requestFailures().increment();
                LOGGER.log(WARNING, "Download of block " + blockNumber + " failed", e.getCause());
                progress.end("download of block " + blockNumber + " failed");
            }
        } catch (final TimeoutException e) {
            download.cancel(true);
            metrics.requestFailures().increment();
            LOGGER.log(WARNING, "Download of block {0} did not finish within {1} ms", blockNumber, downloadDeadlineMs);
            progress.end("download of block " + blockNumber + " timed out");
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            progress.end("interrupted");
        }
        return copy;
    }

    /// Submits one block for verification and persistence, and returns at once. The pull ends
    /// instead when `maxBlocksInFlight` blocks are submitted and not stored yet, which keeps the
    /// node within the verification plugin's active session buffer.
    private void submit(final long blockNumber, final Copy copy, final PullProgress progress, final boolean retry) {
        if (!retry && inFlightLimitReached(submittedUpTo.get())) {
            progress.end(config.maxBlocksInFlight() + " blocks are in flight");
        } else {
            submitted.put(blockNumber, new Submitted(copy.nodeId(), copy.consensusTime()));
            // clear the block before sending it, so a failure reported at once queues it again
            retryBlocks.remove(blockNumber);
            submittedUpTo.accumulateAndGet(blockNumber, Math::max);
            lastProgressNanos = System.nanoTime();
            if (blockNumber == probeBlock) {
                probeCopy = new ProbeCopy(blockNumber, copy.consensusTime());
            }
            messaging.sendUnverifiedBlock(
                    new UnverifiedBlockEvent(blockNumber, copy.block(), BlockSource.CLOUD_STORAGE));
            progress.submitted(blockNumber);
        }
    }

    /// Counts of one pull and the reason it ended early, if it did; each count also increments its
    /// counter. Only the poll thread uses it.
    private final class PullProgress {
        private long lastHandled = NO_PULL;
        private long submitted;
        private long alreadyStored;
        private String endReason;

        private void submitted(final long blockNumber) {
            submitted++;
            lastHandled = blockNumber;
            metrics.blocksSubmitted().increment();
        }

        private void alreadyStored(final long blockNumber) {
            alreadyStored++;
            lastHandled = blockNumber;
            metrics.blocksAlreadyStored().increment();
        }

        /// Ends the pull at a block no folder has a usable copy of. Objects that are all corrupt
        /// or another block point to a defect or malice in the uploads, so that case is a WARNING.
        ///
        /// @param present whether any folder had the object at all
        private void noUsableCopy(final long blockNumber, final boolean present) {
            if (present) {
                metrics.blocksDownloadFailed().increment();
                LOGGER.log(WARNING, "No folder in the bucket has a usable copy of block {0}", blockNumber);
                end("no folder has a usable copy of block " + blockNumber);
            } else {
                metrics.blocksNotPresent().increment();
                end("block " + blockNumber + " is in no folder");
            }
        }

        /// Ends the pull at a block whose copies failed verification and that has no other copy.
        /// Bucket copies that fail verification point to a defect or malice in the uploads, or to
        /// a block hashed with an algorithm this node does not support, so this is a WARNING.
        private void verificationFailed(final long blockNumber) {
            metrics.blocksVerificationFailed().increment();
            LOGGER.log(WARNING, "No copy of block {0} in the bucket passed verification", blockNumber);
            end("block " + blockNumber + " failed verification");
        }

        private void end(final String reason) {
            if (endReason == null) {
                endReason = reason;
            }
        }
    }

    /// The outcome of downloading one block.
    ///
    /// @param block the first usable copy, `null` when no folder has one
    /// @param nodeId the node whose folder the copy came from, [#NO_NODE] when there is no copy
    /// @param present whether any folder had the object, usable or not
    /// @param consensusTime the consensus timestamp in the block header, `null` when there is no
    ///     copy
    private record Copy(BlockUnparsed block, long nodeId, boolean present, Instant consensusTime) {}

    /// The probe block a pull submitted, kept until its persisted notification arrives.
    ///
    /// @param blockNumber the probe block
    /// @param consensusTime the consensus timestamp in its header
    private record ProbeCopy(long blockNumber, Instant consensusTime) {}

    /// A copy submitted whose verification or persistence is not reported yet.
    ///
    /// @param nodeId the node whose folder the copy came from
    /// @param consensusTime the consensus timestamp in the block header
    private record Submitted(long nodeId, Instant consensusTime) {}

    /// Downloads one block from the folder of the first node, if there is one, then from the
    /// other nodes' folders in random order, one at a time, until one has a usable copy. A
    /// missing object moves on to the next folder; so does an unusable one, which is counted as a
    /// rejected copy. A storage fault in any folder ends the download.
    private final class Download implements Callable<Copy> {
        private final long blockNumber;
        private final long firstNode;
        private final List<Long> otherNodes;

        private Download(final long blockNumber, final long firstNode, final List<Long> otherNodes) {
            this.blockNumber = blockNumber;
            this.firstNode = firstNode;
            this.otherNodes = otherNodes;
        }

        @Override
        public Copy call() throws IOException, S3ResponseException {
            final List<Long> folders = new ArrayList<>(otherNodes);
            // a random order spreads the fallback reads over the other folders
            Collections.shuffle(folders, ThreadLocalRandom.current());
            if (firstNode != NO_NODE) {
                folders.addFirst(firstNode);
            }
            Copy copy = new Copy(null, NO_NODE, false, null);
            int read = 0;
            while (copy.block() == null && read < folders.size()) {
                final long nodeId = folders.get(read);
                read++;
                final long started = System.nanoTime();
                final byte[] compressed = read(nodeId);
                if (compressed != null) {
                    metrics.copiesDownloaded().increment();
                    metrics.copyLatencyNs().increment(System.nanoTime() - started);
                    copy = parse(compressed, nodeId);
                }
            }
            return copy;
        }

        /// Reads the whole object of the block in a node folder, before it is decompressed, so a
        /// failed transfer (a storage fault) is told apart from corrupt content (an unusable copy).
        ///
        /// @return the compressed bytes, `null` when the folder has no such object
        private byte[] read(final long nodeId) throws IOException, S3ResponseException {
            byte[] compressed = null;
            try (InputStream stored =
                    s3Client.openObjectStream(BlockKeys.blockKey(config.objectKeyPrefix(), nodeId, blockNumber))) {
                if (stored != null) {
                    compressed = stored.readAllBytes();
                }
            }
            return compressed;
        }

        /// Decompresses and parses a copy and checks that it is the block asked for. A copy that
        /// is not is counted as rejected and logged.
        ///
        /// @return the usable copy from the folder of the given node, or a copy without a block
        ///     when the object is not usable
        private Copy parse(final byte[] compressed, final long nodeId) {
            BlockUnparsed block = null;
            Instant consensusTime = null;
            String rejection = null;
            try {
                block = ParseHelper.standardParse(
                        BlockUnparsed.PROTOBUF,
                        Bytes.wrap(CompressionType.ZSTD.decompress(compressed)),
                        Integer.MAX_VALUE);
                final BlockItemUnparsed first =
                        block.blockItems().isEmpty() ? null : block.blockItems().getFirst();
                if (first == null || !first.hasBlockHeader()) {
                    rejection = "does not start with a block header";
                } else {
                    final BlockHeader header =
                            ParseHelper.standardParse(BlockHeader.PROTOBUF, first.blockHeaderOrThrow());
                    // verification rejects a header without a timestamp, so do not submit such a copy
                    final Timestamp timestamp = header.blockTimestamp();
                    if (header.number() != blockNumber) {
                        rejection = "its header has block number " + header.number();
                    } else if (timestamp == null) {
                        rejection = "its header has no timestamp";
                    } else {
                        consensusTime = Instant.ofEpochSecond(timestamp.seconds(), timestamp.nanos());
                    }
                }
            } catch (final UncheckedIOException e) {
                rejection = "cannot be decompressed: " + e.getCause().getMessage();
            } catch (final ParseException e) {
                rejection = "cannot be parsed: " + e.getMessage();
            }
            final Copy copy;
            if (rejection == null) {
                copy = new Copy(block, nodeId, true, consensusTime);
            } else {
                metrics.copiesRejected().increment();
                LOGGER.log(
                        DEBUG,
                        "Copy of block {0} in the folder of node {1} rejected: {2}",
                        blockNumber,
                        nodeId,
                        rejection);
                copy = new Copy(null, NO_NODE, true, null);
            }
            return copy;
        }
    }
}
