// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.historic;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;
import static java.nio.file.FileVisitResult.CONTINUE;
import static org.hiero.block.node.base.BlockFile.nestedDirectoriesAllBlockNumbers;
import static org.hiero.block.node.base.ParseHelper.standardParse;
import static org.hiero.block.node.blocks.files.historic.BlockPath.computeBlockPath;

import com.hedera.hapi.block.stream.output.BlockHeader;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.hedera.pbj.runtime.io.stream.WritableStreamingData;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.FileVisitor;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Deque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import org.hiero.block.api.BlockRange;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.base.BlockFile;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockHandler;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockAccessorBatch;
import org.hiero.block.node.spi.historicalblocks.BlockProviderPlugin;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.metrics.LongCounter;
import org.hiero.metrics.ObservableGauge;
import org.hiero.metrics.core.MetricKey;
import org.hiero.metrics.core.MetricRegistry;

/**
 * This plugin provides a block provider that stores historical blocks in file. It is designed to store them in the
 * most compressed optimal way possible. It is designed to be used with the
 */
public final class BlockFileHistoricPlugin implements BlockProviderPlugin, VerifiedBlockHandler {
    /** Metric key for the number of blocks written to the historic tier */
    public static final MetricKey<LongCounter> METRIC_FILES_HISTORIC_BLOCKS_WRITTEN =
            MetricKey.of("files_historic_blocks_written", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of blocks read from the historic tier */
    public static final MetricKey<LongCounter> METRIC_FILES_HISTORIC_BLOCKS_READ =
            MetricKey.of("files_historic_blocks_read", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of failed zip deletions from the historic tier */
    public static final MetricKey<LongCounter> METRIC_FILES_HISTORIC_ZIPS_DELETED_FAILED = MetricKey.of(
                    "files_historic_zips_deleted_failed", LongCounter.class)
            .addCategory(METRICS_CATEGORY);
    /** Metric key for the number of blocks stored in the historic tier */
    public static final MetricKey<ObservableGauge> METRIC_FILES_HISTORIC_BLOCKS_STORED =
            MetricKey.of("files_historic_blocks_stored", ObservableGauge.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the total bytes stored in the historic tier */
    public static final MetricKey<ObservableGauge> METRIC_FILES_HISTORIC_TOTAL_BYTES_STORED = MetricKey.of(
                    "files_historic_total_bytes_stored", ObservableGauge.class)
            .addCategory(METRICS_CATEGORY);
    /** Metric key for the number of reads served from a cached zip archive */
    public static final MetricKey<LongCounter> METRIC_FILES_HISTORIC_ZIP_CACHE_HITS =
            MetricKey.of("files_historic_zip_cache_hits", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of reads that opened a zip archive for the cache */
    public static final MetricKey<LongCounter> METRIC_FILES_HISTORIC_ZIP_CACHE_MISSES =
            MetricKey.of("files_historic_zip_cache_misses", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of zip filesystems the cache holds open */
    public static final MetricKey<ObservableGauge> METRIC_FILES_HISTORIC_ZIP_CACHE_OPEN_HANDLES = MetricKey.of(
                    "files_historic_zip_cache_open_handles", ObservableGauge.class)
            .addCategory(METRICS_CATEGORY);

    /** A message logged when gaps are encountered while archiving */
    private static final String GAP_FOUND_MESSAGE =
            "Staged block {0} was not found! Cannot proceed to upload archive block batch: {1} - {2}";
    /** The logger for this class. */
    private final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** The executor service for moving blocks to zip files in a background thread. */
    private ExecutorService zipMoveExecutorService;
    /** The block node context. */
    private BlockNodeContext context;
    /** The zip block archive. */
    private ZipBlockArchive zipBlockArchive;
    /** The number of blocks per zip file. */
    private long numberOfBlocksPerZipFile;
    /** The set of available blocks. */
    private final ConcurrentBlockRangeSet availableBlocks = new ConcurrentBlockRangeSet();
    /** The set of available temporary blocks (not yet zipped). */
    private final ConcurrentBlockRangeSet availableStagedBlocks = new ConcurrentBlockRangeSet();
    /** List of all zip ranges that are in progress, so we do not start a duplicate job. */
    private final Deque<BlockRange> inProgressZipRanges = new ConcurrentLinkedDeque<>();
    /** Running total of bytes stored in the historic tier */
    private final AtomicLong totalBytesStored = new AtomicLong(0);
    /** The total number of zip files stored in the historic tier */
    private final AtomicLong totalZipFiles = new AtomicLong(0);
    /** The config used for this plugin */
    private FilesHistoricConfig config;
    /** The Storage Retention Policy Threshold */
    private long blockRetentionThreshold;
    /** Path for staging verified blocks before they are zipped */
    private Path stagingPath;
    /** root path for temporary hard links to zip files */
    private Path linksRootPath;
    /** Path where we create zip files before moving them to the links root path */
    private Path zipWorkRootPath;
    /** The counters of this plugin */
    private MetricsHolder metrics;

    // ==== BlockProviderPlugin Methods ================================================================================

    /**
     * {@inheritDoc}
     */
    @Override
    public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
        try {
            this.context = Objects.requireNonNull(context);
            config = context.configuration().getConfigData(FilesHistoricConfig.class);
            blockRetentionThreshold = config.blockRetentionThreshold();
            // Initialize metrics
            initMetrics(context.metricRegistry());
            // create plugin data root directory if it does not exist
            final Path dataRootPath = config.rootPath();
            linksRootPath = dataRootPath.resolve("links");
            stagingPath = dataRootPath.resolve("staging");
            zipWorkRootPath = dataRootPath.resolve("zipwork");
            Files.createDirectories(stagingPath);
            nestedDirectoriesAllBlockNumbers(stagingPath, config.compression()).forEach(blockNumber -> {
                availableStagedBlocks.add(blockNumber);
            });
            // attempt to clear any existing links root directory
            if (Files.isDirectory(linksRootPath, LinkOption.NOFOLLOW_LINKS)) {
                Files.walkFileTree(linksRootPath, new RecursiveFileDeleteVisitor());
            }
            if (Files.isDirectory(zipWorkRootPath, LinkOption.NOFOLLOW_LINKS)) {
                Files.walkFileTree(zipWorkRootPath, new RecursiveFileDeleteVisitor());
            }
            Files.createDirectories(dataRootPath);
            Files.createDirectories(linksRootPath);
            Files.createDirectories(zipWorkRootPath);
            // register to receive verified blocks
            context.blockMessaging().registerVerifiedBlockHandler(this, false, "Blocks Files Historic");
            numberOfBlocksPerZipFile = ZipBlockArchive.powerOfTen(config.powersOfTenPerZipFileContents());
            // create the executor service for moving blocks to zip files
            zipMoveExecutorService = context.threadPoolManager().createSingleThreadExecutor("FilesHistoricZipMove");
            renameOldFormatArchives(config.rootPath());
            deleteStrayAccessorLinks(config.rootPath());
            zipBlockArchive = new ZipBlockArchive(
                    context, config, metrics.zipCacheHitsCounter(), metrics.zipCacheMissesCounter());
            context.metricRegistry()
                    .register(ObservableGauge.builder(METRIC_FILES_HISTORIC_ZIP_CACHE_OPEN_HANDLES)
                            .setDescription("Zip filesystems the files.historic archive cache holds open"))
                    .observe(zipBlockArchive::openHandleCount);
            // get the first and last block numbers from the zipBlockArchive
            final long firstZippedBlock = zipBlockArchive.minStoredBlockNumber();
            final long latestZippedBlock = zipBlockArchive.maxStoredBlockNumber();
            // todo(1138) let's make sure that we have this case covered by an E2E
            //   test where we will assert the correct behavior of the plugin after
            //   a restart has happened. We will be able to correctly assert this
            //   logic as we will be seeing a failing CI otherwise.
            if (firstZippedBlock > latestZippedBlock) {
                // we never expect to enter here, if we do, we have an issue that
                // needs to be investigated
                // the first zipped block number must always be less than or equal
                // to the latest zipped block number
                throw new IllegalStateException(
                        "First zipped block number [%d] cannot be greater than the latest zipped block number [%d]"
                                .formatted(firstZippedBlock, latestZippedBlock));
            }
            if (firstZippedBlock >= 0) {
                // Check whether, if there are archives stored from previous plugin runs, they follow the same
                // powersOfTenPerZipFileContents config as the one with which the plugin is started.
                Optional<Path> minArchive = zipBlockArchive.minStoredArchive();
                if (minArchive.isPresent() && !checkZipBlockArchiveIntegrity(minArchive.get(), firstZippedBlock)) {
                    // @todo(2235) At the moment we only log a warning, but maybe we should think about alerting
                    LOGGER.log(WARNING, "Detected change in powersOfTenPerZipFileContents configuration.");
                }

                addStoredBlocks(firstZippedBlock, latestZippedBlock);
                // report every range found on startup, gaps between zip files included
                availableBlocks.streamRanges().forEach(range -> context.applicationStateFacility()
                        .addAvailableBlockRange(this, range));

                // Initialize total bytes stored by querying the zip block archive
                totalBytesStored.set(zipBlockArchive.calculateTotalStoredBytes());
                totalZipFiles.set(zipBlockArchive.count());
                // At the moment we will store 0 count if for some reason the count method produces
                // an error. In the future we will implement better handling of such situation with
                // a more sophisticated plugin health mechanism
            }
        } catch (IOException e) {
            LOGGER.log(ERROR, "Could not initialize historic plugin due to I/O exception", e);
            // ------------------------------------
            // DO NOT shutdown the server, handle this correctly instead.
            context.serverHealth().shutdown(name(), "Could not create root directory");
        }
    }

    /**
     * Adds the blocks of every zip file in the archive to the available blocks, keeping any gaps between
     * zip files. The ranges are clipped to the first and latest zipped block, as only those edge zips
     * may hold fewer blocks than their path implies.
     *
     * @param firstZippedBlock the lowest block number stored in the archive
     * @param latestZippedBlock the highest block number stored in the archive
     */
    private void addStoredBlocks(final long firstZippedBlock, final long latestZippedBlock) {
        try {
            for (final BlockRange zipRange : zipBlockArchive.storedBlockRanges()) {
                final long start = Math.max(zipRange.rangeStart(), firstZippedBlock);
                final long end = Math.min(zipRange.rangeEnd(), latestZippedBlock);
                if (start <= end) {
                    availableBlocks.add(start, end);
                }
            }
        } catch (final IOException e) {
            final String message = "Could not list historic zip files, assuming no gaps in [%d, %d]"
                    .formatted(firstZippedBlock, latestZippedBlock);
            LOGGER.log(WARNING, message, e);
            availableBlocks.add(firstZippedBlock, latestZippedBlock);
        }
        if (availableBlocks.rangeCount() > 1) {
            LOGGER.log(INFO, "Historic archive has gaps on startup: {0}", availableBlocks);
        }
    }

    /**
     * Renames all old format archive files in the provided path.
     *
     * <p>This method walks through the provided directory (recursively) and renames all zip files
     * that end with {@code *s.zip} to remove the {@code s} suffix. For example:
     * <ul>
     *   <li>{@code 0000s.zip} becomes {@code 0000.zip}</li>
     *   <li>{@code 1000s.zip} becomes {@code 1000.zip}</li>
     * </ul>
     */
    void renameOldFormatArchives(final Path archivesPath) {
        try {
            // Only attempt renaming if the archives path exists
            if (Files.exists(archivesPath) && Files.isDirectory(archivesPath, LinkOption.NOFOLLOW_LINKS)) {
                LOGGER.log(INFO, "Checking for old format archive files to rename in {0}", archivesPath);
                Files.walkFileTree(archivesPath, new OldFormatArchiveRenameVisitor());
            }
        } catch (final IOException e) {
            LOGGER.log(WARNING, "Failed to rename old format archives", e);
        }
    }

    /**
     * Deletes accessor hard links left next to the zip archives by older versions.
     *
     * <p>Older versions created each accessor's temporary hard link beside its zip, named
     * {@code <zip name>.<n>} (for example {@code 80000.zip.3}), and links left behind on shutdown or
     * failure were never removed. This must run before any accessor exists. It only matches that
     * name pattern inside numeric block directories, so it never touches a real archive.
     */
    void deleteStrayAccessorLinks(final Path archivesPath) {
        try {
            if (Files.isDirectory(archivesPath, LinkOption.NOFOLLOW_LINKS)) {
                final StrayAccessorLinkDeleteVisitor visitor = new StrayAccessorLinkDeleteVisitor();
                Files.walkFileTree(archivesPath, visitor);
                if (visitor.deletedCount > 0) {
                    LOGGER.log(INFO, "Deleted {0} stray accessor links from {1}", visitor.deletedCount, archivesPath);
                }
            }
        } catch (final IOException e) {
            LOGGER.log(WARNING, "Failed to delete stray accessor links", e);
        }
    }

    /**
     * Checks if the archive path matches the expected path based on current configuration.
     * Returns {@code false} if the configuration has changed since the archive was created.
     *
     * @param path the actual archive path
     * @param firstZippedBlock the first block number in the archive
     * @return {@code true} if the path matches the expected configuration, {@code false} otherwise
     */
    // Visible for Testing
    boolean checkZipBlockArchiveIntegrity(Path path, long firstZippedBlock) {
        final Path computedPath = computeBlockPath(config, firstZippedBlock).zipFilePath();
        return path.equals(computedPath);
    }

    /**
     * Initialize metrics for this plugin.
     */
    private void initMetrics(MetricRegistry metricRegistry) {
        metrics = MetricsHolder.createMetrics(metricRegistry);

        metricRegistry
                .register(ObservableGauge.builder(METRIC_FILES_HISTORIC_BLOCKS_STORED)
                        .setDescription("Blocks stored in files.historic provider"))
                .observe(availableBlocks::size);
        metricRegistry
                .register(ObservableGauge.builder(METRIC_FILES_HISTORIC_TOTAL_BYTES_STORED)
                        .setDescription("Bytes stored in files.historic provider"))
                .observe(totalBytesStored::get);
    }

    /**
     * On plugin start, check if there are any batches of blocks that need to be moved to zip files.
     */
    @Override
    public void start() {
        attemptZipping();
    }

    /**
     * On plugin stop, close any zip archive filesystems cached by {@link ZipBlockArchive}.
     */
    @Override
    public void stop() {
        if (zipBlockArchive != null) {
            zipBlockArchive.close();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int defaultPriority() {
        return 1_000;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public BlockAccessor block(long blockNumber) {
        // check if the block number is in the range of blocks
        if (blockNumber < availableBlocks.min() || blockNumber > availableBlocks.max()) {
            return null;
        }
        // Increment the blocks read counter
        metrics.blocksReadCounter().increment();
        return zipBlockArchive.blockAccessor(blockNumber);
    }

    /**
     * {@inheritDoc}
     */
    public BlockRangeSet availableBlocks() {
        return availableBlocks;
    }

    // ==== VerifiedBlockHandler Methods ===============================================================================

    @Override
    public void handleVerifiedBlock(final VerifiedBlockEvent event) {
        if (event == null) {
            LOGGER.log(WARNING, "Received a call to handle a verified block without an event");
        } else {
            writeBlockToStagingPath(event.block(), event.blockNumber(), event.source());
            try {
                attemptZipping();
            } catch (final RuntimeException e) {
                final String message = "Failed to handle persistence notification due to %s".formatted(e);
                LOGGER.log(WARNING, message, e);
            }
        }
    }

    // ==== Private Methods ============================================================================================
    private void sendBlockNotification(final long blockNumber, final boolean succeeded, final BlockSource source) {
        context.blockMessaging()
                .sendBlockPersisted(new PersistedNotification(blockNumber, succeeded, defaultPriority(), source));
    }

    private void writeBlockToStagingPath(final BlockUnparsed block, final long blockNumber, final BlockSource source) {
        if (block.blockItems() == null || block.blockItems().isEmpty()) {
            LOGGER.log(WARNING, "Block {0} has no block items, cannot write to staging path", blockNumber);
            sendBlockNotification(blockNumber, false, source);
            return;
        }

        BlockItemUnparsed firstItem = block.blockItems().getFirst();
        if (!firstItem.hasBlockHeader()) {
            LOGGER.log(WARNING, "Block {0} has no block header, cannot write to staging path", blockNumber);
            sendBlockNotification(blockNumber, false, source);
            return;
        }

        final BlockHeader header = getBlockHeader(block);
        final long headerNumber = header == null ? -1 : header.number();
        if (headerNumber != blockNumber) {
            LOGGER.log(
                    WARNING,
                    "Block number mismatch between notification {0} and block header {1}, not writing block",
                    blockNumber,
                    headerNumber);
            sendBlockNotification(blockNumber, false, source);
            return;
        }

        try {
            final Path verifiedBlockPath = BlockFile.nestedDirectoriesBlockFilePath(
                    stagingPath, blockNumber, config.compression(), config.maxFilesPerDir());
            if (createDirectoryOrFail(verifiedBlockPath)) {
                if (writeBlockOrFail(block, blockNumber, verifiedBlockPath)) {
                    if (config.stagedBlockNotificationsEnabled()) {
                        // block is durably staged, but not yet accessible via block(long) until its
                        // batch is zipped; see FilesHistoricConfig.stagedBlockNotificationsEnabled
                        sendBlockNotification(blockNumber, true, source);
                    }
                } else {
                    sendBlockNotification(blockNumber, false, source);
                }
            } else {
                sendBlockNotification(blockNumber, false, source);
            }
        } catch (final RuntimeException e) {
            final String message = "Failed to persist block %d due to %s".formatted(blockNumber, e);
            LOGGER.log(WARNING, message, e);
            sendBlockNotification(blockNumber, false, source);
        }
    }

    private BlockHeader getBlockHeader(final BlockUnparsed block) {
        Bytes headerBytes = block.blockItems().getFirst().blockHeader();
        try {
            return standardParse(BlockHeader.PROTOBUF, headerBytes);
        } catch (final ParseException e) {
            LOGGER.log(INFO, "Failed to parse block header", e);
            return null;
        }
    }

    private boolean createDirectoryOrFail(final Path verifiedBlockPath) {
        try {
            // create parent directory if it does not exist
            Files.createDirectories(verifiedBlockPath.getParent());
            return true;
        } catch (final IOException e) {
            final String message = "Failed to create directories for path %s due to %s"
                    .formatted(verifiedBlockPath.toAbsolutePath(), e);
            LOGGER.log(WARNING, message, e);
            return false;
        }
    }

    private boolean writeBlockOrFail(final BlockUnparsed block, final long blockNumber, final Path verifiedBlockPath) {
        try (final WritableStreamingData streamingData = new WritableStreamingData(new BufferedOutputStream(
                config.compression().wrapStream(Files.newOutputStream(verifiedBlockPath)), 16384))) {
            BlockUnparsed.PROTOBUF.write(block, streamingData);
            streamingData.flush();
            streamingData.close();
            LOGGER.log(DEBUG, "Wrote verified block {0} to file {1}", blockNumber, verifiedBlockPath.toAbsolutePath());
            // update the oldest and newest verified block numbers
            availableStagedBlocks.add(blockNumber);
            return true;
        } catch (final IOException e) {
            final String message = "Failed to write file for block %d due to %s".formatted(blockNumber, e);
            LOGGER.log(WARNING, message, e);
            return false;
        }
    }

    private void attemptZipping() {
        // compute the min and max block in next batch to zip, starting from the available blocks in
        // the staging area

        // when the plugin is started, we attempt to zip whatever is there, but we need to handle the case
        // where the staging area is empty. there we simply return
        long minimumStaged = availableStagedBlocks.min();
        if (minimumStaged == UNKNOWN_BLOCK_NUMBER) {
            return;
        }

        // if there are blocks in the staging area (e.g. block was verified or staging is not empty
        // upon plugin start), the minimum block we will try to zip is calculated by the formula:
        // minimalBlockInStaging subtracted by minimustBlockInStaging modulo numberOfBlocksPerZipFile.
        // if for example the number of blocks per zip is 100 (always a power of ten) and the minimum
        // block we found in staging is 154, then: 154 % 100 = 54, then 154 - 54 = 100
        // thus our minBlockNumber is 100.
        // maxBlockNumber is calculated by adding the number of blocks per zip file to the minimum block number
        // and then subtracting 1. e.g. if minBlockNumber is 100 and numberOfBlocksPerZipFile is 100,
        // then maxBlockNumber is 100 + 100 - 1 = 199.
        long minBlockNumber = minimumStaged - (minimumStaged % numberOfBlocksPerZipFile);
        long maxBlockNumber = minBlockNumber + numberOfBlocksPerZipFile - 1;
        // while we can zip blocks, we must keep zipping
        // we loop here because the historical block facility can have
        // multiple batches of blocks available for zipping potentially, so we
        // need to queue them all up
        while (availableStagedBlocks.max() >= maxBlockNumber) {
            // since we know that we have a power of 10 number of blocks per zip file,
            // we know our batch always starts with a number that is a multiple of
            // numberOfBlocksPerZipFile, so we can check if the start is valid
            // if the start is not valid, we will skip this batch and when we have
            // enough blocks available, for the next one, we will start that and
            // then the min will be updated, missed batches will be handled
            // in another fashion
            final boolean isValidStart = minBlockNumber % numberOfBlocksPerZipFile == 0;
            // we can do a quick pre-check to see if the blocks are available
            // this pre-check asserts the min and max are contained however,
            // not the whole range, this will be asserted when we gather the batch
            final boolean blocksAvailablePreCheck = availableStagedBlocks.contains(minBlockNumber, maxBlockNumber);

            if (isValidStart && blocksAvailablePreCheck) {
                final BlockRange batchRange = BlockRangeSet.of(minBlockNumber, maxBlockNumber);
                // move the batch of blocks to a zip file
                startMovingBatchOfBlocksToZipFile(batchRange);
            }
            // try the next batch just in case there is more than one that became available
            minBlockNumber += numberOfBlocksPerZipFile;
            maxBlockNumber += numberOfBlocksPerZipFile;
        }
    }

    private void cleanup() {
        // we only take action if the threshold is greater than 0L
        if (blockRetentionThreshold > 0L) {
            final long totalStored = totalZipFiles.get();
            // calculate excess blocks to delete, the retention threshold
            // is the number of zips (archived batches) to retain
            long excess = totalStored - blockRetentionThreshold;
            while (excess > 0) {
                // if we have passed the above check, we can delete at least one zip file
                // we assume there are no gaps in the zips, the number of blocks per zip file
                // setting is not possible to change after starting the system for the first time,
                // also the number of blocks per zip file is a power of ten, so we can safely
                // say that whatever the range is, it will always start/end with a predictable number
                // e.g. 0-9, 10-19, 20-29 (batch 10s) or 10_000-19_999, 20_000-29_999 (batch 10_000s) etc.
                // depending on the setting
                final long minBlockNumberStored = availableBlocks.min();
                // no need to compute existing below, we need the path to the zip file, we do not need to
                // check if the minBlockNumberStored exists, moreover we do not need to know actual block compression
                // type.
                try {
                    final Optional<Path> zipToDeleteOpt = zipBlockArchive.minStoredArchive();
                    if (zipToDeleteOpt.isPresent()) {
                        final Path zipToDelete = zipToDeleteOpt.get();
                        try {
                            // since we keep track of the whole zip file size, that is
                            // what we should decrement the total bytes stored by
                            final long zipFileSize = Files.size(zipToDelete);
                            Files.delete(zipToDelete);
                            zipBlockArchive.evictArchive(zipToDelete);
                            totalBytesStored.addAndGet(-zipFileSize);
                            availableBlocks.remove(
                                    minBlockNumberStored, minBlockNumberStored + numberOfBlocksPerZipFile - 1);
                            context.applicationStateFacility()
                                    .removeAvailableBlockRange(
                                            this,
                                            new BlockRange(
                                                    minBlockNumberStored,
                                                    minBlockNumberStored + numberOfBlocksPerZipFile - 1));
                            final long currentNumberOfZips = totalZipFiles.decrementAndGet();
                            if (currentNumberOfZips <= 0) {
                                break;
                            }
                        } catch (final IOException e) {
                            // TODO(2235) Report plugin unhealthy if minimal block cannot be deleted
                            LOGGER.log(INFO, "Failed to delete zip file: %s".formatted(zipToDelete), e);
                            metrics.zipsDeletedFailedCounter().increment();
                        }
                    }
                } catch (final IOException e) {
                    // TODO(2235) Report plugin unhealthy if minimal block cannot be determined
                    LOGGER.log(INFO, "Failed to determine minimal block to delete.", e);
                    metrics.zipsDeletedFailedCounter().increment();
                    break;
                }
                excess--;
            }
        }
    }

    /**
     * Start moving a batch of blocks to a zip file in background as long as batch is not already in progress or queued
     * to be started.
     *
     * @param batchRange The range of blocks to move to zip file.
     */
    private void startMovingBatchOfBlocksToZipFile(final BlockRange batchRange) {
        // check if the batch of blocks is already in progress
        if (inProgressZipRanges.contains(batchRange)) {
            // if the batch is in progress, we must not submit a task
            final String message = "Batch of blocks[{0} -> {1}] is already in progress";
            LOGGER.log(DEBUG, message, batchRange.rangeStart(), batchRange.rangeEnd());
        } else {
            // if the batch is not in progress, we must submit a task
            // add the batch of blocks to the in progress ranges
            inProgressZipRanges.add(batchRange);
            // move the batch of blocks to a zip file (submit a task)
            zipMoveExecutorService.submit(new BatchToZipFileMover(batchRange, this));
        }
    }

    /**
     * The counters of this plugin.
     *
     * @param blocksWrittenCounter blocks written to the historic tier
     * @param blocksReadCounter blocks read from the historic tier
     * @param zipsDeletedFailedCounter failed zip deletions from the historic tier
     * @param zipCacheHitsCounter reads served from a cached zip archive
     * @param zipCacheMissesCounter reads that opened a zip archive for the cache
     */
    record MetricsHolder(
            LongCounter.Measurement blocksWrittenCounter,
            LongCounter.Measurement blocksReadCounter,
            LongCounter.Measurement zipsDeletedFailedCounter,
            LongCounter.Measurement zipCacheHitsCounter,
            LongCounter.Measurement zipCacheMissesCounter) {

        /**
         * Registers the counters and returns a holder for them.
         *
         * @param metricRegistry the registry to register the counters with
         * @return a new holder with all counters registered
         */
        static MetricsHolder createMetrics(@NonNull final MetricRegistry metricRegistry) {
            return new MetricsHolder(
                    metricRegistry
                            .register(LongCounter.builder(METRIC_FILES_HISTORIC_BLOCKS_WRITTEN)
                                    .setDescription("Blocks written to files.historic provider"))
                            .getOrCreateNotLabeled(),
                    metricRegistry
                            .register(LongCounter.builder(METRIC_FILES_HISTORIC_BLOCKS_READ)
                                    .setDescription("Blocks read from files.historic provider"))
                            .getOrCreateNotLabeled(),
                    metricRegistry
                            .register(LongCounter.builder(METRIC_FILES_HISTORIC_ZIPS_DELETED_FAILED)
                                    .setDescription("Zips failed deletion from files.historic provider"))
                            .getOrCreateNotLabeled(),
                    metricRegistry
                            .register(LongCounter.builder(METRIC_FILES_HISTORIC_ZIP_CACHE_HITS)
                                    .setDescription("Reads served from a cached handle without opening the archive"))
                            .getOrCreateNotLabeled(),
                    metricRegistry
                            .register(LongCounter.builder(METRIC_FILES_HISTORIC_ZIP_CACHE_MISSES)
                                    .setDescription("Reads that opened the archive for the cache"))
                            .getOrCreateNotLabeled());
        }
    }

    /**
     * A runnable task that moves a batch of blocks from the staging area to a zip file.
     * This is designed to be executed on a background thread.
     */
    private static final class BatchToZipFileMover implements Runnable {

        private final BlockRange batchRange;
        private final BlockFileHistoricPlugin plugin;

        BatchToZipFileMover(final BlockRange batchRange, BlockFileHistoricPlugin plugin) {
            this.batchRange = batchRange;
            this.plugin = plugin;
        }

        @Override
        public void run() {
            // first off, let's create our batch of blocks
            final long batchFirstBlockNumber = batchRange.rangeStart();
            final long batchLastBlockNumber = batchRange.rangeEnd();
            try (final BlockAccessorBatch blockAccessors =
                    gatherAccessors(batchFirstBlockNumber, batchLastBlockNumber)) {
                if (blockAccessors.isEmpty()) {
                    final String message = "Could not get staged files for blocks {0} to {1}.";
                    plugin.LOGGER.log(INFO, message, batchFirstBlockNumber, batchLastBlockNumber);
                } else {
                    // move the batch of blocks to a zip file
                    final String startMessage = "Moving batch of blocks [{0} -> {1}] to zip file.";
                    plugin.LOGGER.log(DEBUG, startMessage, batchFirstBlockNumber, batchLastBlockNumber);

                    // compute the exact path where we need to move the created zip file
                    final BlockPath firstBlockPath =
                            computeBlockPath(plugin.config, blockAccessors.getFirstBlockNumber());

                    // Compute the file name of the work zip directory so that if zipping fails, we don't leave
                    // traces in the actual data area
                    final Path zipWorkPath = plugin.zipWorkRootPath.resolve(
                            firstBlockPath.zipFilePath().getFileName());

                    // Write the zip file in the zip work area
                    plugin.zipBlockArchive.createZip(blockAccessors, zipWorkPath);

                    // if we have reached here, this means that the zip file was created
                    // successfully in the work zip area
                    final long zipFileSize = Files.size(zipWorkPath);

                    // create staging area directories if they don't exist
                    Files.createDirectories(firstBlockPath.dirPath());
                    Files.deleteIfExists(firstBlockPath.zipFilePath());

                    // move the file from the work zip area to the data area by creating a hard link
                    // and then deleting the source file
                    Files.createLink(firstBlockPath.zipFilePath(), zipWorkPath);
                    // a zip already at this path was replaced above; drop any cached filesystem still reading it
                    plugin.zipBlockArchive.evictArchive(firstBlockPath.zipFilePath());
                    Files.deleteIfExists(zipWorkPath);

                    // Metrics updates
                    // Update total bytes stored with the new zip file size
                    plugin.totalBytesStored.addAndGet(zipFileSize);
                    // Increment the blocks written counter
                    plugin.metrics.blocksWrittenCounter().increment(plugin.numberOfBlocksPerZipFile);
                    // -----------------------------------------------
                    // @todo Remove, make staging file accessor handle this, if reasonable
                    for (long blockNumber = batchFirstBlockNumber; blockNumber <= batchLastBlockNumber; blockNumber++) {
                        Path path = BlockFile.nestedDirectoriesBlockFilePath(
                                plugin.stagingPath,
                                blockNumber,
                                plugin.config.compression(),
                                plugin.config.maxFilesPerDir());
                        if (Files.exists(path)) {
                            try {
                                Files.delete(path);
                                plugin.availableStagedBlocks.remove(blockNumber);
                            } catch (final IOException e) {
                                final String message = "Failed to delete staging file for block %d located at %s"
                                        .formatted(blockNumber, path.toFile().getAbsolutePath());
                                plugin.LOGGER.log(INFO, message, e);
                            }
                        }
                    }
                    // -----------------------------------------------
                    // if we have reached here, then the batch of blocks has been
                    // zipped and the staging files removed.
                    // Now we need to update the first and last block numbers
                    plugin.availableBlocks.add(batchFirstBlockNumber, batchLastBlockNumber);
                    plugin.context
                            .applicationStateFacility()
                            .addAvailableBlockRange(
                                    plugin, new BlockRange(batchFirstBlockNumber, batchLastBlockNumber));
                    plugin.totalZipFiles.incrementAndGet();
                    final String successMessage = "Successfully moved batch of blocks[{0} -> {1}] to zip file.";
                    plugin.LOGGER.log(DEBUG, successMessage, batchFirstBlockNumber, batchLastBlockNumber);
                    // now all the blocks are in the zip file and accessible, send notification, unless
                    // notifications were already sent per block as each one was staged
                    if (!plugin.config.stagedBlockNotificationsEnabled()) {
                        plugin.sendBlockNotification(batchLastBlockNumber, true, BlockSource.HISTORY);
                    }
                    plugin.cleanup();
                }
            } catch (final IOException e) {
                final String failMessage = "Failed to move batch of blocks [%d -> %d] to zip file"
                        .formatted(batchFirstBlockNumber, batchLastBlockNumber);
                plugin.LOGGER.log(WARNING, failMessage, e);
                cleanupZipWorkFiles();
            } catch (final RuntimeException e) {
                final String failMessage = "Unexpected failure moving batch of blocks [%d -> %d] to zip file"
                        .formatted(batchFirstBlockNumber, batchLastBlockNumber);
                plugin.LOGGER.log(WARNING, failMessage, e);
                cleanupZipWorkFiles();
            } finally {
                // always make sure to remove the batch of blocks from in progress ranges
                plugin.inProgressZipRanges.remove(batchRange);
            }
        }

        /**
         * This method attempts to gather the block accessors for the given
         * range of block numbers. The range must be gathered in full, no gaps
         * are allowed to happen. If failure during gathering occurs or a gap
         * is detected, this method will close any open accessors and return
         * null. Otherwise, it will return a list of accessors for the requested
         * range.
         */
        private BlockAccessorBatch gatherAccessors(final long startBlockNumber, final long endBlockNumber) {
            final BlockAccessorBatch accessors = new BlockAccessorBatch();
            try {
                for (long i = startBlockNumber; i <= endBlockNumber; i++) {
                    Path path = BlockFile.nestedDirectoriesBlockFilePath(
                            plugin.stagingPath, i, plugin.config.compression(), plugin.config.maxFilesPerDir());
                    final BlockAccessor accessor = new BlockStagingFileAccessor(path, plugin.config.compression(), i);
                    if (accessor != null) {
                        accessors.add(accessor);
                    } else {
                        plugin.LOGGER.log(WARNING, GAP_FOUND_MESSAGE, i, startBlockNumber, endBlockNumber);
                        accessors.close();
                        break;
                    }
                }
            } catch (final RuntimeException e) {
                final String message = "Failed to gather block accessors for range: %d - %d"
                        .formatted(startBlockNumber, endBlockNumber);
                plugin.LOGGER.log(WARNING, message, e);
                accessors.close();
            }
            return accessors;
        }

        /**
         * This method deletes any remaining zip files in the work area.
         * We know that it doesn't contain any subdirectories, so Files.delete is safe to use.
         */
        private void cleanupZipWorkFiles() {
            try (var files = Files.list(plugin.zipWorkRootPath)) {
                files.forEach(file -> {
                    try {
                        Files.delete(file);
                    } catch (IOException e) {
                        final String msg = "Failed to delete work zip file: %s".formatted(file);
                        plugin.LOGGER.log(INFO, msg, e);
                    }
                });
            } catch (IOException e) {
                final String msg = "Failed to list work zip files in %s".formatted(plugin.zipWorkRootPath);
                plugin.LOGGER.log(INFO, msg, e);
            }
        }
    }

    /**
     * A basic file visitor to recursively delete files and directories up to
     * the provided root.
     */
    private static class RecursiveFileDeleteVisitor implements FileVisitor<Path> {

        @Override
        public FileVisitResult preVisitDirectory(final Path dir, final BasicFileAttributes attrs) throws IOException {
            Objects.requireNonNull(dir);
            return CONTINUE;
        }

        @Override
        @NonNull
        public FileVisitResult visitFile(@NonNull final Path file, @NonNull final BasicFileAttributes attrs)
                throws IOException {
            Files.delete(Objects.requireNonNull(file));
            return CONTINUE;
        }

        @Override
        public FileVisitResult visitFileFailed(final Path file, final IOException exc) throws IOException {
            throw Objects.requireNonNull(exc);
        }

        @Override
        @NonNull
        public FileVisitResult postVisitDirectory(@NonNull final Path dir, @Nullable final IOException e)
                throws IOException {
            if (e == null) {
                Files.delete(Objects.requireNonNull(dir));
                return CONTINUE;
            } else {
                throw e;
            }
        }
    }

    /**
     * Deletes regular files named {@code <digits>.zip.<digits>} whose parent directory name is all digits.
     */
    private class StrayAccessorLinkDeleteVisitor implements FileVisitor<Path> {
        private static final Pattern STRAY_LINK_NAME = Pattern.compile("\\d+\\.zip\\.\\d+");
        private static final Pattern BLOCK_DIRECTORY_NAME = Pattern.compile("\\d+");
        private int deletedCount;

        @Override
        public FileVisitResult preVisitDirectory(final Path dir, final BasicFileAttributes attrs) {
            Objects.requireNonNull(dir);
            return CONTINUE;
        }

        @Override
        @NonNull
        public FileVisitResult visitFile(@NonNull final Path file, @NonNull final BasicFileAttributes attrs) {
            Objects.requireNonNull(file);
            final Path parent = file.getParent();
            if (attrs.isRegularFile()
                    && parent != null
                    && parent.getFileName() != null
                    && BLOCK_DIRECTORY_NAME
                            .matcher(parent.getFileName().toString())
                            .matches()
                    && STRAY_LINK_NAME.matcher(file.getFileName().toString()).matches()) {
                try {
                    Files.delete(file);
                    deletedCount++;
                } catch (final IOException e) {
                    LOGGER.log(INFO, "Failed to delete stray accessor link: %s".formatted(file), e);
                }
            }
            return CONTINUE;
        }

        @Override
        public FileVisitResult visitFileFailed(final Path file, final IOException exc) throws IOException {
            throw Objects.requireNonNull(exc);
        }

        @Override
        @NonNull
        public FileVisitResult postVisitDirectory(@NonNull final Path dir, @Nullable final IOException e)
                throws IOException {
            if (e == null) {
                return CONTINUE;
            } else {
                throw e;
            }
        }
    }

    /**
     * A file visitor that traverses the directory tree and renames zip files from the old format ({@code *s.zip}) to the
     * new format ({@code *.zip}).
     */
    private class OldFormatArchiveRenameVisitor implements FileVisitor<Path> {

        @Override
        public FileVisitResult preVisitDirectory(final Path dir, final BasicFileAttributes attrs) {
            Objects.requireNonNull(dir);
            return CONTINUE;
        }

        @Override
        @NonNull
        public FileVisitResult visitFile(@NonNull final Path file, @NonNull final BasicFileAttributes attrs) {
            Objects.requireNonNull(file);
            final String fileName = file.getFileName().toString();

            // Check if the file ends with "s.zip" (old format)
            if (fileName.endsWith("s.zip")) {
                try {
                    // Remove the 's' before '.zip' to create the new name
                    final String newFileName = fileName.substring(0, fileName.length() - 5) + ".zip";
                    final Path newPath = file.getParent().resolve(newFileName);

                    // Rename the file
                    Files.move(file, newPath);
                    LOGGER.log(INFO, "Renamed old format archive: {0} -> {1}", fileName, newFileName);
                } catch (final IOException e) {
                    LOGGER.log(INFO, "Failed to rename file: %s".formatted(file), e);
                }
            }
            return CONTINUE;
        }

        @Override
        public FileVisitResult visitFileFailed(final Path file, final IOException exc) throws IOException {
            throw Objects.requireNonNull(exc);
        }

        @Override
        @NonNull
        public FileVisitResult postVisitDirectory(@NonNull final Path dir, @Nullable final IOException e)
                throws IOException {
            if (e == null) {
                return CONTINUE;
            } else {
                throw e;
            }
        }
    }
}
