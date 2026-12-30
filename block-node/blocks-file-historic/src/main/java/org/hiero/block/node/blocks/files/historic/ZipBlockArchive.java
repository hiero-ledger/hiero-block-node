// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.historic;

import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;
import static java.nio.file.FileVisitResult.CONTINUE;
import static java.nio.file.FileVisitResult.SKIP_SUBTREE;
import static org.hiero.block.node.base.BlockFile.blockNumberFromFile;
import static org.hiero.block.node.blocks.files.historic.BlockPath.computeExistingBlockPath;

import com.hedera.pbj.runtime.io.buffer.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import java.util.zip.ZipOutputStream;
import org.hiero.block.api.BlockRange;
import org.hiero.block.node.base.BlockFile;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor.Format;
import org.hiero.block.node.spi.historicalblocks.BlockAccessorBatch;
import org.hiero.metrics.LongCounter;

/**
 * The ZipBlockArchive class provides methods for creating and managing zip files containing blocks.
 * It allows for writing new zip files and accessing individual blocks within the zip files.
 * <p>
 * Block reads are served by one of two accessor implementations, chosen per
 * {@link FilesHistoricConfig#cachedZipAccessorEnabled()}:
 * <ul>
 *   <li>{@link ZipBlockAccessor}: each accessor opens (and indexes) its own filesystem via a
 *   temporary hard link, so concurrent readers of the same archive never share a filesystem instance.</li>
 *   <li>{@link CachedZipBlockAccessor}: reads share a small, bounded cache of open zip filesystems (see
 *   {@link ZipArchiveCache}), keyed by archive path and reference-counted across concurrently active
 *   accessors, so that consecutive reads from the same archive (the common case, since archives typically
 *   hold many thousands of blocks) reuse one open filesystem instead of each accessor opening and indexing
 *   its own.</li>
 * </ul>
 * The two coexist (rather than one replacing the other) so they can be switched between and profiled/compared,
 * and so there is a known-safe fallback if a shared, concurrently-read zip filesystem ever proves unsafe.
 */
class ZipBlockArchive {
    /** The file extension of block zip files. */
    private static final String ZIP_FILE_EXTENSION = ".zip";
    /** The logger for this class. */
    private final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** The block node context. */
    private final BlockNodeContext context;
    /** The configuration for the historic files. */
    private final FilesHistoricConfig config;
    /** root path for temporary hard links to zip files, used by {@link ZipBlockAccessor}. */
    private final Path linksRootPath;
    /** The format for the blocks. */
    private final Format format;
    /** Bounded cache of open zip filesystems, used only when {@link CachedZipBlockAccessor} is enabled. */
    private final ZipArchiveCache archiveCache;

    /**
     * Constructor for ZipBlockArchive.
     *
     * @param context the block node context, used to shut the server down on unrecoverable errors
     * @param filesHistoricConfig Configuration to be used internally
     * @param zipCacheHits counter for the reads served from a cached archive
     * @param zipCacheMisses counter for the reads that opened an archive for the cache
     */
    ZipBlockArchive(
            @NonNull final BlockNodeContext context,
            @NonNull final FilesHistoricConfig filesHistoricConfig,
            @NonNull final LongCounter.Measurement zipCacheHits,
            @NonNull final LongCounter.Measurement zipCacheMisses)
            throws IOException {
        this.context = Objects.requireNonNull(context);
        this.config = Objects.requireNonNull(filesHistoricConfig);
        linksRootPath = config.rootPath().resolve("links");
        archiveCache = new ZipArchiveCache(config.maxCachedZipArchives(), zipCacheHits, zipCacheMisses);
        format = switch (this.config.compression()) {
            case ZSTD -> Format.ZSTD_PROTOBUF;
            case NONE -> Format.PROTOBUF;
        };
    }

    /**
     * Evicts the cached filesystem for an archive whose zip file has been deleted or replaced, so later reads
     * open the file now on disk. A filesystem still in use is closed when its last reader releases it; see
     * {@link ZipArchiveCache#evict}.
     *
     * @param zipFilePath the path to the archive that was deleted or replaced
     */
    void evictArchive(@NonNull final Path zipFilePath) {
        archiveCache.evict(zipFilePath);
    }

    /**
     * Closes every cached archive filesystem. Should be called when the owning plugin stops.
     */
    void close() {
        archiveCache.close();
    }

    /** Returns the number of filesystems the cache holds open, including retired ones still in use. */
    int openHandleCount() {
        return archiveCache.openHandleCount();
    }

    /** Returns the number of archive filesystems currently cached. Package-private for testing. */
    int cachedArchiveCount() {
        return archiveCache.size();
    }

    /**
     * Write a new zip file containing the input batch of blocks.
     *
     * @throws IOException If an error occurs writing the block
     */
    void createZip(BlockAccessorBatch batch, Path destinationFile) throws IOException {
        try (final ZipOutputStream zipOutputStream = new ZipOutputStream(new BufferedOutputStream(
                Files.newOutputStream(destinationFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE),
                1024 * 1204))) {
            // don't compress the zip file as files are already compressed
            zipOutputStream.setMethod(ZipOutputStream.STORED);
            zipOutputStream.setLevel(Deflater.NO_COMPRESSION);
            for (final BlockAccessor blockAccessor : batch) {
                // compute block filename
                final String blockFileName = BlockFile.blockFileName(blockAccessor.blockNumber(), config.compression());
                // get the bytes to write, we have to do this as we need to know the size
                // it is here possible that the accessor will no longer be able to access the block
                // because it is possible that the block has been deleted or has been moved
                final Bytes bytes = blockAccessor.blockBytes(format);
                // calculate CRC-32 checksum
                final CRC32 crc = new CRC32();
                crc.update(bytes.toByteArray());
                // create zip entry
                final ZipEntry zipEntry = new ZipEntry(blockFileName);
                zipEntry.setSize(bytes.length());
                zipEntry.setCompressedSize(bytes.length());
                zipEntry.setCrc(crc.getValue());
                zipOutputStream.putNextEntry(zipEntry);
                // write compressed block content
                bytes.writeTo(zipOutputStream);
                // close zip entry
                zipOutputStream.closeEntry();
            }
        } catch (final UncheckedIOException e) {
            // adding this because we are potentially throwing an unchecked
            // io exception, if that is the case, we want to throw the cause
            // which is expected, but if that is not the case, that may indicate
            // we have an issue that we should look at
            throw e.getCause();
        }
    }

    /**
     * Get a block accessor for a block number. Returns a {@link CachedZipBlockAccessor} or a
     * {@link ZipBlockAccessor}, per {@link FilesHistoricConfig#cachedZipAccessorEnabled()}.
     *
     * @param blockNumber The block number
     * @return The block accessor for the block number
     */
    BlockAccessor blockAccessor(long blockNumber) {
        return config.cachedZipAccessorEnabled() ? cachedBlockAccessor(blockNumber) : legacyBlockAccessor(blockNumber);
    }

    /**
     * Get a block accessor for a block number, using each accessor's own hard-linked filesystem.
     * Package-private for testing.
     */
    BlockAccessor legacyBlockAccessor(long blockNumber) {
        final Path zipFilePath = BlockPath.computeBlockPath(config, blockNumber).zipFilePath();
        try {
            // get existing block path or null if we cannot find it or create accessor for
            final BlockPath blockPath = computeExistingBlockPath(config, blockNumber);
            return blockPath == null ? null : new ZipBlockAccessor(blockPath, linksRootPath);
        } catch (final IOException | RuntimeException e) {
            // Resilient by design: a bad/unreadable archive for one block must not take down the caller: log
            // it for operators and report the block as unavailable rather than propagating.
            final String message = "Could not create zip block accessor for block: %d, zipFilePath: %s"
                    .formatted(blockNumber, zipFilePath);
            LOGGER.log(WARNING, message, e);
            return null;
        }
    }

    /**
     * Get a block accessor for a block number, sharing a cached, reference-counted filesystem across
     * accessors reading from the same archive. Returns {@code null} if the block is not available.
     * Package-private for testing.
     */
    BlockAccessor cachedBlockAccessor(long blockNumber) {
        final Path zipFilePath = BlockPath.computeBlockPath(config, blockNumber).zipFilePath();
        BlockAccessor accessor = null;
        ZipArchiveCache.ArchiveHandle handle = null;
        try {
            // null if the archive does not exist or the plugin has stopped
            handle = archiveCache.acquire(zipFilePath);
            if (handle != null) {
                final BlockPath blockPath = computeExistingBlockPath(config, blockNumber, handle.fileSystem());
                if (blockPath != null) {
                    accessor = new CachedZipBlockAccessor(blockPath, handle);
                }
            }
        } catch (final IOException | RuntimeException e) {
            if (handle != null && e instanceof ClosedChannelException) {
                // This or another reader was interrupted during a read, which closes the shared channel.
                handle.discard();
            }
            // A bad archive must not take down the caller: report the block as unavailable instead.
            final String message = "Could not create zip block accessor for block: %d, zipFilePath: %s"
                    .formatted(blockNumber, zipFilePath);
            LOGGER.log(WARNING, message, e);
        } finally {
            // A created accessor owns the reference; without one it must be released here.
            if (handle != null && accessor == null) {
                handle.close();
            }
        }
        return accessor;
    }

    /**
     * Finds the minimum block number in a directory structure of zip files.
     *
     * @return the minimum block number, or -1 if no block files are found
     */
    long minStoredBlockNumber() {
        // find the lowest block number first
        Path lowestPath = config.rootPath();
        while (lowestPath != null) {
            // get the first directory in the path
            try (var childFilesStream = Files.list(lowestPath)) {
                List<Path> childFiles = childFilesStream.toList();
                // check if we are a directory of directories
                final Optional<Path> min = childFiles.stream()
                        .filter(this::isNumericDirectory)
                        .min(Comparator.comparingLong(
                                path -> Long.parseLong(path.getFileName().toString())));
                if (min.isPresent()) {
                    lowestPath = min.get();
                } else {
                    // we are at the deepest directory, check for block files
                    final Optional<Path> zipFilePath = childFiles.stream()
                            .filter(Files::isRegularFile)
                            .filter(path -> path.getFileName().toString().endsWith(".zip"))
                            .min(Comparator.comparingLong(filePath -> {
                                String fileName = filePath.getFileName().toString();
                                return Long.parseLong(fileName.substring(0, fileName.lastIndexOf('.')));
                            }));
                    if (zipFilePath.isPresent()) {
                        final Path candidateZip = zipFilePath.get();
                        try (final FileSystem zipFs = FileSystems.newFileSystem(candidateZip);
                                final Stream<Path> entries = Files.list(zipFs.getPath("/"))) {
                            return entries.mapToLong(entry -> blockNumberFromFile(entry.getFileName()))
                                    .min()
                                    .orElse(-1);
                        } catch (final ZipException zipException) {
                            if (handleCorruptedZipFile(candidateZip, zipException)) {
                                continue;
                            }
                            return -1;
                        }
                    } else {
                        // no zip files found in min directory
                        return -1;
                    }
                }
            } catch (final Exception e) {
                LOGGER.log(ERROR, "Error reading directory: " + lowestPath, e);

                final String shutdownMessage = "Error reading directory %s because %s.".formatted(lowestPath, e);

                context.serverHealth().shutdown(ZipBlockArchive.class.getName(), shutdownMessage);
                lowestPath = null;
            }
        }
        return -1;
    }

    /**
     * Finds the maximum block number in a directory structure of zip files.
     *
     * @return the maximum block number, or -1 if no block files are found
     */
    long maxStoredBlockNumber() {
        // find the highest block number
        Path highestPath = config.rootPath();
        while (highestPath != null) {
            // get the first directory in the path
            try (var childFilesStream = Files.list(highestPath)) {
                List<Path> childFiles = childFilesStream.toList();
                // check if we are a directory of directories
                final Optional<Path> max = childFiles.stream()
                        .filter(this::isNumericDirectory)
                        .max(Comparator.comparingLong(
                                path -> Long.parseLong(path.getFileName().toString())));
                if (max.isPresent()) {
                    highestPath = max.get();
                } else {
                    // we are at the deepest directory, check for block files
                    final Optional<Path> zipFilePath = childFiles.stream()
                            .filter(Files::isRegularFile)
                            .filter(path -> path.getFileName().toString().endsWith(".zip"))
                            .max(Comparator.comparingLong(filePath -> {
                                String fileName = filePath.getFileName().toString();
                                return Long.parseLong(fileName.substring(0, fileName.lastIndexOf('.')));
                            }));
                    if (zipFilePath.isPresent()) {
                        final Path candidateZip = zipFilePath.get();
                        try (final FileSystem zipFs = FileSystems.newFileSystem(candidateZip);
                                final Stream<Path> entries = Files.list(zipFs.getPath("/"))) {
                            return entries.mapToLong(entry -> blockNumberFromFile(entry.getFileName()))
                                    .max()
                                    .orElse(-1);
                        } catch (final ZipException zipException) {
                            if (handleCorruptedZipFile(candidateZip, zipException)) {
                                continue;
                            }
                            return -1;
                        }
                    } else {
                        // no zip files found in max directory
                        return -1;
                    }
                }
            } catch (final Exception e) {
                LOGGER.log(ERROR, "Error reading directory: %s".formatted(highestPath), e);
                final String shutdownMessage =
                        "Error reading directory: %s because %s".formatted(highestPath, e.getMessage());
                context.serverHealth().shutdown(ZipBlockArchive.class.getName(), shutdownMessage);
                highestPath = null;
            }
        }
        return -1;
    }

    Optional<Path> minStoredArchive() throws IOException {
        return findMinArchive(config.rootPath());
    }

    private Optional<Path> findMinArchive(Path currentPath) throws IOException {
        try (Stream<Path> childrenStream = Files.list(currentPath)) {
            List<Path> children = childrenStream.toList();

            // Get numeric directories sorted by their numeric value (minimum first)
            List<Path> numericDirs = children.stream()
                    .filter(this::isNumericDirectory)
                    .sorted(Comparator.comparingLong(
                            path -> Long.parseLong(path.getFileName().toString())))
                    .toList();

            // Get zip files sorted by their numeric value (minimum first)
            List<Path> zipFiles = children.stream()
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".zip"))
                    .filter(path -> isNumericDirectory(path.getParent()))
                    .sorted(Comparator.comparingLong(filePath -> {
                        String fileName = filePath.getFileName().toString();
                        return Long.parseLong(fileName.substring(0, fileName.lastIndexOf('.')));
                    }))
                    .toList();

            // If this directory has zip files, return the minimum
            if (!zipFiles.isEmpty()) {
                return Optional.of(zipFiles.getFirst());
            }

            // Otherwise, recursively search numeric subdirectories in order (minimum first)
            for (Path dir : numericDirs) {
                Optional<Path> result = findMinArchive(dir);
                if (result.isPresent()) {
                    return result;
                }
                // Directory (and its subtree) was empty, continue to next sibling
            }

            return Optional.empty();
        }
    }

    /**
     * Lists the block range of every zip file in the archive, derived from its path alone.
     * <p>
     * The start block is the numeric directory names joined with the zip file name, which reverses
     * {@link BlockPath#computeBlockPath(FilesHistoricConfig, long)}. The zip file name length gives the
     * number of blocks per zip, so archives written with a different
     * {@link FilesHistoricConfig#powersOfTenPerZipFileContents()} still map correctly. No zip file is
     * opened, so the edge zips may hold fewer blocks than their range claims. Zip files outside the
     * numeric directory tree (links, staging, corrupted) are ignored.
     *
     * @return the block range of each zip file, in no particular order
     * @throws IOException if the archive directory tree cannot be walked
     */
    List<BlockRange> storedBlockRanges() throws IOException {
        final StoredBlockRangeVisitor visitor = new StoredBlockRangeVisitor(config.rootPath());
        Files.walkFileTree(config.rootPath(), visitor);
        return visitor.blockRanges;
    }

    private Optional<BlockRange> zipBlockRange(final Path rootPath, final Path zipFile) {
        final String fileName = zipFile.getFileName().toString();
        if (!fileName.endsWith(ZIP_FILE_EXTENSION)) {
            return Optional.empty();
        }
        final String zipFileDigits = fileName.substring(0, fileName.length() - ZIP_FILE_EXTENSION.length());
        if (!isNumeric(zipFileDigits)) {
            return Optional.empty();
        }
        final StringBuilder startBlockDigits = new StringBuilder();
        for (final Path directory : rootPath.relativize(zipFile.getParent())) {
            startBlockDigits.append(directory.toString());
        }
        startBlockDigits.append(zipFileDigits);
        try {
            final long startBlock = Long.parseLong(startBlockDigits.toString());
            final long blocksPerZip = powerOfTen(zipFileDigits.length() - 1);
            return Optional.of(new BlockRange(startBlock, Math.addExact(startBlock, blocksPerZip - 1)));
        } catch (final NumberFormatException | ArithmeticException e) {
            LOGGER.log(WARNING, "Ignoring zip file %s, its path does not map to a block range".formatted(zipFile), e);
            return Optional.empty();
        }
    }

    /**
     * Returns 10 raised to the given exponent, using exact integer math.
     *
     * @param exponent the power of ten to compute, must not be negative
     * @return 10 raised to {@code exponent}
     * @throws ArithmeticException if the result does not fit in a long
     */
    static long powerOfTen(final int exponent) {
        long result = 1;
        for (int i = 0; i < exponent; i++) {
            result = Math.multiplyExact(result, 10L);
        }
        return result;
    }

    private static boolean isNumeric(final String name) {
        return !name.isEmpty() && name.chars().allMatch(Character::isDigit);
    }

    long count() {
        try (Stream<Path> pathStream = Files.walk(config.rootPath())) {
            return pathStream
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".zip"))
                    .filter(path -> isNumericDirectory(path.getParent()))
                    .count();
        } catch (final IOException e) {
            // TODO(2235) Report plugin unhealthy if number of zip files cannot be determined
            LOGGER.log(INFO, "Error walking directory structure to count zip files", e);
            return 0;
        }
    }

    /**
     * Attempt to quarantine a corrupted zip file and decide whether processing can continue.
     *
     * @param corruptedZip the path to the corrupted zip file
     * @param cause the {@link ZipException} that was thrown when attempting to read the file
     * @return {@code true} if the file was successfully moved out of the active path, {@code false} otherwise
     */
    private boolean handleCorruptedZipFile(final Path corruptedZip, final ZipException cause) {
        final String warningMessage =
                "Detected corrupted zip file: %s, attempting self-healing move".formatted(corruptedZip);
        LOGGER.log(WARNING, warningMessage, cause);
        try {
            final Path relativeZipPath = config.rootPath().relativize(corruptedZip);
            final Path quarantinedZip = config.rootPath().resolve("corrupted").resolve(relativeZipPath);
            Files.createDirectories(quarantinedZip.getParent());
            Files.move(corruptedZip, quarantinedZip, StandardCopyOption.REPLACE_EXISTING);
            LOGGER.log(INFO, "Moved corrupted zip file to quarantine: {0} -> {1}", corruptedZip, quarantinedZip);
            return true;
        } catch (final IOException deletionException) {
            LOGGER.log(ERROR, "Failed to move corrupted zip file: %s".formatted(corruptedZip), deletionException);
            String shutdownMessage =
                    "Unable to move corrupted zip file: %s because %s".formatted(corruptedZip, deletionException);
            context.serverHealth().shutdown(ZipBlockArchive.class.getName(), shutdownMessage);
            return false;
        }
    }

    /**
     * Checks whether the provided path represents a directory that follows the numeric naming scheme used for block
     * hierarchies.
     *
     * @param candidate the path to inspect
     * @return {@code true} if the directory name is purely numeric, {@code false} otherwise
     */
    private boolean isNumericDirectory(final Path candidate) {
        if (!Files.isDirectory(candidate)) {
            return false;
        }
        return isNumeric(candidate.getFileName().toString());
    }

    /**
     * Calculates the total size of all stored zip files in the archive.
     * <p>
     * WARNING: This method walks through the directory structure starting from
     * the root path and sums the sizes of all zip files found. this might become
     * expensive if there are many zip large files, as will become overtime.
     * This method should only be used at startup, and eventually should be
     * replaced by a more efficient way to track the size of the zip files.
     *
     * @return The total bytes stored in all zip files
     */
    long calculateTotalStoredBytes() {
        // todo(1249), optimizations or even making it non-blocking are needed here.
        try (Stream<Path> pathStream = Files.walk(config.rootPath())) {
            return pathStream
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".zip"))
                    .mapToLong(file -> {
                        try {
                            return Files.size(file);
                        } catch (IOException e) {
                            LOGGER.log(WARNING, "Failed to get size of file: " + file, e);
                            return 0;
                        }
                    })
                    .sum();
        } catch (IOException e) {
            LOGGER.log(ERROR, "Error walking directory structure to calculate total bytes stored", e);
            return 0;
        }
    }

    /**
     * Collects the block range of every zip file in the numeric directory tree. Non-numeric directories
     * (links, staging, zipwork, corrupted) are skipped without being walked.
     */
    private final class StoredBlockRangeVisitor extends SimpleFileVisitor<Path> {
        private final Path rootPath;
        private final List<BlockRange> blockRanges = new ArrayList<>();

        private StoredBlockRangeVisitor(final Path rootPath) {
            this.rootPath = rootPath;
        }

        @Override
        public FileVisitResult preVisitDirectory(final Path directory, final BasicFileAttributes attributes) {
            if (directory.equals(rootPath) || isNumeric(directory.getFileName().toString())) {
                return CONTINUE;
            }
            return SKIP_SUBTREE;
        }

        @Override
        public FileVisitResult visitFile(final Path file, final BasicFileAttributes attributes) {
            // a zip file always sits inside at least one numeric directory, never directly in the root
            if (attributes.isRegularFile() && !file.getParent().equals(rootPath)) {
                final Optional<BlockRange> zipRange = zipBlockRange(rootPath, file);
                if (zipRange.isPresent()) {
                    blockRanges.add(zipRange.get());
                }
            }
            return CONTINUE;
        }
    }
}
