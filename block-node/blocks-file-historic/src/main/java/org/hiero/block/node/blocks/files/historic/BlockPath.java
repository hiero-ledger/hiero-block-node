// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.historic;

import static org.hiero.block.node.base.BlockFile.BLOCK_FILE_EXTENSION;
import static org.hiero.block.node.base.BlockFile.blockNumberFormated;

import edu.umd.cs.findbugs.annotations.NonNull;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.stream.Stream;
import org.hiero.block.common.utils.Preconditions;
import org.hiero.block.node.base.CompressionType;

/**
 * Record for block path components
 *
 * @param dirPath       The directory path for the directory that contains the zip file
 * @param zipFilePath   The path to the zip file
 * @param blockNumStr   The block number as a string
 * @param blockFileName The name of the block file in the zip file
 */
record BlockPath(
        Path dirPath, Path zipFilePath, String blockNumStr, String blockFileName, CompressionType compressionType) {
    /** The number of block number digits per directory level. For example 3 = 1000 directories in each directory */
    public static final int DIGITS_PER_DIR = 3;
    /** The number of digits of zip files in bottom level directory, For example 1 = 10 zip files in each directory */
    public static final int DIGITS_PER_ZIP_FILE_NAME = 1;

    /**
     * Constructor.
     *
     * @param dirPath       valid, non-null path to the directory that contains the zip file
     * @param zipFilePath   valid, non-null path to the zip file
     * @param blockNumStr   valid, non-blank block number string
     * @param blockFileName valid, non-blank block file name
     */
    BlockPath {
        Objects.requireNonNull(dirPath);
        Objects.requireNonNull(zipFilePath);
        Preconditions.requireNotBlank(blockNumStr);
        Preconditions.requireNotBlank(blockFileName);
        Objects.requireNonNull(compressionType);
    }

    public final long blockNumber() {
        try {
            return Long.parseLong(blockNumStr);
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    /**
     * Compute the path to a block file.
     *
     * @param config      The configuration for the block provider, must be non-null
     * @param blockNumber The block number, must be a whole number
     *
     * @return The path to the block file
     */
    static BlockPath computeBlockPath(@NonNull final FilesHistoricConfig config, final long blockNumber) {
        Objects.requireNonNull(config);
        Preconditions.requireWhole(blockNumber);
        // convert block number to string
        final String blockNumberStr = blockNumberFormated(blockNumber);
        // split string into digits for zip and for directories
        // offsetToZip is the number of digits in the block number that will be split into directories
        final int offsetToZip =
                blockNumberStr.length() - DIGITS_PER_ZIP_FILE_NAME - config.powersOfTenPerZipFileContents();
        // slice the block number string, directory part
        final String directoryDigits = blockNumberStr.substring(0, offsetToZip);
        // slice the block number string, zip file part, with DIGITS_PER_ZIP_FILE_NAME = 1 this is always 1 digit
        final String zipFileNameDigits = blockNumberStr.substring(offsetToZip, offsetToZip + DIGITS_PER_ZIP_FILE_NAME);
        // start building directory path to zip file, by slicing directoryDigits by DIGITS_PER_DIR
        Path dirPath = config.rootPath();
        for (int i = 0; i < directoryDigits.length(); i += DIGITS_PER_DIR) {
            final String dirName = directoryDigits.substring(i, Math.min(i + DIGITS_PER_DIR, directoryDigits.length()));
            dirPath = dirPath.resolve(dirName);
        }
        // create zip file name, there are always 10 zip files in each base directory as DIGITS_PER_ZIP_FILE_NAME = 1
        // the name of the zip file is the set of values stored in the zip. So if there are 1000 files in a zip file
        // the zip file names will be 0000.zip, 1000.zip, 2000.zip, 3000.zip etc.
        final String zipFileName = zipFileNameDigits + "0".repeat(config.powersOfTenPerZipFileContents()) + ".zip";
        // create the block file name, this is always the block number with the BLOCK_FILE_EXTENSION it is always the
        // whole number so if the file is manually expanded the blocks always have the full block number so there are
        // no duplicates or confusion.
        final String fileName =
                blockNumberStr + BLOCK_FILE_EXTENSION + config.compression().extension();
        // assemble the BlockPath from all the components
        return new BlockPath(dirPath, dirPath.resolve(zipFileName), blockNumberStr, fileName, config.compression());
    }

    static BlockPath computeExistingBlockPath(@NonNull final FilesHistoricConfig config, final long blockNumber)
            throws IOException {
        // compute the path to the block file based on current configuration
        final BlockPath computed = computeBlockPath(config, blockNumber);
        // stays null if the zip file does not exist, as we could not find the block existing
        BlockPath existing = null;
        if (Files.exists(computed.zipFilePath)) {
            try (final FileSystem zipFS = FileSystems.newFileSystem(computed.zipFilePath)) {
                existing = computeExistingBlockPath(config, blockNumber, zipFS);
            }
        }
        return existing;
    }

    /**
     * Same as {@link #computeExistingBlockPath(FilesHistoricConfig, long)}, but resolves the entry against an
     * already-open zip filesystem rather than opening (and closing) its own. Callers that read many blocks from
     * the same archive can share a single open filesystem across those lookups instead of paying for a fresh
     * open per block.
     *
     * @param config      The configuration for the block provider, must be non-null
     * @param blockNumber The block number, must be a whole number
     * @param zipFS       an already-open filesystem for the archive that would contain this block's zip file
     *
     * @return The existing block path, or {@code null} if the block cannot be found in the given archive
     */
    static BlockPath computeExistingBlockPath(
            @NonNull final FilesHistoricConfig config, final long blockNumber, @NonNull final FileSystem zipFS)
            throws IOException {
        final BlockPath computed = computeBlockPath(config, blockNumber);
        final CompressionType[] compressionOpts =
                config.compression().getDeclaringClass().getEnumConstants();
        // stays null if none found, as we could not find the block existing
        BlockPath existing = null;
        // check if the block file exists
        if (Files.exists(zipFS.getPath(computed.blockFileName))) {
            // Check what is the compression type based on the magic bytes
            final CompressionType magicBytesCT = Objects.requireNonNullElse(
                    determineCompressionByMagicBytes(zipFS.getPath(computed.blockFileName), compressionOpts),
                    CompressionType.NONE);
            if (computed.compressionType.equals(magicBytesCT)) {
                // If the current compression type matches the magic bytes compression type,
                // return the computed block path
                existing = computed;
            } else {
                // Otherwise return a new block path with the compression type computed by magic bytes
                existing = new BlockPath(
                        computed.dirPath,
                        computed.zipFilePath,
                        computed.blockNumStr,
                        computed.blockFileName,
                        magicBytesCT);
            }
        } else {
            // if happy path not found, check if persisted with another
            // compression extension.

            for (int i = 0; existing == null && i < compressionOpts.length; i++) {
                final CompressionType currentOpt = compressionOpts[i];
                if (!currentOpt.equals(config.compression())) {
                    final String newFileName = computed.blockNumStr + BLOCK_FILE_EXTENSION + currentOpt.extension();
                    final Path blockFilePath = zipFS.getPath(newFileName);

                    // Check whether a file with the current compression extension exists
                    if (Files.exists(blockFilePath)) {
                        // Check whether the file with the current compression extension was compressed with
                        // magic bytes
                        // in front (possibly by another compression than the configured)
                        final CompressionType compressionByMagicBytes =
                                determineCompressionByMagicBytes(blockFilePath, compressionOpts);
                        // The above method returns null if no known magic bytes found in the file,
                        // so falling back to compression which extension matches the file extension
                        final CompressionType compressionType =
                                Objects.requireNonNullElse(compressionByMagicBytes, currentOpt);
                        existing = new BlockPath(
                                computed.dirPath,
                                computed.zipFilePath,
                                computed.blockNumStr,
                                newFileName,
                                compressionType);
                    }
                }
            }
        }
        return existing;
    }

    private static CompressionType determineCompressionByMagicBytes(
            Path blockFilePath, CompressionType[] compressionOpts) throws IOException {
        // Find the longest magic bytes sequence to determine how many bytes we need to read
        final int max = Stream.of(compressionOpts)
                .map(ct -> ct.magicBytes().length)
                .max(Integer::compare)
                .orElse(0);

        // Read the file header once with enough bytes to check all compression types
        final byte[] fileHeader = new byte[max];
        try (final InputStream is = Files.newInputStream(blockFilePath)) {
            final int _ = is.read(fileHeader);
        }

        // Check each compression type's magic bytes against the file header
        for (CompressionType currentOpt : compressionOpts) {
            final byte[] magicBytes = currentOpt.magicBytes();
            if (magicBytes != null && magicBytes.length > 0) {
                // Extract the relevant portion of the header for this compression type
                final byte[] headerChunk = Arrays.copyOf(fileHeader, magicBytes.length);
                if (Arrays.equals(headerChunk, magicBytes)) {
                    // Magic bytes match, return this compression type
                    return currentOpt;
                }
            }
        }
        return null;
    }
}
