// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.historic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hiero.block.node.base.ParseHelper.standardParse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.hedera.hapi.block.stream.Block;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.swirlds.config.api.ConfigurationBuilder;
import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.app.fixtures.blocks.TestBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.plugintest.TestHealthFacility;
import org.hiero.block.node.base.CompressionType;
import org.hiero.block.node.blocks.files.historic.BlockFileHistoricPlugin.MetricsHolder;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor.Format;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Test class for {@link CachedZipBlockAccessor}, exercised via {@link ZipBlockArchive#blockAccessor(long)} with
 * {@link FilesHistoricConfig#cachedZipAccessorEnabled()} turned on. Deliberately mirrors {@link ZipBlockAccessorTest}
 * so the two implementations can be compared directly.
 */
@DisplayName("CachedZipBlockAccessor Tests")
class CachedZipBlockAccessorTest {
    /** The testing in-memory file system. */
    private FileSystem jimfs;
    /** The configuration for the test. */
    private FilesHistoricConfig defaultConfig;
    /** The temporary data directory used for the test. */
    private Path dataTempDir;
    /** The block node context used to construct {@link ZipBlockArchive} instances for the test. */
    private BlockNodeContext testContext;

    /** Set up the test environment before each test. */
    @BeforeEach
    void setup() throws IOException {
        // Initialize the in-memory file system
        jimfs = Jimfs.newFileSystem(
                Configuration.unix()); // Set the default configuration for the test, use jimfs for paths
        dataTempDir = jimfs.getPath("/blocks");
        Files.createDirectories(dataTempDir);
        defaultConfig =
                createTestConfiguration(dataTempDir, getDefaultConfiguration().compression());
        testContext = new BlockNodeContext(null, null, new TestHealthFacility(), null, null, null, null, null, null);
    }

    /**
     * Tear down the test environment after each test.
     */
    @AfterEach
    void tearDown() throws IOException {
        // Close the Jimfs file system
        if (jimfs != null) {
            jimfs.close();
            jimfs = null;
        }
    }

    /**
     * Tests for the {@link CachedZipBlockAccessor} functionality.
     */
    @Nested
    @DisplayName("Functionality Tests")
    final class FunctionalityTests {
        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockBytes(Format)}
         * will correctly return a zipped block as bytes. This is the happy path test
         * where the compression type is the same as the compression type used to create
         * the block (zip entry inside the zip file we are trying to read).
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test blockBytes() returns correctly a persisted block as bytes happy path format")
        @SuppressWarnings("DataFlowIssue")
        void testBlockBytesHappyPathFormat(final CompressionType compressionType) throws IOException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes expected = block.bytes();
            // test cachedZipBlockAccessor.blockBytes()
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, expected);
            assertThat(toTest).isExactlyInstanceOf(CachedZipBlockAccessor.class);
            final Format format = getHappyPathFormat(compressionType);
            // The blockBytes method should return the bytes of the block with the
            // specified format. In order to assert the same bytes, we need to decompress
            // the bytes returned by the blockBytes method and compare them to the expected.
            final Bytes testResult = toTest.blockBytes(format);
            final Bytes actual = Bytes.wrap(compressionType.decompress(testResult.toByteArray()));
            assertThat(actual).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockBytes(Format)}
         * will correctly return a zipped block as bytes. This is the happy path test
         * where the compression type is the same as the compression type used to create
         * the block (zip entry inside the zip file we are trying to read).
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName(
                "Test blockBytes() returns correctly a persisted block as bytes happy path format - consecutive calls")
        @SuppressWarnings("DataFlowIssue")
        void testBlockBytesHappyPathFormatConsecutiveCalls(final CompressionType compressionType) throws IOException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes expected = block.bytes();
            // test cachedZipBlockAccessor.blockBytes()
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, expected);
            final Format format = getHappyPathFormat(compressionType);
            // The blockBytes method should return the bytes of the block with the
            // specified format. In order to assert the same bytes, we need to decompress
            // the bytes returned by the blockBytes method and compare them to the expected.
            final Bytes testResult = toTest.blockBytes(format);
            final Bytes actual = Bytes.wrap(compressionType.decompress(testResult.toByteArray()));
            assertThat(actual).isEqualTo(expected);
            // now we close the accessor
            toTest.close();
            assertThat(blockPath.zipFilePath())
                    .exists()
                    .isReadable()
                    .isWritable()
                    .isNotEmptyFile()
                    .hasExtension("zip");
            // now we create a new accessor to the same block
            final BlockAccessor toTest2 = archive.blockAccessor(blockPath.blockNumber());
            // now we should be able to access the block again
            final Bytes testResult2 = toTest2.blockBytes(format);
            final Bytes actual2 = Bytes.wrap(compressionType.decompress(testResult2.toByteArray()));
            assertThat(actual2).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockBytes(Format)}
         * will correctly return a zipped block as bytes. This test will always use the
         * {@link Format#ZSTD_PROTOBUF} format to read the block bytes.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test blockBytes() returns correctly a persisted block as bytes using ZSTD_PROTOBUF format")
        @SuppressWarnings("DataFlowIssue")
        void testBlockBytesZSTDPROTOBUFFormat(final CompressionType compressionType) throws IOException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes expected = block.bytes();
            // test cachedZipBlockAccessor.blockBytes()
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, expected);
            // The blockBytes method should return the bytes of the block with the
            // specified format. In order to assert the same bytes, we need to decompress
            // the bytes returned by the blockBytes method and compare them to the expected.
            // For this test, we always use the ZSTD_PROTOBUF format to read the block bytes,
            // no matter the actual compression type used to persist the block. With this format
            // we always expect to be returned the bytes compressed using the ZStandard compression
            // algorithm.
            final Bytes testResult = toTest.blockBytes(Format.ZSTD_PROTOBUF);
            final Bytes actual = Bytes.wrap(CompressionType.ZSTD.decompress(testResult.toByteArray()));
            assertThat(actual).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockBytes(Format)}
         * will correctly return a zipped block as bytes. This test will always use the
         * {@link Format#ZSTD_PROTOBUF} format to read the block bytes. Here we verify that two
         * consecutive accessors to the same block will return the same block.
         * Closing an accessor does not in any way interfere with the data and
         * the ability to access it.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName(
                "Test blockBytes() returns correctly a persisted block as bytes using ZSTD_PROTOBUF format - consecutive calls")
        @SuppressWarnings("DataFlowIssue")
        void testBlockBytesZSTDPROTOBUFFormatConsecutiveCalls(final CompressionType compressionType)
                throws IOException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes expected = block.bytes();
            // test cachedZipBlockAccessor.blockBytes()
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, expected);
            // The blockBytes method should return the bytes of the block with the
            // specified format. In order to assert the same bytes, we need to decompress
            // the bytes returned by the blockBytes method and compare them to the expected.
            // For this test, we always use the ZSTD_PROTOBUF format to read the block bytes,
            // no matter the actual compression type used to persist the block. With this format
            // we always expect to be returned the bytes compressed using the ZStandard compression
            // algorithm.
            assertNotNull(jimfs);
            assertThat(jimfs.isOpen()).isTrue();
            assertThat(toTest.isClosed()).isFalse();
            final Bytes testResult = toTest.blockBytes(Format.ZSTD_PROTOBUF);
            final Bytes actual = Bytes.wrap(CompressionType.ZSTD.decompress(testResult.toByteArray()));
            assertThat(actual).isEqualTo(expected);
            // now we close the accessor
            toTest.close();
            assertThat(blockPath.zipFilePath())
                    .exists()
                    .isReadable()
                    .isWritable()
                    .isNotEmptyFile()
                    .hasExtension("zip");
            // now we create a new accessor to the same block
            final BlockAccessor toTest2 = archive.blockAccessor(blockPath.blockNumber());
            // now we should be able to access the block again
            final Bytes testResult2 = toTest2.blockBytes(Format.ZSTD_PROTOBUF);
            final Bytes actual2 = Bytes.wrap(CompressionType.ZSTD.decompress(testResult2.toByteArray()));
            assertThat(actual2).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockBytes(Format)}
         * will correctly return a zipped block as bytes. This test will always use the
         * {@link Format#PROTOBUF} format to read the block bytes.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test blockBytes() returns correctly a persisted block as bytes using PROTOBUF format")
        @SuppressWarnings("DataFlowIssue")
        void testBlockBytesProtobufFormat(final CompressionType compressionType) throws IOException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes expected = block.bytes();
            // test cachedZipBlockAccessor.blockBytes()
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, expected);
            // The blockBytes method should return the bytes of the block with the
            // specified format.
            // For this test, we always use the PROTOBUF format to read the block bytes,
            // no matter the actual compression type used to persist the block. With this format
            // we always expect to be returned the bytes to not be compressed.
            final Bytes testResult = toTest.blockBytes(Format.PROTOBUF);
            assertThat(testResult).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockBytes(Format)}
         * will correctly return a zipped block as bytes. This test will always use the
         * {@link Format#PROTOBUF} format to read the block bytes. Here we verify that two
         * consecutive accessors to the same block will return the same block.
         * Closing an accessor does not in any way interfere with the data and
         * the ability to access it.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName(
                "Test blockBytes() returns correctly a persisted block as bytes using PROTOBUF format - consecutive calls")
        @SuppressWarnings("DataFlowIssue")
        void testBlockBytesProtobufFormatConsecutiveCalls(final CompressionType compressionType) throws IOException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes expected = block.bytes();
            // test cachedZipBlockAccessor.blockBytes()
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, expected);
            // The blockBytes method should return the bytes of the block with the
            // specified format.
            // For this test, we always use the PROTOBUF format to read the block bytes,
            // no matter the actual compression type used to persist the block. With this format
            // we always expect to be returned the bytes to not be compressed.
            final Bytes testResult = toTest.blockBytes(Format.PROTOBUF);
            assertThat(testResult).isEqualTo(expected);
            // now we close the accessor
            toTest.close();
            assertThat(blockPath.zipFilePath())
                    .exists()
                    .isReadable()
                    .isWritable()
                    .isNotEmptyFile()
                    .hasExtension("zip");
            // now we create a new accessor to the same block
            final BlockAccessor toTest2 = archive.blockAccessor(blockPath.blockNumber());
            // now we should be able to access the block again
            assertThat(toTest2.blockBytes(Format.PROTOBUF)).isEqualTo(expected);
        }

        /**
         * This test aims to verify that a persisted block can be read with
         * {@link CachedZipBlockAccessor#blockUnparsed()} and then fully parsed to a {@link Block}.
         * This ensures the round-trip of storing and retrieving zipped blocks works correctly.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test block can be read and parsed from zipped persisted data")
        @SuppressWarnings("DataFlowIssue")
        void testBlockParsedFromUnparsed(final CompressionType compressionType) throws IOException, ParseException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Block expected = block.block();
            final Bytes protoBytes = block.bytes();
            // test cachedZipBlockAccessor.blockUnparsed() and parse
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, protoBytes);
            final BlockUnparsed unparsed = toTest.blockUnparsed();
            assertThat(unparsed).isNotNull();
            final Block actual = standardParse(Block.PROTOBUF, BlockUnparsed.PROTOBUF.toBytes(unparsed));
            assertThat(actual).isEqualTo(expected);
        }

        /**
         * This test aims to verify that a persisted zipped block can be read and parsed correctly
         * across subsequent accessor instances. Closing an accessor does not in any way interfere
         * with the data and the ability to access it.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test block can be read and parsed - consecutive calls")
        @SuppressWarnings("DataFlowIssue")
        void testBlockParsedFromUnparsedConsecutiveCalls(final CompressionType compressionType)
                throws IOException, ParseException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final Block expected = block.block();
            final Bytes protoBytes = block.bytes();
            // test cachedZipBlockAccessor.blockUnparsed() and parse
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, protoBytes);
            final BlockUnparsed unparsed = toTest.blockUnparsed();
            assertThat(unparsed).isNotNull();
            final Block actual = standardParse(Block.PROTOBUF, BlockUnparsed.PROTOBUF.toBytes(unparsed));
            assertThat(actual).isEqualTo(expected);
            // now we close the accessor
            toTest.close();
            assertThat(blockPath.zipFilePath())
                    .exists()
                    .isReadable()
                    .isWritable()
                    .isNotEmptyFile()
                    .hasExtension("zip");
            // now we create a new accessor to the same block
            final BlockAccessor toTest2 = archive.blockAccessor(blockPath.blockNumber());
            // now we should be able to access the block again
            final BlockUnparsed unparsed2 = toTest2.blockUnparsed();
            assertThat(unparsed2).isNotNull();
            final Block actual2 = standardParse(Block.PROTOBUF, BlockUnparsed.PROTOBUF.toBytes(unparsed2));
            assertThat(actual2).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockUnparsed()}
         * will correctly return a zipped block unparsed.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test blockUnparsed() returns correctly a persisted block unparsed")
        void testBlockUnparsed(final CompressionType compressionType) throws IOException, ParseException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final BlockUnparsed expected = block.blockUnparsed();
            final Bytes protoBytes = BlockUnparsed.PROTOBUF.toBytes(expected);
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, protoBytes);
            final BlockUnparsed actual = toTest.blockUnparsed();
            assertThat(actual).isEqualTo(expected);
        }

        /**
         * This test aims to verify that the {@link CachedZipBlockAccessor#blockUnparsed()}
         * will correctly return a zipped block unparsed. Here we verify that two
         * consecutive accessors to the same block will return the same block.
         * Closing an accessor does not in any way interfere with the data and
         * the ability to access it.
         */
        @ParameterizedTest
        @EnumSource(CompressionType.class)
        @DisplayName("Test blockUnparsed() returns correctly a persisted block unparsed - consecutive calls")
        void testBlockUnparsedConsecutiveCalls(final CompressionType compressionType)
                throws IOException, ParseException {
            // build a test block
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, compressionType);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final BlockUnparsed expected = block.blockUnparsed();
            final Bytes protoBytes = BlockUnparsed.PROTOBUF.toBytes(expected);
            // test cachedZipBlockAccessor.blockUnparsed()
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, protoBytes);
            assertThat(toTest.isClosed()).isFalse();
            assertNotNull(jimfs);
            assertThat(jimfs.isOpen()).isTrue();
            final BlockUnparsed actual = toTest.blockUnparsed();
            assertThat(actual).isEqualTo(expected);
            // now we close the accessor
            toTest.close();
            assertThat(blockPath.zipFilePath())
                    .exists()
                    .isReadable()
                    .isWritable()
                    .isNotEmptyFile()
                    .hasExtension("zip");
            // now we create a new accessor to the same block
            final BlockAccessor toTest2 = archive.blockAccessor(blockPath.blockNumber());
            // now we should be able to access the block again
            assertThat(toTest2.blockUnparsed()).isEqualTo(expected);
        }

        /**
         * This test aims to verify that {@link CachedZipBlockAccessor#blockNumber()} returns the block number it
         * was constructed for.
         */
        @Test
        @DisplayName("Test blockNumber() returns the accessor's block number")
        void testBlockNumber() throws IOException {
            final long targetBlockNumber = 7L;
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(targetBlockNumber);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, CompressionType.NONE);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, targetBlockNumber);
            final ZipBlockArchive archive = createArchive(testConfig);
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, block.bytes());
            assertThat(toTest.blockNumber()).isEqualTo(targetBlockNumber);
        }

        /**
         * This test aims to verify that {@link CachedZipBlockAccessor#blockBytes(Format)} correctly returns the
         * persisted block converted to {@link Format#JSON}.
         */
        @Test
        @DisplayName("Test blockBytes() returns correctly a persisted block as bytes using JSON format")
        void testBlockBytesJsonFormat() throws IOException, ParseException {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, CompressionType.NONE);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, block.bytes());
            final Bytes jsonBytes = toTest.blockBytes(Format.JSON);
            assertThat(jsonBytes).isNotNull();
            final Block parsedBack = standardParse(Block.JSON, jsonBytes);
            assertThat(parsedBack).isEqualTo(block.block());
        }

        /**
         * This test aims to verify that {@link CachedZipBlockAccessor#blockBytes(Format)} returns {@code null}
         * (rather than throwing) when the underlying, shared archive filesystem has already been closed -- e.g.
         * by {@link ZipBlockArchive#close()} on plugin shutdown, while an accessor still holds a reference.
         */
        @Test
        @DisplayName("Test blockBytes() returns null once the shared archive filesystem is closed")
        void testBlockBytesReturnsNullAfterArchiveClosed() throws IOException {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, CompressionType.NONE);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final BlockAccessor toTest =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, block.bytes());
            // simulate plugin shutdown while a reader is still active
            archive.close();
            assertThat(toTest.blockBytes(Format.PROTOBUF)).isNull();
        }

        /**
         * This test aims to verify that a reader interrupted while reading a block loses only its own read. The
         * interrupt closes the channel shared by every reader of the archive, so the archive has to be opened
         * again for the next reader. Uses the default file system, whose channels are interruptible.
         */
        @Test
        @DisplayName("Test an archive is readable again after a reader is interrupted in blockBytes()")
        void testArchiveReopenedAfterInterruptedRead(@TempDir final Path tempDir) throws IOException {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(tempDir, CompressionType.NONE);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            final BlockAccessor interrupted =
                    createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, block.bytes());

            Thread.currentThread().interrupt();
            final Bytes interruptedResult = interrupted.blockBytes(Format.PROTOBUF);
            // clears the interrupt, so it cannot affect the rest of the test
            assertThat(Thread.interrupted()).isTrue();
            assertThat(interruptedResult).isNull();

            // the interrupted reader still holds its reference here
            assertArchiveReadable(archive, block);
            interrupted.close();
            assertThat(archive.openHandleCount()).isEqualTo(1);
            archive.close();
        }

        /**
         * This test aims to verify the same as {@link #testArchiveReopenedAfterInterruptedRead(Path)} for a reader
         * interrupted while its accessor is being created, which reads the first bytes of the block.
         */
        @Test
        @DisplayName("Test an archive is readable again after a reader is interrupted in blockAccessor()")
        void testArchiveReopenedAfterInterruptedLookup(@TempDir final Path tempDir) throws IOException {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final FilesHistoricConfig testConfig = createTestConfiguration(tempDir, CompressionType.NONE);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, block.bytes())
                    .close();

            Thread.currentThread().interrupt();
            final BlockAccessor interruptedResult = archive.blockAccessor(block.number());
            // clears the interrupt, so it cannot affect the rest of the test
            assertThat(Thread.interrupted()).isTrue();
            assertThat(interruptedResult).isNull();

            assertArchiveReadable(archive, block);
            assertThat(archive.openHandleCount()).isEqualTo(1);
            archive.close();
        }

        private void assertArchiveReadable(final ZipBlockArchive archive, final TestBlock block) {
            try (final BlockAccessor accessor = archive.blockAccessor(block.number())) {
                assertThat(accessor).isNotNull();
                assertThat(accessor.blockBytes(Format.PROTOBUF)).isEqualTo(block.bytes());
            }
        }

        /**
         * This test aims to verify that {@link CachedZipBlockAccessor#blockBytes(Format)} returns {@code null}
         * (rather than throwing) when the persisted entry is not valid protobuf and {@link Format#JSON} is
         * requested, since that format requires parsing the protobuf bytes before re-encoding as JSON.
         */
        @Test
        @DisplayName("Test blockBytes() returns null for JSON format when the entry is not valid protobuf")
        void testBlockBytesJsonFormatReturnsNullOnCorruptData() throws IOException {
            final FilesHistoricConfig testConfig = createTestConfiguration(dataTempDir, CompressionType.NONE);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, 0L);
            final ZipBlockArchive archive = createArchive(testConfig);
            final Bytes garbage = Bytes.wrap("this is not a valid protobuf block".getBytes());
            final BlockAccessor toTest = createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, garbage);
            assertThat(toTest.blockBytes(Format.JSON)).isNull();
        }

        /**
         * This test aims to verify that {@link CachedZipBlockAccessor#close()} releases its archive handle exactly
         * once when two threads close the same accessor at the same time. A second release would give back the
         * reference of another reader of the same archive. With a bound of one cached archive, reading a second
         * archive would then evict the first while that reader is still using it. The race is retried many times
         * because a single attempt does not reliably interleave the two calls.
         */
        @Test
        @DisplayName("Test concurrent close() releases the archive handle exactly once")
        void testConcurrentCloseReleasesHandleOnce() throws IOException, InterruptedException {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            // 10 blocks per zip, so block 10 is in a second archive; at most one idle archive stays cached
            final FilesHistoricConfig testConfig =
                    new FilesHistoricConfig(dataTempDir, CompressionType.NONE, 1, 0L, 3, false, true, 1);
            final BlockPath blockPath = BlockPath.computeBlockPath(testConfig, block.number());
            final ZipBlockArchive archive = createArchive(testConfig);
            createBlockAndGetAssociatedAccessor(testConfig, archive, blockPath, block.bytes())
                    .close();
            final TestBlock otherBlock = TestBlockBuilder.generateBlockWithNumber(10);
            final BlockPath otherBlockPath = BlockPath.computeBlockPath(testConfig, otherBlock.number());
            createBlockAndGetAssociatedAccessor(testConfig, archive, otherBlockPath, otherBlock.bytes())
                    .close();
            for (int iteration = 0; iteration < 1_000; iteration++) {
                // two holders of the handle, only one of which is closed by the racing threads
                final BlockAccessor held = archive.blockAccessor(block.number());
                final BlockAccessor accessor = archive.blockAccessor(block.number());
                assertThat(accessor).isNotNull();
                final CountDownLatch startSignal = new CountDownLatch(1);
                final CloseOnSignal first = new CloseOnSignal(accessor, startSignal);
                final CloseOnSignal second = new CloseOnSignal(accessor, startSignal);
                first.start();
                second.start();
                startSignal.countDown();
                first.join();
                second.join();
                assertThat(accessor.isClosed()).isTrue();
                // reading the second archive pushes the cache over its bound and would evict the first, if idle
                archive.blockAccessor(otherBlock.number()).close();
                assertThat(archive.cachedArchiveCount())
                        .as("archive in use evicted in iteration %d", iteration)
                        .isEqualTo(2);
                held.close();
                // the next iteration has to insert the second archive again
                archive.evictArchive(otherBlockPath.zipFilePath());
            }
        }

        private Format getHappyPathFormat(final CompressionType compressionType) {
            return switch (compressionType) {
                case ZSTD -> Format.ZSTD_PROTOBUF;
                case NONE -> Format.PROTOBUF;
            };
        }
    }

    /** A thread that waits for a shared start signal and then closes the given accessor. */
    private static final class CloseOnSignal extends Thread {
        private final BlockAccessor accessor;
        private final CountDownLatch startSignal;

        private CloseOnSignal(final BlockAccessor accessor, final CountDownLatch startSignal) {
            this.accessor = accessor;
            this.startSignal = startSignal;
        }

        @Override
        public void run() {
            try {
                startSignal.await();
                accessor.close();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private ZipBlockArchive createArchive(final FilesHistoricConfig config) throws IOException {
        final MetricsHolder metrics = MetricsHolder.createMetrics(TestUtils.createMetrics());
        return new ZipBlockArchive(testContext, config, metrics.zipCacheHitsCounter(), metrics.zipCacheMissesCounter());
    }

    private BlockAccessor createBlockAndGetAssociatedAccessor(
            final FilesHistoricConfig testConfig,
            final ZipBlockArchive archive,
            final BlockPath blockPath,
            Bytes protoBytes)
            throws IOException {
        // create & assert existing block file path before call
        Files.createDirectories(blockPath.dirPath());
        // it is important the output stream is closed as the compression writes a footer on close
        Files.createFile(blockPath.zipFilePath());
        final byte[] bytesToWrite;
        switch (testConfig.compression()) {
            case NONE -> bytesToWrite = protoBytes.toByteArray();
            case ZSTD -> {
                final byte[] compressedBytes = protoBytes.toByteArray();
                bytesToWrite = CompressionType.ZSTD.compress(compressedBytes);
            }
            default -> throw new IllegalStateException("Unhandled compression type: " + testConfig.compression());
        }
        try (final ZipOutputStream zipOut = new ZipOutputStream(Files.newOutputStream(blockPath.zipFilePath()))) {
            // create a new zip entry
            final ZipEntry zipEntry = new ZipEntry(blockPath.blockFileName());
            zipOut.putNextEntry(zipEntry);
            zipOut.write(bytesToWrite);
            zipOut.closeEntry();
        }
        assertThat(blockPath.zipFilePath())
                .exists()
                .isReadable()
                .isWritable()
                .isNotEmptyFile()
                .hasExtension("zip");
        try (final FileSystem zipFs = FileSystems.newFileSystem(blockPath.zipFilePath())) {
            final Path root = zipFs.getPath("/");
            assertThat(root).isNotNull().exists().isDirectory().isReadable().isNotEmptyDirectory();
            final Path entry = root.resolve((blockPath.blockFileName()));
            assertThat(entry).isNotNull().exists().isRegularFile().isReadable();
            assertThat(Files.exists(entry)).isTrue();
            final byte[] fromZipEntry = Files.readAllBytes(entry);
            assertThat(fromZipEntry).isEqualTo(bytesToWrite);
        }
        return archive.blockAccessor(blockPath.blockNumber());
    }

    private FilesHistoricConfig createTestConfiguration(final Path dataTepDir, final CompressionType compressionType) {
        final FilesHistoricConfig localDefaultConfig = getDefaultConfiguration();
        return new FilesHistoricConfig(
                dataTepDir,
                compressionType,
                localDefaultConfig.powersOfTenPerZipFileContents(),
                localDefaultConfig.blockRetentionThreshold(),
                localDefaultConfig.maxFilesPerDir(),
                localDefaultConfig.stagedBlockNotificationsEnabled(),
                true, // cachedZipAccessorEnabled: this test class exists specifically to exercise that path
                localDefaultConfig.maxCachedZipArchives());
    }

    private FilesHistoricConfig getDefaultConfiguration() {
        return ConfigurationBuilder.create()
                .withConfigDataType(FilesHistoricConfig.class)
                .build()
                .getConfigData(FilesHistoricConfig.class);
    }
}
