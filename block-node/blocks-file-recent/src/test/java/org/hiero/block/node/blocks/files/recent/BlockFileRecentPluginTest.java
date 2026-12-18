// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.recent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.hiero.block.node.spi.BlockNodePlugin.UNKNOWN_BLOCK_NUMBER;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import org.hiero.block.api.BlockRange;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.app.fixtures.async.BlockingExecutor;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.blocks.TestBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.plugintest.PluginTestBase;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.base.BlockFile;
import org.hiero.block.node.base.CompressionType;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;
import org.hiero.block.node.spi.historicalblocks.HistoricalBlockFacility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Complete plugin test for the {@link BlockFileRecentPlugin} plugin.
 */
class BlockFileRecentPluginTest {
    /** The testing file system. */
    private final FileSystem fileSystem;
    /** The path to the live root directory in the testing file system. */
    private final Path blocksRootPath;
    /** The path to the links root directory in the testing file system. */
    private final Path linksRootPath;
    /** The plugin configuration, customized with testing file system. */
    private final FilesRecentConfig filesRecentConfig;
    /** The plugin under test. */
    private final BlockFileRecentPlugin blockFileRecentPlugin;
    /** The historical block facility. */
    private final SimpleInMemoryHistoricalBlockFacility historicalBlockFacility;

    /**
     * Construct test environment.
     */
    BlockFileRecentPluginTest() {
        this.fileSystem = Jimfs.newFileSystem(Configuration.unix());
        this.blocksRootPath = fileSystem.getPath("/live");
        this.linksRootPath = blocksRootPath.resolve("links");
        this.filesRecentConfig = new FilesRecentConfig(blocksRootPath, CompressionType.ZSTD, 3, 100);
        this.blockFileRecentPlugin = new BlockFileRecentPlugin();
        this.historicalBlockFacility = new SimpleInMemoryHistoricalBlockFacility();
    }

    /**
     * Nested class for plugin startup tests.
     */
    @Nested
    @DisplayName("Startup Tests")
    final class StartupTest extends PluginTestBase<BlockFileRecentPlugin, BlockingExecutor, ScheduledExecutorService> {
        /**
         * Test Constructor.
         */
        StartupTest() {
            super(
                    new BlockingExecutor(new LinkedBlockingQueue<>()),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
        }

        /**
         * This test aims to assert that the links and data root directories are
         * created on plugin startup.
         */
        @Test
        @DisplayName("Links and data roots are created on startup")
        void testLinksAndDataRootsCreated() throws IOException {
            // Assert that the roots do not exist
            assertThat(linksRootPath).doesNotExist();
            assertThat(blocksRootPath).doesNotExist();
            // Now start the plugin
            start(
                    blockFileRecentPlugin,
                    historicalBlockFacility,
                    null,
                    Map.of(
                            "files.recent.liveRootPath",
                            filesRecentConfig.liveRootPath().toString()),
                    Map.of(Path.class, fileSystem::getPath));
            // Assert that the roots are created
            assertThat(linksRootPath).exists().isDirectory().isEmptyDirectory();
            assertThat(blocksRootPath).exists().isDirectory().isNotEmptyDirectory();
            assertThat(Files.list(blocksRootPath).toList()).hasSize(1).containsExactly(linksRootPath);
        }

        /**
         * This test aims to assert that the links root directory is cleared on
         * plugin startup. The directory exists and is empty.
         */
        @Test
        @DisplayName("Links root is cleared on startup")
        void testLinksRootEmptyOnStartup() throws IOException {
            // First we need to create and populate the links directory
            Files.createDirectories(linksRootPath);
            Files.createFile(linksRootPath.resolve("file1"));
            Files.createFile(linksRootPath.resolve("file2"));
            Files.createFile(linksRootPath.resolve("file3"));
            final Path subDir = linksRootPath.resolve("subdir");
            Files.createDirectories(subDir);
            Files.createFile(subDir.resolve("file4"));
            Files.createFile(subDir.resolve("file5"));
            final Path link1 = subDir.resolve("file6");
            Files.createFile(link1);
            Files.createLink(subDir.resolve("link1"), link1);
            Files.createSymbolicLink(subDir.resolve("symlink1"), link1);
            // Assert that the links root directory is not empty
            assertThat(linksRootPath).isDirectory().isNotEmptyDirectory();
            // Now start the plugin
            start(
                    blockFileRecentPlugin,
                    historicalBlockFacility,
                    null,
                    Map.of(
                            "files.recent.liveRootPath",
                            filesRecentConfig.liveRootPath().toString()),
                    Map.of(Path.class, fileSystem::getPath));
            // Assert that the links root directory exists and is empty
            assertThat(linksRootPath).isDirectory().isEmptyDirectory();
        }
    }

    /**
     * Nested class for testing the plugin, it is a nested class so environment can be built outside.
     */
    @Nested
    @DisplayName("Plugin Tests")
    final class PluginTest extends PluginTestBase<BlockFileRecentPlugin, BlockingExecutor, ScheduledExecutorService> {

        /**
         * Test Constructor.
         */
        PluginTest() {
            super(
                    new BlockingExecutor(new LinkedBlockingQueue<>()),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(
                    blockFileRecentPlugin,
                    historicalBlockFacility,
                    null,
                    Map.of(
                            "files.recent.liveRootPath",
                                    filesRecentConfig.liveRootPath().toString(),
                            "files.recent.blockRetentionThreshold",
                                    String.valueOf(filesRecentConfig.blockRetentionThreshold())),
                    Map.of(Path.class, fileSystem::getPath));
        }

        /**
         * Test that the config change to use JimFS works.
         */
        @Test
        @DisplayName("Test that we are using JimFS")
        void testWeAreUsingMockFileSystem() {
            assertEquals(
                    "JimfsFileSystem",
                    filesRecentConfig.liveRootPath().getFileSystem().getClass().getSimpleName());
            assertEquals("JimfsFileSystem", fileSystem.getClass().getSimpleName());
        }

        /**
         * Test that the plugin works to store and retrieve a block.
         */
        @SuppressWarnings("DataFlowIssue")
        @Test
        @DisplayName("Test send/retrieve block by persistence first")
        void testSendingBlockAndReadingBack() {
            // create sample block of block items
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final long blockNumber = block.number();
            // check the block is not stored yet
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
            // check if we try to read we get null as nothing is verified yet
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
            // send verified block notification
            blockMessaging.sendVerifiedBlock(
                    new VerifiedBlockEvent(blockNumber, Bytes.EMPTY, block.blockUnparsed(), BlockSource.PUBLISHER));
            // now try and read it back
            final BlockUnparsed blockFromPlugin = plugin.block(blockNumber).blockUnparsed();
            // check we got the correct block
            assertArrayEquals(
                    block.asBlockItemUnparsedArray(),
                    blockFromPlugin.blockItems().toArray());
            assertEquals(blockNumber, plugin.availableBlocks().max());
            assertEquals(blockNumber, plugin.availableBlocks().min());
        }

        /**
         * Test that a stored block is reported to the application state facility as available.
         */
        @Test
        @DisplayName("Test a stored block is reported as available to the application state facility")
        void testStoredBlockReportedToApplicationState() {
            assertThat(reportedAvailableRanges()).isEmpty();
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            blockMessaging.sendVerifiedBlock(
                    new VerifiedBlockEvent(block.number(), Bytes.EMPTY, block.blockUnparsed(), BlockSource.PUBLISHER));
            assertThat(reportedAvailableRanges()).containsExactly(new BlockRange(0, 0));
            assertThat(reportedRemovedRanges()).isEmpty();
        }

        /**
         * Test that blocks removed by the retention policy are reported to the application state facility.
         */
        @Test
        @DisplayName("Test retention removals are reported to the application state facility")
        void testRetentionRemovalReportedToApplicationState() {
            for (int i = 0; i < 150; i++) {
                final BlockUnparsed block =
                        TestBlockBuilder.generateBlockWithNumber(i).blockUnparsed();
                blockMessaging.sendVerifiedBlock(new VerifiedBlockEvent(
                        i, Bytes.EMPTY, new BlockUnparsed(block.blockItems()), BlockSource.PUBLISHER));
            }
            assertThat(reportedAvailableRanges()).hasSize(150);
            // the first 50 blocks fell out of retention; together the removals must cover exactly 0-49
            final ConcurrentBlockRangeSet removed = new ConcurrentBlockRangeSet();
            reportedRemovedRanges().forEach(removed::add);
            assertThat(removed.min()).isEqualTo(0L);
            assertThat(removed.max()).isEqualTo(49L);
            assertThat(removed.size()).isEqualTo(50L);
        }

        /**
         * Test that the persisted notification carries the root hash of the verified block.
         */
        @Test
        @DisplayName("Test persisted notification carries the verified block root hash")
        void testPersistedNotificationCarriesBlockRootHash() {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final Bytes blockHash = Bytes.wrap(new byte[] {1, 2, 3, 4});

            blockMessaging.sendVerifiedBlock(
                    new VerifiedBlockEvent(block.number(), blockHash, block.blockUnparsed(), BlockSource.PUBLISHER));

            assertThat(blockMessaging.getSentPersistedNotifications())
                    .singleElement()
                    .returns(true, PersistedNotification::succeeded)
                    .returns(blockHash, PersistedNotification::blockRootHash);
        }

        /**
         * Test that the plugin does not store a block if verification has
         * failed: a verification failure carries no block and the plugin only
         * receives verified blocks.
         */
        @SuppressWarnings("DataFlowIssue")
        @Test
        @DisplayName("Test send/retrieve failed verification")
        void testSendingBlockAndReadingBackFailedVerification() {
            // create sample block of block items
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final long blockNumber = block.number();
            // check the block is not stored yet
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
            // check if we try to read we get null as nothing is verified yet
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
            // send the verification failure
            blockMessaging.sendFailedBlockVerification(new VerificationNotification(
                    FailureInfo.standard(FailureType.BAD_BLOCK_PROOF), blockNumber, BlockSource.PUBLISHER));
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
        }

        /**
         * Test that the plugin works to store and retrieve a block but receive
         * verification first.
         */
        @SuppressWarnings("DataFlowIssue")
        @Test
        @DisplayName("Test send/retrieve block by verification first")
        void testSendingBlockAndReadingBackVerificationFirst() {
            // create sample block of block items
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final BlockUnparsed blockOrig = block.blockUnparsed();
            final long blockNumber = block.number();
            // check the block is not stored yet
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
            // check if we try to read we get null as nothing is persisted yet
            assertNull(plugin.block(blockNumber));
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().max());
            assertEquals(UNKNOWN_BLOCK_NUMBER, plugin.availableBlocks().min());
            // send verified block notification
            blockMessaging.sendVerifiedBlock(
                    new VerifiedBlockEvent(blockNumber, Bytes.EMPTY, blockOrig, BlockSource.PUBLISHER));
            // now try and read it back
            final BlockUnparsed blockFromPlugin = plugin.block(blockNumber).blockUnparsed();
            // check we got the correct block
            assertArrayEquals(
                    blockOrig.blockItems().toArray(),
                    blockFromPlugin.blockItems().toArray());
            assertEquals(blockNumber, plugin.availableBlocks().max());
            assertEquals(blockNumber, plugin.availableBlocks().min());
        }

        /**
         * Test that the plugin's retention policy works correctly.
         */
        @Test
        @DisplayName("Test the retention policy happy path")
        void testRetentionPolicyHappyPath() {
            // pre-check that there are no blocks stored
            assertThat(plugin.availableBlocks().min()).isEqualTo(UNKNOWN_BLOCK_NUMBER);
            assertThat(plugin.availableBlocks().max()).isEqualTo(UNKNOWN_BLOCK_NUMBER);
            // create 150 blocks and then send a verification notification for them
            for (int i = 0; i < 150; i++) {
                // generate the next block
                final BlockUnparsed block =
                        TestBlockBuilder.generateBlockWithNumber(i).blockUnparsed();
                // send the block items to the plugin
                blockMessaging.sendVerifiedBlock(new VerifiedBlockEvent(
                        i, Bytes.EMPTY, new BlockUnparsed(block.blockItems()), BlockSource.PUBLISHER));
                // assert that the block is persisted
                final Path persistedBlock = BlockFile.nestedDirectoriesBlockFilePath(
                        blocksRootPath, i, filesRecentConfig.compression(), filesRecentConfig.maxFilesPerDir());
                assertThat(persistedBlock).exists();
            }
            // assert that the plugin has 100 blocks available (properly updated)
            assertThat(plugin.availableBlocks().min()).isEqualTo(50L);
            assertThat(plugin.availableBlocks().max()).isEqualTo(149L);
            // assert that the first 50 blocks are not persisted anymore
            for (int i = 0; i < 50; i++) {
                final Path persistedBlock = BlockFile.nestedDirectoriesBlockFilePath(
                        blocksRootPath, i, filesRecentConfig.compression(), filesRecentConfig.maxFilesPerDir());
                assertThat(persistedBlock).doesNotExist();
            }
            // assert that the last 100 blocks are persisted
            for (int i = 50; i < 150; i++) {
                final Path persistedBlock = BlockFile.nestedDirectoriesBlockFilePath(
                        blocksRootPath, i, filesRecentConfig.compression(), filesRecentConfig.maxFilesPerDir());
                assertThat(persistedBlock).exists();
            }
        }

        /**
         * Test that the plugin's retention policy does not apply when disabled.
         */
        @Test
        @DisplayName("Test the retention policy does not apply when disabled")
        void testRetentionPolicyDisabled() {
            // override the plugin under test to disable the retention policy
            final FilesRecentConfig filesRecentConfigOverride =
                    new FilesRecentConfig(blocksRootPath, CompressionType.ZSTD, 3, 0L);
            final BlockFileRecentPlugin toTest = new BlockFileRecentPlugin();
            final HistoricalBlockFacility localHistoricalBlockFacility = new SimpleInMemoryHistoricalBlockFacility();
            // unregister the original plugin from the messaging queue
            blockMessaging.unregisterVerifiedBlockHandler(blockFileRecentPlugin);
            // start the plugin with the overridden config
            start(
                    toTest,
                    localHistoricalBlockFacility,
                    null,
                    Map.of(
                            "files.recent.liveRootPath",
                                    filesRecentConfigOverride.liveRootPath().toString(),
                            "files.recent.blockRetentionThreshold",
                                    String.valueOf(filesRecentConfigOverride.blockRetentionThreshold())),
                    Map.of(Path.class, fileSystem::getPath));
            // pre-check that there are no blocks stored
            assertThat(toTest.availableBlocks().min()).isEqualTo(UNKNOWN_BLOCK_NUMBER);
            assertThat(toTest.availableBlocks().max()).isEqualTo(UNKNOWN_BLOCK_NUMBER);
            // create 150 blocks and then send a verification notification for them
            for (int i = 0; i < 150; i++) {
                // generate the next block
                final BlockUnparsed block =
                        TestBlockBuilder.generateBlockWithNumber(i).blockUnparsed();
                // send the block items to the plugin
                blockMessaging.sendVerifiedBlock(new VerifiedBlockEvent(
                        i, Bytes.EMPTY, new BlockUnparsed(block.blockItems()), BlockSource.PUBLISHER));
                // assert that the block is persisted
                final Path persistedBlock = BlockFile.nestedDirectoriesBlockFilePath(
                        blocksRootPath,
                        i,
                        filesRecentConfigOverride.compression(),
                        filesRecentConfigOverride.maxFilesPerDir());
                assertThat(persistedBlock).exists();
            }
            // assert that the plugin has all 150 blocks available
            assertThat(toTest.availableBlocks().min()).isEqualTo(0L);
            assertThat(toTest.availableBlocks().max()).isEqualTo(149L);
            // assert that all the blocks are persisted
            for (int i = 0; i < 150; i++) {
                final Path persistedBlock = BlockFile.nestedDirectoriesBlockFilePath(
                        blocksRootPath,
                        i,
                        filesRecentConfigOverride.compression(),
                        filesRecentConfigOverride.maxFilesPerDir());
                assertThat(persistedBlock).exists();
            }
        }

        /**
         * Test that a failed persistence notification is sent when the live block
         * directory cannot be created (e.g. an unexpected {@link RuntimeException}
         * escapes the write path).
         */
        @Test
        @DisplayName("Test failed notification sent when directory creation fails")
        void testFailedNotificationSentWhenDirectoryCreationFails() throws IOException {
            final long blockNumber = 0L;
            // pre-create a regular file at the path where the plugin needs to create a directory,
            // this forces Files.createDirectories to throw inside createDirectoryOrFail
            final Path blockFilePath = BlockFile.nestedDirectoriesBlockFilePath(
                    blocksRootPath, blockNumber, filesRecentConfig.compression(), filesRecentConfig.maxFilesPerDir());
            final Path blockParentDir = blockFilePath.getParent();
            Files.createDirectories(blockParentDir.getParent());
            Files.createFile(blockParentDir);
            // send verified block notification
            final BlockUnparsed block =
                    TestBlockBuilder.generateBlockWithNumber(blockNumber).blockUnparsed();
            blockMessaging.sendVerifiedBlock(
                    new VerifiedBlockEvent(blockNumber, Bytes.EMPTY, block, BlockSource.PUBLISHER));
            // assert the block was not persisted
            assertThat(plugin.block(blockNumber)).isNull();
            assertThat(plugin.availableBlocks().contains(blockNumber)).isFalse();
            // assert that a failed persistence notification was sent
            final List<PersistedNotification> sentPersistedNotifications =
                    blockMessaging.getSentPersistedNotifications();
            assertThat(sentPersistedNotifications)
                    .isNotEmpty()
                    .hasSize(1)
                    .element(0)
                    .returns(false, PersistedNotification::succeeded)
                    .returns(blockNumber, PersistedNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, PersistedNotification::blockSource);
        }

        /**
         * This test aims to assert that a call to handle a verified block without an event is
         * skipped: the call throws nothing, no block becomes available and no persisted
         * notification is sent.
         */
        @Test
        @DisplayName("Test a call without an event is skipped")
        void testCallWithoutAnEventIsSkipped() {
            assertThatNoException().isThrownBy(() -> plugin.handleVerifiedBlock(null));
            assertThat(plugin.availableBlocks().max()).isEqualTo(UNKNOWN_BLOCK_NUMBER);
            assertThat(blockMessaging.getSentPersistedNotifications()).isEmpty();
        }

        /**
         * Cleanup after each test.
         */
        @AfterEach
        void close() throws IOException {
            tearDown();
            // close the file system
            fileSystem.close();
        }
    }
}
