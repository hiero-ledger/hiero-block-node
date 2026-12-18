// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.simulator.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.hedera.hapi.block.stream.output.protoc.BlockFooter;
import com.hedera.hapi.block.stream.protoc.Block;
import com.hedera.hapi.block.stream.protoc.BlockItem;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.IOException;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.hiero.block.simulator.Constants;
import org.hiero.block.simulator.config.data.BlockGeneratorConfig;
import org.hiero.block.simulator.config.data.UnorderedStreamConfig;
import org.hiero.block.simulator.config.types.GenerationMode;
import org.hiero.block.simulator.exception.BlockSimulatorParsingException;
import org.hiero.block.simulator.startup.SimulatorStartupData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class CraftBlockStreamManagerTest {
    private static final int START_BLOCK_NUMBER = 1;
    private BlockGeneratorConfig generatorConfigMock;
    private UnorderedStreamConfig unorderedStreamConfigMock;
    private SimulatorStartupData startupDataMock;
    private CraftBlockStreamManager manager;

    @BeforeEach
    void setUp() {
        generatorConfigMock = Mockito.mock(BlockGeneratorConfig.class);
        unorderedStreamConfigMock = Mockito.mock(UnorderedStreamConfig.class);
        Mockito.when(generatorConfigMock.generationMode()).thenReturn(GenerationMode.CRAFT);
        Mockito.when(generatorConfigMock.startBlockNumber()).thenReturn(START_BLOCK_NUMBER);
        Mockito.when(generatorConfigMock.minEventsPerBlock()).thenReturn(1);
        Mockito.when(generatorConfigMock.maxEventsPerBlock()).thenReturn(3);
        Mockito.when(generatorConfigMock.minTransactionsPerEvent()).thenReturn(1);
        Mockito.when(generatorConfigMock.maxTransactionsPerEvent()).thenReturn(2);
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(false);
        startupDataMock = Mockito.mock(SimulatorStartupData.class);
        Mockito.when(startupDataMock.getLatestAckBlockNumber()).thenReturn((long) START_BLOCK_NUMBER);
        Mockito.when(startupDataMock.getLatestAckBlockHash())
                .thenReturn(new byte[Constants.BLOCK_HASH_ALGORITHM.hashSize()]);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);
    }

    /**
     * Verifies that the {@link CraftBlockStreamManager} constructor throws a
     * {@link NullPointerException} when passed a {@code null} configuration or
     * a {@code null} unordered stream config.
     */
    @Test
    void testConstructorNullConfig() {
        assertThrows(
                NullPointerException.class,
                () -> new CraftBlockStreamManager(null, startupDataMock, unorderedStreamConfigMock));
        assertThrows(
                NullPointerException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, null));
    }

    @Test
    void testEndBlockNumber()
            throws BlockSimulatorParsingException, IOException, ParseException, NoSuchAlgorithmException {
        Mockito.when(generatorConfigMock.endBlockNumber()).thenReturn(3);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);
        final Block block2 = manager.getNextBlock();
        final Block block3 = manager.getNextBlock();
        assertNotNull(block2);
        assertNotNull(block3);
        assertNull(manager.getNextBlock());
    }

    @Test
    void testGetGenerationMode() {
        assertEquals(GenerationMode.CRAFT, manager.getGenerationMode());
    }

    @Test
    void testGetNextBlock()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        final Block block = manager.getNextBlock();
        assertNotNull(block);
        assertTrue(block.getItemsCount() > 0);
        // Each block should have at least:
        // 1 block header + 1 event header + 1 transaction + 1 result + 1 proof
        assertTrue(block.getItemsCount() >= 5);
    }

    @Test
    void testMultipleBlockGeneration()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        final Block block1 = manager.getNextBlock();
        final Block block2 = manager.getNextBlock();
        assertNotNull(block1);
        assertNotNull(block2);
        assertNotEquals(0, block1.getItemsCount());
        assertNotEquals(0, block2.getItemsCount());
    }

    /**
     * This test aims to assert that the footer of every crafted block carries hashes of exactly one digest of the
     * block hash algorithm: the previous block root hash, the root of the all previous block hashes tree and the
     * start of block state root hash. It also asserts that a block after the first crafted one chains to its
     * predecessor: its previous block root hash is a real block hash, not the empty tree hash the chain starts from.
     */
    @Test
    void testFooterHashesHaveDigestSizeOfBlockHashAlgorithm()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        final int hashSize = Constants.BLOCK_HASH_ALGORITHM.hashSize();
        final Block first = manager.getNextBlock();
        final Block second = manager.getNextBlock();
        for (final Block block : List.of(first, second)) {
            final BlockFooter footer = footerOf(block);
            assertEquals(hashSize, footer.getPreviousBlockRootHash().size());
            assertEquals(hashSize, footer.getRootHashOfAllBlockHashesTree().size());
            assertEquals(hashSize, footer.getStartOfBlockStateRootHash().size());
        }
        final Bytes secondPreviousBlockRootHash =
                Bytes.wrap(footerOf(second).getPreviousBlockRootHash().toByteArray());
        assertNotEquals(Constants.BLOCK_HASH_ALGORITHM.emptyTreeHash(), secondPreviousBlockRootHash);
    }

    /** Returns the footer item of the given block. */
    private static BlockFooter footerOf(final Block block) {
        return block.getItemsList().stream()
                .filter(BlockItem::hasBlockFooter)
                .map(BlockItem::getBlockFooter)
                .findFirst()
                .orElseThrow();
    }

    @Test
    void testBlockGenerationWithCustomValues()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        Mockito.when(generatorConfigMock.minEventsPerBlock()).thenReturn(3);
        Mockito.when(generatorConfigMock.maxEventsPerBlock()).thenReturn(4);
        Mockito.when(generatorConfigMock.minTransactionsPerEvent()).thenReturn(2);
        Mockito.when(generatorConfigMock.maxTransactionsPerEvent()).thenReturn(3);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);
        final Block block = manager.getNextBlock();
        // We expect at least:
        // 1 block header + (3 events * (1 header + 2 transactions * 2 items)) + 1 proof = 17
        assertTrue(block.getItemsCount() >= 17);
    }

    /**
     * Verifies that the blocks of a single burst carry the burst's event count, and the blocks before and after
     * it the minimum event count. The manager starts at block 2, after the acknowledged block 1.
     */
    @Test
    void burstBlocksCarryTheBurstEventCount()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        Mockito.when(generatorConfigMock.burstEventsPerBlock()).thenReturn(5);
        Mockito.when(generatorConfigMock.burstStartBlock()).thenReturn(3L);
        Mockito.when(generatorConfigMock.burstLengthBlocks()).thenReturn(2);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);
        assertEquals(List.of(1L, 5L, 5L, 1L), eventCountsOfNextBlocks(4));
    }

    /**
     * Verifies that a burst with a period repeats: one burst block every three blocks from block 2.
     */
    @Test
    void burstRepeatsEveryPeriod()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        Mockito.when(generatorConfigMock.burstEventsPerBlock()).thenReturn(4);
        Mockito.when(generatorConfigMock.burstStartBlock()).thenReturn(2L);
        Mockito.when(generatorConfigMock.burstLengthBlocks()).thenReturn(1);
        Mockito.when(generatorConfigMock.burstPeriodBlocks()).thenReturn(3);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);
        assertEquals(List.of(4L, 1L, 1L, 4L, 1L, 1L, 4L), eventCountsOfNextBlocks(7));
    }

    /** Crafts the next {@code count} blocks and returns the number of events in each. */
    private List<Long> eventCountsOfNextBlocks(final int count)
            throws IOException, BlockSimulatorParsingException, NoSuchAlgorithmException {
        final List<Long> eventCounts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            eventCounts.add(manager.getNextBlock().getItemsList().stream()
                    .filter(BlockItem::hasEventHeader)
                    .count());
        }
        return eventCounts;
    }

    /**
     * Verifies that an {@link IllegalStateException} is thrown when both
     * unordered block generation and startup data are enabled simultaneously.
     * This configuration is invalid as they are mutually exclusive sources.
     */
    @Test
    void testUnorderedBlockGenerationWithActiveStartupData() {
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(startupDataMock.isEnabled()).thenReturn(true);
        assertThrows(
                IllegalStateException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock));
    }

    /**
     * Verifies that an {@link IllegalStateException} is thrown when
     * unordered stream is enabled with a non-zero scramble level,
     * but the available block set is empty.
     */
    @Test
    void testUnorderedBlockGenerationWithEmptyStreamList() {
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(3);
        assertThrows(
                IllegalStateException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock));
    }

    /**
     * Tests unordered block generation with a valid block set and a
     * non-zero scramble level. Verifies that the resulting block stream
     * has the same size but a different order from the input.
     */
    @Test
    void testUnorderedBlockGenerationWithScrambleLevelMoreThanZero()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        Set<Long> availableBlockNumbers = Set.of(2L, 3L, 4L, 6L, 7L, 8L, 9L, 13L);

        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("2, 3, 4, 6, 7, 8, 9, 13");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(3);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);

        List<Long> expectedStreamBlockNumbers = getExpectedStreamBlockNumbers();

        assertEquals(availableBlockNumbers.size(), expectedStreamBlockNumbers.size());
        assertNotEquals(new ArrayList<>(availableBlockNumbers), expectedStreamBlockNumbers);
    }

    /**
     * Similar to {@link #testUnorderedBlockGenerationWithScrambleLevelMoreThanZero()},
     * this test validates scrambling behavior when scramble level is > 5.
     */
    @Test
    void testUnorderedBlockGenerationWithScrambleLevelMoreThanFive()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        Set<Long> availableBlockNumbers = Set.of(2L, 3L, 4L, 6L, 7L, 8L, 9L, 13L);

        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("2, 3, 4, 6, 7, 8, 9, 13");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(7);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);

        List<Long> expectedStreamBlockNumbers = getExpectedStreamBlockNumbers();

        assertEquals(availableBlockNumbers.size(), expectedStreamBlockNumbers.size());
        assertNotEquals(new ArrayList<>(availableBlockNumbers), expectedStreamBlockNumbers);
    }

    /**
     * Verifies that when the scramble level is 0, the generated block stream
     * matches the exact order and content of the {@code fixedStreamingSequence}.
     */
    @Test
    void testUnorderedBlockGenerationWithScrambleLevelZero()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        LinkedHashSet<Long> fixedStreamingSequence = new LinkedHashSet<>();
        fixedStreamingSequence.add(1L);
        fixedStreamingSequence.add(2L);
        fixedStreamingSequence.add(3L);
        fixedStreamingSequence.add(99L);
        fixedStreamingSequence.add(5L);
        fixedStreamingSequence.add(6L);
        fixedStreamingSequence.add(4L);
        fixedStreamingSequence.add(55L);

        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.fixedStreamingSequence()).thenReturn("1, 2, 3, 99, 5, 6, 4, 55");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(0);
        manager = new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock);

        List<Long> expectedStreamBlockNumbers = getExpectedStreamBlockNumbers();

        assertEquals(fixedStreamingSequence.size(), expectedStreamBlockNumbers.size());
        assertEquals(new ArrayList<>(fixedStreamingSequence), new ArrayList<>(expectedStreamBlockNumbers));
    }

    /**
     * Verifies that an IllegalArgumentException is thrown when the `availableBlocks`
     * configuration string contains an invalid range where the start of the range is greater
     * than the end (e.g., "[5-3]"). This is considered an invalid configuration and should be rejected.
     */
    @Test
    void testInvalidGroupInAvailableBlocksBeginningBiggerThanEnd() {
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("[5-3]");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(2);
        assertThrows(
                IllegalArgumentException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock));
    }

    /**
     * Verifies that an IllegalArgumentException is thrown when the `availableBlocks`
     * configuration string contains a range that includes zero (e.g., "[0-5]").
     * Zero is not allowed as a valid block number and should trigger validation failure.
     */
    @Test
    void testInvalidGroupInAvailableBlocksContainingZero() {
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("[0-5]");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(2);
        assertThrows(
                IllegalArgumentException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock));
    }

    /**
     * Verifies that an IllegalArgumentException is thrown when the `availableBlocks`
     * configuration contains a range where the start and end values are the same (e.g., "[5-5]").
     * This is an invalid case since ranges must have strictly increasing bounds.
     */
    @Test
    void testInvalidGroupInAvailableBlocksEqualBeginningAndEnding() {
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("[5-5]");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(2);
        assertThrows(
                IllegalArgumentException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock));
    }

    /**
     * Verifies that an IllegalArgumentException is thrown when the `availableBlocks`
     * configuration string contains a single invalid block number "0".
     * Since block numbers must be positive and non-zero, this input is invalid.
     */
    @Test
    void testInvalidGroupInAvailableBlocksSingleZero() {
        Mockito.when(unorderedStreamConfigMock.enabled()).thenReturn(true);
        Mockito.when(unorderedStreamConfigMock.availableBlocks()).thenReturn("0");
        Mockito.when(unorderedStreamConfigMock.sequenceScrambleLevel()).thenReturn(2);
        assertThrows(
                IllegalArgumentException.class,
                () -> new CraftBlockStreamManager(generatorConfigMock, startupDataMock, unorderedStreamConfigMock));
    }

    /**
     * Helper method to extract all block numbers from the generated stream.
     *
     * @return a list of block numbers in the order they appear in the stream
     * @throws IOException if an I/O error occurs while reading a block
     * @throws BlockSimulatorParsingException if a parsing error occurs
     */
    private List<Long> getExpectedStreamBlockNumbers()
            throws IOException, BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        List<Long> expectedBlockNumbers = new ArrayList<>();
        while (true) {
            Block block = manager.getNextBlock();
            if (Objects.nonNull(block)) {
                long blockNbr = block.getItems(block.getItemsCount() - 1)
                        .getBlockProof()
                        .getBlock();
                expectedBlockNumbers.add(blockNbr);
            } else {
                break;
            }
        }
        return expectedBlockNumbers;
    }
}
