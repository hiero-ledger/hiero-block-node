// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.simulator.generator;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;
import static java.util.Objects.requireNonNull;
import static org.hiero.block.simulator.Constants.BLOCK_HASH_ALGORITHM;

import com.hedera.hapi.block.stream.output.protoc.BlockFooter;
import com.hedera.hapi.block.stream.output.protoc.BlockHeader;
import com.hedera.hapi.block.stream.protoc.Block;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.io.IOException;
import java.lang.System.Logger;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.hiero.block.common.hasher.Hashes;
import org.hiero.block.common.hasher.HashingUtilities;
import org.hiero.block.common.hasher.NaiveStreamingTreeHasher;
import org.hiero.block.common.hasher.StreamingHasher;
import org.hiero.block.common.hasher.StreamingTreeHasher;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.signing.TssBlockSigner;
import org.hiero.block.simulator.config.data.BlockGeneratorConfig;
import org.hiero.block.simulator.config.data.UnorderedStreamConfig;
import org.hiero.block.simulator.config.types.GenerationMode;
import org.hiero.block.simulator.exception.BlockSimulatorParsingException;
import org.hiero.block.simulator.generator.itemhandler.BlockFooterHandler;
import org.hiero.block.simulator.generator.itemhandler.BlockHeaderHandler;
import org.hiero.block.simulator.generator.itemhandler.BlockProofHandler;
import org.hiero.block.simulator.generator.itemhandler.EventHeaderHandler;
import org.hiero.block.simulator.generator.itemhandler.ItemHandler;
import org.hiero.block.simulator.generator.itemhandler.LedgerIdPublicationHandler;
import org.hiero.block.simulator.generator.itemhandler.SignedTransactionHandler;
import org.hiero.block.simulator.generator.itemhandler.TransactionResultHandler;
import org.hiero.block.simulator.startup.SimulatorStartupData;

/**
 * Implementation of BlockStreamManager that crafts blocks from scratch rather than reading from an existing stream.
 * This manager generates synthetic blocks with random events and transactions based on configured parameters.
 */
public class CraftBlockStreamManager implements BlockStreamManager {
    private final Logger LOGGER = System.getLogger(getClass().getName());

    private static final int MAX_PARSE_DEPTH = 256;
    /** The previous block hash of block 0 and the all blocks root before any block: the empty tree hash. */
    private static final Bytes ZERO_BLOCK_HASH = BLOCK_HASH_ALGORITHM.emptyTreeHash();

    // Service
    private final Random random;

    // Configuration
    private final int minEventsPerBlock;
    private final int maxEventsPerBlock;
    private final int minTransactionsPerEvent;
    private final int maxTransactionsPerEvent;
    private final boolean invalidBlockHash;
    private final int endBlockNumber;
    private final int burstEventsPerBlock;
    private final long burstStartBlock;
    private final int burstLengthBlocks;
    private final int burstPeriodBlocks;

    // State
    private final GenerationMode generationMode;
    private final byte[] previousStateRootHash;
    private byte[] previousBlockHash;
    private byte[] currentBlockHash;
    private long currentBlockNumber;
    private StreamingTreeHasher inputTreeHasher;
    private StreamingTreeHasher outputTreeHasher;
    private StreamingTreeHasher consensusHeaderHasher;
    private StreamingTreeHasher stateChangesHasher;
    private StreamingTreeHasher traceDataHasher;
    private BlockHeader currentBlockHeader;
    private BlockFooter currentBlockFooter;

    // Unordered streaming
    private final boolean unorderedStreamingEnabled;
    private Iterator<Block> unorderedStreamIterator;

    private final BlockGeneratorConfig blockGeneratorConfig;
    private final SimulatorStartupData simulatorStartupData;
    private final TssBlockSigner blockSigner;

    private StreamingHasher rootHashOfAllBlockHashesTreeHasher;

    /**
     * Constructs a new CraftBlockStreamManager with the specified configuration.
     *
     * @param blockGeneratorConfig Configuration parameters for block generation
     *                             including event and transaction counts
     * @param simulatorStartupData simulator startup data used for initialization
     * @throws NullPointerException if blockGeneratorConfig is null
     * @throws IllegalStateException if the Java runtime provides no implementation of the block hash algorithm
     */
    public CraftBlockStreamManager(
            @NonNull final BlockGeneratorConfig blockGeneratorConfig,
            @NonNull final SimulatorStartupData simulatorStartupData,
            @NonNull final UnorderedStreamConfig unorderedStreamConfig) {
        this.blockGeneratorConfig = blockGeneratorConfig;
        this.generationMode = blockGeneratorConfig.generationMode();
        this.minEventsPerBlock = blockGeneratorConfig.minEventsPerBlock();
        this.maxEventsPerBlock = blockGeneratorConfig.maxEventsPerBlock();
        this.minTransactionsPerEvent = blockGeneratorConfig.minTransactionsPerEvent();
        this.maxTransactionsPerEvent = blockGeneratorConfig.maxTransactionsPerEvent();
        this.invalidBlockHash = blockGeneratorConfig.invalidBlockHash();
        this.endBlockNumber = blockGeneratorConfig.endBlockNumber();
        this.burstEventsPerBlock = blockGeneratorConfig.burstEventsPerBlock();
        this.burstStartBlock = blockGeneratorConfig.burstStartBlock();
        this.burstLengthBlocks = blockGeneratorConfig.burstLengthBlocks();
        this.burstPeriodBlocks = blockGeneratorConfig.burstPeriodBlocks();
        this.random = new Random();
        this.previousStateRootHash = new byte[BLOCK_HASH_ALGORITHM.hashSize()];
        this.currentBlockHash = new byte[BLOCK_HASH_ALGORITHM.hashSize()];
        this.inputTreeHasher = new NaiveStreamingTreeHasher();
        this.outputTreeHasher = new NaiveStreamingTreeHasher();
        this.consensusHeaderHasher = new NaiveStreamingTreeHasher();
        this.stateChangesHasher = new NaiveStreamingTreeHasher();
        this.traceDataHasher = new NaiveStreamingTreeHasher();
        this.simulatorStartupData = simulatorStartupData;
        // The signer is deterministic, so every simulator instance (e.g. multiple publishers in one
        // test) shares one roster: the node self-provisions from any publisher's genesis block, and
        // duplicate blocks across publishers are byte-identical. Every block signature carries the
        // committed WRAPS of that roster.
        this.blockSigner = TssBlockSigner.create();
        // currently we are not supporting startup saved data due to the calculation of the
        // root hash of all block hashes tree hasher
        this.currentBlockNumber = 0;
        this.previousBlockHash = ZERO_BLOCK_HASH.toByteArray();
        this.unorderedStreamingEnabled = unorderedStreamConfig.enabled();
        // Dagger creates this manager through a provider method, which cannot declare checked
        // exceptions, so a missing hash algorithm while crafting the first blocks here is rethrown
        // unchecked. Everywhere else the checked exception is propagated.
        try {
            // the all previous block hashes tree hasher must exist before any block is crafted,
            // unordered streaming crafts its whole sequence right here in the constructor
            this.rootHashOfAllBlockHashesTreeHasher = new StreamingHasher();
            LOGGER.log(INFO, "Block Stream Simulator will use Craft mode for block management");

            // Unordered streaming
            if (unorderedStreamingEnabled) {
                initUnorderedStreaming(simulatorStartupData, unorderedStreamConfig);
            }

            if (simulatorStartupData.getLatestAckBlockNumber() >= 0) {
                final long targetBlock = simulatorStartupData.getLatestAckBlockNumber() + 1L;
                resetToBlock(targetBlock);
            }
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(
                    "Hash algorithm %s is not available".formatted(BLOCK_HASH_ALGORITHM.jcaName()), e);
        }
    }

    private void initUnorderedStreaming(
            SimulatorStartupData simulatorStartupData, UnorderedStreamConfig unorderedStreamConfig) {

        if (simulatorStartupData.isEnabled()) {
            throw new IllegalStateException("Unordered streaming does not support start-up data enabled");
        }
        this.currentBlockNumber = 0;
        final List<Block> blockStreamList;
        final int scrambleLevel = unorderedStreamConfig.sequenceScrambleLevel();
        if (scrambleLevel == 0) {
            // use a predefined order of streaming from the properties file
            final LinkedHashSet<Long> fixedStreamingSequence =
                    parseRangeSet(unorderedStreamConfig.fixedStreamingSequence());
            blockStreamList = getBlockStreamList(fixedStreamingSequence);
        } else {
            // put the predefined available blocks in a list and scramble by the provided coefficient
            final Set<Long> availableBlocks = parseRangeSet(unorderedStreamConfig.availableBlocks());
            blockStreamList = getBlockStreamList(availableBlocks);
            scrambleBlocks(blockStreamList, scrambleLevel);
        }
        if (blockStreamList.isEmpty()) {
            throw new IllegalStateException("No blocks are available for streaming with the current configuration");
        }
        unorderedStreamIterator = blockStreamList.iterator();
        LOGGER.log(INFO, "Unordered streaming is enabled");
    }

    /**
     * Returns the generation mode of this block stream manager.
     *
     * @return The GenerationMode enum value representing the current generation mode
     */
    @Override
    public GenerationMode getGenerationMode() {
        return generationMode;
    }

    /**
     * Generates and returns the next synthetic block.
     * Creates a block with a random number of events and transactions within configured bounds.
     * Each block includes a header, events with their transactions and results, and a proof.
     *
     * @return A newly generated Block
     * @throws IOException                    if there is an error processing block items
     * @throws BlockSimulatorParsingException if there is an error parsing block components
     * @throws NoSuchAlgorithmException       if the Java runtime provides no implementation of the hash algorithm
     */
    @Override
    public Block getNextBlock() throws IOException, BlockSimulatorParsingException, NoSuchAlgorithmException {
        if (endBlockNumber > 0 && currentBlockNumber > endBlockNumber) {
            return null;
        }

        if (unorderedStreamingEnabled) {
            if (unorderedStreamIterator.hasNext()) {
                return unorderedStreamIterator.next();
            }
            return null;
        } else {
            try {
                return createNextBlock();
            } catch (ParseException e) {
                throw new BlockSimulatorParsingException(e);
            }
        }
    }

    @Override
    public void resetToBlock(final long block) throws NoSuchAlgorithmException {
        try {
            LOGGER.log(DEBUG, "Resetting to block number {0}. current block number = {1}", block, currentBlockNumber);
            // if current block is bigger, we reset state and start from 0 up to block
            if (currentBlockNumber > block) {
                LOGGER.log(
                        DEBUG,
                        "Current block number {0} is greater than target block number {1}. Resetting state and starting from block 0.",
                        currentBlockNumber,
                        block);
                resetState();
                currentBlockNumber = 0;
                previousBlockHash = ZERO_BLOCK_HASH.toByteArray();
                // the all blocks tree restarts from genesis together with the chain
                rootHashOfAllBlockHashesTreeHasher = new StreamingHasher();
            }

            while (currentBlockNumber < block) {
                createNextBlock();
            }
            LOGGER.log(
                    DEBUG,
                    "Reset to block number {0} completed. current block number = {1}",
                    block,
                    currentBlockNumber);
        } catch (BlockSimulatorParsingException | ParseException e) {
            LOGGER.log(ERROR, "Error while resetting to block " + block, e);
            throw new RuntimeException(e);
        }
    }

    private Block createNextBlock() throws BlockSimulatorParsingException, ParseException, NoSuchAlgorithmException {
        LOGGER.log(DEBUG, "Started creation of block number {0}.", currentBlockNumber);
        // @todo(#683) Refactor common hasher to accept protoc types, in order to avoid the additional overhead of
        // keeping and unparsing.
        final List<BlockItemUnparsed> blockItemsUnparsed = new ArrayList<>();
        final List<ItemHandler> items = new ArrayList<>();

        final ItemHandler headerItemHandler = new BlockHeaderHandler(previousBlockHash, currentBlockNumber);
        items.add(headerItemHandler);
        blockItemsUnparsed.add(headerItemHandler.unparseBlockItem());
        currentBlockHeader = headerItemHandler.getItem().getBlockHeader();

        // Block 0 carries the signer's roster as a ledger-id publication so the verifier can
        // self-provision its TSS data directly from the stream (no bootstrap file needed).
        if (currentBlockNumber == 0) {
            final ItemHandler ledgerIdHandler =
                    new LedgerIdPublicationHandler(blockSigner.genesisLedgerIdSignedTransaction());
            items.add(ledgerIdHandler);
            blockItemsUnparsed.add(ledgerIdHandler.unparseBlockItem());
        }

        // The event count depends only on the block number, so a reset to any block crafts the same blocks
        final int eventsNumber = eventsInBlock(currentBlockNumber);
        for (int i = 0; i < eventsNumber; i++) {
            final ItemHandler eventHeaderHandler = new EventHeaderHandler();
            items.add(eventHeaderHandler);
            blockItemsUnparsed.add(eventHeaderHandler.unparseBlockItem());
            final int transactionsNumber = minTransactionsPerEvent; // for deterministic testing
            for (int j = 0; j < transactionsNumber; j++) {
                final ItemHandler eventTransactionHandler =
                        new SignedTransactionHandler(blockGeneratorConfig.transactionBodyBytes());
                items.add(eventTransactionHandler);
                blockItemsUnparsed.add(eventTransactionHandler.unparseBlockItem());

                final ItemHandler transactionResultHandler = new TransactionResultHandler(blockGeneratorConfig);
                items.add(transactionResultHandler);
                blockItemsUnparsed.add(transactionResultHandler.unparseBlockItem());
            }
        }

        LOGGER.log(DEBUG, "Appending {0} number of block items in this block.", items.size());

        processBlockItems(blockItemsUnparsed);

        // When the hasher has no leaves yet (block 0), the all blocks root is the empty tree hash
        final byte[] rootHashOfAllBlockHashesTree = rootHashOfAllBlockHashesTreeHasher.computeRootHash();
        final ItemHandler footerItemHandler = new BlockFooterHandler(previousBlockHash, rootHashOfAllBlockHashesTree);
        items.add(footerItemHandler);
        currentBlockFooter = footerItemHandler.getItem().getBlockFooter();

        updateCurrentBlockHash();
        simulatorStartupData.addBlockHash(currentBlockNumber, currentBlockHash);

        // if the block hash is invalid, generate a random hash and overwrite the legitimate one
        if (invalidBlockHash) {
            currentBlockHash = new byte[BLOCK_HASH_ALGORITHM.hashSize()];
            random.nextBytes(currentBlockHash);
        }

        ItemHandler proofItemHandler = new BlockProofHandler(currentBlockHash, currentBlockNumber, blockSigner);
        items.add(proofItemHandler);
        LOGGER.log(DEBUG, "Created block number {0} with hash {1}", currentBlockNumber, Bytes.wrap(currentBlockHash));

        rootHashOfAllBlockHashesTreeHasher.addNodeByHash(currentBlockHash);

        resetState();

        return Block.newBuilder()
                .addAllItems(items.stream().map(ItemHandler::getItem).toList())
                .build();
    }

    /**
     * Returns the number of events to craft in the given block: {@code burstEventsPerBlock} in a burst,
     * {@code minEventsPerBlock} otherwise. Logs the first block of each burst and the first block after it.
     */
    private int eventsInBlock(final long blockNumber) {
        final boolean burstBlock = isBurstBlock(blockNumber);
        if (burstBlock != isBurstBlock(blockNumber - 1)) {
            if (burstBlock) {
                LOGGER.log(INFO, "Burst starts at block {0}: {1} events per block", blockNumber, burstEventsPerBlock);
            } else {
                LOGGER.log(INFO, "Burst ended: block {0} is back to {1} events", blockNumber, minEventsPerBlock);
            }
        }
        return burstBlock ? burstEventsPerBlock : minEventsPerBlock;
    }

    /**
     * Returns whether the given block is in a burst. Bursts are {@code burstLengthBlocks} blocks long; the first
     * starts at {@code burstStartBlock} and the next every {@code burstPeriodBlocks} blocks, or none when the
     * period is 0.
     */
    private boolean isBurstBlock(final long blockNumber) {
        if (burstEventsPerBlock == 0 || blockNumber < burstStartBlock) {
            return false;
        }
        final long blocksSinceFirstBurst = blockNumber - burstStartBlock;
        final long positionInPeriod =
                burstPeriodBlocks == 0 ? blocksSinceFirstBurst : blocksSinceFirstBurst % burstPeriodBlocks;
        return positionInPeriod < burstLengthBlocks;
    }

    private void updateCurrentBlockHash() throws ParseException, NoSuchAlgorithmException {
        com.hedera.hapi.block.stream.output.BlockHeader blockHeader =
                com.hedera.hapi.block.stream.output.BlockHeader.PROTOBUF.parse(
                        Bytes.wrap(currentBlockHeader.toByteArray()), false, MAX_PARSE_DEPTH);
        com.hedera.hapi.block.stream.output.BlockFooter blockFooter =
                com.hedera.hapi.block.stream.output.BlockFooter.PROTOBUF.parse(
                        Bytes.wrap(currentBlockFooter.toByteArray()), false, MAX_PARSE_DEPTH);

        currentBlockHash = HashingUtilities.computeFinalBlockHash(
                        blockHeader.blockTimestamp(),
                        blockFooter.previousBlockRootHash(),
                        blockFooter.rootHashOfAllBlockHashesTree(),
                        blockFooter.startOfBlockStateRootHash(),
                        inputTreeHasher,
                        outputTreeHasher,
                        consensusHeaderHasher,
                        stateChangesHasher,
                        traceDataHasher,
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher(),
                        new NaiveStreamingTreeHasher())
                .toByteArray();
    }

    private void processBlockItems(List<BlockItemUnparsed> blockItems) throws NoSuchAlgorithmException {
        final Hashes hashes = HashingUtilities.getBlockHashes(blockItems);
        while (hashes.inputHashes().hasRemaining()) {
            inputTreeHasher.addLeaf(hashes.inputHashes());
        }
        while (hashes.outputHashes().hasRemaining()) {
            outputTreeHasher.addLeaf(hashes.outputHashes());
        }
        while (hashes.consensusHeaderHashes().hasRemaining()) {
            consensusHeaderHasher.addLeaf(hashes.consensusHeaderHashes());
        }
        while (hashes.stateChangesHashes().hasRemaining()) {
            stateChangesHasher.addLeaf(hashes.stateChangesHashes());
        }
        while (hashes.traceDataHashes().hasRemaining()) {
            traceDataHasher.addLeaf(hashes.traceDataHashes());
        }
    }

    private void resetState() {
        // Reset the hasher states for the next block
        inputTreeHasher = new NaiveStreamingTreeHasher();
        outputTreeHasher = new NaiveStreamingTreeHasher();
        consensusHeaderHasher = new NaiveStreamingTreeHasher();
        stateChangesHasher = new NaiveStreamingTreeHasher();
        traceDataHasher = new NaiveStreamingTreeHasher();
        // Reset the previous root hash to the current block hash
        currentBlockNumber++;
        previousBlockHash = currentBlockHash;
    }

    private List<Block> getBlockStreamList(Set<Long> blockSequence) {
        requireNonNull(blockSequence);
        final Map<Long, Block> craftedBlocksMap = new HashMap<>();
        final List<Block> blockStreamList = new ArrayList<>();
        if (!blockSequence.isEmpty()) {
            try {
                for (int i = 0; i <= Collections.max(blockSequence); i++) {
                    final Block block = createNextBlock();
                    final long blockNbr = block.getItems(block.getItemsCount() - 1)
                            .getBlockProof()
                            .getBlock();
                    craftedBlocksMap.put(blockNbr, block);
                }
            } catch (Exception e) {
                LOGGER.log(ERROR, e.getMessage(), e);
                throw new RuntimeException(e);
            }
            for (Long blockNbr : blockSequence) {
                if (craftedBlocksMap.containsKey(blockNbr)) {
                    blockStreamList.add(craftedBlocksMap.get(blockNbr));
                }
            }
        }
        return blockStreamList;
    }

    private void scrambleBlocks(List<Block> list, int coefficient) {
        requireNonNull(list);
        final int size = list.size();
        if (size > 1) {
            final List<Block> originalList = new ArrayList<>(list);
            final Random random = new Random();
            final int maxAttempts = 10;
            int attempt = 0;

            // The number of swaps is proportional to the coefficient
            final int swapCount = (int) ((coefficient / 10.0) * (size * 2));

            while (list.equals(originalList) && attempt++ < maxAttempts) {
                for (int i = 0; i < swapCount; i++) {
                    final int index1 = random.nextInt(size - 1);
                    final int index2;
                    if (coefficient <= 5) {
                        // When coefficient is low, swap with a neighbor
                        index2 = index1 + 1;
                    } else {
                        // Higher coefficient allows more distant swaps
                        index2 = random.nextInt(size);
                    }
                    Collections.swap(list, index1, index2);
                }
            }

            // this condition is not supposed to be met when valid configurations are provided
            // maxAttempts variable serves for endless loop prevention in case of inaccurate config inputs
            if (list.equals(originalList)) {
                LOGGER.log(WARNING, "Scramble unsuccessful after {0} attempts", maxAttempts);
            }
        }
    }

    private LinkedHashSet<Long> parseRangeSet(String input) {
        requireNonNull(input);
        final LinkedHashSet<Long> result = new LinkedHashSet<>();
        if (!input.isBlank()) {
            try {
                final Matcher matcher =
                        Pattern.compile("\\[(\\d+)-(\\d+)\\]|(\\d+)").matcher(input);
                while (matcher.find()) {
                    if (matcher.group(1) != null && matcher.group(2) != null) {
                        final long start = Long.parseLong(matcher.group(1));
                        final long end = Long.parseLong(matcher.group(2));
                        if (start <= 0 || end <= 0) {
                            throw new IllegalArgumentException(input
                                    + " does not match the expected format. Range values must be positive and non-zero: ["
                                    + start + "-" + end + "]");
                        }
                        if (start >= end) {
                            throw new IllegalArgumentException(
                                    input + " does not match the expected format. Invalid range: start >= end in ["
                                            + start + "-" + end + "]");
                        }
                        for (long i = start; i <= end; i++) {
                            result.add(i);
                        }
                    } else if (matcher.group(3) != null) {
                        final long value = Long.parseLong(matcher.group(3));
                        if (value <= 0) {
                            throw new IllegalArgumentException("Values must be positive and non-zero: " + value);
                        }
                        result.add(value);
                    }
                }
            } catch (Exception e) {
                throw new IllegalArgumentException("Exception in parsing input: " + input, e);
            }
        }
        return result;
    }
}
