// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.simulator.config.data;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import com.swirlds.config.api.validation.annotation.Min;
import java.nio.file.Files;
import java.nio.file.Path;
import org.hiero.block.common.utils.StringUtilities;
import org.hiero.block.simulator.config.logging.Loggable;
import org.hiero.block.simulator.config.types.GenerationMode;

/**
 * Defines the configuration for the BlockStreamManager (Generator) of blocks in the Hedera Block Simulator.
 *
 * @param generationMode the mode of block generation (e.g., directory-based)
 * @param minEventsPerBlock the minimum number of events per block
 * @param maxEventsPerBlock the maximum number of events per block
 * @param minTransactionsPerEvent the minimum number of transactions per event
 * @param maxTransactionsPerEvent the maximum number of transactions per event
 * @param folderRootPath the root path of the folder containing block files
 * @param paddedLength the length to which block identifiers are padded
 * @param fileExtension the file extension used for block files
 * @param startBlockNumber the optional start block number for the BlockAsFileLargeDataSets manager
 * @param endBlockNumber the optional end block number for the BlockAsFileLargeDataSets manager
 * @param invalidBlockHash if set to true, will send invalid block root hash
 * @param shardNum the shard number of the crafted blocks
 * @param realmNum the realm number of the crafted blocks
 * @param transactionBodyBytes the size of each crafted transaction's body, so crafted blocks can match the
 *     size of real blocks; {@code 0} leaves the body empty
 * @param burstEventsPerBlock the number of events in each crafted block during a burst, so a run can step its
 *     load up and back down; {@code 0} turns bursts off
 * @param burstStartBlock the number of the first block of the first burst
 * @param burstLengthBlocks the number of blocks in each burst
 * @param burstPeriodBlocks the number of blocks from the start of one burst to the start of the next;
 *     {@code 0} runs a single burst
 */
// spotless:off
@ConfigData("generator")
public record BlockGeneratorConfig(
        @Loggable @ConfigProperty(defaultValue = "CRAFT") GenerationMode generationMode,
        @Loggable @ConfigProperty(defaultValue = "1") @Min(1) int minEventsPerBlock,
        @Loggable @ConfigProperty(defaultValue = "10") int maxEventsPerBlock,
        @Loggable @ConfigProperty(defaultValue = "1") @Min(1) int minTransactionsPerEvent,
        @Loggable @ConfigProperty(defaultValue = "10") int maxTransactionsPerEvent,
        @Loggable @ConfigProperty(defaultValue = "") String folderRootPath,
        @Loggable @ConfigProperty(defaultValue = "36") int paddedLength,
        @Loggable @ConfigProperty(defaultValue = ".blk.gz") String fileExtension,
        // Optional block number range for the BlockAsFileLargeDataSets manager
        @Loggable @ConfigProperty(defaultValue = "0") @Min(0) int startBlockNumber,
        @Loggable @ConfigProperty(defaultValue = "-1") int endBlockNumber,
        @Loggable @ConfigProperty(defaultValue = "false") boolean invalidBlockHash,
        @Loggable @ConfigProperty(defaultValue = "0") int shardNum,
        @Loggable @ConfigProperty(defaultValue = "0") int realmNum,
        @Loggable @ConfigProperty(defaultValue = "0") @Min(0) int transactionBodyBytes,
        @Loggable @ConfigProperty(defaultValue = "0") @Min(0) int burstEventsPerBlock,
        @Loggable @ConfigProperty(defaultValue = "0") @Min(0) long burstStartBlock,
        @Loggable @ConfigProperty(defaultValue = "0") @Min(0) int burstLengthBlocks,
        @Loggable @ConfigProperty(defaultValue = "0") @Min(0) int burstPeriodBlocks) {
// spotless:on

    /**
     * Constructs a new {@code BlockGeneratorConfig} instance with validation.
     *
     * @throws IllegalArgumentException if the folder root path is not absolute or the folder does not exist, or
     *     if a burst is set without a length or with a period no longer than its length
     */
    public BlockGeneratorConfig {
        // Default generation mode is CRAFT.
        // If set to DIR, block files must be located in a directory on the file system.
        // Set location at app.properties
        if (generationMode == GenerationMode.DIR) {
            // Verify folderRootPath property
            // Check if not empty
            if (StringUtilities.isBlank(folderRootPath)) {
                throw new IllegalArgumentException("Root path is not provided");
            }
            Path path = Path.of(folderRootPath);
            // Check if absolute
            if (!path.isAbsolute()) {
                throw new IllegalArgumentException(folderRootPath + " Root path must be absolute");
            }
            // Check if the folder exists
            if (Files.notExists(path)) {
                throw new IllegalArgumentException("Folder does not exist: " + path);
            }

            folderRootPath = path.toString();
        }

        if (endBlockNumber > -1 && endBlockNumber < startBlockNumber) {
            throw new IllegalArgumentException("endBlockNumber must be greater than or equal to startBlockNumber");
        }

        if (burstEventsPerBlock > 0) {
            if (burstLengthBlocks < 1) {
                throw new IllegalArgumentException(
                        "burstLengthBlocks must be at least 1 when burstEventsPerBlock is set");
            }
            if (burstPeriodBlocks != 0 && burstPeriodBlocks <= burstLengthBlocks) {
                throw new IllegalArgumentException(
                        "burstPeriodBlocks must be 0, for a single burst, or longer than burstLengthBlocks");
            }
        }
    }

    /**
     * Creates a new {@link Builder} for constructing a {@code BlockGeneratorConfig}.
     *
     * @return a new {@code Builder} instance
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * A builder class for creating instances of {@link BlockGeneratorConfig}.
     */
    public static class Builder {
        private GenerationMode generationMode = GenerationMode.DIR;
        private int minEventsPerBlock = 1;
        private int maxEventsPerBlock = 10;
        private int minTransactionsPerEvent = 1;
        private int maxTransactionsPerEvent = 10;
        private String folderRootPath = "";
        private int paddedLength = 36;
        private String fileExtension = ".blk.gz";
        private int startBlockNumber;
        private int endBlockNumber = -1;
        private boolean invalidBlockHash = false;
        private int shardNum = 0;
        private int realmNum = 0;
        private int transactionBodyBytes = 0;
        private int burstEventsPerBlock = 0;
        private long burstStartBlock = 0;
        private int burstLengthBlocks = 0;
        private int burstPeriodBlocks = 0;

        /**
         * Creates a new instance of the {@code Builder} class with default configuration values.
         */
        public Builder() {
            // Default constructor
        }

        /**
         * Sets the generation mode for block generation.
         *
         * @param generationMode the {@link GenerationMode} to use
         * @return this {@code Builder} instance
         */
        public Builder generationMode(GenerationMode generationMode) {
            this.generationMode = generationMode;
            return this;
        }

        /**
         * Sets the minimum number of events per block.
         *
         * @param minEventsPerBlock the minimum number of events per block
         * @return this {@code Builder} instance
         */
        public Builder minEventsPerBlock(int minEventsPerBlock) {
            this.minEventsPerBlock = minEventsPerBlock;
            return this;
        }

        /**
         * Sets the maximum number of events per block.
         *
         * @param maxEventsPerBlock the maximum number of events per block
         * @return this {@code Builder} instance
         */
        public Builder maxEventsPerBlock(int maxEventsPerBlock) {
            this.maxEventsPerBlock = maxEventsPerBlock;
            return this;
        }

        /**
         * Sets the minimum number of transactions per event.
         *
         * @param minTransactionsPerEvent the minimum number of transactions per event
         * @return this {@code Builder} instance
         */
        public Builder minTransactionsPerEvent(int minTransactionsPerEvent) {
            this.minTransactionsPerEvent = minTransactionsPerEvent;
            return this;
        }

        /**
         * Sets the maximum number of transactions per event.
         *
         * @param maxTransactionsPerEvent the maximum number of transactions per event
         * @return this {@code Builder} instance
         */
        public Builder maxTransactionsPerEvent(int maxTransactionsPerEvent) {
            this.maxTransactionsPerEvent = maxTransactionsPerEvent;
            return this;
        }

        /**
         * Sets the root path of the folder containing block files.
         *
         * @param folderRootPath the absolute path to the folder
         * @return this {@code Builder} instance
         */
        public Builder folderRootPath(String folderRootPath) {
            this.folderRootPath = folderRootPath;
            return this;
        }

        /**
         * Sets the length to which block identifiers are padded.
         *
         * @param paddedLength the padded length
         * @return this {@code Builder} instance
         */
        public Builder paddedLength(int paddedLength) {
            this.paddedLength = paddedLength;
            return this;
        }

        /**
         * Sets the file extension used for block files.
         *
         * @param fileExtension the file extension (e.g., ".blk.gz")
         * @return this {@code Builder} instance
         */
        public Builder fileExtension(String fileExtension) {
            this.fileExtension = fileExtension;
            return this;
        }

        /**
         * Sets the start block number for the BlockAsFileLargeDataSets manager to
         * begin reading blocks.
         *
         * @param startBlockNumber the start block number
         * @return this {@code Builder} instance
         */
        public Builder startBlockNumber(int startBlockNumber) {
            this.startBlockNumber = startBlockNumber;
            return this;
        }

        /**
         * Sets the end block number for the BlockAsFileLargeDataSets manager to
         * stop reading blocks.
         *
         * @param endBlockNumber the end block number
         * @return this {@code Builder} instance
         */
        public Builder endBlockNumber(int endBlockNumber) {
            this.endBlockNumber = endBlockNumber;
            return this;
        }

        /**
         * Sets whether to send an invalid block root hash.
         *
         * @param invalidBlockHash true to send an invalid block root hash, false otherwise
         * @return this {@code Builder} instance
         */
        public Builder invalidBlockHash(boolean invalidBlockHash) {
            this.invalidBlockHash = invalidBlockHash;
            return this;
        }

        public Builder shardNum(int shardNum) {
            this.shardNum = shardNum;
            return this;
        }

        public Builder realmNum(int realmNum) {
            this.realmNum = realmNum;
            return this;
        }

        /**
         * Sets the size of each crafted transaction's body.
         *
         * @param transactionBodyBytes the body size in bytes, {@code 0} for an empty body
         * @return this {@code Builder} instance
         */
        public Builder transactionBodyBytes(int transactionBodyBytes) {
            this.transactionBodyBytes = transactionBodyBytes;
            return this;
        }

        /**
         * Sets the number of events in each crafted block during a burst.
         *
         * @param burstEventsPerBlock the events per block in a burst, {@code 0} for no bursts
         * @return this {@code Builder} instance
         */
        public Builder burstEventsPerBlock(int burstEventsPerBlock) {
            this.burstEventsPerBlock = burstEventsPerBlock;
            return this;
        }

        /**
         * Sets the number of the first block of the first burst.
         *
         * @param burstStartBlock the first burst block
         * @return this {@code Builder} instance
         */
        public Builder burstStartBlock(long burstStartBlock) {
            this.burstStartBlock = burstStartBlock;
            return this;
        }

        /**
         * Sets the number of blocks in each burst.
         *
         * @param burstLengthBlocks the burst length in blocks
         * @return this {@code Builder} instance
         */
        public Builder burstLengthBlocks(int burstLengthBlocks) {
            this.burstLengthBlocks = burstLengthBlocks;
            return this;
        }

        /**
         * Sets the number of blocks from the start of one burst to the start of the next.
         *
         * @param burstPeriodBlocks the burst period in blocks, {@code 0} for a single burst
         * @return this {@code Builder} instance
         */
        public Builder burstPeriodBlocks(int burstPeriodBlocks) {
            this.burstPeriodBlocks = burstPeriodBlocks;
            return this;
        }

        /**
         * Builds a new {@link BlockGeneratorConfig} instance with the configured values.
         *
         * @return a new {@code BlockGeneratorConfig}
         */
        public BlockGeneratorConfig build() {
            return new BlockGeneratorConfig(
                    generationMode,
                    minEventsPerBlock,
                    maxEventsPerBlock,
                    minTransactionsPerEvent,
                    maxTransactionsPerEvent,
                    folderRootPath,
                    paddedLength,
                    fileExtension,
                    startBlockNumber,
                    endBlockNumber,
                    invalidBlockHash,
                    shardNum,
                    realmNum,
                    transactionBodyBytes,
                    burstEventsPerBlock,
                    burstStartBlock,
                    burstLengthBlocks,
                    burstPeriodBlocks);
        }
    }
}
