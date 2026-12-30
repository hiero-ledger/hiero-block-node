// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.blocks;

import static org.hiero.block.node.base.ParseHelper.standardParse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import com.hedera.hapi.block.stream.Block;
import com.hedera.hapi.block.stream.BlockItem;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.hiero.block.api.TssData;
import org.hiero.block.node.base.CompressionType;
import org.hiero.block.tools.blocks.model.BlockWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import picocli.CommandLine;

/**
 * Tests for {@link ValidateBlocksCommand}.
 *
 * <p>Uses {@link TestBlockFactory} to generate synthetic blocks with real RSA signatures.
 * Blocks are written as uncompressed {@code .blk} files, except where a test needs zip input.
 */
@Execution(ExecutionMode.SAME_THREAD)
class ValidateBlocksCommandTest {

    @TempDir
    Path tempDir;

    // ── Helper methods ──

    /** Writes blocks as uncompressed .blk files to tempDir. */
    private void writeBlocks(List<Block> blocks) throws IOException {
        for (int i = 0; i < blocks.size(); i++) {
            Block block = blocks.get(i);
            // Try to get block number from header; fall back to index
            long blockNum = block.items().stream()
                    .filter(BlockItem::hasBlockHeader)
                    .findFirst()
                    .map(item -> item.blockHeaderOrThrow().number())
                    .orElse((long) i);
            byte[] bytes = Block.PROTOBUF.toBytes(block).toByteArray();
            Files.write(tempDir.resolve(blockNum + ".blk"), bytes);
        }
    }

    /** Writes the address book history to tempDir. */
    private void writeAddressBook() throws IOException {
        TestBlockFactory.writeAddressBookHistory(tempDir);
    }

    /** Runs the validate command and captures stdout+stderr. Returns [exitCode, output]. */
    private Object[] runValidate(String... extraArgs) {
        ByteArrayOutputStream outCapture = new ByteArrayOutputStream();
        ByteArrayOutputStream errCapture = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        PrintStream originalErr = System.err;

        int exitCode;
        try {
            System.setOut(new PrintStream(outCapture));
            System.setErr(new PrintStream(errCapture));

            List<String> args = new ArrayList<>();
            args.add(tempDir.toString());
            // Disable balance validation to avoid loading large bundled checkpoint files in unit tests
            args.add("--validate-balances=false");
            args.addAll(List.of(extraArgs));

            exitCode = new CommandLine(new ValidateBlocksCommand()).execute(args.toArray(new String[0]));
        } finally {
            System.setOut(originalOut);
            System.setErr(originalErr);
        }

        String output = outCapture + "\n" + errCapture;
        return new Object[] {exitCode, output};
    }

    // ── Happy path tests ──

    @Test
    void validChainFromGenesis_passes() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        int exitCode = (int) result[0];
        String output = (String) result[1];

        assertEquals(0, exitCode, "Should pass validation. Output:\n" + output);
        assertTrue(output.contains("Blocks validated: 5"), "Should validate 5 blocks. Output:\n" + output);
    }

    // ── Hash chain validation ──

    @Test
    void brokenHashChain_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        // Corrupt block 3's previousBlockRootHash
        blocks.set(3, TestBlockFactory.withBrokenPreviousHash(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        int exitCode = (int) result[0];
        String output = (String) result[1];

        assertEquals(1, exitCode, "Should exit non-zero on failure. Output:\n" + output);
        assertTrue(output.contains("Block Chain"), "Should detect hash chain error. Output:\n" + output);
    }

    // ── Block structure validation ──

    @Test
    void missingHeader_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withMissingHeader(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Required Items"), "Should detect missing header. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    @Test
    void missingFooter_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withMissingFooter(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Required Items"), "Should detect missing footer. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    @Test
    void missingRecordFile_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withMissingRecordFile(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Required Items"), "Should detect missing record file. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    @Test
    void missingProof_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withMissingProof(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Required Items"), "Should detect missing proof. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    @Test
    void duplicateHeader_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withDuplicateHeader(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Block Structure"), "Should detect duplicate header. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    @Test
    void itemsOutOfOrder_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withItemsOutOfOrder(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Block Structure"), "Should detect items out of order. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    // ── Historical tree root validation ──

    @Test
    void badAllBlocksTreeRoot_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        blocks.set(3, TestBlockFactory.withBrokenTreeRoot(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Historical Block Tree"), "Should detect tree root mismatch. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    // ── Signature verification ──

    @Test
    void validSignatures_allPass() throws Exception {
        // This is the same as the happy path — all 5 nodes sign, threshold = 2
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertEquals(0, (int) result[0], "All signatures should pass. Output:\n" + output);
    }

    @Test
    void insufficientSignatures_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        // Only 1 sig, threshold = (5/3)+1 = 2
        blocks.set(1, TestBlockFactory.withInsufficientSignatures(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(
                output.contains("Insufficient valid signatures") || output.contains("Signatures"),
                "Should detect insufficient signatures. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    @Test
    void corruptSignature_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        blocks.set(1, TestBlockFactory.withCorruptSignature(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        // Even with 1 corrupt sig, 4 remaining still pass threshold of 2
        // So this should still pass
        assertEquals(0, (int) result[0], "4/5 valid sigs should meet threshold. Output:\n" + output);
    }

    // ── 50 billion HBAR supply ──

    @Test
    void hbarSupplyMismatch_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        // Add unbalanced transfer that breaks 50B supply (also invalidates RSA signature)
        blocks.set(1, TestBlockFactory.withExtraHbar(blocks.get(1), 1_000_000));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        // withExtraHbar modifies block content, which invalidates both the HBAR supply check
        // and the RSA signature. With parallel validation, either may be detected first.
        assertTrue(
                output.contains("HBAR Supply") || output.contains("Signatures"),
                "Should detect HBAR supply mismatch or signature failure. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    // ── Gap detection ──

    @Test
    void gapInBlockNumbers_detected() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(4);
        // Remove block 2 to create gap: 0, 1, 3
        blocks.remove(2);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("Gap detected"), "Should detect gap in block numbers. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    // ── Missing address book ──

    @Test
    void missingAddressBookFallsBackToGenesisBook() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        writeBlocks(blocks);
        // Don't write address book — should fall back to built-in genesis address book

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        // Without a matching address book file, the command falls back to the built-in
        // genesis address book. Signature validation will fail because the test blocks
        // use different keys than the genesis address book.
        assertTrue(
                output.contains("Using genesis address book"),
                "Should fall back to genesis address book. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
    }

    // ── Checkpoint/resume ──

    @Test
    void checkpointSavedOnError() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        // Break block 3's hash chain — blocks 0, 1, 2 will validate, then fail at 3
        blocks.set(3, TestBlockFactory.withBrokenPreviousHash(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertEquals(1, (int) result[0], "Should report FAILED. Output:\n" + output);
        // Check checkpoint was saved
        assertTrue(output.contains("Checkpoint saved"), "Should save checkpoint on error. Output:\n" + output);
        assertTrue(
                Files.exists(tempDir.resolve("validateCheckpoint/validateProgress.json")),
                "Checkpoint JSON should exist");
    }

    @Test
    void checkpointContainsAllFiles() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        blocks.set(3, TestBlockFactory.withBrokenPreviousHash(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        runValidate("--no-resume");

        Path checkpointDir = tempDir.resolve("validateCheckpoint");
        assertTrue(Files.exists(checkpointDir.resolve("validateProgress.json")), "Progress JSON should exist");
        assertTrue(
                Files.exists(checkpointDir.resolve("historicalTreeValidation.bin")),
                "Historical tree validation state should exist");
        assertTrue(
                Files.exists(checkpointDir.resolve("hbarSupplyValidation.bin")),
                "HBAR supply validation state should exist");
    }

    @Test
    void checkpointJsonHasCorrectContents() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        // Break block 3 — blocks 0, 1, 2 validate successfully, fail at 3
        blocks.set(3, TestBlockFactory.withBrokenPreviousHash(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        runValidate("--no-resume");

        Path jsonFile = tempDir.resolve("validateCheckpoint/validateProgress.json");
        String json = Files.readString(jsonFile);
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();

        assertEquals(3, root.get("schemaVersion").getAsInt(), "Schema version should be 3");
        // Block 3 has the hash chain error; fail-fast saves checkpoint at last successful block (2)
        assertEquals(2, root.get("lastValidatedBlockNumber").getAsLong(), "Last validated should be block 2");
        assertEquals(3, root.get("blocksValidated").getAsLong(), "Should have validated 3 blocks (0, 1, 2)");
        assertTrue(
                root.has("previousBlockHashHex")
                        && !root.get("previousBlockHashHex").getAsString().isEmpty(),
                "Should have previousBlockHashHex");
    }

    @Test
    void resumeFromCheckpoint_skipsAlreadyValidatedBlocks() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        // Break block 3 — fail-fast stops at block 3, checkpoint saved at last successful block (2)
        blocks.set(3, TestBlockFactory.withBrokenPreviousHash(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result1 = runValidate("--no-resume");
        String output1 = (String) result1[1];
        assertEquals(1, (int) result1[0], "First run should fail. Output:\n" + output1);
        assertTrue(
                Files.exists(tempDir.resolve("validateCheckpoint/validateProgress.json")),
                "Checkpoint should exist after first run");

        // Run again WITHOUT --no-resume — should detect and resume from checkpoint
        Object[] result2 = runValidate();
        String output2 = (String) result2[1];

        assertTrue(
                output2.contains("Resuming from checkpoint"),
                "Should report resuming from checkpoint. Output:\n" + output2);
        assertTrue(output2.contains("last validated block = 2"), "Should resume from block 2. Output:\n" + output2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void legacyCheckpoint_reportsRewrap(final boolean legacyInBak) throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        blocks.set(3, TestBlockFactory.withBrokenPreviousHash(blocks.get(3)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result1 = runValidate("--no-resume");
        assertEquals(1, (int) result1[0], "First run should fail. Output:\n" + result1[1]);

        // Replace the tree state with a consistent legacy SHA-384 file: 3 leaves, two 48-byte hashes. Either the
        // primary is legacy with no .bak, or the primary is missing and the .bak is legacy.
        Path treeState = tempDir.resolve("validateCheckpoint/historicalTreeValidation.bin");
        Path bak = Path.of(treeState + ".bak");
        Files.deleteIfExists(treeState);
        Files.deleteIfExists(bak);
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(legacyInBak ? bak : treeState))) {
            out.writeLong(3);
            out.writeInt(2);
            out.write(new byte[48]);
            out.write(new byte[48]);
        }

        Object[] result2 = runValidate();
        String output2 = (String) result2[1];

        assertEquals(1, (int) result2[0], "Should refuse to resume. Output:\n" + output2);
        assertTrue(output2.contains("before SHA-256"), "Should name the legacy state. Output:\n" + output2);
        assertTrue(output2.contains("re-wrap"), "Should offer a re-wrap. Output:\n" + output2);
        assertTrue(output2.contains("--no-resume"), "Should offer --no-resume. Output:\n" + output2);
        assertFalse(output2.contains("corrupt or missing"), "Should not call it corrupt. Output:\n" + output2);
    }

    @Test
    void checkpointPreservedOnFullSuccess() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate();
        String output = (String) result[1];

        assertEquals(0, (int) result[0], "Should pass validation. Output:\n" + output);

        // Checkpoint should be preserved on success so that future runs can resume
        Path checkpointDir = tempDir.resolve("validateCheckpoint");
        assertTrue(
                Files.exists(checkpointDir.resolve("validateProgress.json")),
                "Checkpoint JSON should be preserved after full success");

        // Verify checkpoint contents reflect all blocks validated
        String json = Files.readString(checkpointDir.resolve("validateProgress.json"));
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        assertEquals(4, root.get("lastValidatedBlockNumber").getAsLong(), "Last validated should be block 4");
        assertEquals(5, root.get("blocksValidated").getAsLong(), "Should have validated 5 blocks (0-4)");
    }

    // ── CLI validation ──

    @Test
    void invalidThreads_printsErrorAndExits() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(1);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--threads", "0", "--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("must be >= 1"), "Should reject --threads 0. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should exit non-zero. Output:\n" + output);
    }

    @Test
    void invalidPrefetch_printsErrorAndExits() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(1);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--prefetch", "0", "--no-resume");
        String output = (String) result[1];

        assertTrue(output.contains("must be >= 1"), "Should reject --prefetch 0. Output:\n" + output);
        assertEquals(1, (int) result[0], "Should exit non-zero. Output:\n" + output);
    }

    @Test
    void skipSignatures_skipsSignatureValidation() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        // Only 1 signature — normally fails threshold of 2
        blocks.set(1, TestBlockFactory.withInsufficientSignatures(blocks.get(1)));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--skip-signatures", "--no-resume");
        String output = (String) result[1];

        // With --skip-signatures, the insufficient signatures should be ignored.
        // However, withInsufficientSignatures changes the block proof which breaks the block hash
        // chain. So we check that "Signature" is mentioned as skipped.
        assertTrue(
                output.contains("Skipping") && output.contains("Signature"),
                "Should skip signature validation. Output:\n" + output);
    }

    @Test
    void nonGenesisStart_skipsGenesisRequiredValidations() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(3);
        // Write only blocks 1 and 2 (skip block 0)
        for (int i = 1; i < blocks.size(); i++) {
            Block block = blocks.get(i);
            long blockNum = block.items().stream()
                    .filter(BlockItem::hasBlockHeader)
                    .findFirst()
                    .map(item -> item.blockHeaderOrThrow().number())
                    .orElse((long) i);
            byte[] bytes = Block.PROTOBUF.toBytes(block).toByteArray();
            Files.write(tempDir.resolve(blockNum + ".blk"), bytes);
        }
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        // Should print Skipping warnings for genesis-required validations
        assertTrue(output.contains("Skipping"), "Should skip genesis-required validations. Output:\n" + output);
        assertTrue(
                output.contains("requires genesis start"),
                "Should mention genesis start requirement. Output:\n" + output);
    }

    @Test
    void noResumeIgnoresExistingCheckpoint() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        writeBlocks(blocks);
        writeAddressBook();

        // Create a checkpoint that claims only block 0 was validated
        Path checkpointDir = tempDir.resolve("validateCheckpoint");
        Files.createDirectories(checkpointDir);
        JsonObject fakeCheckpoint = new JsonObject();
        fakeCheckpoint.addProperty("schemaVersion", 3);
        fakeCheckpoint.addProperty("lastValidatedBlockNumber", 0);
        fakeCheckpoint.addProperty("blocksValidated", 1);
        fakeCheckpoint.addProperty("previousBlockHashHex", "aa".repeat(32));
        Files.writeString(checkpointDir.resolve("validateProgress.json"), fakeCheckpoint.toString());

        // --no-resume should validate ALL 5 blocks from scratch
        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertEquals(0, (int) result[0], "Should pass. Output:\n" + output);
        assertTrue(output.contains("Blocks validated: 5"), "Should validate all 5 blocks. Output:\n" + output);
        assertFalse(
                output.contains("Resuming from checkpoint"), "Should NOT resume from checkpoint. Output:\n" + output);
    }

    // ── TSS enablement detection ──

    @Test
    void ledgerIdPublication_writesTssBootstrapFile() throws Exception {
        Bytes ledgerId = Bytes.wrap(new byte[] {1, 2, 3, 4});
        Bytes historicVerificationKey = Bytes.wrap(new byte[] {10, 20, 30});

        // Modify the LAST block in the chain: any content change invalidates that block's own
        // signature (like withExtraHbar), and modifying a non-last block would also break the
        // NEXT block's previousBlockHash chain link. Modifying the last block avoids both, so
        // only --skip-signatures is needed to get a clean VALIDATION PASSED alongside detection.
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        int lastIndex = blocks.size() - 1;
        blocks.set(
                lastIndex,
                TestBlockFactory.withLedgerIdPublication(blocks.get(lastIndex), ledgerId, historicVerificationKey));
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume", "--skip-signatures");
        int exitCode = (int) result[0];
        String output = (String) result[1];

        assertEquals(0, exitCode, "Should pass validation. Output:\n" + output);

        Path binPath = tempDir.resolve("tss-enablement.bin");
        Path jsonPath = tempDir.resolve("tss-bootstrap-roster.json");
        assertTrue(Files.exists(binPath), "tss-enablement.bin should be written");
        assertTrue(Files.exists(jsonPath), "tss-bootstrap-roster.json should be written");

        TssData parsed = standardParse(TssData.PROTOBUF, Bytes.wrap(Files.readAllBytes(binPath)));
        assertEquals(ledgerId, parsed.ledgerId());
        assertEquals(
                Bytes.EMPTY, parsed.wrapsVerificationKey(), "the publication key is no longer carried into TssData");
    }

    @Test
    void noLedgerIdPublication_doesNotWriteTssBootstrapFile() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        writeBlocks(blocks);
        writeAddressBook();

        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];

        assertEquals(0, (int) result[0], "Should pass. Output:\n" + output);
        assertFalse(
                Files.exists(tempDir.resolve("tss-enablement.bin")),
                "tss-enablement.bin should not be written without a LedgerIdPublication transaction");
        assertFalse(
                Files.exists(tempDir.resolve("tss-bootstrap-roster.json")),
                "tss-bootstrap-roster.json should not be written without a LedgerIdPublication transaction");
    }

    // ── Duplicate protobuf fields ──

    @Test
    void duplicateBlockHeaderField_detectedUnlessSkipped() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        writeBlocks(blocks);
        writeAddressBook();

        Block last = blocks.getLast();
        long lastNumber = last.items().getFirst().blockHeaderOrThrow().number();
        Files.write(tempDir.resolve(lastNumber + ".blk"), encodeWithDuplicateBlockHeader(last));

        assertDuplicateDetectedUnlessSkipped();
    }

    @Test
    void duplicateBlockHeaderFieldInZip_detectedUnlessSkipped() throws Exception {
        List<Block> blocks = TestBlockFactory.createValidChain(5);
        writeAddressBook();

        // Write all blocks as zstd entries of one zip, in BlockWriter's layout, with the last one duplicated, so the
        // check runs after zip decompression. The zip is written in one pass because BlockWriter.writeBlock appends
        // through a zip FileSystem, which the command's streaming zip reader does not accept.
        BlockWriter.BlockPath firstPath = BlockWriter.computeBlockPath(tempDir, 0);
        Files.createDirectories(firstPath.dirPath());
        try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(firstPath.zipFilePath()))) {
            for (Block block : blocks) {
                long number = block.items().getFirst().blockHeaderOrThrow().number();
                byte[] bytes = block == blocks.getLast()
                        ? encodeWithDuplicateBlockHeader(block)
                        : Block.PROTOBUF.toBytes(block).toByteArray();
                zip.putNextEntry(new ZipEntry(
                        BlockWriter.computeBlockPath(tempDir, number).blockFileName()));
                zip.write(CompressionType.ZSTD.compress(bytes));
                zip.closeEntry();
            }
        }

        assertDuplicateDetectedUnlessSkipped();
    }

    /**
     * Re-encodes the block with block_header written twice in its first item. The copies are identical and PBJ keeps
     * the last one, so every other validation sees the original block.
     */
    private static byte[] encodeWithDuplicateBlockHeader(Block block) throws IOException {
        List<BlockItem> items = block.items();
        byte[] headerItem = BlockItem.PROTOBUF.toBytes(items.getFirst()).toByteArray();
        ByteArrayOutputStream encoded = new ByteArrayOutputStream();
        CodedOutputStream coded = CodedOutputStream.newInstance(encoded);
        coded.writeTag(1, WireFormat.WIRETYPE_LENGTH_DELIMITED);
        coded.writeUInt32NoTag(headerItem.length * 2);
        coded.writeRawBytes(headerItem);
        coded.writeRawBytes(headerItem);
        coded.writeRawBytes(Block.PROTOBUF
                .toBytes(new Block(items.subList(1, items.size())))
                .toByteArray());
        coded.flush();
        return encoded.toByteArray();
    }

    private void assertDuplicateDetectedUnlessSkipped() {
        Object[] result = runValidate("--no-resume");
        String output = (String) result[1];
        assertTrue((int) result[0] != 0, "Should fail. Output:\n" + output);
        assertTrue(output.contains("Duplicate Fields"), "Should name the validation. Output:\n" + output);
        assertTrue(output.contains("block_header"), "Should name the field. Output:\n" + output);

        result = runValidate("--no-resume", "--skip-duplicate-fields");
        output = (String) result[1];
        assertEquals(0, (int) result[0], "Should pass when skipped. Output:\n" + output);
    }
}
