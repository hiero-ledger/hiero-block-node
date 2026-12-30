// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification.hasher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;
import static org.hiero.block.node.base.ParseHelper.standardParse;

import com.hedera.hapi.block.stream.BlockItem;
import com.hedera.hapi.block.stream.BlockItem.ItemOneOfType;
import com.hedera.hapi.block.stream.BlockProof;
import com.hedera.hapi.block.stream.FilteredSingleItem;
import com.hedera.hapi.block.stream.RedactedItem;
import com.hedera.hapi.block.stream.SignedRecordFileProof;
import com.hedera.hapi.block.stream.output.BlockFooter;
import com.hedera.hapi.block.stream.output.BlockHeader;
import com.hedera.hapi.node.base.BlockHashAlgorithm;
import com.hedera.hapi.node.base.SemanticVersion;
import com.hedera.hapi.node.base.Timestamp;
import com.hedera.hapi.node.transaction.SignedTransaction;
import com.hedera.hapi.node.transaction.schema.TransactionBodySchema;
import com.hedera.hapi.node.tss.LedgerIdNodeContribution;
import com.hedera.hapi.node.tss.LedgerIdPublicationTransactionBody;
import com.hedera.pbj.runtime.OneOf;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.hiero.block.api.RosterEntry;
import org.hiero.block.api.TssData;
import org.hiero.block.common.hasher.HashAlgorithm;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestBlock;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder.WRB;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestWRBBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.plugintest.TestApplicationStateFacility;
import org.hiero.block.node.block.verification.VerificationDataProvider;
import org.hiero.block.node.block.verification.fixtures.FutureBlockItem;
import org.hiero.block.node.block.verification.fixtures.MultiFieldBlockItem;
import org.hiero.block.node.block.verification.fixtures.OneofWithExtraFieldBlockItem;
import org.hiero.block.node.block.verification.metrics.MetricsHolder;
import org.hiero.block.node.block.verification.session.SessionFailureType;
import org.hiero.block.node.block.verification.session.VerificationSessionFailedException;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/// Tests for the [BlockHasher] class.
@Timeout(unit = TimeUnit.SECONDS, value = 5)
@DisplayName("Block Hasher Tests")
class BlockHasherTest {
    private static final String REAL_BLOCKS_SOURCE =
            "org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder#realBlocks";
    private static final String FOOTER_WITH_MISSING_VALUES =
            "org.hiero.block.node.block.verification.hasher.BlockHasherTest#footerWithMissingValues";
    private static final String FOOTER_HASHES_OF_OTHER_SIZE =
            "org.hiero.block.node.block.verification.hasher.BlockHasherTest#footerHashesOfOtherSize";
    private static final String UNSUPPORTED_ITEM_TYPES =
            "org.hiero.block.node.block.verification.hasher.BlockHasherTest#unsupportedItemTypes";
    private static final String ITEM_TYPES_ALLOWED_ONLY_ONCE_PER_BLOCK =
            "org.hiero.block.node.block.verification.hasher.BlockHasherTest#itemTypesAllowedOnlyOncePerBlock";
    /// Payload carried by the simulated future block items in the forward compatibility tests.
    private static final Bytes FUTURE_PAYLOAD = Bytes.wrap("future item payload");
    /// Block number 1 so hashing does not enter the genesis block TSS bootstrap path.
    private static final long BLOCK_NUMBER = 1L;
    private MetricRegistry metricsRegistry;
    private MetricsHolder metrics;
    private BlockNodeContext context;
    private VerificationDataProvider verificationDataProvider;

    /// Setup before each
    @BeforeEach
    void setUp() {
        metricsRegistry = TestUtils.createMetrics();
        metrics = MetricsHolder.create(metricsRegistry);
        context = new BlockNodeContext(
                null, metricsRegistry, null, null, null, new TestApplicationStateFacility(), null, null, null);
        verificationDataProvider = new VerificationDataProvider(context);
    }

    /// Positive tests for [BlockHasher] class.
    @Nested
    @DisplayName("Positive Block Hasher Tests")
    class PositiveBlockHasherTests {
        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected block number of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block number")
        void testSuccessfulHashingProducesExpectedBlockNumber(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(block.number(), HashingResult::blockNumber);
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected root hash of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block hash")
        void testSuccessfulHashingProducesExpectedHash(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(block.blockRootHash(), HashingResult::rootHash);
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected source of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block source")
        void testSuccessfulHashingProducesExpectedSource(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final Random random = new Random();
            final List<BlockSource> sources = List.of(BlockSource.PUBLISHER, BlockSource.BACKFILL);
            final BlockSource source = sources.get(random.nextInt(sources.size()));
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    source,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(source, HashingResult::blockSource);
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected block unparsed of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block unparsed")
        void testSuccessfulHashingProducesExpectedBlockUnparsed(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(block.blockUnparsed(), HashingResult::block);
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected header of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block header")
        void testSuccessfulHashingProducesExpectedHeader(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(block.header(), HashingResult::blockHeader);
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected footer of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block footer")
        void testSuccessfulHashingProducesExpectedFooter(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(block.footer(), HashingResult::blockFooter);
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected proofs of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block proofs")
        void testSuccessfulHashingProducesExpectedProofs(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            final List<BlockProof> expected = block.proofs();
            assertThat(actual.blockProofs())
                    .hasSize(expected.size())
                    .containsExactly(expected.toArray(BlockProof[]::new));
        }

        /// This test aims to assert that when a block is fully supplied and we hash it, the returned [HashingResult]
        /// will contain the expected Hapi Version of the block we want to hash.
        @ParameterizedTest(name = "{0}")
        @MethodSource(REAL_BLOCKS_SOURCE)
        @DisplayName("get() successful hashing produces expected block hapi version")
        void testSuccessfulHashingProducesExpectedHapiVersion(final String name, final ResourceTestBlock block) {
            // Create a new block hasher based on what block we have
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Supply the block in full to the hasher
            blockItemsDeque.add(block.asBlockItems());
            // Call
            final HashingResult actual = toTest.get();
            // Assert
            assertThat(actual).returns(block.hapiVersion(), HashingResult::hapiProtoVersion);
        }

        /// This test aims to assert that a WRB block hashes successfully even when its record
        /// file contents are malformed and its proof declares an unsupported version: the
        /// hashing stage does not inspect the `RECORD_FILE` contents or the proof version, the
        /// signed payload computation and rejection belong to the RSA proof verifier
        /// downstream.
        @Test
        @DisplayName("get() successful hashing regardless of record file contents and proof version")
        void testWrbContentsAndProofVersionNotInspected() {
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    0,
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            // Outer RecordFileItem proto: field 2 (LEN) carrying two inner bytes that declare
            // a 127-byte field with nothing following, and an unsupported proof version 7.
            final Bytes malformedRecordFileItem = Bytes.wrap(new byte[] {0x12, 0x02, 0x12, 0x7F});
            final List<BlockItemUnparsed> items = wrbBlockItems(7, malformedRecordFileItem);
            blockItemsDeque.offer(new BlockItems(items, 0, true, true));
            final HashingResult actual = toTest.get();
            assertThat(actual.blockProofs()).hasSize(1);
        }

        /// This test aims to assert that the hasher always hashes with SHA-256, the one algorithm
        /// the Block Node computes the block root tree with: its root hash has the SHA-256 digest
        /// size and equals the root the reference implementation computes with the JDK SHA-256
        /// digest, independent of the production hashing code. Every hash the node reports and
        /// chains into the next block is therefore a SHA-256 digest.
        @Test
        @DisplayName("get() hashes with SHA-256")
        void testHashesWithSha256() throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> items = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final HashingResult actual = hashBlockItems(items);
            assertThat(actual.rootHash().length()).isEqualTo(HashAlgorithm.SHA2_256.hashSize());
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(items));
        }

        /// This test aims to assert that a genesis block from a consensus node before 0.80, whose
        /// ledger id publication still carries the history proof verification key as field 2
        /// (now reserved), hashes and bootstraps the TSS data with the ledger id and roster
        /// intact and no WRAPS verification key.
        @Test
        @DisplayName("get() genesis publication carrying the removed verification key bootstraps TSS data")
        void testHistoricGenesisPublicationBootstrapsTssData() throws ParseException {
            final Bytes ledgerId = Bytes.wrap("ledger id");
            final LedgerIdPublicationTransactionBody publication = LedgerIdPublicationTransactionBody.newBuilder()
                    .ledgerId(ledgerId)
                    .nodeContributions(LedgerIdNodeContribution.newBuilder()
                            .nodeId(3)
                            .weight(1000)
                            .historyProofKey(Bytes.wrap("history proof key"))
                            .build())
                    .build();
            // Field 2 was history_proof_verification_key before CN 0.80
            final Bytes historicPublication = Bytes.merge(
                    LedgerIdPublicationTransactionBody.PROTOBUF.toBytes(publication),
                    fieldBytes(2, Bytes.wrap("history proof verification key")));
            final Bytes body = fieldBytes(TransactionBodySchema.LEDGER_ID_PUBLICATION.number(), historicPublication);
            final BlockItemUnparsed signedTransaction = BlockItemUnparsed.newBuilder()
                    .signedTransaction(SignedTransaction.PROTOBUF.toBytes(
                            SignedTransaction.newBuilder().bodyBytes(body).build()))
                    .build();
            final List<BlockItemUnparsed> items = insertBeforeFooter(
                    TestBlockBuilder.generateBlockWithNumber(0).blockUnparsed().blockItems(), signedTransaction);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    0,
                    BlockSource.PUBLISHER,
                    verificationDataProvider);
            blockItemsDeque.add(new BlockItems(items, 0, true, true));

            assertThat(toTest.get()).returns(0L, HashingResult::blockNumber);
            final TssData tssData = verificationDataProvider.currentTssData();
            assertThat(tssData).isNotNull();
            assertThat(tssData.ledgerId()).isEqualTo(ledgerId);
            assertThat(tssData.wrapsVerificationKey()).isEqualTo(Bytes.EMPTY);
            assertThat(tssData.currentRosterOrThrow().rosterEntries())
                    .singleElement()
                    .returns(3L, RosterEntry::nodeId)
                    .returns(1000L, RosterEntry::weight);
        }
    }

    /// Negative tests for [BlockHasher] class.
    @Nested
    @DisplayName("Negative Block Hasher Tests")
    class NegativeBlockHasherTests {
        /// This test aims to assert that when a block with missing header is supplied, hashing
        /// will result in a failure.
        @Test
        @DisplayName("get() failed hashing when header missing")
        void testMissingHeader() {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            final List<BlockItemUnparsed> headerRemoved = block.asBlockItemUnparsedFiltered(i -> !i.hasBlockHeader());
            final BlockItems blockItems = new BlockItems(headerRemoved, block.number(), true, true);
            blockItemsDeque.offer(blockItems);
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_ITEM,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a block with missing footer is supplied, hashing
        /// will result in a failure.
        @Test
        @DisplayName("get() failed hashing when footer missing")
        void testMissingFooter() {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            final List<BlockItemUnparsed> headerRemoved = block.asBlockItemUnparsedFiltered(i -> !i.hasBlockFooter());
            final BlockItems blockItems = new BlockItems(headerRemoved, block.number(), true, true);
            blockItemsDeque.offer(blockItems);
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_ITEM,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a block with no proofs is supplied, hashing
        /// will result in a failure.
        @Test
        @DisplayName("get() failed hashing when proofs missing")
        void testMissingProofs() {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            final List<BlockItemUnparsed> headerRemoved = block.asBlockItemUnparsedFiltered(i -> !i.hasBlockProof());
            final BlockItems blockItems = new BlockItems(headerRemoved, block.number(), true, true);
            blockItemsDeque.offer(blockItems);
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_ITEM,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a header with missing hapi version is supplied,
        /// the hashing process will fail.
        @Test
        @DisplayName("get() failed hashing when hapi version missing")
        void testMissingHapiVersion() throws ParseException {
            final long blockNumber = 0;
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(blockNumber)
                    .replace(BlockItemUnparsed::hasBlockHeader, headerWithNoValues(blockNumber));
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            blockItemsDeque.offer(block.asBlockItems());
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_FIELD,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a block with missing header timestamp is supplied, hashing
        /// will result in a failure.
        @Test
        @DisplayName("get() failed hashing when header timestamp missing")
        void testMissingHeaderTimestamp() throws ParseException {
            final long blockNumber = 0;
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(blockNumber)
                    .replace(BlockItemUnparsed::hasBlockHeader, headerWithNoTimestamp(blockNumber));
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            blockItemsDeque.offer(block.asBlockItems());
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_FIELD,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a block with missing root hash of all block
        /// hashes tree is supplied, hashing will result in a failure.
        @ParameterizedTest
        @MethodSource(FOOTER_WITH_MISSING_VALUES)
        @DisplayName("get() failed hashing when footer values missing")
        void testMissingFooterValues(final BlockItemUnparsed footerWithMissingValue) {
            final long blockNumber = 0;
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(blockNumber)
                    .replace(BlockItemUnparsed::hasBlockFooter, footerWithMissingValue);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            blockItemsDeque.offer(block.asBlockItems());
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_FIELD,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to verify that if an item type this version cannot process is
        /// received, we will fail hashing.
        @ParameterizedTest
        @MethodSource(UNSUPPORTED_ITEM_TYPES)
        @DisplayName("get() fail when getting an unsupported ")
        void testUnsupportedItemTypes(final BlockItemUnparsed unsupportedItem) {
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final long blockNumber = 0L;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    blockNumber,
                    blockSource,
                    verificationDataProvider);
            blockItemsDeque.offer(new BlockItems(List.of(unsupportedItem), blockNumber, false, false));
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(blockNumber, VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.UNSUPPORTED_ITEM_TYPE,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a block with multiple items of specific types is received, we fail.
        /// Some item types are required to only be present once for a block: the items parse
        /// fine, but the stream is not processable.
        @ParameterizedTest
        @MethodSource(ITEM_TYPES_ALLOWED_ONLY_ONCE_PER_BLOCK)
        @DisplayName("get() failed when block has multiple items when only one of specific type is allowed")
        void testNotAllowedMultipleItems(final BlockItemUnparsed item, final long blockNumber) {
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    blockNumber,
                    blockSource,
                    verificationDataProvider);
            blockItemsDeque.offer(new BlockItems(List.of(item, item), blockNumber, item.hasBlockHeader(), false));
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(blockNumber, VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.UNSUPPORTED_STREAM_FORMAT,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that when a block where the header is not the first item is received, hashing
        /// will fail
        @Test
        @DisplayName("get() failed when header is not first item")
        void testHeaderNotFirstItem() throws ParseException {
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(0);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            final List<BlockItemUnparsed> headerRemoved = block.asBlockItemUnparsedFiltered(i -> !i.hasBlockHeader());
            final List<BlockItemUnparsed> headerNotFirstItem = new ArrayList<>(headerRemoved);
            headerNotFirstItem.add(TestBlockBuilder.convertToUnparsedItem(
                    BlockItem.newBuilder().blockHeader(block.header()).build()));
            final BlockItems blockItems = new BlockItems(headerNotFirstItem, block.number(), true, true);
            blockItemsDeque.offer(blockItems);
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.MISSING_MANDATORY_ITEM,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }

        /// This test aims to assert that a block whose footer carries a hash that is not one
        /// SHA-256 digest is refused with `UNSUPPORTED_STREAM_FORMAT`, never as an unknown error.
        /// The footer hashes are leaves of the block root tree, so a hash of another size was
        /// computed with another algorithm and the block cannot be hashed by this node. Each
        /// footer hash is checked on its own: the cases cover each hash alone of the SHA-384
        /// digest size, all three of it (the footer of a block from before the move to SHA-256,
        /// whose header passes the header check because it carries no hash algorithm), and a
        /// hash one byte short of a SHA-256 digest. The session failure names the block number
        /// and source, so the failure notification is reported for the right block.
        @ParameterizedTest(name = "{0}")
        @MethodSource(FOOTER_HASHES_OF_OTHER_SIZE)
        @DisplayName("get() refuses footer hashes that are not SHA-256 digests")
        void testFooterHashesOfOtherSizeRefused(final String name, final BlockItemUnparsed footer) {
            final long blockNumber = 0;
            final TestBlock block = TestBlockBuilder.generateBlockWithNumber(blockNumber)
                    .replace(BlockItemUnparsed::hasBlockFooter, footer);
            final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
            final BlockSource blockSource = BlockSource.PUBLISHER;
            final BlockHasher toTest = new BlockHasher(
                    new AtomicBoolean(false),
                    blockItemsDeque,
                    metrics.hashingMetrics(),
                    block.number(),
                    blockSource,
                    verificationDataProvider);
            blockItemsDeque.offer(block.asBlockItems());
            assertThatThrownBy(toTest::get)
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .satisfies(e -> {
                        assertThat(e)
                                .returns(block.number(), VerificationSessionFailedException::getBlockNumber)
                                .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                                .returns(
                                        SessionFailureType.UNSUPPORTED_STREAM_FORMAT,
                                        VerificationSessionFailedException::getFailureType);
                    });
        }
    }

    /// Tests for the forward compatibility handling of [BlockHasher]: block item types unknown
    /// to the compiled schema are placed into a hashing category by the block stream forward
    /// compatibility numbering rule (category is the field number modulo 20 for fields numbered
    /// 20 and above). Expected hashes are produced by a local reference implementation of the
    /// HIP-1424 block root tree, independent of the production code.
    @Nested
    @DisplayName("Forward Compatibility Tests")
    class ForwardCompatibilityTests {
        /// This test aims to assert that a future item type mapping to a not hashed category
        /// (0 or 19) is read and ignored: the block root hash is identical to the hash of the
        /// same block without the item.
        @ParameterizedTest
        @ValueSource(ints = {20, 39, 40, 59})
        @DisplayName("get() future item in a not hashed category leaves the root hash unchanged")
        void testNotHashedFutureItemLeavesRootUnchanged(final int fieldNumber) throws ParseException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final Bytes baseRootHash = hashBlockItems(baseItems).rootHash();
            final List<BlockItemUnparsed> withFutureItem =
                    insertBeforeFooter(baseItems, futureItem(fieldNumber, FUTURE_PAYLOAD));
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(baseRootHash);
        }

        /// This test aims to assert that a future item type mapping to one of the five defined
        /// category subtrees (categories 3 to 7) is hashed into that subtree exactly like a
        /// known item: the root hash matches the reference implementation and differs from the
        /// hash of the block without the item.
        @ParameterizedTest
        @ValueSource(ints = {23, 24, 25, 26, 27, 43, 47})
        @DisplayName("get() future item in a defined category is hashed into that subtree")
        void testFutureItemHashedIntoExistingSubtree(final int fieldNumber)
                throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final Bytes baseRootHash = hashBlockItems(baseItems).rootHash();
            final List<BlockItemUnparsed> withFutureItem =
                    insertBeforeFooter(baseItems, futureItem(fieldNumber, FUTURE_PAYLOAD));
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(withFutureItem));
            assertThat(actual.rootHash()).isNotEqualTo(baseRootHash);
        }

        /// This test aims to assert that a future item type mapping to an extension category
        /// (categories 8 to 15) is hashed into the corresponding extension subtree at leaf
        /// positions 9 to 16 of the block root tree: the root hash matches the reference
        /// implementation and differs from the hash of the block without the item.
        @ParameterizedTest
        @ValueSource(ints = {28, 29, 30, 31, 32, 33, 34, 35, 48, 55})
        @DisplayName("get() future item in an extension category is hashed into the extension subtree")
        void testFutureItemHashedIntoExtensionSubtree(final int fieldNumber)
                throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final Bytes baseRootHash = hashBlockItems(baseItems).rootHash();
            final List<BlockItemUnparsed> withFutureItem =
                    insertBeforeFooter(baseItems, futureItem(fieldNumber, FUTURE_PAYLOAD));
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(withFutureItem));
            assertThat(actual.rootHash()).isNotEqualTo(baseRootHash);
        }

        /// This test aims to assert that a block carrying future items across several
        /// categories at once, including repeated items in the same extension subtree and a
        /// not hashed item, produces the root hash computed by the reference implementation.
        @Test
        @DisplayName("get() future items across several categories hash correctly together")
        void testMultipleFutureItemsAcrossSubtrees() throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            List<BlockItemUnparsed> items = baseItems;
            for (final int fieldNumber : new int[] {23, 28, 31, 35, 35, 40}) {
                items = insertBeforeFooter(items, futureItem(fieldNumber, Bytes.wrap("payload " + fieldNumber)));
            }
            final HashingResult actual = hashBlockItems(items);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(items));
        }

        /// This test aims to assert that a future item type this version cannot process
        /// refuses the block: categories 1 and 2 (requires specific handling) and categories
        /// 16 to 18 (reserved, no subtree in the block root tree).
        @ParameterizedTest
        @ValueSource(ints = {21, 22, 36, 37, 38, 41, 42})
        @DisplayName("get() future item in a reserved or specific handling category refuses the block")
        void testUnsupportedFutureItemRefusesBlock(final int fieldNumber) throws ParseException {
            assertHashingFails(futureItem(fieldNumber, FUTURE_PAYLOAD), SessionFailureType.UNSUPPORTED_ITEM_TYPE);
        }

        /// This test aims to assert that an unknown field numbered below 20 refuses the block:
        /// such fields are first release fields reserved for item types that require specific
        /// handling this version does not know.
        @ParameterizedTest
        @ValueSource(ints = {13, 18})
        @DisplayName("get() unknown first release field refuses the block")
        void testUnknownFirstReleaseFieldRefusesBlock(final int fieldNumber) throws ParseException {
            assertHashingFails(futureItem(fieldNumber, FUTURE_PAYLOAD), SessionFailureType.UNSUPPORTED_ITEM_TYPE);
        }

        /// This test aims to assert that an item carrying a known item type together with an
        /// unknown field is rejected: a BlockItem is a protobuf oneof, so a valid item carries
        /// exactly one field, and such an item parses fine but is not a processable stream.
        @Test
        @DisplayName("get() known item type with unknown fields is rejected")
        void testKnownItemWithUnknownFieldRejected() throws ParseException {
            final Bytes knownAndUnknown = Bytes.merge(
                    // transaction_result is field 5, a known item type
                    fieldBytes(5, Bytes.wrap("transaction result bytes")), futureItemBytes(23, FUTURE_PAYLOAD));
            final BlockItemUnparsed item = standardParse(BlockItemUnparsed.PROTOBUF, knownAndUnknown);
            assertHashingFails(item, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that an item carrying more than one unknown field is
        /// rejected: a BlockItem is a protobuf oneof, so a valid item carries exactly one
        /// field, and such an item parses fine but is not a processable stream.
        @Test
        @DisplayName("get() multiple unknown fields are rejected")
        void testMultipleUnknownFieldsRejected() throws ParseException {
            final Bytes twoUnknowns =
                    Bytes.merge(futureItemBytes(23, FUTURE_PAYLOAD), futureItemBytes(27, FUTURE_PAYLOAD));
            final BlockItemUnparsed item = standardParse(BlockItemUnparsed.PROTOBUF, twoUnknowns);
            assertHashingFails(item, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that a wrapped record block carrying two `RECORD_FILE`
        /// items is rejected with `UNSUPPORTED_STREAM_FORMAT`: a WRB carries exactly one record
        /// file item, so a second one is a valid encoding but not a processable stream. The
        /// first record file item is accepted and hashed, only the repeated one fails the block.
        @Test
        @DisplayName("get() second RECORD_FILE item in a block is rejected")
        void testSecondRecordFileItemRejected() {
            final Bytes recordFileItemProtoBytes = Bytes.wrap(new byte[] {0x12, 0x02, 0x12, 0x00});
            final List<BlockItemUnparsed> singleRecordFileItems = wrbBlockItems(6, recordFileItemProtoBytes);
            // Sanity: the same block with a single RECORD_FILE item hashes successfully
            assertThat(hashBlockItems(singleRecordFileItems).blockProofs()).hasSize(1);
            // Repeat the RECORD_FILE item (index 1: header, record file, footer, proof)
            final List<BlockItemUnparsed> twoRecordFileItems = new ArrayList<>(singleRecordFileItems);
            twoRecordFileItems.add(2, singleRecordFileItems.get(1));
            assertThatThrownBy(() -> hashBlockItems(twoRecordFileItems))
                    .isInstanceOf(VerificationSessionFailedException.class)
                    .asInstanceOf(type(VerificationSessionFailedException.class))
                    .returns(
                            SessionFailureType.UNSUPPORTED_STREAM_FORMAT,
                            VerificationSessionFailedException::getFailureType);
        }

        /// This test aims to assert that an item carrying no field at all is refused: there is
        /// nothing valid to process, so something unexpected is happening.
        @Test
        @DisplayName("get() an item with no field at all is refused as unknown error")
        void testEmptyItemRefusedAsUnknownError() {
            final BlockItemUnparsed emptyItem = BlockItemUnparsed.newBuilder().build();
            assertHashingFails(emptyItem, SessionFailureType.UNKNOWN_ERROR);
        }

        /// This test aims to assert that a future item survives the parse and serialize round
        /// trip byte for byte. The leaf hash of a future item is computed over the item's
        /// serialized bytes, so the round trip must reproduce the exact bytes the producing
        /// node hashed.
        @ParameterizedTest
        @ValueSource(ints = {20, 23, 28, 39, 500})
        @DisplayName("future item serialization round trips byte identical")
        void testFutureItemSerializationRoundTripsByteIdentical(final int fieldNumber) throws ParseException {
            final Bytes original = futureItemBytes(fieldNumber, FUTURE_PAYLOAD);
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, original);
            assertThat(BlockItemUnparsed.PROTOBUF.toBytes(parsed)).isEqualTo(original);
        }
    }

    /// Tests for the forward compatibility handling of [BlockHasher] driven by the compiled
    /// test fixture schema in `src/testFixtures/proto/future_block_item.proto` instead of hand
    /// rolled wire bytes: [FutureBlockItem] defines the `BlockItem` oneof as a future schema
    /// version could, and [MultiFieldBlockItem] deliberately drops the oneof so invalid multi
    /// field combinations can be serialized. Every item under test is serialized by the PBJ
    /// generated fixture codec and parsed by the production `BlockItemUnparsed` codec, so
    /// these tests also pin the PBJ serialization and unknown field parsing behavior the
    /// forward compatibility logic relies on, even as PBJ changes in future versions.
    @Nested
    @DisplayName("Forward Compatibility Fixture Proto Tests")
    class FixtureProtoForwardCompatibilityTests {
        /// This test aims to assert that a single future field serialized by the fixture codec
        /// surfaces on the production schema exactly as the forward compatibility logic
        /// expects: the oneof is unset and the item carries exactly one unknown field with the
        /// original field number.
        @ParameterizedTest
        @ValueSource(
                ints = {
                    13, 18, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 43, 47,
                    48, 55, 59, 500
                })
        @DisplayName("fixture future item parses to unset oneof with a single unknown field")
        void testFixtureFutureItemParsesToSingleUnknownField(final int fieldNumber) throws ParseException {
            final BlockItemUnparsed parsed = fixtureFutureItem(fieldNumber, FUTURE_PAYLOAD);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.UNSET);
            assertThat(parsed.getUnknownFields()).hasSize(1);
            assertThat(parsed.getUnknownFields().getFirst().field()).isEqualTo(fieldNumber);
        }

        /// This test aims to assert that the fixture codec produces exactly the wire encoding
        /// the hand rolled byte helpers produce, so the fixture driven tests and the manual
        /// byte tests guard each other against an encoding drift on either side.
        @ParameterizedTest
        @ValueSource(
                ints = {
                    13, 18, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 43, 47,
                    48, 55, 59, 500
                })
        @DisplayName("fixture future item bytes match the hand rolled wire bytes")
        void testFixtureBytesMatchHandRolledBytes(final int fieldNumber) {
            assertThat(fixtureFutureItemBytes(fieldNumber, FUTURE_PAYLOAD))
                    .isEqualTo(futureItemBytes(fieldNumber, FUTURE_PAYLOAD));
        }

        /// This test aims to assert that a known item type serialized through the fixture
        /// schema is byte identical to the production encoding and parses to the known oneof
        /// value with no unknown fields: the fixture mirrors the production field numbers.
        @Test
        @DisplayName("fixture known item matches the production serialization")
        void testFixtureKnownItemMatchesProductionSerialization() throws ParseException {
            final Bytes resultBytes = Bytes.wrap("transaction result bytes");
            final Bytes fixtureBytes = FutureBlockItem.PROTOBUF.toBytes(
                    FutureBlockItem.newBuilder().transactionResult(resultBytes).build());
            final Bytes productionBytes = BlockItemUnparsed.PROTOBUF.toBytes(BlockItemUnparsed.newBuilder()
                    .transactionResult(resultBytes)
                    .build());
            assertThat(fixtureBytes).isEqualTo(productionBytes);
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, fixtureBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.TRANSACTION_RESULT);
            assertThat(parsed.getUnknownFields()).isEmpty();
        }

        /// This test aims to assert that a fixture serialized future item survives the parse
        /// and serialize round trip byte for byte. The leaf hash of a future item is computed
        /// over the item's serialized bytes, so the round trip must reproduce the exact bytes
        /// the producing node hashed.
        @ParameterizedTest
        @ValueSource(ints = {13, 20, 23, 28, 39, 500})
        @DisplayName("fixture future item round trips byte identical through the production codec")
        void testFixtureFutureItemRoundTripsByteIdentical(final int fieldNumber) throws ParseException {
            final Bytes original = fixtureFutureItemBytes(fieldNumber, FUTURE_PAYLOAD);
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, original);
            assertThat(BlockItemUnparsed.PROTOBUF.toBytes(parsed)).isEqualTo(original);
        }

        /// This test aims to assert that a fixture serialized future item mapping to a not
        /// hashed category (0 or 19) is read and ignored: the block root hash is identical to
        /// the hash of the same block without the item.
        @ParameterizedTest
        @ValueSource(ints = {20, 39, 40, 59, 500})
        @DisplayName("get() fixture item in a not hashed category leaves the root hash unchanged")
        void testNotHashedFixtureItemLeavesRootUnchanged(final int fieldNumber) throws ParseException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final Bytes baseRootHash = hashBlockItems(baseItems).rootHash();
            final List<BlockItemUnparsed> withFutureItem =
                    insertBeforeFooter(baseItems, fixtureFutureItem(fieldNumber, FUTURE_PAYLOAD));
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(baseRootHash);
        }

        /// This test aims to assert that a fixture serialized future item mapping to one of
        /// the five defined category subtrees (categories 3 to 7) is hashed into that subtree
        /// exactly like a known item: the root hash matches the reference implementation and
        /// differs from the hash of the block without the item.
        @ParameterizedTest
        @ValueSource(ints = {23, 24, 25, 26, 27, 43, 47})
        @DisplayName("get() fixture item in a defined category is hashed into that subtree")
        void testFixtureItemHashedIntoExistingSubtree(final int fieldNumber)
                throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final Bytes baseRootHash = hashBlockItems(baseItems).rootHash();
            final List<BlockItemUnparsed> withFutureItem =
                    insertBeforeFooter(baseItems, fixtureFutureItem(fieldNumber, FUTURE_PAYLOAD));
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(withFutureItem));
            assertThat(actual.rootHash()).isNotEqualTo(baseRootHash);
        }

        /// This test aims to assert that a fixture serialized future item mapping to an
        /// extension category (categories 8 to 15) is hashed into the corresponding extension
        /// subtree: the root hash matches the reference implementation and differs from the
        /// hash of the block without the item.
        @ParameterizedTest
        @ValueSource(ints = {28, 29, 30, 31, 32, 33, 34, 35, 48, 55})
        @DisplayName("get() fixture item in an extension category is hashed into the extension subtree")
        void testFixtureItemHashedIntoExtensionSubtree(final int fieldNumber)
                throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final Bytes baseRootHash = hashBlockItems(baseItems).rootHash();
            final List<BlockItemUnparsed> withFutureItem =
                    insertBeforeFooter(baseItems, fixtureFutureItem(fieldNumber, FUTURE_PAYLOAD));
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(withFutureItem));
            assertThat(actual.rootHash()).isNotEqualTo(baseRootHash);
        }

        /// This test aims to assert that a block carrying fixture serialized future items
        /// across several categories at once, including repeated items in the same extension
        /// subtree and a not hashed item, produces the root hash computed by the reference
        /// implementation.
        @Test
        @DisplayName("get() fixture items across several categories hash correctly together")
        void testMultipleFixtureItemsAcrossSubtrees() throws ParseException, NoSuchAlgorithmException {
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            List<BlockItemUnparsed> items = baseItems;
            for (final int fieldNumber : new int[] {23, 28, 31, 35, 35, 40}) {
                items = insertBeforeFooter(items, fixtureFutureItem(fieldNumber, Bytes.wrap("payload " + fieldNumber)));
            }
            final HashingResult actual = hashBlockItems(items);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(items));
        }

        /// This test aims to assert that a single future field serialized from the fixture
        /// message without a oneof is still a valid future item: validity is a property of
        /// the wire bytes, which cannot tell whether the producing schema declared the field
        /// inside a oneof, so the item is hashed like any other future item.
        @Test
        @DisplayName("get() single field from the multi field fixture message is a valid future item")
        void testSingleFieldFromMultiFieldMessageIsValid() throws ParseException, NoSuchAlgorithmException {
            final Bytes wireBytes = MultiFieldBlockItem.PROTOBUF.toBytes(MultiFieldBlockItem.newBuilder()
                    .futureConsensusHeader23(FUTURE_PAYLOAD)
                    .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.UNSET);
            assertThat(parsed.getUnknownFields()).hasSize(1);
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final List<BlockItemUnparsed> withFutureItem = insertBeforeFooter(baseItems, parsed);
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(withFutureItem));
        }

        /// This test aims to assert that a fixture serialized future item this version cannot
        /// process refuses the block: categories 1 and 2 (requires specific handling) and
        /// categories 16 to 18 (reserved, no subtree in the block root tree).
        @ParameterizedTest
        @ValueSource(ints = {21, 22, 36, 37, 38})
        @DisplayName("get() fixture item in a reserved or specific handling category refuses the block")
        void testUnsupportedFixtureItemRefusesBlock(final int fieldNumber) throws ParseException {
            assertHashingFails(
                    fixtureFutureItem(fieldNumber, FUTURE_PAYLOAD), SessionFailureType.UNSUPPORTED_ITEM_TYPE);
        }

        /// This test aims to assert that a fixture serialized unknown field numbered below 20
        /// refuses the block: such fields are first release fields reserved for item types
        /// that require specific handling this version does not know.
        @ParameterizedTest
        @ValueSource(ints = {13, 18})
        @DisplayName("get() fixture unknown first release field refuses the block")
        void testUnknownFirstReleaseFixtureFieldRefusesBlock(final int fieldNumber) throws ParseException {
            assertHashingFails(
                    fixtureFutureItem(fieldNumber, FUTURE_PAYLOAD), SessionFailureType.UNSUPPORTED_ITEM_TYPE);
        }

        /// This test aims to assert that an item carrying a known item type together with an
        /// unknown field is rejected: a BlockItem is a protobuf oneof, so a valid item
        /// carries exactly one field, and such an item parses fine but is not a processable
        /// stream.
        @Test
        @DisplayName("get() fixture known item type with an unknown field is rejected")
        void testKnownItemWithUnknownFieldRejected() throws ParseException {
            final Bytes wireBytes = MultiFieldBlockItem.PROTOBUF.toBytes(MultiFieldBlockItem.newBuilder()
                    .transactionResult(Bytes.wrap("transaction result bytes"))
                    .futureConsensusHeader23(FUTURE_PAYLOAD)
                    .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.TRANSACTION_RESULT);
            assertThat(parsed.getUnknownFields()).hasSize(1);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that an item carrying a known item type together with
        /// several unknown fields is rejected the same way as with a single unknown field.
        @Test
        @DisplayName("get() fixture known item type with multiple unknown fields is rejected")
        void testKnownItemWithMultipleUnknownFieldsRejected() throws ParseException {
            final Bytes wireBytes = MultiFieldBlockItem.PROTOBUF.toBytes(MultiFieldBlockItem.newBuilder()
                    .transactionResult(Bytes.wrap("transaction result bytes"))
                    .futureConsensusHeader23(FUTURE_PAYLOAD)
                    .futureTraceData27(FUTURE_PAYLOAD)
                    .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that an item carrying two unknown fields with the oneof
        /// unset is rejected: a BlockItem is a protobuf oneof, so a valid item carries
        /// exactly one field, and such an item parses fine but is not a processable stream.
        @Test
        @DisplayName("get() fixture item with two unknown fields is rejected")
        void testTwoUnknownFieldsRejected() throws ParseException {
            final Bytes wireBytes = MultiFieldBlockItem.PROTOBUF.toBytes(MultiFieldBlockItem.newBuilder()
                    .futureConsensusHeader23(FUTURE_PAYLOAD)
                    .futureTraceData27(FUTURE_PAYLOAD)
                    .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.UNSET);
            assertThat(parsed.getUnknownFields()).hasSize(2);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that an item carrying three unknown fields with the oneof
        /// unset is rejected the same way as with two unknown fields.
        @Test
        @DisplayName("get() fixture item with three unknown fields is rejected")
        void testThreeUnknownFieldsRejected() throws ParseException {
            final Bytes wireBytes = MultiFieldBlockItem.PROTOBUF.toBytes(MultiFieldBlockItem.newBuilder()
                    .futureConsensusHeader23(FUTURE_PAYLOAD)
                    .futureTraceData27(FUTURE_PAYLOAD)
                    .futureExtensionZero28(FUTURE_PAYLOAD)
                    .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that a field added outside the oneof and set alone is a
        /// valid future item: a field carries no trace of oneof membership on the wire, so it
        /// serializes byte identical to the same field declared inside the oneof and is
        /// hashed into its category like any other future item.
        @Test
        @DisplayName("get() outside field set alone is a valid future item")
        void testOutsideFieldAloneIsValidFutureItem() throws ParseException, NoSuchAlgorithmException {
            final Bytes wireBytes =
                    OneofWithExtraFieldBlockItem.PROTOBUF.toBytes(OneofWithExtraFieldBlockItem.newBuilder()
                            .outsideTraceData27(FUTURE_PAYLOAD)
                            .build());
            assertThat(wireBytes).isEqualTo(fixtureFutureItemBytes(27, FUTURE_PAYLOAD));
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.UNSET);
            assertThat(parsed.getUnknownFields()).hasSize(1);
            final List<BlockItemUnparsed> baseItems = TestBlockBuilder.generateBlockWithNumber(BLOCK_NUMBER)
                    .blockUnparsed()
                    .blockItems();
            final List<BlockItemUnparsed> withFutureItem = insertBeforeFooter(baseItems, parsed);
            final HashingResult actual = hashBlockItems(withFutureItem);
            assertThat(actual.rootHash()).isEqualTo(referenceRootHash(withFutureItem));
        }

        /// This test aims to assert that an item carrying a known oneof value together with a
        /// field set outside the oneof is rejected: the outside field surfaces as an unknown
        /// field next to the known type, violating the single field invariant. The wire bytes
        /// are identical to the same combination serialized without any oneof.
        @Test
        @DisplayName("get() known oneof value with an outside field is rejected")
        void testKnownOneofValueWithOutsideFieldRejected() throws ParseException {
            final Bytes resultBytes = Bytes.wrap("transaction result bytes");
            final Bytes wireBytes =
                    OneofWithExtraFieldBlockItem.PROTOBUF.toBytes(OneofWithExtraFieldBlockItem.newBuilder()
                            .transactionResult(resultBytes)
                            .outsideTraceData27(FUTURE_PAYLOAD)
                            .build());
            final Bytes noOneofBytes = MultiFieldBlockItem.PROTOBUF.toBytes(MultiFieldBlockItem.newBuilder()
                    .transactionResult(resultBytes)
                    .futureTraceData27(FUTURE_PAYLOAD)
                    .build());
            assertThat(wireBytes).isEqualTo(noOneofBytes);
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.TRANSACTION_RESULT);
            assertThat(parsed.getUnknownFields()).hasSize(1);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that an item carrying a known oneof value together with
        /// several fields set outside the oneof is rejected the same way as with a single
        /// outside field.
        @Test
        @DisplayName("get() known oneof value with multiple outside fields is rejected")
        void testKnownOneofValueWithMultipleOutsideFieldsRejected() throws ParseException {
            final Bytes wireBytes =
                    OneofWithExtraFieldBlockItem.PROTOBUF.toBytes(OneofWithExtraFieldBlockItem.newBuilder()
                            .transactionResult(Bytes.wrap("transaction result bytes"))
                            .outsideTraceData27(FUTURE_PAYLOAD)
                            .outsideNotHashed40(FUTURE_PAYLOAD)
                            .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.TRANSACTION_RESULT);
            assertThat(parsed.getUnknownFields()).hasSize(2);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that an item carrying a future oneof value together with a
        /// field set outside the oneof is rejected: both surface as unknown fields on the
        /// production schema, so the item carries two unknown fields, even though each field
        /// alone would be a valid future item (and field 40 alone would not even be hashed).
        @Test
        @DisplayName("get() future oneof value with an outside field is rejected")
        void testFutureOneofValueWithOutsideFieldRejected() throws ParseException {
            final Bytes wireBytes =
                    OneofWithExtraFieldBlockItem.PROTOBUF.toBytes(OneofWithExtraFieldBlockItem.newBuilder()
                            .futureConsensusHeader23(FUTURE_PAYLOAD)
                            .outsideNotHashed40(FUTURE_PAYLOAD)
                            .build());
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertThat(parsed.item().kind()).isEqualTo(BlockItemUnparsed.ItemOneOfType.UNSET);
            assertThat(parsed.getUnknownFields()).hasSize(2);
            assertHashingFails(parsed, SessionFailureType.UNSUPPORTED_STREAM_FORMAT);
        }

        /// This test aims to assert that a fixture item with no field at all serializes to
        /// zero bytes and is refused: there is nothing valid to process, so something
        /// unexpected is happening.
        @Test
        @DisplayName("get() fixture item with no field at all is refused as unknown error")
        void testEmptyFixtureItemRefusedAsUnknownError() throws ParseException {
            final Bytes wireBytes = FutureBlockItem.PROTOBUF.toBytes(
                    FutureBlockItem.newBuilder().build());
            assertThat(wireBytes.length()).isZero();
            final BlockItemUnparsed parsed = standardParse(BlockItemUnparsed.PROTOBUF, wireBytes);
            assertHashingFails(parsed, SessionFailureType.UNKNOWN_ERROR);
        }

        /// Builds a block item carrying a single future field the way a newer producing node
        /// would create it: the fixture schema serializes the field and the production schema
        /// parses the bytes with unknown field collection enabled.
        private BlockItemUnparsed fixtureFutureItem(final int fieldNumber, final Bytes payload) throws ParseException {
            return standardParse(BlockItemUnparsed.PROTOBUF, fixtureFutureItemBytes(fieldNumber, payload));
        }

        /// Serializes a [FutureBlockItem] carrying the given payload in the future field with
        /// the given field number, using the PBJ generated fixture codec.
        private Bytes fixtureFutureItemBytes(final int fieldNumber, final Bytes payload) {
            final FutureBlockItem.Builder builder = FutureBlockItem.newBuilder();
            final FutureBlockItem item;
            item = switch (fieldNumber) {
                case 13 -> builder.futureFirstRelease13(payload).build();
                case 18 -> builder.futureFirstRelease18(payload).build();
                case 20 -> builder.futureNotHashed20(payload).build();
                case 21 -> builder.futureSpecificHandling21(payload).build();
                case 22 -> builder.futureSpecificHandling22(payload).build();
                case 23 -> builder.futureConsensusHeader23(payload).build();
                case 24 -> builder.futureInput24(payload).build();
                case 25 -> builder.futureOutput25(payload).build();
                case 26 -> builder.futureStateChanges26(payload).build();
                case 27 -> builder.futureTraceData27(payload).build();
                case 28 -> builder.futureExtensionZero28(payload).build();
                case 29 -> builder.futureExtensionOne29(payload).build();
                case 30 -> builder.futureExtensionTwo30(payload).build();
                case 31 -> builder.futureExtensionThree31(payload).build();
                case 32 -> builder.futureExtensionFour32(payload).build();
                case 33 -> builder.futureExtensionFive33(payload).build();
                case 34 -> builder.futureExtensionSix34(payload).build();
                case 35 -> builder.futureExtensionSeven35(payload).build();
                case 36 -> builder.futureReserved36(payload).build();
                case 37 -> builder.futureReserved37(payload).build();
                case 38 -> builder.futureReserved38(payload).build();
                case 39 -> builder.futureNotHashed39(payload).build();
                case 40 -> builder.futureNotHashed40(payload).build();
                case 43 -> builder.futureConsensusHeader43(payload).build();
                case 47 -> builder.futureTraceData47(payload).build();
                case 48 -> builder.futureExtensionZero48(payload).build();
                case 55 -> builder.futureExtensionSeven55(payload).build();
                case 59 -> builder.futureNotHashed59(payload).build();
                case 500 -> builder.futureNotHashed500(payload).build();
                default ->
                    throw new IllegalArgumentException(
                            "Field number %d is not defined by the fixture schema".formatted(fieldNumber));
            };
            return FutureBlockItem.PROTOBUF.toBytes(item);
        }
    }

    /// Runs a [BlockHasher] over the given items supplied as one complete block.
    private HashingResult hashBlockItems(final List<BlockItemUnparsed> items) {
        final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
        final BlockHasher toTest = new BlockHasher(
                new AtomicBoolean(false),
                blockItemsDeque,
                metrics.hashingMetrics(),
                BLOCK_NUMBER,
                BlockSource.PUBLISHER,
                verificationDataProvider);
        blockItemsDeque.add(new BlockItems(items, BLOCK_NUMBER, true, true));
        return toTest.get();
    }

    /// Asserts that hashing a block containing the given item fails with the expected
    /// failure type.
    private void assertHashingFails(final BlockItemUnparsed item, final SessionFailureType expectedFailure) {
        final ConcurrentLinkedDeque<BlockItems> blockItemsDeque = new ConcurrentLinkedDeque<>();
        final BlockSource blockSource = BlockSource.PUBLISHER;
        final BlockHasher toTest = new BlockHasher(
                new AtomicBoolean(false),
                blockItemsDeque,
                metrics.hashingMetrics(),
                BLOCK_NUMBER,
                blockSource,
                verificationDataProvider);
        blockItemsDeque.offer(new BlockItems(List.of(item), BLOCK_NUMBER, false, false));
        assertThatThrownBy(toTest::get)
                .isInstanceOf(VerificationSessionFailedException.class)
                .asInstanceOf(type(VerificationSessionFailedException.class))
                .satisfies(e -> {
                    assertThat(e)
                            .returns(BLOCK_NUMBER, VerificationSessionFailedException::getBlockNumber)
                            .returns(blockSource, VerificationSessionFailedException::getBlockSource)
                            .returns(expectedFailure, VerificationSessionFailedException::getFailureType);
                });
    }

    /// Returns a copy of the given items with the given item inserted just before the footer.
    private static List<BlockItemUnparsed> insertBeforeFooter(
            final List<BlockItemUnparsed> items, final BlockItemUnparsed toInsert) {
        final List<BlockItemUnparsed> result = new ArrayList<>(items);
        for (int i = 0; i < result.size(); i++) {
            if (result.get(i).hasBlockFooter()) {
                result.add(i, toInsert);
                return result;
            }
        }
        throw new IllegalArgumentException("Items contain no footer");
    }

    /// Builds a block item carrying a single field unknown to the compiled schema, the way an
    /// old node sees a future block item type: the crafted wire bytes are parsed with unknown
    /// field collection enabled.
    private static BlockItemUnparsed futureItem(final int fieldNumber, final Bytes payload) throws ParseException {
        return standardParse(BlockItemUnparsed.PROTOBUF, futureItemBytes(fieldNumber, payload));
    }

    /// Builds the wire bytes of a block item carrying a single field with the given field
    /// number, as a newer producing node would serialize a future item type.
    private static Bytes futureItemBytes(final int fieldNumber, final Bytes payload) {
        return fieldBytes(fieldNumber, payload);
    }

    /// Encodes one length delimited protobuf field: tag varint, length varint, payload.
    private static Bytes fieldBytes(final int fieldNumber, final Bytes payload) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int wireTypeDelimited = 2;
        writeVarInt(out, (fieldNumber << 3) | wireTypeDelimited);
        writeVarInt(out, (int) payload.length());
        out.writeBytes(payload.toByteArray());
        return Bytes.wrap(out.toByteArray());
    }

    /// Writes a protobuf varint to the given stream.
    private static void writeVarInt(final ByteArrayOutputStream out, final int value) {
        int remaining = value;
        while ((remaining & ~0x7F) != 0) {
            out.write((remaining & 0x7F) | 0x80);
            remaining >>>= 7;
        }
        out.write(remaining);
    }

    /// Reference implementation of the block root hash per HIP-1424, independent of the
    /// production hashing code: items are placed into their category (known types by their
    /// fixed assignment, unknown types by field number modulo 20), each category is folded
    /// with the streaming merkle tree algorithm, and the category roots are combined into the
    /// fixed 16 leaf block root tree, where every empty subtree and the absent state root
    /// contribute the empty tree hash (SHA-256 of a single 0x00 byte).
    private static Bytes referenceRootHash(final List<BlockItemUnparsed> items)
            throws ParseException, NoSuchAlgorithmException {
        final List<byte[]> consensusLeaves = new ArrayList<>();
        final List<byte[]> inputLeaves = new ArrayList<>();
        final List<byte[]> outputLeaves = new ArrayList<>();
        final List<byte[]> stateChangesLeaves = new ArrayList<>();
        final List<byte[]> traceLeaves = new ArrayList<>();
        final List<List<byte[]>> extensionLeaves = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            extensionLeaves.add(new ArrayList<>());
        }
        BlockFooter footer = null;
        Timestamp timestamp = null;
        for (final BlockItemUnparsed item : items) {
            final byte[] leaf = refLeaf(BlockItemUnparsed.PROTOBUF.toBytes(item).toByteArray());
            switch (item.item().kind()) {
                case BLOCK_HEADER -> {
                    timestamp = standardParse(BlockHeader.PROTOBUF, item.blockHeader())
                            .blockTimestamp();
                    outputLeaves.add(leaf);
                }
                case ROUND_HEADER, EVENT_HEADER -> consensusLeaves.add(leaf);
                case SIGNED_TRANSACTION -> inputLeaves.add(leaf);
                case TRANSACTION_RESULT, TRANSACTION_OUTPUT, RECORD_FILE -> outputLeaves.add(leaf);
                case STATE_CHANGES -> stateChangesLeaves.add(leaf);
                case TRACE_DATA -> traceLeaves.add(leaf);
                case BLOCK_FOOTER -> footer = standardParse(BlockFooter.PROTOBUF, item.blockFooter());
                case BLOCK_PROOF -> {
                    // not hashed
                }
                case UNSET -> {
                    final int category = item.getUnknownFields().getFirst().field() % 20;
                    switch (category) {
                        case 0, 19 -> {
                            // not hashed
                        }
                        case 3 -> consensusLeaves.add(leaf);
                        case 4 -> inputLeaves.add(leaf);
                        case 5 -> outputLeaves.add(leaf);
                        case 6 -> stateChangesLeaves.add(leaf);
                        case 7 -> traceLeaves.add(leaf);
                        default -> extensionLeaves.get(category - 8).add(leaf);
                    }
                }
                default ->
                    throw new IllegalArgumentException(
                            "Unsupported item type: " + item.item().kind());
            }
        }
        // Merkle Mountain Top: always feed all 16 leaves in fixed positional order.
        // Absent state root and empty subtrees contribute the empty tree hash (SHA-256(0x00)).
        final byte[] emptyTreeHash = refSha256(new byte[] {0x00});
        final byte[] stateRoot = footer.startOfBlockStateRootHash().length() == 0
                ? emptyTreeHash
                : footer.startOfBlockStateRootHash().toByteArray();
        final List<byte[]> mountainTopLeaves = new ArrayList<>();
        mountainTopLeaves.add(footer.previousBlockRootHash().toByteArray());
        mountainTopLeaves.add(footer.rootHashOfAllBlockHashesTree().toByteArray());
        mountainTopLeaves.add(stateRoot);
        mountainTopLeaves.add(refStreamingRoot(consensusLeaves));
        mountainTopLeaves.add(refStreamingRoot(inputLeaves));
        mountainTopLeaves.add(refStreamingRoot(outputLeaves));
        mountainTopLeaves.add(refStreamingRoot(stateChangesLeaves));
        mountainTopLeaves.add(refStreamingRoot(traceLeaves));
        for (int i = 0; i < 8; i++) {
            mountainTopLeaves.add(refStreamingRoot(extensionLeaves.get(i)));
        }
        final byte[] mountainTop = refStreamingRoot(mountainTopLeaves);
        final byte[] timestampLeaf =
                refLeaf(Timestamp.PROTOBUF.toBytes(timestamp).toByteArray());
        return Bytes.wrap(refNode(timestampLeaf, mountainTop));
    }

    /// Reference streaming merkle tree root over the given leaf hashes: fold complete sibling
    /// pairs as leaves arrive, then fold the remaining open branches right to left. An empty
    /// tree is the hash of a single zero byte.
    private static byte[] refStreamingRoot(final List<byte[]> leafHashes) throws NoSuchAlgorithmException {
        if (leafHashes.isEmpty()) {
            return refSha256(new byte[] {0x00});
        }
        final List<byte[]> hashList = new ArrayList<>();
        for (int i = 0; i < leafHashes.size(); i++) {
            hashList.add(leafHashes.get(i));
            for (long n = i; (n & 1L) == 1; n >>= 1) {
                final byte[] right = hashList.removeLast();
                final byte[] left = hashList.removeLast();
                hashList.add(refNode(left, right));
            }
        }
        byte[] root = hashList.getLast();
        for (int i = hashList.size() - 2; i >= 0; i--) {
            root = refNode(hashList.get(i), root);
        }
        return root;
    }

    /// Reference leaf hash with the 0x00 domain separation prefix.
    private static byte[] refLeaf(final byte[] data) throws NoSuchAlgorithmException {
        return refSha256(new byte[] {0x00}, data);
    }

    /// Reference two children internal node hash with the 0x02 domain separation prefix.
    private static byte[] refNode(final byte[] left, final byte[] right) throws NoSuchAlgorithmException {
        return refSha256(new byte[] {0x02}, left, right);
    }

    /// SHA-256 over the concatenation of the given parts, the block hash algorithm spelled out
    /// here so the reference stays independent of the production code.
    private static byte[] refSha256(final byte[]... parts) throws NoSuchAlgorithmException {
        final MessageDigest digest = MessageDigest.getInstance("SHA-256");
        for (final byte[] part : parts) {
            digest.update(part);
        }
        return digest.digest();
    }

    private BlockItemUnparsed headerWithNoValues(final long blockNumber) throws ParseException {
        final BlockHeader headerWithNoValues = new BlockHeader(null, null, blockNumber, null, null);
        return TestBlockBuilder.convertToUnparsedItem(
                new BlockItem(new OneOf<>(ItemOneOfType.BLOCK_HEADER, headerWithNoValues)));
    }

    private BlockItemUnparsed headerWithNoTimestamp(final long blockNumber) throws ParseException {
        final BlockHeader headerWithNoTimestamp = new BlockHeader(
                SemanticVersion.DEFAULT, SemanticVersion.DEFAULT, blockNumber, null, BlockHashAlgorithm.SHA2_256);
        return TestBlockBuilder.convertToUnparsedItem(
                new BlockItem(new OneOf<>(ItemOneOfType.BLOCK_HEADER, headerWithNoTimestamp)));
    }

    /// Builds a minimal WRB block whose record file proof declares the given version and whose
    /// `RECORD_FILE` item carries the given proto bytes.
    private static List<BlockItemUnparsed> wrbBlockItems(final int proofVersion, final Bytes recordFileItemProtoBytes) {
        final BlockHeader header = new BlockHeader(
                new SemanticVersion(0, 22, 0, "", ""),
                new SemanticVersion(1, 0, 0, "", ""),
                0,
                new Timestamp(1_500_000_000L, 0),
                BlockHashAlgorithm.SHA2_256);
        final Bytes zeroHash = Bytes.wrap(new byte[TestBlockBuilder.BLOCK_HASH_ALGORITHM.hashSize()]);
        final BlockFooter footer = new BlockFooter(zeroHash, zeroHash, zeroHash);
        final BlockProof proof = BlockProof.newBuilder()
                .block(0)
                .signedRecordFileProof(new SignedRecordFileProof(proofVersion, List.of()))
                .build();
        return List.of(
                BlockItemUnparsed.newBuilder()
                        .blockHeader(BlockHeader.PROTOBUF.toBytes(header))
                        .build(),
                BlockItemUnparsed.newBuilder()
                        .recordFile(recordFileItemProtoBytes)
                        .build(),
                BlockItemUnparsed.newBuilder()
                        .blockFooter(BlockFooter.PROTOBUF.toBytes(footer))
                        .build(),
                BlockItemUnparsed.newBuilder()
                        .blockProof(BlockProof.PROTOBUF.toBytes(proof))
                        .build());
    }

    private static Stream<Arguments> footerWithMissingValues() throws ParseException {
        final Bytes someBytes = Bytes.wrap("someBytes");
        final Bytes empty = Bytes.EMPTY;
        return Stream.of(
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(
                        new OneOf<>(ItemOneOfType.BLOCK_FOOTER, new BlockFooter(null, someBytes, someBytes))))),
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(
                        new OneOf<>(ItemOneOfType.BLOCK_FOOTER, new BlockFooter(empty, someBytes, someBytes))))),
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(
                        new OneOf<>(ItemOneOfType.BLOCK_FOOTER, new BlockFooter(someBytes, null, someBytes))))),
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(
                        new OneOf<>(ItemOneOfType.BLOCK_FOOTER, new BlockFooter(someBytes, empty, someBytes))))),
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(
                        new OneOf<>(ItemOneOfType.BLOCK_FOOTER, new BlockFooter(someBytes, someBytes, null))))),
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(
                        new OneOf<>(ItemOneOfType.BLOCK_FOOTER, new BlockFooter(someBytes, someBytes, empty))))));
    }

    /// Footers carrying at least one hash that is not one SHA-256 digest, every other hash
    /// being a SHA-256 digest, named by the case they cover.
    private static Stream<Arguments> footerHashesOfOtherSize() throws ParseException {
        final Bytes digest = Bytes.wrap(new byte[HashAlgorithm.SHA2_256.hashSize()]);
        final Bytes sha384Size = Bytes.wrap(new byte[HashAlgorithm.SHA2_384.hashSize()]);
        final Bytes oneByteShort = Bytes.wrap(new byte[HashAlgorithm.SHA2_256.hashSize() - 1]);
        return Stream.of(
                Arguments.of("previous block root hash of the SHA-384 size", footerOf(sha384Size, digest, digest)),
                Arguments.of("root of all previous blocks of the SHA-384 size", footerOf(digest, sha384Size, digest)),
                Arguments.of("start of block state root of the SHA-384 size", footerOf(digest, digest, sha384Size)),
                Arguments.of("all footer hashes of the SHA-384 size", footerOf(sha384Size, sha384Size, sha384Size)),
                Arguments.of("previous block root hash one byte short", footerOf(oneByteShort, digest, digest)));
    }

    /// Returns an unparsed footer item carrying the given hashes.
    private static BlockItemUnparsed footerOf(
            final Bytes previousBlockRootHash,
            final Bytes rootHashOfAllBlockHashesTree,
            final Bytes startOfBlockStateRootHash)
            throws ParseException {
        return TestBlockBuilder.convertToUnparsedItem(new BlockItem(new OneOf<>(
                ItemOneOfType.BLOCK_FOOTER,
                new BlockFooter(previousBlockRootHash, rootHashOfAllBlockHashesTree, startOfBlockStateRootHash))));
    }

    private static Stream<Arguments> unsupportedItemTypes() throws ParseException {
        return Stream.of(
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(new OneOf<>(
                        ItemOneOfType.REDACTED_ITEM, RedactedItem.newBuilder().build())))),
                Arguments.of(TestBlockBuilder.convertToUnparsedItem(new BlockItem(new OneOf<>(
                        ItemOneOfType.FILTERED_SINGLE_ITEM,
                        FilteredSingleItem.newBuilder().build())))));
    }

    private static Stream<Arguments> itemTypesAllowedOnlyOncePerBlock() throws IOException, ParseException {
        final long blockNumber = 0L;
        final ResourceTestWRBBlock block0WRB = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_0);
        final BlockItemUnparsed recordFile =
                block0WRB.blockUnparsed().blockItems().get(1);
        if (recordFile.hasRecordFile()) {
            final BlockItemUnparsed header = TestBlockBuilder.sampleHeaderUnparsed(blockNumber);
            final BlockItemUnparsed footer = TestBlockBuilder.sampleFooterUnparsed(blockNumber);
            return Stream.of(
                    Arguments.of(header, blockNumber),
                    Arguments.of(footer, blockNumber),
                    Arguments.of(recordFile, blockNumber));
        } else {
            throw new IllegalStateException();
        }
    }
}
