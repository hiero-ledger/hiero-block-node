// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.block.verification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder.consecutiveWRBBlocks;

import com.hedera.hapi.block.stream.BlockItem;
import com.hedera.hapi.block.stream.BlockProof;
import com.hedera.hapi.block.stream.SignedRecordFileProof;
import com.hedera.hapi.block.stream.TssSignedBlockProof;
import com.hedera.hapi.block.stream.output.BlockHeader;
import com.hedera.hapi.node.base.BlockHashAlgorithm;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.IOException;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import org.assertj.core.api.ObjectAssert;
import org.hiero.block.common.hasher.HashAlgorithm;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestBlock;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder.WRB;
import org.hiero.block.node.app.fixtures.blocks.ResourceTestWRBBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlock;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.plugintest.PluginTestBase;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.block.verification.harness.HarnessChainBuilder;
import org.hiero.block.node.spi.blockmessaging.ApplicationStateNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.BlockItems;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.UnvalidatedBlockNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.hiero.block.signing.TssBlockSigner;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;

/// Plugin-level integration test for [VerificationServicePlugin].
@DisplayName("VerificationServicePlugin Tests")
class VerificationServicePluginTest {
    /// Tests for how the plugin registers with the messaging facility
    @Nested
    @DisplayName("Messaging Registration Tests")
    class MessagingRegistrationTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        MessagingRegistrationTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility(), Map.of());
        }

        /// A handler's `isGating()` decides every registration it is used for. The plugin must apply back pressure
        /// on the block item and block notification rings, so application-state updates, which are non-gating,
        /// must reach it through a separate handler; otherwise the publisher can overwrite ring slots
        /// verification has not read yet.
        @Test
        @DisplayName("Block items apply back pressure, application state is a separate handler")
        void blockItemRegistrationAppliesBackPressure() {
            assertThat(plugin.isGating()).isTrue();
            assertThat(plugin).isNotInstanceOf(ApplicationStateNotificationHandler.class);
            assertThat(blockMessaging.getApplicationStateNotificationHandlerCount())
                    .isEqualTo(1);
        }
    }

    /// Tests for WRAPS verification
    @Nested
    @DisplayName("WRAPS Verification Tests")
    class WRAPSVerificationTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        WRAPSVerificationTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received, is valid, and we have valid TSS parameters initialized,
        /// the block will pass verification successfully. Uses Live RB.
        @Test
        @DisplayName("Successful WRAPS Verification - Live RB")
        void testSuccessfulWRAPSVerificationLiveRB() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder builder = harnessChainBuilder();
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(genesis.block().blockUnparsed(), VerificationNotification::block)
                    .returns(genesis.rootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received, is valid, and we have valid TSS parameters initialized,
        /// the block will pass verification successfully. Uses Backfill.
        @Test
        @DisplayName("Successful WRAPS Verification - Backfill")
        void testSuccessfulWRAPSVerificationBackfill() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed genesis =
                    harnessChainBuilder().genesisWithPublication();
            plugin.handleUnvalidatedBlock(genesis.block().asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(genesis.block().blockUnparsed(), VerificationNotification::block)
                    .returns(genesis.rootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that a valid block handed to verification
        /// with source [BlockSource#CLOUD_STORAGE] is verified successfully and
        /// the resulting notification keeps that source.
        @Test
        @DisplayName("Successful WRAPS Verification - Cloud Storage")
        void testSuccessfulWRAPSVerificationCloudStorage() throws NoSuchAlgorithmException {
            final HarnessChainBuilder.Signed genesis = harnessChainBuilder().genesisWithPublication();
            plugin.handleUnvalidatedBlock(new UnvalidatedBlockNotification(
                    genesis.block().number(), genesis.block().blockUnparsed(), BlockSource.CLOUD_STORAGE));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.CLOUD_STORAGE, VerificationNotification::source)
                    .returns(genesis.block().blockUnparsed(), VerificationNotification::block)
                    .returns(genesis.rootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that an unvalidated block notification
        /// whose source is missing or not allowed on the unvalidated block ring
        /// is rejected without starting verification.
        @ParameterizedTest
        @NullSource
        @EnumSource(
                value = BlockSource.class,
                mode = EnumSource.Mode.EXCLUDE,
                names = {"BACKFILL", "CLOUD_STORAGE"})
        @DisplayName("Unvalidated block notification with unsupported source is rejected")
        void testUnvalidatedNotificationWithUnsupportedSourceRejected(final BlockSource source)
                throws NoSuchAlgorithmException {
            final HarnessChainBuilder.Signed genesis = harnessChainBuilder().genesisWithPublication();
            plugin.handleUnvalidatedBlock(new UnvalidatedBlockNotification(
                    genesis.block().number(), genesis.block().blockUnparsed(), source));
            assertThat(blockMessaging.getSentVerificationNotifications()).isEmpty();
        }

        /// This test aims to assert that an unvalidated block notification
        /// with source [BlockSource#PUBLISHER] is dropped: a valid block is
        /// not verified and a block that fails validation sends no failure
        /// notification.
        @Test
        @DisplayName("Unvalidated block notification with publisher source is dropped")
        void testUnvalidatedNotificationWithPublisherSourceDropped() throws NoSuchAlgorithmException {
            final HarnessChainBuilder.Signed genesis = harnessChainBuilder().genesisWithPublication();
            plugin.handleUnvalidatedBlock(new UnvalidatedBlockNotification(
                    genesis.block().number(), genesis.block().blockUnparsed(), BlockSource.PUBLISHER));
            // the header number does not match, which would otherwise send a failure notification
            // on this thread, so a short wait is enough
            plugin.handleUnvalidatedBlock(new UnvalidatedBlockNotification(
                    genesis.block().number() + 1, genesis.block().blockUnparsed(), BlockSource.PUBLISHER));
            assertThat(blockMessaging.getSentVerificationNotifications(1, Duration.ofMillis(200)))
                    .isEmpty();
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received, is valid, and we have valid TSS parameters initialized,
        /// the block will pass verification successfully. Uses Live RB.
        /// Verifies multiple consecutive blocks.
        @Test
        @DisplayName("Successful consecutive WRAPS Verification - Live RB")
        void testSuccessfulConsecutiveWRAPSVerificationLiveRB() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> chain =
                    signedChain(5);
            plugin.handleBlockItemsReceived(chain.getFirst().block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            for (int i = 1; i < chain.size(); i++) {
                plugin.handleBlockItemsReceived(chain.get(i).block().asBlockItems());
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, chain.size());
            assertThat(notifications).hasSize(chain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed = chain.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(signed.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(signed.block().blockUnparsed(), VerificationNotification::block)
                        .returns(signed.rootHash(), VerificationNotification::blockHash);
            }
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received, is valid, and we have valid TSS parameters initialized,
        /// the block will pass verification successfully. Uses Backfill.
        /// Verifies multiple consecutive blocks.
        @Test
        @DisplayName("Successful consecutive WRAPS Verification - Backfill")
        void testSuccessfulConsecutiveWRAPSVerificationBackfill() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> chain =
                    signedChain(5);
            plugin.handleUnvalidatedBlock(chain.getFirst().block().asUnvalidatedNotification(BlockSource.BACKFILL));
            blockMessaging.getSentVerificationNotifications(1);
            for (int i = 1; i < chain.size(); i++) {
                plugin.handleUnvalidatedBlock(chain.get(i).block().asUnvalidatedNotification(BlockSource.BACKFILL));
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, chain.size());
            assertThat(notifications).hasSize(chain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed = chain.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(signed.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.BACKFILL, VerificationNotification::source)
                        .returns(signed.block().blockUnparsed(), VerificationNotification::block)
                        .returns(signed.rootHash(), VerificationNotification::blockHash);
            }
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received, is valid, and we have valid TSS parameters initialized,
        /// the block will pass verification successfully. Uses Multiple Sources.
        /// Verifies multiple consecutive blocks.
        @Test
        @DisplayName("Successful consecutive WRAPS Verification - Multi Source")
        void testSuccessfulConsecutiveWRAPSVerificationMultiSource() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> chain =
                    signedChain(5);
            final Map<Long, BlockSource> blockSources = new HashMap<>();
            plugin.handleUnvalidatedBlock(chain.getFirst().block().asUnvalidatedNotification(BlockSource.BACKFILL));
            blockSources.put(chain.getFirst().block().number(), BlockSource.BACKFILL);
            blockMessaging.getSentVerificationNotifications(1);
            for (int i = 1; i < chain.size(); i++) {
                final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed = chain.get(i);
                if (signed.block().number() % 2 == 0) {
                    blockSources.put(signed.block().number(), BlockSource.BACKFILL);
                    plugin.handleUnvalidatedBlock(signed.block().asUnvalidatedNotification(BlockSource.BACKFILL));
                } else {
                    blockSources.put(signed.block().number(), BlockSource.PUBLISHER);
                    plugin.handleBlockItemsReceived(signed.block().asBlockItems());
                }
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, chain.size());
            assertThat(notifications).hasSize(chain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed = chain.get(i);
                final ObjectAssert<VerificationNotification> assertion = assertThat(notifications.get(i));
                assertion
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(signed.block().number(), VerificationNotification::blockNumber)
                        .returns(signed.block().blockUnparsed(), VerificationNotification::block)
                        .returns(signed.rootHash(), VerificationNotification::blockHash);
                final BlockSource source = blockSources.get(signed.block().number());
                if (source == BlockSource.PUBLISHER || source == BlockSource.BACKFILL) {
                    assertion.returns(source, VerificationNotification::source);
                } else {
                    fail("unrecognized or unsupported source %s".formatted(source));
                }
            }
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received, has multiple valid proofs, and we have valid TSS parameters initialized,
        /// the block will pass verification successfully.
        @Test
        @DisplayName("Successful WRAPS Verification - Multiple Valid Proofs")
        void testSuccessfulWRAPSVerificationMultipleValidProofs() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed base =
                    harnessChainBuilder().genesisWithPublication();
            // Append a duplicate of the (real, signed) proof so the block carries two valid proofs.
            final TestBlock multiProof =
                    base.block().append(wrapBlockProof(base.block().proofs().getFirst()));
            plugin.handleBlockItemsReceived(multiProof.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(multiProof.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(multiProof.blockUnparsed(), VerificationNotification::block)
                    .returns(base.rootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received but has one valid and one invalid proof, verification
        /// will fail.
        @Test
        @DisplayName("Failed WRAPS Verification - One Valid and One Invalid proof")
        void testFailedWRAPSVerificationOneValidAndOneInvalidProof() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed base =
                    harnessChainBuilder().genesisWithPublication();
            final TestBlock oneValidOneBad = base.block().append(badTssSignedProof());
            plugin.handleBlockItemsReceived(oneValidOneBad.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(FailureInfo.standard(FailureType.BAD_BLOCK_PROOF), VerificationNotification::failureInfo)
                    .returns(oneValidOneBad.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRAPS block is
        /// received but fails verification, failure is expected to be
        /// informational if the block was recently verified.
        @Test
        @DisplayName("Failed WRAPS Verification - Informational Failure")
        void testFailedWRAPSVerificationInformationalFailure() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed valid =
                    harnessChainBuilder().genesisWithPublication();
            plugin.handleBlockItemsReceived(valid.block().asBlockItems());
            final List<VerificationNotification> preCheck = blockMessaging.getSentVerificationNotifications(1);
            assertThat(preCheck).hasSize(1).first().returns(true, VerificationNotification::success);
            preCheck.clear();
            final TestBlock invalid = valid.block().append(badTssSignedProof());
            plugin.handleBlockItemsReceived(invalid.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.informational(FailureType.BAD_BLOCK_PROOF),
                            VerificationNotification::failureInfo)
                    .returns(invalid.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test exercises the VFE extraction path in SessionResultHandler.
        /// Block 0 initializes TSS data; the tampered block 1 passes hashing but
        /// fails TSS signature verification, producing a failure notification.
        @Test
        @DisplayName("Failed WRAPS Verification - tampered block covers VFE extraction path")
        void testTamperedWRAPSBlockTriggersVfePath() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> chain =
                    signedChain(2);
            plugin.handleBlockItemsReceived(chain.get(0).block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1).clear();
            final TestBlock block1 = chain.get(1).block();
            final List<BlockItemUnparsed> tamperedItems =
                    new ArrayList<>(block1.blockUnparsed().blockItems());
            // Drop a non-mandatory item so the recomputed hash differs from the signature's target.
            tamperedItems.remove(1);
            plugin.handleBlockItemsReceived(new BlockItems(tamperedItems, block1.number(), true, true));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(block1.number(), VerificationNotification::blockNumber);
        }

        /// Convenience helper that builds a HarnessChainBuilder with an isolated MetricRegistry
        /// so it doesn't collide with the plugin's already-registered verification metrics.
        /// The generated block 0's LedgerIdPublication self-provisions this plugin's own TSS state.
        private org.hiero.block.node.block.verification.harness.HarnessChainBuilder harnessChainBuilder() {
            return org.hiero.block.node.block.verification.harness.HarnessChainBuilder.create(TssBlockSigner.create());
        }

        /// Emits a length-N signed chain starting at block 0. Block 0 carries the LedgerIdPublication
        /// so the plugin under test self-provisions its TSS state.
        private List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> signedChain(
                final int length) throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder builder = harnessChainBuilder();
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> chain =
                    new ArrayList<>(length);
            chain.add(builder.genesisWithPublication());
            for (long n = 1; n < length; n++) {
                chain.add(builder.next(n));
            }
            return chain;
        }
    }

    /// Tests for seeding application state in [VerificationServicePlugin#start()]
    @Nested
    @DisplayName("Application State Seeding Tests")
    class ApplicationStateSeedingTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        ApplicationStateSeedingTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
        }

        /// This test aims to assert that TSS data already held by the application state facility when
        /// the plugin starts is used for verification, without waiting for a TssDataNotification. The
        /// TSS data is installed between init() and start() without sending a notification, and the
        /// block carries no LedgerIdPublication, so the start() seed is its only source of TSS data.
        @Test
        @DisplayName("TSS data held by the facility at start() is used for verification")
        void testTssDataSeededOnStart() throws NoSuchAlgorithmException {
            final TssBlockSigner signer = TssBlockSigner.create();
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed block0 =
                    org.hiero.block.node.block.verification.harness.HarnessChainBuilder.create(signer)
                            .next(0L);
            doInit(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility(), null, null, Map.of());
            // Simulate BlockNodeApp loading tss-bootstrap-roster.json: the facility holds the data, but no
            // notification is sent
            currentTssData = signer.verificationMaterial().tssData();
            doStart();
            plugin.handleBlockItemsReceived(block0.block().asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block0.block().number(), VerificationNotification::blockNumber)
                    .returns(block0.rootHash(), VerificationNotification::blockHash);
        }
    }

    /// Tests for State Proof verification
    @Nested
    @DisplayName("StateProof Verification Tests")
    class StateProofVerificationTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        StateProofVerificationTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        @Test
        @DisplayName("Successful StateProof Verification - Live RB")
        void testSuccessfulStateProofVerificationLiveRB() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1).clear();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed block1 =
                    builder.next(1L);
            plugin.handleBlockItemsReceived(block1.block().asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block1.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(block1.block().blockUnparsed(), VerificationNotification::block)
                    .returns(block1.rootHash(), VerificationNotification::blockHash);
        }

        @Test
        @DisplayName("Successful StateProof Verification - Backfill")
        void testSuccessfulStateProofVerificationBackfill() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleUnvalidatedBlock(genesis.block().asUnvalidatedNotification(BlockSource.BACKFILL));
            blockMessaging.getSentVerificationNotifications(1).clear();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed block1 =
                    builder.next(1L);
            plugin.handleUnvalidatedBlock(block1.block().asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block1.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(block1.block().blockUnparsed(), VerificationNotification::block)
                    .returns(block1.rootHash(), VerificationNotification::blockHash);
        }

        @Test
        @DisplayName("Successful consecutive StateProof Verification - Live RB")
        void testSuccessfulConsecutiveStateProofVerificationLiveRB() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed> chain =
                    signedStateProofChain(5);
            plugin.handleBlockItemsReceived(chain.getFirst().block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            for (int i = 1; i < chain.size(); i++) {
                plugin.handleBlockItemsReceived(chain.get(i).block().asBlockItems());
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, chain.size());
            assertThat(notifications).hasSize(chain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed s = chain.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(s.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(s.block().blockUnparsed(), VerificationNotification::block)
                        .returns(s.rootHash(), VerificationNotification::blockHash);
            }
        }

        @Test
        @DisplayName("Successful consecutive StateProof Verification - Backfill")
        void testSuccessfulConsecutiveStateProofVerificationBackfill() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed> chain =
                    signedStateProofChain(5);
            plugin.handleUnvalidatedBlock(chain.getFirst().block().asUnvalidatedNotification(BlockSource.BACKFILL));
            blockMessaging.getSentVerificationNotifications(1);
            for (int i = 1; i < chain.size(); i++) {
                plugin.handleUnvalidatedBlock(chain.get(i).block().asUnvalidatedNotification(BlockSource.BACKFILL));
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, chain.size());
            assertThat(notifications).hasSize(chain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed s = chain.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(s.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.BACKFILL, VerificationNotification::source)
                        .returns(s.block().blockUnparsed(), VerificationNotification::block)
                        .returns(s.rootHash(), VerificationNotification::blockHash);
            }
        }

        @Test
        @DisplayName("Successful consecutive StateProof Verification - Multi Source")
        void testSuccessfulConsecutiveStateProofVerificationMultiSource() throws NoSuchAlgorithmException {
            final List<org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed> chain =
                    signedStateProofChain(5);
            final Map<Long, BlockSource> blockSources = new HashMap<>();
            plugin.handleUnvalidatedBlock(chain.getFirst().block().asUnvalidatedNotification(BlockSource.BACKFILL));
            blockSources.put(chain.getFirst().block().number(), BlockSource.BACKFILL);
            blockMessaging.getSentVerificationNotifications(1);
            for (int i = 1; i < chain.size(); i++) {
                final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed s = chain.get(i);
                if (s.block().number() % 2 == 0) {
                    blockSources.put(s.block().number(), BlockSource.BACKFILL);
                    plugin.handleUnvalidatedBlock(s.block().asUnvalidatedNotification(BlockSource.BACKFILL));
                } else {
                    blockSources.put(s.block().number(), BlockSource.PUBLISHER);
                    plugin.handleBlockItemsReceived(s.block().asBlockItems());
                }
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, chain.size());
            assertThat(notifications).hasSize(chain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed s = chain.get(i);
                final ObjectAssert<VerificationNotification> assertion = assertThat(notifications.get(i));
                assertion
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(s.block().number(), VerificationNotification::blockNumber)
                        .returns(s.block().blockUnparsed(), VerificationNotification::block)
                        .returns(s.rootHash(), VerificationNotification::blockHash);
                final BlockSource source = blockSources.get(s.block().number());
                if (source == BlockSource.PUBLISHER || source == BlockSource.BACKFILL) {
                    assertion.returns(source, VerificationNotification::source);
                } else {
                    fail("unrecognized or unsupported source %s".formatted(source));
                }
            }
        }

        @Test
        @DisplayName("Successful StateProof Verification - Multiple Valid Proofs")
        void testSuccessfulStateProofVerificationMultipleValidProofs() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1).clear();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed base = builder.next(1L);
            // Append a duplicate of the (real, signed) proof so the block carries two valid proofs.
            final TestBlock multiProof =
                    base.block().append(wrapBlockProof(base.block().proofs().getFirst()));
            plugin.handleBlockItemsReceived(multiProof.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(multiProof.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(multiProof.blockUnparsed(), VerificationNotification::block)
                    .returns(base.rootHash(), VerificationNotification::blockHash);
        }

        @Test
        @DisplayName("Failed StateProof Verification - One Valid and One Invalid Proof")
        void testFailedStateProofVerificationOneValidAndOneInvalidProof() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1).clear();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed base = builder.next(1L);
            final TestBlock bad = base.block().append(badStateProof());
            plugin.handleBlockItemsReceived(bad.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(FailureInfo.standard(FailureType.BAD_BLOCK_PROOF), VerificationNotification::failureInfo)
                    .returns(bad.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        @Test
        @DisplayName("Failed StateProof Verification - Informational Failure")
        void testFailedStateProofVerificationInformationalFailure() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1).clear();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed valid =
                    builder.next(1L);
            plugin.handleBlockItemsReceived(valid.block().asBlockItems());
            final List<VerificationNotification> preCheck = blockMessaging.getSentVerificationNotifications(1);
            assertThat(preCheck).hasSize(1).first().returns(true, VerificationNotification::success);
            preCheck.clear();
            final TestBlock invalid = valid.block().append(badStateProof());
            plugin.handleBlockItemsReceived(invalid.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.informational(FailureType.BAD_BLOCK_PROOF),
                            VerificationNotification::failureInfo)
                    .returns(invalid.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        @Test
        @DisplayName("Failed StateProof Verification - tampered block covers VFE extraction path")
        void testTamperedStateProofBlockTriggersVfePath() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed genesis =
                    builder.genesisWithPublication();
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1).clear();
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed block1 =
                    builder.next(1L);
            final List<BlockItemUnparsed> tamperedItems =
                    new ArrayList<>(block1.block().blockUnparsed().blockItems());
            tamperedItems.remove(1);
            plugin.handleBlockItemsReceived(
                    new BlockItems(tamperedItems, block1.block().number(), true, true));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(block1.block().number(), VerificationNotification::blockNumber);
        }

        /// Helper: harness with isolated MetricRegistry, safe under PluginTestBase.
        private org.hiero.block.node.block.verification.harness.StateProofChainBuilder spBuilder()
                throws NoSuchAlgorithmException {
            return org.hiero.block.node.block.verification.harness.StateProofChainBuilder.create(
                    TssBlockSigner.create());
        }

        /// Emits an N-block signed state-proof chain; block 0 self-provisions the plugin's TSS state.
        private List<org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed>
                signedStateProofChain(final int length) throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.StateProofChainBuilder builder = spBuilder();
            final List<org.hiero.block.node.block.verification.harness.StateProofChainBuilder.Signed> chain =
                    new ArrayList<>(length);
            chain.add(builder.genesisWithPublication());
            for (long n = 1; n < length; n++) {
                chain.add(builder.next(n));
            }
            return chain;
        }
    }

    /// Tests for WRB verification
    @Nested
    @DisplayName("WRB Verification Tests")
    class WRBVerificationTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        WRBVerificationTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received, is valid, and we have a valid RSA roster initialized,
        /// the block will pass verification successfully. Uses Live RB.
        @Test
        @DisplayName("Successful WRB Verification - Live RB")
        void testSuccessfulWRBVerificationLiveRB() throws IOException, ParseException {
            final ResourceTestWRBBlock block0 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_0);
            // First, we update the node address book
            updateAddressBook(block0.nodeAddressBook());
            // Then, we push the block to the live items RB
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(block0.blockUnparsed(), VerificationNotification::block)
                    .returns(block0.blockRootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that a real wrapped record block of a legacy
        /// record file format version (v2 block 0 from 2019 and v5 block 26591040 from 2022),
        /// carrying its original RSA signatures, passes full plugin verification when the era
        /// address book is loaded: the hashing stage reconstructs the legacy binary format to
        /// compute the version-appropriate signed payload and the RSA proof verifier validates
        /// the real signatures against the era keys.
        @ParameterizedTest(name = "{0}")
        @EnumSource(
                value = WRB.class,
                names = {"V2_BLOCK_0", "V5_BLOCK_26591040"})
        @DisplayName("Successful WRB Verification - real V2/V5 blocks")
        @Disabled("Disabled until v2/v5 blocks after sha256 migration are available")
        // @todo(3800) re-enable when test v2/v5 blocks after sha256 migration are available
        void testSuccessfulWRBVerificationRealLegacyVersions(final WRB fixture) throws IOException, ParseException {
            final ResourceTestWRBBlock block = ResourceTestBlockBuilder.load(fixture);
            // First, we update the node address book with the era keys
            updateAddressBook(block.nodeAddressBook());
            // Then, we push the block to the live items RB
            plugin.handleBlockItemsReceived(block.asBlockItems());
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(block.blockUnparsed(), VerificationNotification::block)
                    .returns(block.blockRootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received, is valid, and we have a valid RSA roster initialized,
        /// the block will pass verification successfully. Uses Backfill.
        @Test
        @DisplayName("Successful WRB Verification - Backfill")
        void testSuccessfulWRBVerificationBackfill() throws IOException, ParseException {
            final ResourceTestWRBBlock block0 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_0);
            // First, we update the node address book
            updateAddressBook(block0.nodeAddressBook());
            // Then, we push the block as a backfilled notification
            plugin.handleUnvalidatedBlock(block0.asUnvalidatedNotification(BlockSource.BACKFILL));
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(block0.blockUnparsed(), VerificationNotification::block)
                    .returns(block0.blockRootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received, is valid, and we have a valid RSA roster initialized,
        /// the block will pass verification successfully. This test verifies
        /// multiple consecutive blocks. Uses Live RB.
        @Test
        @DisplayName("Successful consecutive WRB Verification - Live RB")
        void testSuccessfulConsecutiveWRBVerificationLiveRB() throws IOException, ParseException {
            // Because when we have no data at the start and the plugin will accept the first valid
            // block in that case, make sure to first pass verification on block 0 and then the rest so we can
            // see things as expected in order.
            // First, we load multiple consecutive WRB blocks
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            // Then, we push block 0 first.
            final ResourceTestWRBBlock block0 = loadedBlocks.getFirst();
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            // Await for the notification of block 0
            blockMessaging.getSentVerificationNotifications(1);
            // Then, we push the rest of the blocks
            for (final ResourceTestWRBBlock block : loadedBlocks.subList(1, loadedBlocks.size())) {
                // First, we update the node address book
                updateAddressBook(block.nodeAddressBook());
                // Then, we push them to the live items RB in order
                plugin.handleBlockItemsReceived(block.asBlockItems());
            }
            // Finally, await responses and assert success, we expect success in order
            final List<VerificationNotification> notifications =
                    blockMessaging.getSentVerificationNotifications(loadedBlocks.size());
            assertThat(notifications).hasSize(loadedBlocks.size());
            for (int i = 0; i < notifications.size(); i++) {
                final VerificationNotification notification = notifications.get(i);
                final ResourceTestWRBBlock block = loadedBlocks.get(i);
                assertThat(notification)
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(block.number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(block.blockUnparsed(), VerificationNotification::block)
                        .returns(block.blockRootHash(), VerificationNotification::blockHash);
            }
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received, is valid, and we have a valid RSA roster initialized,
        /// the block will pass verification successfully. This test verifies
        /// multiple consecutive blocks. Uses Backfill.
        @Test
        @DisplayName("Successful consecutive WRB Verification - Backfill")
        void testSuccessfulConsecutiveWRBVerificationBackfill() throws IOException, ParseException {
            // Because when we have no data at the start and the plugin will accept the first valid
            // block in that case, make sure to first pass verification on block 0 and then the rest so we can
            // see things as expected in order.
            // First, we load multiple consecutive WRB blocks
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            // Then, we push block 0 first.
            final ResourceTestWRBBlock block0 = loadedBlocks.getFirst();
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleUnvalidatedBlock(block0.asUnvalidatedNotification(BlockSource.BACKFILL));
            // Await for the notification of block 0
            blockMessaging.getSentVerificationNotifications(1);
            // Then, we push the rest of the blocks
            for (final ResourceTestWRBBlock block : loadedBlocks.subList(1, loadedBlocks.size())) {
                // First, we update the node address book
                updateAddressBook(block.nodeAddressBook());
                // Then, we push them as backfilled notifications in order
                plugin.handleUnvalidatedBlock(block.asUnvalidatedNotification(BlockSource.BACKFILL));
            }
            // Finally, await responses and assert success, we expect success in order
            final List<VerificationNotification> notifications =
                    blockMessaging.getSentVerificationNotifications(loadedBlocks.size());
            assertThat(notifications).hasSize(loadedBlocks.size());
            for (int i = 0; i < notifications.size(); i++) {
                final VerificationNotification notification = notifications.get(i);
                final ResourceTestWRBBlock block = loadedBlocks.get(i);
                assertThat(notification)
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(block.number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.BACKFILL, VerificationNotification::source)
                        .returns(block.blockUnparsed(), VerificationNotification::block)
                        .returns(block.blockRootHash(), VerificationNotification::blockHash);
            }
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received, is valid, and we have a valid RSA roster initialized,
        /// the block will pass verification successfully. This test verifies
        /// multiple consecutive blocks. Uses multiple sources.
        @Test
        @DisplayName("Successful consecutive WRB Verification - Multi Source")
        void testSuccessfulConsecutiveWRBVerificationMultiSource() throws IOException, ParseException {
            // Because when we have no data at the start and the plugin will accept the first valid
            // block in that case, make sure to first pass verification on block 0 and then the rest so we can
            // see things as expected in order.
            // First, we load multiple consecutive WRB blocks
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            // Then, we push block 0 first.
            final ResourceTestWRBBlock block0 = loadedBlocks.getFirst();
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleUnvalidatedBlock(block0.asUnvalidatedNotification(BlockSource.BACKFILL));
            // Await for the notification of block 0
            final Map<Long, BlockSource> blockSources = new HashMap<>();
            blockMessaging.getSentVerificationNotifications(1);
            blockSources.put(block0.number(), BlockSource.BACKFILL);
            // Then, we push the rest of the blocks
            for (final ResourceTestWRBBlock block : loadedBlocks.subList(1, loadedBlocks.size())) {
                // First, we update the node address book
                updateAddressBook(block.nodeAddressBook());
                // Then, we push them to the live items RB or as backfilled notifications in order
                if (block.number() % 2 == 0) {
                    blockSources.put(block.number(), BlockSource.BACKFILL);
                    plugin.handleUnvalidatedBlock(block.asUnvalidatedNotification(BlockSource.BACKFILL));
                } else {
                    blockSources.put(block.number(), BlockSource.PUBLISHER);
                    final BlockItems blockItems = block.asBlockItems();
                    plugin.handleBlockItemsReceived(blockItems);
                }
            }
            // Finally, await responses and assert success, we expect success in order
            final List<VerificationNotification> notifications =
                    blockMessaging.getSentVerificationNotifications(loadedBlocks.size());
            assertThat(notifications).hasSize(loadedBlocks.size());
            for (int i = 0; i < notifications.size(); i++) {
                final VerificationNotification notification = notifications.get(i);
                final ResourceTestWRBBlock block = loadedBlocks.get(i);
                final ObjectAssert<VerificationNotification> assertion = assertThat(notification);
                assertion
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(block.number(), VerificationNotification::blockNumber)
                        .returns(block.blockUnparsed(), VerificationNotification::block)
                        .returns(block.blockRootHash(), VerificationNotification::blockHash);
                if (blockSources.get(block.number()) == BlockSource.PUBLISHER) {
                    assertion.returns(BlockSource.PUBLISHER, VerificationNotification::source);
                } else if (blockSources.get(block.number()) == BlockSource.BACKFILL) {
                    assertion.returns(BlockSource.BACKFILL, VerificationNotification::source);
                } else {
                    fail("unrecognized or unsupported source %s".formatted(blockSources.get(block.number())));
                }
            }
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received, has multiple valid proofs, and we have a valid RSA roster initialized,
        /// the block will pass verification successfully.
        @Test
        @DisplayName("Successful WRB Verification - Multiple Valid Proofs")
        void testSuccessfulWRBVerificationMultipleValidProofs() throws IOException, ParseException {
            final ResourceTestWRBBlock base = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_0);
            final ResourceTestWRBBlock block0 =
                    appendProof(base, wrapBlockProof(base.proofs().getFirst()));
            // First, we update the node address book
            updateAddressBook(block0.nodeAddressBook());
            // Then, we push the block to the live items RB
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(block0.blockUnparsed(), VerificationNotification::block)
                    .returns(block0.blockRootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received and has one valid and one invalid proof, verification will fail.
        @Test
        @DisplayName("Failed WRB Verification - One Valid and One Invalid Proof")
        void testFailedWRBVerificationOneValidAndOneInvalidProof() throws IOException, ParseException {
            final ResourceTestWRBBlock block0 =
                    appendProof(ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_0), badSignedRecordFileProof());
            // First, we update the node address book
            updateAddressBook(block0.nodeAddressBook());
            // Then, we push the block to the live items RB
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(FailureInfo.standard(FailureType.BAD_BLOCK_PROOF), VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that when the next in line WRB block is
        /// received but verification fails, the failure is expected to be informational
        /// if the block was recently verified.
        @Test
        @DisplayName("Failed WRB Verification - Informational Failure")
        void testFailedWRBVerificationInformationalFailure() throws IOException, ParseException {
            final ResourceTestWRBBlock block0Valid = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_0);
            // First, we update the node address book
            updateAddressBook(block0Valid.nodeAddressBook());
            plugin.handleBlockItemsReceived(block0Valid.asBlockItems());
            // Assert success
            final List<VerificationNotification> preCheck = blockMessaging.getSentVerificationNotifications(1);
            assertThat(preCheck).hasSize(1).first().returns(true, VerificationNotification::success);
            // Clear the notifications so we can assert below
            preCheck.clear();
            final ResourceTestWRBBlock block0BadProof = appendProof(block0Valid, badSignedRecordFileProof());
            // Then, we push the block to the live items RB
            plugin.handleBlockItemsReceived(block0BadProof.asBlockItems());
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.informational(FailureType.BAD_BLOCK_PROOF),
                            VerificationNotification::failureInfo)
                    .returns(block0BadProof.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test exercises the VFE extraction path in SessionResultHandler.
        /// Block that was tampered with will fail StateProof Verification.
        @Test
        @DisplayName("Failed WRB Verification - tampered block covers VFE extraction path")
        void testTamperedWRBBlockTriggersVfePath() throws IOException, ParseException {
            final ResourceTestWRBBlock block1 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_1);
            updateAddressBook(block1.nodeAddressBook());
            final List<BlockItemUnparsed> tamperedItems =
                    new ArrayList<>(block1.blockUnparsed().blockItems());
            tamperedItems.remove(1); // remove a non-mandatory item to change the block hash
            plugin.handleBlockItemsReceived(new BlockItems(tamperedItems, block1.number(), true, true));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            // Assert, for this test we only care about receiving a failure, regardless of type
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(block1.number(), VerificationNotification::blockNumber);
        }
    }

    /// Tests running the real captured block fixtures through the plugin, one fixture family per
    /// case: wrapped record blocks from the four node Solo network, state proof blocks and WRAPS
    /// TSS blocks captured from consensus nodes. The harness based tests above cover the plugin
    /// behaviour in depth with generated blocks; this class keeps the plugin honest against
    /// genuine consensus node output, so a drift between the harness and the real block format,
    /// or a fixture that no longer matches the current hashing rules, is caught here.
    @Nested
    @DisplayName("Real Blocks Tests")
    class RealBlocksTests extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        RealBlocksTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to assert that a chain of real captured blocks, pushed consecutively
        /// to the live items RB starting from block 0, passes verification in full: every block
        /// is reported as a success, in order, with the block root hash recorded for the fixture.
        /// For wrapped record blocks the network address book is loaded first so the RSA
        /// signatures can be checked; TSS blocks need no setup because the genesis block
        /// publishes the ledger id in band. Only chains whose proofs the current TSS library can
        /// verify take part: the TSS captures made with an earlier TSS library are covered by the
        /// hashing tests until they are re-captured.
        @ParameterizedTest(name = "{0}")
        @MethodSource(
                "org.hiero.block.node.app.fixtures.blocks.ResourceTestBlockBuilder#realBlockChainsWithVerifiableProofs")
        @DisplayName("Successful consecutive verification of real blocks - Live RB")
        void testSuccessfulConsecutiveRealBlocksVerificationLiveRB(
                final String family, final List<? extends ResourceTestBlock> blocks) {
            // Because when we have no data at the start the plugin accepts the first valid block,
            // push block 0 alone and await its notification, then the rest in order.
            final ResourceTestBlock block0 = blocks.getFirst();
            prepareFor(block0);
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            for (final ResourceTestBlock block : blocks.subList(1, blocks.size())) {
                prepareFor(block);
                plugin.handleBlockItemsReceived(block.asBlockItems());
            }
            final List<VerificationNotification> notifications =
                    blockMessaging.getSentVerificationNotifications(blocks.size());
            assertThat(notifications).hasSize(blocks.size());
            for (int i = 0; i < notifications.size(); i++) {
                final ResourceTestBlock block = blocks.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(block.number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(block.blockUnparsed(), VerificationNotification::block)
                        .returns(block.blockRootHash(), VerificationNotification::blockHash);
            }
        }

        /// Wrapped record blocks are verified against the RSA keys of the network address book,
        /// which the plugin learns from the application state. TSS proof blocks carry everything
        /// they need in band, so there is nothing to prepare for them.
        private void prepareFor(final ResourceTestBlock block) {
            if (block instanceof ResourceTestWRBBlock wrbBlock) {
                updateAddressBook(wrbBlock.nodeAddressBook());
            }
        }
    }

    @Nested
    @DisplayName("Active Sessions Buffer Tests")
    class ActiveSessionsBufferTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        ActiveSessionsBufferTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            final Map<String, String> configOverrides =
                    Map.ofEntries(Map.entry("verification.activeSessionsBufferSize", "13"));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility(), configOverrides);
        }

        /// This test aims to assert that when, after block 0 is verified, complete publisher blocks fill the
        /// buffer of thirteen above the missing block 1, the highest stuck session is evicted to make room for
        /// the next one and reports a standard CANCELLED failure from the publisher. The fixtures hold six
        /// consecutive blocks, so the buffer is filled with copies of blocks 2 to 5, each a session of its own,
        /// and every session waits for block 1, which never arrives. A fifth copy of block 5 then starts and
        /// finds the buffer full, so the newest earlier copy of block 5, the highest held stuck session, is
        /// evicted before the fifth copy is added. The outcome does not depend on timing.
        @Test
        @DisplayName("Active Sessions Buffer - evicts the highest stuck high priority session when the buffer is full")
        void testEvictsTheHighestStuckHighPrioritySessionWhenTheBufferIsFull() throws IOException, ParseException {
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            final ResourceTestWRBBlock block0 = loadedBlocks.get(0);
            final ResourceTestWRBBlock block5 = loadedBlocks.get(5);
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            publishCopies(loadedBlocks.get(2), 3);
            publishCopies(loadedBlocks.get(3), 3);
            publishCopies(loadedBlocks.get(4), 3);
            publishCopies(block5, 5);
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(2);
            assertThat(notifications)
                    .hasSize(2)
                    .last()
                    .returns(false, VerificationNotification::success)
                    .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo)
                    .returns(block5.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that a high priority session that has only received its header is never
        /// evicted, even when it holds the highest block: after block 0 is verified, the active publisher
        /// session for block 5 and backfilled copies of blocks 2, 3 and 4 fill the buffer of thirteen, all
        /// waiting above the missing block 1, so all are stuck. When a fifth backfilled copy of block 4 is
        /// admitted to the full buffer, the highest stuck session other than the active one, the newest held
        /// copy of block 4, is evicted to make room and reports CANCELLED with source BACKFILL, while the
        /// incomplete high priority session for block 5 stays.
        @Test
        @DisplayName(
                "Active Sessions Buffer - keeps the high priority session still receiving items and evicts a backfilled copy")
        void testProtectsTheHighPrioritySessionStillReceivingItemsAndEvictsABackfilledCopy()
                throws IOException, ParseException {
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            final ResourceTestWRBBlock block0 = loadedBlocks.get(0);
            final ResourceTestWRBBlock block4 = loadedBlocks.get(4);
            final ResourceTestWRBBlock block5 = loadedBlocks.get(5);
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            final BlockItems headerOnly =
                    new BlockItems(List.of(block5.getHeaderUnparsed()), block5.number(), true, false);
            plugin.handleBlockItemsReceived(headerOnly);
            backfillCopies(loadedBlocks.get(2), 4);
            backfillCopies(loadedBlocks.get(3), 4);
            backfillCopies(block4, 5);
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(2);
            assertThat(notifications)
                    .hasSize(2)
                    .last()
                    .returns(false, VerificationNotification::success)
                    .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo)
                    .returns(block4.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that a high priority session stuck above a missing block is evicted
        /// rather than the backfilled blocks below it, and that the backfilled run then verifies: after block 0
        /// is verified, the complete high priority session for block 5 and twelve backfilled copies of block 2
        /// fill the buffer of thirteen, waiting for block 1. When the backfilled block 1 is admitted to the
        /// full buffer, every held session still waits for it, and block 5, the highest, is evicted to make
        /// room and reports CANCELLED with source PUBLISHER. Block 1 then forms a run 1, 2 with block 0, and
        /// block 1 and every copy of block 2 verify, block 1 first.
        @Test
        @DisplayName(
                "Active Sessions Buffer - evicts a far-ahead high priority session stuck above a missing block, keeping the backfilled run below it")
        void testEvictsAFarAheadHighPrioritySessionAndKeepsTheBackfilledRunBelowIt()
                throws IOException, ParseException {
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            final ResourceTestWRBBlock block0 = loadedBlocks.get(0);
            final ResourceTestWRBBlock block1 = loadedBlocks.get(1);
            final ResourceTestWRBBlock block2 = loadedBlocks.get(2);
            final ResourceTestWRBBlock block5 = loadedBlocks.get(5);
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            plugin.handleBlockItemsReceived(block5.asBlockItems());
            backfillCopies(block2, 12);
            plugin.handleUnvalidatedBlock(block1.asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(15);
            assertThat(notifications).hasSize(15);
            assertThat(notifications)
                    .filteredOn("success", false)
                    .hasSize(1)
                    .first()
                    .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo)
                    .returns(block5.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
            assertThat(notifications)
                    .filteredOn(VerificationNotification::success)
                    .extracting(VerificationNotification::blockNumber)
                    .hasSize(14)
                    .startsWith(block0.number(), block1.number())
                    .containsOnly(block0.number(), block1.number(), block2.number());
            assertThat(notifications.getLast())
                    .returns(true, VerificationNotification::success)
                    .returns(block2.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(block2.blockUnparsed(), VerificationNotification::block)
                    .returns(block2.blockRootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that backfilled blocks delivered in descending order are handled correctly.
        /// After block 0 is verified, backfilled copies of blocks 5, 4, 3 and 2, in that order, fill the buffer
        /// of thirteen above the missing block 1, so every session is stuck, and the fourth copy of block 2
        /// finds the buffer full and evicts the newest copy of block 5, the highest. The admission of the
        /// backfilled block 1 finds it full again, with every held session still waiting for block 1, and
        /// evicts the newest remaining copy of block 5. Both evictions report CANCELLED with source BACKFILL.
        /// Block 1 then completes the run 1 to 5 with block 0, and block 1 and every kept copy verify, block 1
        /// first. Each admission runs its eviction pass before its items are offered, so the outcome does not
        /// depend on timing.
        @Test
        @DisplayName(
                "Active Sessions Buffer - descending backfilled delivery keeps the lowest blocks and verifies them")
        void testDescendingBackfilledDeliveryKeepsTheLowestBlocksAndVerifiesThem() throws IOException, ParseException {
            final List<ResourceTestWRBBlock> loadedBlocks = ResourceTestBlockBuilder.loadMultiple(consecutiveWRBBlocks);
            final ResourceTestWRBBlock block0 = loadedBlocks.get(0);
            final ResourceTestWRBBlock block1 = loadedBlocks.get(1);
            final ResourceTestWRBBlock block5 = loadedBlocks.get(5);
            updateAddressBook(block0.nodeAddressBook());
            plugin.handleBlockItemsReceived(block0.asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            backfillCopies(block5, 4);
            backfillCopies(loadedBlocks.get(4), 3);
            backfillCopies(loadedBlocks.get(3), 3);
            backfillCopies(loadedBlocks.get(2), 4);
            plugin.handleUnvalidatedBlock(block1.asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(16);
            assertThat(notifications).hasSize(16);
            assertThat(notifications).filteredOn("success", false).hasSize(2).allSatisfy(notification -> assertThat(
                            notification)
                    .returns(FailureInfo.standard(FailureType.CANCELLED), VerificationNotification::failureInfo)
                    .returns(block5.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source));
            assertThat(notifications)
                    .filteredOn(VerificationNotification::success)
                    .extracting(VerificationNotification::blockNumber)
                    .startsWith(block0.number(), block1.number())
                    .containsExactlyInAnyOrder(0L, 1L, 2L, 2L, 2L, 2L, 3L, 3L, 3L, 4L, 4L, 4L, 5L, 5L);
        }

        /// Supply the given number of copies of a complete block, one after the other, as
        /// publisher batches.
        private void publishCopies(final ResourceTestWRBBlock block, final int copies) {
            for (int copy = 0; copy < copies; copy++) {
                plugin.handleBlockItemsReceived(block.asBlockItems());
            }
        }

        /// Supply the given number of copies of a block, one after the other, as backfilled
        /// notifications.
        private void backfillCopies(final ResourceTestWRBBlock block, final int copies) {
            for (int copy = 0; copy < copies; copy++) {
                plugin.handleUnvalidatedBlock(block.asUnvalidatedNotification(BlockSource.BACKFILL));
            }
        }
    }

    @Nested
    @DisplayName("First Ordered Block Tests")
    class FirstOrderedBlock
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        FirstOrderedBlock() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            final Map<String, String> configOverrides = Map.ofEntries(Map.entry("verification.firstOrderedBlock", "2"));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility(), configOverrides);
        }

        /// This test aims to assert that when we receive a block that is below the first ordered block
        /// config, it will pass verification and report success immediately. The source and type of proof are
        /// irrelevant for this test.
        @Test
        @DisplayName("First Ordered Block - Success for All Below Configured")
        void testSuccessBelowConfigured() throws IOException, ParseException {
            final ResourceTestWRBBlock block1 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_1);
            // First, we update the node address book
            updateAddressBook(block1.nodeAddressBook());
            // Then, we push the block to the live items RB
            plugin.handleBlockItemsReceived(block1.asBlockItems());
            // Finally, await a single response and assert success
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(block1.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(block1.blockUnparsed(), VerificationNotification::block)
                    .returns(block1.blockRootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when we receive a block that is above or equal the first ordered block
        /// config, it will pass verification and await order. The source and type of proof are
        /// irrelevant for this test.
        @RepeatedTest(100)
        @DisplayName("First Ordered Block - Awaits if Above or Equal to Configured")
        void testAwaitsIfAboveConfigured() throws IOException, ParseException {
            // Send block 2, which is the first ordered block
            final ResourceTestWRBBlock block2 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_2);
            updateAddressBook(block2.nodeAddressBook());
            plugin.handleBlockItemsReceived(block2.asBlockItems());
            // Now send block 1, which is below the first ordered block and will report success immediately.
            // This will also make the plugin to expect block 2 as the next in line.
            final ResourceTestWRBBlock block1 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_1);
            final List<ResourceTestWRBBlock> loadedBlocks = List.of(block1, block2);
            updateAddressBook(block1.nodeAddressBook());
            plugin.handleBlockItemsReceived(block1.asBlockItems());
            // Finally, await two responses and assert success, the success can come in any order as at switchover
            // sessions race if they are close to or at the ordering stage.
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(2);
            assertThat(notifications).hasSize(loadedBlocks.size());
            for (int i = 0; i < notifications.size(); i++) {
                final VerificationNotification notification = notifications.get(i);
                final ResourceTestWRBBlock block = loadedBlocks.get(i);
                assertThat(notification)
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .satisfiesAnyOf(
                                n -> assertThat(block1.blockUnparsed().equals(n.block())),
                                n -> assertThat(block2.blockUnparsed().equals(n.block())))
                        .satisfiesAnyOf(
                                n -> assertThat(block1.blockRootHash().equals(n.blockHash())),
                                n -> assertThat(block2.blockRootHash().equals(n.blockHash())));
            }
            // Now if we stream blocks after we have crossed the first ordered block, we expect everything to be in
            // order
            notifications.clear();
            final ResourceTestWRBBlock block3 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_3);
            final ResourceTestWRBBlock block4 = ResourceTestBlockBuilder.load(WRB.SOLO_4N_BLOCK_3);
            final List<ResourceTestWRBBlock> nextLoadedBlocks = List.of(block3, block4);
            for (final ResourceTestWRBBlock block : nextLoadedBlocks.reversed()) {
                updateAddressBook(block.nodeAddressBook());
                plugin.handleBlockItemsReceived(block.asBlockItems());
            }
            final List<VerificationNotification> notificationsUpdated =
                    blockMessaging.getSentVerificationNotifications(nextLoadedBlocks.size());
            assertThat(notificationsUpdated).hasSize(nextLoadedBlocks.size());
            for (int i = 0; i < notificationsUpdated.size(); i++) {
                final VerificationNotification notification = notificationsUpdated.get(i);
                final ResourceTestWRBBlock block = nextLoadedBlocks.get(i);
                assertThat(notification)
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(block.number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(block.blockUnparsed(), VerificationNotification::block)
                        .returns(block.blockRootHash(), VerificationNotification::blockHash);
            }
        }
    }

    @Nested
    @DisplayName("Invalid Start of Block Tests")
    class InvalidStartOfBlockTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        InvalidStartOfBlockTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to verify that when we receive a new start of block, denoted by
        /// [BlockItems#isStartOfNewBlock()] but we have no header as the first item, the block
        /// is immediately rejected. The type of the block used for this test is irrelevant.
        @Test
        @DisplayName("Invalid Start of Block Live RB - no header present")
        void testNoHeaderForNewBlockLiveRB() {
            final TestBlock block0 = TestBlockBuilder.generateBlockWithNumber(0);
            final List<BlockItemUnparsed> block1NoHeader = block0.asBlockItemUnparsedFiltered(i -> !i.hasBlockHeader());
            plugin.handleBlockItemsReceived(new BlockItems(block1NoHeader, block0.number(), true, true));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.MISSING_MANDATORY_ITEM),
                            VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to verify that when we receive a new start of block, denoted by
        /// [BlockItems#isStartOfNewBlock()], but the actual header's block number does not match with
        /// [BlockItems#blockNumber()] we will receive a failure.
        /// The type of the block used for this test is irrelevant.
        @Test
        @DisplayName("Invalid Start of Block Live RB - header block number mismatch with BlockItems")
        void testHeaderBlockNumberMismatchLiveRB() {
            final long headerBlockNumber = 0;
            final long reportedBlockNumber = headerBlockNumber + 1;
            final TestBlock block0 = TestBlockBuilder.generateBlockWithNumber(headerBlockNumber);
            plugin.handleBlockItemsReceived(
                    new BlockItems(block0.blockUnparsed().blockItems(), reportedBlockNumber, true, true));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.MISSING_MANDATORY_ITEM),
                            VerificationNotification::failureInfo)
                    .returns(reportedBlockNumber, VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to verify that when we receive a new start of block, denoted by
        /// [BlockItems#isStartOfNewBlock()] but we have no header as the first item, the block
        /// is immediately rejected. The type of the block used for this test is irrelevant.
        @Test
        @DisplayName("Invalid Start of Block Backfill - no header present")
        void testNoHeaderForNewBlockBackfill() {
            final TestBlock block0 = TestBlockBuilder.generateBlockWithNumber(0);
            final List<BlockItemUnparsed> block1NoHeader = block0.asBlockItemUnparsedFiltered(i -> !i.hasBlockHeader());
            plugin.handleUnvalidatedBlock(new UnvalidatedBlockNotification(
                    block0.number(), new BlockUnparsed(block1NoHeader), BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.MISSING_MANDATORY_ITEM),
                            VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to verify that when we receive a new start of block, denoted by
        /// [BlockItems#isStartOfNewBlock()], but the actual header's block number does not match with
        /// [BlockItems#blockNumber()] we will receive a failure.
        /// The type of the block used for this test is irrelevant.
        @Test
        @DisplayName("Invalid Start of Block Backfill - header block number mismatch with BlockItems")
        void testHeaderBlockNumberMismatchBackfill() {
            final long headerBlockNumber = 0;
            final long reportedBlockNumber = headerBlockNumber + 1;
            final TestBlock block0 = TestBlockBuilder.generateBlockWithNumber(headerBlockNumber);
            plugin.handleUnvalidatedBlock(new UnvalidatedBlockNotification(
                    reportedBlockNumber,
                    new BlockUnparsed(block0.blockUnparsed().blockItems()),
                    BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.MISSING_MANDATORY_ITEM),
                            VerificationNotification::failureInfo)
                    .returns(reportedBlockNumber, VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }
    }

    /// Tests for the hash algorithm check the plugin performs on the header of a new block
    /// before a session is started: only blocks declaring SHA2_256 are admitted, and every
    /// admitted block is hashed with SHA-256, never with an algorithm resolved from its header.
    @Nested
    @DisplayName("Header Declared Hash Algorithm Tests")
    class HeaderDeclaredHashAlgorithmTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        HeaderDeclaredHashAlgorithmTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to assert that a block declaring an algorithm other than SHA2_256 is
        /// refused before any session is started, even when the block is valid under the
        /// algorithm it declares: the genesis block of a chain built and signed for SHA2_384,
        /// whose header declares SHA2_384 and whose hashes have the SHA-384 digest size, is
        /// refused over the live path with `UNSUPPORTED_STREAM_FORMAT`, carrying no block and
        /// no hash.
        @Test
        @DisplayName("Block declaring SHA2_384 is refused - Live RB")
        void testDeclaredSha384RefusedLiveRB() throws NoSuchAlgorithmException {
            final HarnessChainBuilder.Signed genesis = HarnessChainBuilder.create(
                            TssBlockSigner.create(), HashAlgorithm.SHA2_384)
                    .genesisWithPublication();
            assertThat(genesis.rootHash().length()).isEqualTo(HashAlgorithm.SHA2_384.hashSize());
            plugin.handleBlockItemsReceived(genesis.block().asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.UNSUPPORTED_STREAM_FORMAT),
                            VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that a backfilled block declaring an algorithm other than
        /// SHA2_256 is refused before any session is started, even when the block is valid under
        /// the algorithm it declares: the genesis block of a chain built and signed for SHA2_384
        /// is refused over the backfill path with `UNSUPPORTED_STREAM_FORMAT`, carrying no block
        /// and no hash.
        @Test
        @DisplayName("Block declaring SHA2_384 is refused - Backfill")
        void testDeclaredSha384RefusedBackfill() throws NoSuchAlgorithmException {
            final HarnessChainBuilder.Signed genesis = HarnessChainBuilder.create(
                            TssBlockSigner.create(), HashAlgorithm.SHA2_384)
                    .genesisWithPublication();
            assertThat(genesis.rootHash().length()).isEqualTo(HashAlgorithm.SHA2_384.hashSize());
            plugin.handleUnvalidatedBlock(genesis.block().asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.UNSUPPORTED_STREAM_FORMAT),
                            VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that a block hashed with SHA-384 whose header declares
        /// SHA2_256 is refused by the hashing stage with `UNSUPPORTED_STREAM_FORMAT`, the same
        /// failure type as a header declaring SHA2_384, and never as an unknown error. This is
        /// the shape of a block from before the move to SHA-256: SHA2_384 was the enumeration
        /// default then, so its header carries no hash algorithm and decodes as SHA2_256, which
        /// passes the header check. The genesis block of a chain built and signed for SHA2_384,
        /// with its header rewritten to declare SHA2_256, carries footer hashes of the SHA-384
        /// digest size, which the hashing stage refuses before computing a root hash, so the
        /// failure notification carries no block and no hash.
        @Test
        @DisplayName("Block declaring SHA2_256 but carrying SHA-384 sized footer hashes is refused - Live RB")
        void testSha384SizedFooterHashesRefusedLiveRB() throws NoSuchAlgorithmException {
            final TestBlock sha384Block = HarnessChainBuilder.create(TssBlockSigner.create(), HashAlgorithm.SHA2_384)
                    .genesisWithPublication()
                    .block();
            final TestBlock declaringSha256 = sha384Block.replace(
                    BlockItemUnparsed::hasBlockHeader, headerDeclaring(sha384Block, BlockHashAlgorithm.SHA2_256));
            plugin.handleBlockItemsReceived(declaringSha256.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.UNSUPPORTED_STREAM_FORMAT),
                            VerificationNotification::failureInfo)
                    .returns(sha384Block.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that the backfill path refuses a block hashed with SHA-384
        /// whose header declares SHA2_256 exactly like the live path: the hashing stage refuses
        /// its footer hashes of the SHA-384 digest size with `UNSUPPORTED_STREAM_FORMAT`, and the
        /// failure notification carries the backfill source, no block and no hash.
        @Test
        @DisplayName("Block declaring SHA2_256 but carrying SHA-384 sized footer hashes is refused - Backfill")
        void testSha384SizedFooterHashesRefusedBackfill() throws NoSuchAlgorithmException {
            final TestBlock sha384Block = HarnessChainBuilder.create(TssBlockSigner.create(), HashAlgorithm.SHA2_384)
                    .genesisWithPublication()
                    .block();
            final TestBlock declaringSha256 = sha384Block.replace(
                    BlockItemUnparsed::hasBlockHeader, headerDeclaring(sha384Block, BlockHashAlgorithm.SHA2_256));
            plugin.handleUnvalidatedBlock(declaringSha256.asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.UNSUPPORTED_STREAM_FORMAT),
                            VerificationNotification::failureInfo)
                    .returns(sha384Block.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that a block whose header declares a hash algorithm the node
        /// does not recognize is refused before any session is started, like any value other
        /// than SHA2_256: the live path reports `UNSUPPORTED_STREAM_FORMAT` with no block and no
        /// hash. The header carries the enumeration value 7, which no release of the block
        /// stream defines.
        @Test
        @DisplayName("Block declaring an unrecognized hash algorithm is refused - Live RB")
        void testUnrecognizedAlgorithmRefusedLiveRB() {
            final TestBlock block0 = TestBlockBuilder.generateBlockWithNumber(0);
            final TestBlock unrecognized =
                    block0.replace(BlockItemUnparsed::hasBlockHeader, headerDeclaringUnrecognized(block0));
            plugin.handleBlockItemsReceived(unrecognized.asBlockItems());
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.UNSUPPORTED_STREAM_FORMAT),
                            VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that a backfilled block whose header declares a hash
        /// algorithm the node does not recognize is refused before any session is started, with
        /// an `UNSUPPORTED_STREAM_FORMAT` failure carrying no block and no hash.
        @Test
        @DisplayName("Block declaring an unrecognized hash algorithm is refused - Backfill")
        void testUnrecognizedAlgorithmRefusedBackfill() {
            final TestBlock block0 = TestBlockBuilder.generateBlockWithNumber(0);
            final TestBlock unrecognized =
                    block0.replace(BlockItemUnparsed::hasBlockHeader, headerDeclaringUnrecognized(block0));
            plugin.handleUnvalidatedBlock(unrecognized.asUnvalidatedNotification(BlockSource.BACKFILL));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.UNSUPPORTED_STREAM_FORMAT),
                            VerificationNotification::failureInfo)
                    .returns(block0.number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.BACKFILL, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// Returns a header item of the block declaring the given algorithm.
        private static BlockItemUnparsed headerDeclaring(final TestBlock block, final BlockHashAlgorithm declared) {
            final BlockHeader header =
                    block.header().copyBuilder().hashAlgorithm(declared).build();
            return BlockItemUnparsed.newBuilder()
                    .blockHeader(BlockHeader.PROTOBUF.toBytes(header))
                    .build();
        }

        /// Returns a header item of the block declaring a hash algorithm value no release defines.
        /// The serialized header is extended with field 5, `hash_algorithm`, set to 7, which parses
        /// as `UNRECOGNIZED`. The block's own header declares the default value, which proto3 does
        /// not serialize, so the appended field is the only occurrence.
        private static BlockItemUnparsed headerDeclaringUnrecognized(final TestBlock block) {
            final byte[] declared =
                    block.getHeaderUnparsed().blockHeaderOrThrow().toByteArray();
            final byte[] extended = Arrays.copyOf(declared, declared.length + 2);
            extended[declared.length] = 0x28;
            extended[declared.length + 1] = 0x07;
            return BlockItemUnparsed.newBuilder()
                    .blockHeader(Bytes.wrap(extended))
                    .build();
        }
    }

    @Nested
    @DisplayName("Block Order Tests")
    class BlockOrderTests extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {

        /// Deterministic signer cached at class level so the hinTS ceremony runs once for all
        /// @RepeatedTest iterations instead of once per iteration. Each iteration verifies the whole
        /// TSS signed chain again, which costs real time per block, so the iteration count is kept
        /// to what still varies the arrival order of the shuffled blocks well. Safe because every
        /// iteration creates a fresh plugin whose TSS state is provisioned from cachedChain[0]'s
        /// LedgerIdPublication.
        private static final TssBlockSigner CACHED_SIGNER = TssBlockSigner.create();

        /// Length-5 signed chain built once from CACHED_SIGNER by [#buildCachedChain()]. Blocks are
        /// immutable so every iteration reuses them without conflict.
        private static List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> cachedChain;

        /// Builds the signed chain shared by every iteration of the tests in this group. Building
        /// the chain hashes its blocks, which declares the checked [NoSuchAlgorithmException], so
        /// it runs once before all tests instead of in a static field initializer.
        @BeforeAll
        static void buildCachedChain() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder builder =
                    org.hiero.block.node.block.verification.harness.HarnessChainBuilder.create(CACHED_SIGNER);
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> chain =
                    new ArrayList<>(5);
            chain.add(builder.genesisWithPublication());
            for (long n = 1; n < 5; n++) {
                chain.add(builder.next(n));
            }
            cachedChain = chain;
        }

        BlockOrderTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to assert that when blocks are received out of order, order will be preserved
        /// when completing verification. Proof type and source are irrelevant here.
        @RepeatedTest(20)
        @DisplayName("Block Order Preserved for Out of Order Blocks Received")
        void testOutOfOrderBlocksPreserveOrderingOnCompletion() {
            plugin.handleBlockItemsReceived(cachedChain.get(0).block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> rest =
                    new ArrayList<>(cachedChain.subList(1, cachedChain.size()));
            Collections.shuffle(rest);
            for (final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed : rest) {
                plugin.handleBlockItemsReceived(signed.block().asBlockItems());
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, cachedChain.size());
            assertThat(notifications).hasSize(cachedChain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed =
                        cachedChain.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(signed.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(signed.block().blockUnparsed(), VerificationNotification::block)
                        .returns(signed.rootHash(), VerificationNotification::blockHash);
            }
        }

        /// This test aims to assert that when a block is submitted for verification but it is below
        /// the high watermark, it will pass immediately and no strict ordering applies.
        @RepeatedTest(20)
        @DisplayName("No Strict Ordering Below High Water Mark")
        void testNoStrictOrderingBelowHighWaterMark() {
            plugin.handleBlockItemsReceived(cachedChain.get(0).block().asBlockItems());
            blockMessaging.getSentVerificationNotifications(1);
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> rest =
                    new ArrayList<>(cachedChain.subList(1, cachedChain.size()));
            for (final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed : rest) {
                plugin.handleBlockItemsReceived(signed.block().asBlockItems());
            }
            final List<VerificationNotification> notifications =
                    awaitTssChainNotifications(blockMessaging, cachedChain.size());
            assertThat(notifications).hasSize(cachedChain.size());
            for (int i = 0; i < notifications.size(); i++) {
                final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed =
                        cachedChain.get(i);
                assertThat(notifications.get(i))
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(signed.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(signed.block().blockUnparsed(), VerificationNotification::block)
                        .returns(signed.rootHash(), VerificationNotification::blockHash);
            }
            final List<org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed> shuffled =
                    new ArrayList<>(rest);
            Collections.shuffle(shuffled);
            notifications.clear();
            for (final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed signed : shuffled) {
                plugin.handleBlockItemsReceived(signed.block().asBlockItems());
                blockMessaging.getSentVerificationNotifications(1);
                assertThat(notifications.getFirst())
                        .returns(true, VerificationNotification::success)
                        .returns(null, VerificationNotification::failureInfo)
                        .returns(signed.block().number(), VerificationNotification::blockNumber)
                        .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                        .returns(signed.block().blockUnparsed(), VerificationNotification::block)
                        .returns(signed.rootHash(), VerificationNotification::blockHash);
                notifications.clear();
            }
        }
    }

    @Nested
    @DisplayName("Live RB Ingestion Tests")
    class LiveRBIngestionTests
            extends PluginTestBase<VerificationServicePlugin, ExecutorService, ScheduledExecutorService> {
        LiveRBIngestionTests() {
            super(
                    Executors.newVirtualThreadPerTaskExecutor(),
                    new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
            start(new VerificationServicePlugin(), new SimpleInMemoryHistoricalBlockFacility());
        }

        /// This test aims to assert that we are able to receive a block in multiple batches via the Live RB
        /// (Publisher Source). The block proof type is irrelevant for this test.
        @Test
        @DisplayName("Live RB Ingestion - Block Received in Multiple Batches")
        void testLiveRBIngestionBlockReceivedInMultipleBatches() throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed genesis =
                    org.hiero.block.node.block.verification.harness.HarnessChainBuilder.create(TssBlockSigner.create())
                            .genesisWithPublication();
            for (final BlockItemUnparsed item : genesis.block().blockUnparsed().blockItems()) {
                final boolean isStartOfNewBlock = item.hasBlockHeader();
                final boolean isEndOfBlock = item.hasBlockProof();
                plugin.handleBlockItemsReceived(
                        new BlockItems(List.of(item), genesis.block().number(), isStartOfNewBlock, isEndOfBlock));
            }
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(true, VerificationNotification::success)
                    .returns(null, VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(genesis.block().blockUnparsed(), VerificationNotification::block)
                    .returns(genesis.rootHash(), VerificationNotification::blockHash);
        }

        /// This test aims to assert that when we receive the start of a new block via the Live RB (Publisher Source),
        /// but we have not yet received the last item for the current live publisher session, the current live
        /// publisher session will be canceled and the newly received block will start a new session.
        /// Here the publisher restarts the same block: the new start carries the same block number as the
        /// active session. Because the superseded session never received the batch that ends its block, the
        /// failure is reported with the CANCELLED_INCOMPLETE failure type and not CANCELLED.
        /// The block proof type is irrelevant for this test.
        @Test
        @DisplayName(
                "Live RB Ingestion - Cancel Current Live Session When Same Block Restarted While Not Finished Current One")
        void testLiveRBIngestionCancelLiveSessionWhenNewBlockReceivedAndCurrentNotComplete()
                throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed genesis =
                    org.hiero.block.node.block.verification.harness.HarnessChainBuilder.create(TssBlockSigner.create())
                            .genesisWithPublication();
            final BlockItems headerAsBlockItems = new BlockItems(
                    List.of(genesis.block().getHeaderUnparsed()),
                    genesis.block().number(),
                    true,
                    false);
            plugin.handleBlockItemsReceived(headerAsBlockItems);
            plugin.handleBlockItemsReceived(headerAsBlockItems);
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.CANCELLED_INCOMPLETE),
                            VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }

        /// This test aims to assert that when we receive the start of a different block via the Live RB
        /// (Publisher Source), but we have not yet received the last item for the current live publisher
        /// session, the current live publisher session will be canceled and the newly received block will
        /// start a new session. Here the publisher moves on to the next block, abandoning the current one.
        /// Because the superseded session never received the batch that ends its block, the failure is
        /// reported with the CANCELLED_INCOMPLETE failure type and not CANCELLED.
        /// The block proof type is irrelevant for this test.
        @Test
        @DisplayName(
                "Live RB Ingestion - Cancel Current Live Session When Different Block Received While Not Finished Current One")
        void testLiveRBIngestionCancelLiveSessionWhenDifferentBlockReceivedAndCurrentNotComplete()
                throws NoSuchAlgorithmException {
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder chain =
                    org.hiero.block.node.block.verification.harness.HarnessChainBuilder.create(TssBlockSigner.create());
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed genesis =
                    chain.genesisWithPublication();
            final org.hiero.block.node.block.verification.harness.HarnessChainBuilder.Signed nextBlock = chain.next(1L);
            plugin.handleBlockItemsReceived(new BlockItems(
                    List.of(genesis.block().getHeaderUnparsed()),
                    genesis.block().number(),
                    true,
                    false));
            plugin.handleBlockItemsReceived(new BlockItems(
                    List.of(nextBlock.block().getHeaderUnparsed()),
                    nextBlock.block().number(),
                    true,
                    false));
            final List<VerificationNotification> notifications = blockMessaging.getSentVerificationNotifications(1);
            assertThat(notifications)
                    .hasSize(1)
                    .first()
                    .returns(false, VerificationNotification::success)
                    .returns(
                            FailureInfo.standard(FailureType.CANCELLED_INCOMPLETE),
                            VerificationNotification::failureInfo)
                    .returns(genesis.block().number(), VerificationNotification::blockNumber)
                    .returns(BlockSource.PUBLISHER, VerificationNotification::source)
                    .returns(null, VerificationNotification::block)
                    .returns(null, VerificationNotification::blockHash);
        }
    }

    private BlockItem badTssSignedProof() {
        final BlockProof badProof = BlockProof.newBuilder()
                .signedBlockProof(TssSignedBlockProof.newBuilder().build())
                .build();
        return wrapBlockProof(badProof);
    }

    private BlockItem badSignedRecordFileProof() {
        final BlockProof badProof = BlockProof.newBuilder()
                .signedRecordFileProof(
                        SignedRecordFileProof.newBuilder().version(6).build())
                .build();
        return wrapBlockProof(badProof);
    }

    private BlockItem badStateProof() {
        final BlockProof badProof = BlockProof.newBuilder()
                .blockStateProof(
                        com.hedera.hapi.block.stream.StateProof.newBuilder().build())
                .build();
        return wrapBlockProof(badProof);
    }

    private BlockItem wrapBlockProof(final BlockProof badProof) {
        return BlockItem.newBuilder().blockProof(badProof).build();
    }

    private ResourceTestBlock appendProof(final ResourceTestBlock base, final BlockItem proofToAppend) {
        final ResourceTestBlock result = base.append(proofToAppend);
        assertProofAppended(base, proofToAppend, result);
        return result;
    }

    private ResourceTestWRBBlock appendProof(final ResourceTestWRBBlock base, final BlockItem proofToAppend) {
        final ResourceTestWRBBlock result = base.append(proofToAppend);
        assertProofAppended(base, proofToAppend, result);
        return result;
    }

    private void assertProofAppended(final TestBlock base, final BlockItem proofToAppend, final TestBlock result) {
        // Assert that proof is appended
        assertThat(result)
                .returns(true, multiProof -> multiProof.blockSize() == base.blockSize() + 1)
                .returns(true, multiProof -> proofToAppend
                        .blockProof()
                        .equals(multiProof.proofs().getLast()));
    }
    /// Longest time to wait for the verification of one TSS signed block: verifying its signature costs
    /// a noticeable amount of CPU time, and a loaded CI runner verifies much slower than a laptop.
    private static final Duration TSS_BLOCK_AWAIT = Duration.ofSeconds(5);

    /// Awaits the verification notifications of a chain of TSS signed blocks, allowing
    /// [#TSS_BLOCK_AWAIT] per block instead of the fixture's fixed timeout for any number of blocks.
    ///
    /// @param messaging the messaging facility the notifications are sent to
    /// @param count the number of notifications to wait for
    /// @return the list of sent verification notifications
    private static List<VerificationNotification> awaitTssChainNotifications(
            final TestBlockMessagingFacility messaging, final int count) {
        return messaging.getSentVerificationNotifications(count, TSS_BLOCK_AWAIT.multipliedBy(count));
    }
}
