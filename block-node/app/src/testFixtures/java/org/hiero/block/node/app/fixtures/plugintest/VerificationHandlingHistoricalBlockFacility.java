// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.fixtures.plugintest;

import com.hedera.hapi.block.stream.Block;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import org.hiero.block.node.app.fixtures.blocks.BlockUtils;
import org.hiero.block.node.app.fixtures.blocks.MinimalBlockAccessor;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockHandler;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.historicalblocks.HistoricalBlockFacility;

public class VerificationHandlingHistoricalBlockFacility implements HistoricalBlockFacility, VerifiedBlockHandler {
    private final SimpleBlockRangeSet availableBlocks = new SimpleBlockRangeSet();
    private final ConcurrentNavigableMap<Long, Block> blockStorage = new ConcurrentSkipListMap<>();
    private BlockNodeContext context;

    @Override
    public String name() {
        return VerificationHandlingHistoricalBlockFacility.class.getSimpleName();
    }

    @Override
    public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
        this.context = context;
    }

    @Override
    public void start() {
        context.blockMessaging().registerVerifiedBlockHandler(this, true, name());
    }

    @Override
    public void stop() {
        context.blockMessaging().unregisterVerifiedBlockHandler(this);
    }

    @Override
    public void handleVerifiedBlock(final VerifiedBlockEvent event) {
        blockStorage.put(event.blockNumber(), BlockUtils.toBlock(event.block()));
        availableBlocks.add(event.blockNumber());
        context.blockMessaging()
                .sendBlockPersisted(
                        new PersistedNotification(event.blockNumber(), true, 2_000, event.source(), event.blockHash()));
    }

    @Override
    public BlockAccessor block(final long blockNumber) {
        final Block block = blockStorage.get(blockNumber);
        return block == null ? null : new MinimalBlockAccessor(blockNumber, block);
    }

    @Override
    public BlockRangeSet availableBlocks() {
        return availableBlocks;
    }
}
