// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.fixtures.plugintest;

import com.hedera.hapi.node.base.NodeAddressBook;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.hiero.block.api.BlockRange;
import org.hiero.block.api.NetworkConnection;
import org.hiero.block.api.NetworkConnection.ConnectionReference;
import org.hiero.block.api.NetworkConnection.IpProtocol;
import org.hiero.block.api.NetworkData;
import org.hiero.block.api.RangedAddressBookHistory;
import org.hiero.block.api.RangedNodeAddressBook;
import org.hiero.block.api.RangedTssDataHistory;
import org.hiero.block.api.TssData;
import org.hiero.block.node.base.ranges.ConcurrentBlockRangeSet;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.historicalblocks.BlockProviderPlugin;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.historicalblocks.HistoricalBlockFacility;

/**
 * A configurable {@link ApplicationStateFacility} test fixture. The connection sets
 * ({@code knownPublishers}, {@code inboundPartners}, {@code outboundPartners}, {@code backfillSources})
 * default to {@link #DEFAULT_NETWORK_DATA} — non-empty sample data — and can be overridden via the
 * setters. The block-range and TSS/address-book mutators are no-ops.
 */
public class TestApplicationStateFacility implements ApplicationStateFacility {
    private final Deque<TssData> tssDataUpdates;
    private final Deque<NodeAddressBook> nodeAddressBookUpdates;
    private RangedAddressBookHistory addressBookHistory = null;
    private volatile long nextExpectedBlock = -1L;
    private final ConcurrentBlockRangeSet availableBlocks = new ConcurrentBlockRangeSet();

    /** Non-empty sample network data used as the default for every connection set. */
    public static final NetworkData DEFAULT_NETWORK_DATA = NetworkData.newBuilder()
            .activeEndpoints(NetworkConnection.newBuilder()
                    .local(new ConnectionReference("$", "*"))
                    .remote(new ConnectionReference("test.example.com", "40840"))
                    .category("partner")
                    .scheme("https")
                    .protocol(IpProtocol.TCP)
                    .tlsRequired(true)
                    .certificate(Bytes.EMPTY)
                    .build())
            .build();

    private NetworkData knownPublishers = DEFAULT_NETWORK_DATA;
    private NetworkData inboundPartners = DEFAULT_NETWORK_DATA;
    private NetworkData outboundPartners = DEFAULT_NETWORK_DATA;
    private NetworkData backfillSources = DEFAULT_NETWORK_DATA;

    /** When set, the available blocks are read live from this facility instead of the reported ranges. */
    private final HistoricalBlockFacility availableSource;

    public TestApplicationStateFacility() {
        this(null);
    }

    /**
     * Creates a facility whose available blocks are read live from the given historical block facility, for tests
     * that control availability through a {@link HistoricalBlockFacility} fixture.
     *
     * @param availableSource the facility to read available blocks from, or null to track reported ranges
     */
    public TestApplicationStateFacility(final HistoricalBlockFacility availableSource) {
        this.availableSource = availableSource;
        this.tssDataUpdates = new ConcurrentLinkedDeque<>();
        this.nodeAddressBookUpdates = new ConcurrentLinkedDeque<>();
    }

    public Deque<TssData> getTssDataUpdates() {
        return tssDataUpdates;
    }

    public Deque<NodeAddressBook> getNodeAddressBookUpdates() {
        return nodeAddressBookUpdates;
    }

    public void setAddressBookHistory(RangedAddressBookHistory history) {
        this.addressBookHistory = history;
    }

    @Override
    public NodeAddressBook getAddressBookForBlock(long blockNum) {
        if (addressBookHistory == null) {
            return null;
        }
        for (final RangedNodeAddressBook entry : addressBookHistory.addressBooks()) {
            if (blockNum >= entry.startBlock() && (entry.endBlock() == -1 || blockNum <= entry.endBlock())) {
                return entry.addressBook();
            }
        }
        return null;
    }

    @Override
    public TssData tssData() {
        return tssDataUpdates.peekLast();
    }

    @Override
    public RangedTssDataHistory rangedTssDataHistory() {
        return null;
    }

    @Override
    public RangedAddressBookHistory rangedAddressBookHistory() {
        return addressBookHistory;
    }

    @Override
    public List<BlockRange> storedBlocks() {
        return List.of();
    }

    public void setKnownPublishers(NetworkData value) {
        this.knownPublishers = value;
    }

    public void setInboundPartners(NetworkData value) {
        this.inboundPartners = value;
    }

    public void setOutboundPartners(NetworkData value) {
        this.outboundPartners = value;
    }

    public void setBackfillSources(NetworkData value) {
        this.backfillSources = value;
    }

    @Override
    public void updateTssData(final TssData tssData) {
        tssDataUpdates.add(tssData);
    }

    @Override
    public boolean updateAddressBookHistory(final RangedAddressBookHistory history) {
        return false;
    }

    @Override
    public void addStoredBlockRange(final BlockRange blockRange) {}

    @Override
    public void addAvailableBlockRange(final BlockProviderPlugin provider, final BlockRange blockRange) {
        availableBlocks.add(blockRange);
    }

    @Override
    public void removeAvailableBlockRange(final BlockProviderPlugin provider, final BlockRange blockRange) {
        availableBlocks.remove(blockRange);
    }

    @Override
    public List<BlockRange> availableBlocks() {
        return availableBlockSet().streamRanges().toList();
    }

    @Override
    public BlockRangeSet availableBlockSet() {
        return availableSource != null ? availableSource.availableBlocks() : availableBlocks;
    }

    @Override
    public Optional<BlockProviderPlugin> blockProvider(final long blockNumber) {
        return Optional.empty();
    }

    @Override
    public NetworkData knownPublishers() {
        return knownPublishers;
    }

    @Override
    public NetworkData inboundPartners() {
        return inboundPartners;
    }

    @Override
    public NetworkData outboundPartners() {
        return outboundPartners;
    }

    @Override
    public NetworkData backfillSources() {
        return backfillSources;
    }

    @Override
    public long nextExpectedBlock() {
        return nextExpectedBlock;
    }

    @Override
    public long nextExpectedPublisherBlock() {
        return -1L;
    }

    @Override
    public void updateBackfillSources(NetworkData sources) {
        this.backfillSources = sources;
    }

    @Override
    public void updateExpectedBlock(final long updatedExpectedBlock) {
        nextExpectedBlock = updatedExpectedBlock;
    }
}
