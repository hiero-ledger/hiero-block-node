// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import static java.util.Objects.requireNonNull;
import static org.hiero.block.node.spi.BlockNodePlugin.UNKNOWN_BLOCK_NUMBER;

import com.hedera.pbj.runtime.ProtoConstants;
import com.hedera.pbj.runtime.ProtoParserTools;
import com.hedera.pbj.runtime.grpc.ServiceInterface.Method;
import com.hedera.pbj.runtime.io.ReadableSequentialData;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.io.IOException;
import java.util.function.Supplier;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.throttle.ContentAwareWeigher;
import org.hiero.block.node.spi.throttle.WeightClass;

/// Classifies a `subscribeBlockStream` request as [WeightClass#STANDARD] (live or recent) or
/// [WeightClass#HEAVY] (historical), by how far its first block sits behind the current maximum
/// available block.
///
/// | Request (start, end) | Class |
/// |---|---|
/// | (-1, -1), live | STANDARD, without reading the available blocks |
/// | other negative values, or 0 <= end < start | STANDARD: rejected as invalid, with no storage read |
/// | (-1, N), from the first available block | by the distance of the first available block |
/// | (S, -1) or (S, E) | by the distance of S; a future S is STANDARD |
/// | nothing stored yet | STANDARD |
///
/// Bytes the scanner cannot read are [WeightClass#HEAVY], so a request this class misreads never gets
/// the looser live limits.
///
/// Reads only `start_block_number` (field 1) and `end_block_number` (field 2) directly off the wire,
/// without a full parse of a message the delegate parses again once the call is admitted. Like the
/// delegate's parse, the last value of each field on the wire wins, and an absent field is 0.
final class SubscribeStreamWeigher implements ContentAwareWeigher {
    private static final int START_BLOCK_NUMBER_FIELD = 1;
    private static final int END_BLOCK_NUMBER_FIELD = 2;

    private final Supplier<BlockRangeSet> availableBlocks;
    private final long historicalThresholdBlocks;

    /// @param availableBlocks supplies the blocks available now, read once per call
    /// @param historicalThresholdBlocks distance behind the tip beyond which a block is historical
    SubscribeStreamWeigher(
            @NonNull final Supplier<BlockRangeSet> availableBlocks, final long historicalThresholdBlocks) {
        this.availableBlocks = requireNonNull(availableBlocks);
        this.historicalThresholdBlocks = historicalThresholdBlocks;
    }

    @NonNull
    @Override
    public WeightClass classify(@NonNull final Method method, @NonNull final Bytes requestBytes) {
        final RequestedRange range;
        try {
            range = readRequestedRange(requestBytes);
        } catch (final IOException | RuntimeException e) {
            return WeightClass.HEAVY;
        }
        return classify(range);
    }

    @NonNull
    private WeightClass classify(@NonNull final RequestedRange range) {
        if (range.isLive() || range.isInvalid()) {
            return WeightClass.STANDARD;
        }
        final BlockRangeSet available = availableBlocks.get();
        final long latestBlock = available.max();
        if (latestBlock == UNKNOWN_BLOCK_NUMBER) {
            return WeightClass.STANDARD;
        }
        final long firstBlock = range.start() == UNKNOWN_BLOCK_NUMBER ? available.min() : range.start();
        return latestBlock - firstBlock > historicalThresholdBlocks ? WeightClass.HEAVY : WeightClass.STANDARD;
    }

    /// @return the last start and end block numbers on the wire, each 0 if absent
    /// @throws IOException if field 1 or 2 is not a varint, which the delegate's parse rejects too
    @NonNull
    private static RequestedRange readRequestedRange(@NonNull final Bytes requestBytes) throws IOException {
        final ReadableSequentialData input = requestBytes.toReadableSequentialData();
        long start = 0L;
        long end = 0L;
        while (input.hasRemaining()) {
            final int tag = input.readVarInt(false);
            final int field = tag >>> ProtoParserTools.TAG_FIELD_OFFSET;
            final ProtoConstants wireType = ProtoConstants.get(tag & ProtoConstants.TAG_WIRE_TYPE_MASK);
            if (field != START_BLOCK_NUMBER_FIELD && field != END_BLOCK_NUMBER_FIELD) {
                ProtoParserTools.skipField(input, wireType);
            } else if (wireType != ProtoConstants.WIRE_TYPE_VARINT_OR_ZIGZAG) {
                throw new IOException("Field " + field + " has wire type " + wireType);
            } else if (field == START_BLOCK_NUMBER_FIELD) {
                start = ProtoParserTools.readUint64(input);
            } else {
                end = ProtoParserTools.readUint64(input);
            }
        }
        return new RequestedRange(start, end);
    }

    /// The block range a request asks for, as the session reads it: `-1` (all bits set on the wire)
    /// means "live" for both, "first available" for a start, and "no end" for an end.
    private record RequestedRange(long start, long end) {
        private boolean isLive() {
            return start == UNKNOWN_BLOCK_NUMBER && end == UNKNOWN_BLOCK_NUMBER;
        }

        /// Mirrors `BlockStreamSubscriberSession.validateRequest()`.
        private boolean isInvalid() {
            return start < UNKNOWN_BLOCK_NUMBER || end < UNKNOWN_BLOCK_NUMBER || (end >= 0 && start > end);
        }
    }
}
