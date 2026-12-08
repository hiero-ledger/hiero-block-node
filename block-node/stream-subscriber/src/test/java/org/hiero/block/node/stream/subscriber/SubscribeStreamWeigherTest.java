// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.ProtoConstants;
import com.hedera.pbj.runtime.grpc.ServiceInterface.Method;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import org.hiero.block.api.BlockStreamSubscribeServiceInterface.BlockStreamSubscribeServiceMethod;
import org.hiero.block.api.SubscribeStreamRequest;
import org.hiero.block.node.base.ranges.ImmutableBlockRangeSet;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.throttle.WeightClass;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/// Verifies [SubscribeStreamWeigher] classifies `subscribeBlockStream` requests by how far their first
/// block is behind the tip, reading both block numbers straight off the wire the same way the
/// delegate's parse does.
class SubscribeStreamWeigherTest {
    private static final Method METHOD = BlockStreamSubscribeServiceMethod.subscribeBlockStream;
    private static final long FIRST_STORED = 50L;
    private static final long TIP = 100_000L;
    private static final long THRESHOLD = 1_000L;
    private static final long LIVE = -1L;
    private static final int WIRE_TYPE_VARINT = ProtoConstants.WIRE_TYPE_VARINT_OR_ZIGZAG.ordinal();
    private static final int WIRE_TYPE_FIXED_64 = ProtoConstants.WIRE_TYPE_FIXED_64_BIT.ordinal();
    private static final int WIRE_TYPE_FIXED_32 = ProtoConstants.WIRE_TYPE_FIXED_32_BIT.ordinal();
    private static final int WIRE_TYPE_DELIMITED = ProtoConstants.WIRE_TYPE_DELIMITED.ordinal();
    private static final int RANDOM_REQUESTS = 20_000;
    private static final BlockRangeSet STORED = stored(FIRST_STORED, TIP);

    private final CountingAvailableBlocks availableBlocks = new CountingAvailableBlocks(STORED);
    private final SubscribeStreamWeigher weigher = new SubscribeStreamWeigher(availableBlocks, THRESHOLD);

    @Nested
    @DisplayName("Classification by distance")
    class DistanceTests {
        @ParameterizedTest(name = "({0}, {1}) is {2}")
        @CsvSource({
            // start at the tip, at the threshold, one past it, and in the future
            "100000, -1, STANDARD",
            "99000, -1, STANDARD",
            "98999, -1, HEAVY",
            "200000, -1, STANDARD",
            // a bounded range is classified by its start
            "98999, 100000, HEAVY",
            "99500, 99600, STANDARD",
            // an empty request reads as (0, 0)
            "0, 0, HEAVY"
        })
        @DisplayName("A start block is STANDARD up to the threshold behind the tip and HEAVY beyond it")
        void classifiesByStartDistance(final long start, final long end, final WeightClass expected) {
            assertThat(classify(start, end)).isEqualTo(expected);
        }

        @Test
        @DisplayName("A request from the first available block is HEAVY when that block is beyond the threshold")
        void firstAvailableFarBehindIsHeavy() {
            assertThat(classify(LIVE, TIP)).isEqualTo(WeightClass.HEAVY);
        }

        @Test
        @DisplayName("A request from the first available block is STANDARD when that block is recent")
        void firstAvailableRecentIsStandard() {
            final SubscribeStreamWeigher recentOnly =
                    new SubscribeStreamWeigher(new CountingAvailableBlocks(stored(TIP - 10, TIP)), THRESHOLD);

            assertThat(recentOnly.classify(METHOD, encode(LIVE, TIP))).isEqualTo(WeightClass.STANDARD);
        }

        @ParameterizedTest(name = "({0}, {1})")
        @CsvSource({"-1, 5", "0, -1", "0, 0"})
        @DisplayName("Any request is STANDARD while nothing is stored")
        void emptyStoreIsStandard(final long start, final long end) {
            final SubscribeStreamWeigher empty =
                    new SubscribeStreamWeigher(new CountingAvailableBlocks(BlockRangeSet.EMPTY), THRESHOLD);

            assertThat(empty.classify(METHOD, encode(start, end))).isEqualTo(WeightClass.STANDARD);
        }

        @Test
        @DisplayName("A request from the first available block reads the available blocks once")
        void readsAvailableBlocksOnce() {
            classify(LIVE, TIP);

            assertThat(availableBlocks.reads).isEqualTo(1);
        }
    }

    @Nested
    @DisplayName("Requests that need no storage read")
    class NoStorageReadTests {
        @Test
        @DisplayName("A live request is STANDARD")
        void liveIsStandard() {
            assertThat(classify(LIVE, LIVE)).isEqualTo(WeightClass.STANDARD);
        }

        @ParameterizedTest(name = "({0}, {1})")
        @CsvSource({"-2, -1", "0, -2", "10, 5", "-5, 100"})
        @DisplayName("A request the session rejects as invalid is STANDARD")
        void invalidIsStandard(final long start, final long end) {
            assertThat(classify(start, end)).isEqualTo(WeightClass.STANDARD);
        }

        @ParameterizedTest(name = "({0}, {1})")
        @CsvSource({"-1, -1", "-2, -1", "10, 5"})
        @DisplayName("Live and invalid requests do not read the available blocks")
        void liveAndInvalidDoNotReadStorage(final long start, final long end) {
            classify(start, end);

            assertThat(availableBlocks.reads).isZero();
        }
    }

    @Nested
    @DisplayName("Reading the wire")
    class WireTests {
        @Test
        @DisplayName("A historical start after a live one is HEAVY: the last start wins, as in the delegate's parse")
        void lastStartWins() {
            // Not 0: PBJ omits a field holding its default value, so there would be no second start.
            final Bytes request = Bytes.merge(encode(TIP, LIVE), encode(1, LIVE));

            assertThat(weigher.classify(METHOD, request)).isEqualTo(WeightClass.HEAVY);
        }

        @Test
        @DisplayName("A live end after a bounded one makes the request live: the last end wins")
        void lastEndWins() {
            final Bytes request = Bytes.merge(encode(LIVE, TIP), encode(LIVE, LIVE));

            assertThat(weigher.classify(METHOD, request)).isEqualTo(WeightClass.STANDARD);
        }

        @Test
        @DisplayName("Unknown fields are skipped: a live request after one is STANDARD, which a failed scan cannot be")
        void unknownFieldsSkipped() {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            writeVarint(out, tag(7, WIRE_TYPE_DELIMITED));
            writeVarint(out, 3);
            out.writeBytes(new byte[3]);
            final Bytes request = Bytes.merge(Bytes.wrap(out.toByteArray()), encode(LIVE, LIVE));

            assertThat(weigher.classify(METHOD, request)).isEqualTo(WeightClass.STANDARD);
        }

        @ParameterizedTest(name = "field {0}")
        @CsvSource({"1", "2"})
        @DisplayName("A block number with a non-varint wire type is HEAVY, even when it would read as live")
        void nonVarintBlockNumberIsHeavy(final int field) {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            writeVarint(out, tag(field, WIRE_TYPE_FIXED_64));
            out.writeBytes(new byte[] {-1, -1, -1, -1, -1, -1, -1, -1});

            assertThat(weigher.classify(METHOD, Bytes.wrap(out.toByteArray()))).isEqualTo(WeightClass.HEAVY);
        }

        @Test
        @DisplayName("A truncated block number is HEAVY")
        void truncatedBlockNumberIsHeavy() {
            assertThat(weigher.classify(METHOD, Bytes.wrap(new byte[] {0x08}))).isEqualTo(WeightClass.HEAVY);
        }

        @Test
        @DisplayName("A truncated tag is HEAVY")
        void truncatedTagIsHeavy() {
            assertThat(weigher.classify(METHOD, Bytes.wrap(new byte[] {(byte) 0xFF, (byte) 0xFF})))
                    .isEqualTo(WeightClass.HEAVY);
        }

        @Test
        @DisplayName("Random encodings the delegate parses get the same class as the parsed request")
        void agreesWithDelegateParse() {
            final Random random = new Random(3_532L);
            for (int i = 0; i < RANDOM_REQUESTS; i++) {
                final Bytes request = randomEncoding(random);
                final SubscribeStreamRequest parsed = delegateParse(request);
                if (parsed != null) {
                    assertThat(weigher.classify(METHOD, request))
                            .as("request %s", HexFormat.of().formatHex(request.toByteArray()))
                            .isEqualTo(referenceClass(parsed));
                }
            }
        }
    }

    private WeightClass classify(final long start, final long end) {
        return weigher.classify(METHOD, encode(start, end));
    }

    private static Bytes encode(final long start, final long end) {
        return SubscribeStreamRequest.PROTOBUF.toBytes(SubscribeStreamRequest.newBuilder()
                .startBlockNumber(start)
                .endBlockNumber(end)
                .build());
    }

    private static BlockRangeSet stored(final long first, final long last) {
        return new ImmutableBlockRangeSet(List.of(BlockRangeSet.of(first, last)));
    }

    /// @return the request as the delegate parses it (the plugin's `mapRequest` call), or null if the
    /// delegate rejects it
    private static SubscribeStreamRequest delegateParse(final Bytes request) {
        try {
            return SubscribeStreamRequest.PROTOBUF.parse(request);
        } catch (final ParseException e) {
            return null;
        }
    }

    /// The classification table, written independently of the weigher from the parsed request.
    private static WeightClass referenceClass(final SubscribeStreamRequest request) {
        final long start = request.startBlockNumber();
        final long end = request.endBlockNumber();
        final boolean live = start == LIVE && end == LIVE;
        final boolean invalid = start < LIVE || end < LIVE || (end >= 0 && start > end);
        if (live || invalid) {
            return WeightClass.STANDARD;
        }
        final long firstBlock = start == LIVE ? FIRST_STORED : start;
        return TIP - firstBlock > THRESHOLD ? WeightClass.HEAVY : WeightClass.STANDARD;
    }

    /// One to five random fields: start and end in any order and number, unknown fields of every wire
    /// type, a block number with the wrong wire type, and sometimes a truncated tail.
    private static Bytes randomEncoding(final Random random) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int fields = 1 + random.nextInt(5);
        for (int i = 0; i < fields; i++) {
            switch (random.nextInt(7)) {
                case 0, 1, 2 -> {
                    writeVarint(out, tag(1 + random.nextInt(2), WIRE_TYPE_VARINT));
                    writeVarint(out, randomBlockNumber(random));
                }
                case 3 -> {
                    writeVarint(out, tag(3 + random.nextInt(20), WIRE_TYPE_VARINT));
                    writeVarint(out, random.nextLong());
                }
                case 4 -> writeUnknownFixedOrDelimited(out, random);
                case 5 -> {
                    writeVarint(out, tag(1 + random.nextInt(2), WIRE_TYPE_DELIMITED));
                    writeVarint(out, 1);
                    out.write(random.nextInt(256));
                }
                default -> writeVarint(out, tag(1 + random.nextInt(2), WIRE_TYPE_FIXED_64 + random.nextInt(5)));
            }
        }
        final byte[] encoded = out.toByteArray();
        final int length = random.nextInt(10) == 0 ? random.nextInt(encoded.length + 1) : encoded.length;
        return Bytes.wrap(Arrays.copyOf(encoded, length));
    }

    private static long randomBlockNumber(final Random random) {
        return switch (random.nextInt(9)) {
            case 0 -> TIP;
            case 1 -> TIP - THRESHOLD;
            case 2 -> TIP - THRESHOLD - 1;
            case 3 -> 0L;
            case 4 -> LIVE;
            case 5 -> -2L;
            case 6 -> TIP + 1_000L;
            default -> random.nextLong(TIP + 1);
        };
    }

    private static void writeUnknownFixedOrDelimited(final ByteArrayOutputStream out, final Random random) {
        final int field = 3 + random.nextInt(20);
        switch (random.nextInt(3)) {
            case 0 -> {
                writeVarint(out, tag(field, WIRE_TYPE_FIXED_64));
                out.writeBytes(new byte[8]);
            }
            case 1 -> {
                writeVarint(out, tag(field, WIRE_TYPE_FIXED_32));
                out.writeBytes(new byte[4]);
            }
            default -> {
                final int length = random.nextInt(4);
                writeVarint(out, tag(field, WIRE_TYPE_DELIMITED));
                writeVarint(out, length);
                out.writeBytes(new byte[length]);
            }
        }
    }

    private static int tag(final int field, final int wireType) {
        return (field << 3) | wireType;
    }

    private static void writeVarint(final ByteArrayOutputStream out, final long value) {
        long remaining = value;
        while ((remaining & ~0x7FL) != 0) {
            out.write((int) ((remaining & 0x7F) | 0x80));
            remaining >>>= 7;
        }
        out.write((int) remaining);
    }

    /// Supplies a fixed set of available blocks and counts how often it is read.
    private static final class CountingAvailableBlocks implements Supplier<BlockRangeSet> {
        private final BlockRangeSet blocks;
        private int reads;

        private CountingAvailableBlocks(final BlockRangeSet blocks) {
            this.blocks = blocks;
        }

        @Override
        public BlockRangeSet get() {
            reads++;
            return blocks;
        }
    }
}
