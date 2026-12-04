// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.access.service;

import static org.hiero.block.node.base.ParseHelper.standardParse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.ProtoConstants;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import org.hiero.block.api.BlockRequest;
import org.hiero.block.node.spi.throttle.WeightClass;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Verifies [GetBlockWeigher] classifies `getBlock` requests by distance from the tip, reading the
/// block number straight off the wire the same way the delegate's parse does.
class GetBlockWeigherTest {
    private static final ServiceInterface.Method METHOD = () -> "getBlock";
    private static final long TIP = 100_000L;
    private static final long THRESHOLD = 1_000L;
    private static final int WIRE_TYPE_VARINT = ProtoConstants.WIRE_TYPE_VARINT_OR_ZIGZAG.ordinal();
    private static final int WIRE_TYPE_FIXED_64 = ProtoConstants.WIRE_TYPE_FIXED_64_BIT.ordinal();
    private static final int WIRE_TYPE_DELIMITED = ProtoConstants.WIRE_TYPE_DELIMITED.ordinal();
    private static final int WIRE_TYPE_FIXED_32 = ProtoConstants.WIRE_TYPE_FIXED_32_BIT.ordinal();
    private static final int RANDOM_REQUESTS = 20_000;

    private final GetBlockWeigher weigher = new GetBlockWeigher(() -> TIP, THRESHOLD);

    private WeightClass classify(final BlockRequest request) {
        return weigher.classify(METHOD, BlockRequest.PROTOBUF.toBytes(request));
    }

    private static BlockRequest number(final long blockNumber) {
        return BlockRequest.newBuilder().blockNumber(blockNumber).build();
    }

    private static Bytes concatenated(final BlockRequest first, final BlockRequest second) {
        return Bytes.merge(BlockRequest.PROTOBUF.toBytes(first), BlockRequest.PROTOBUF.toBytes(second));
    }

    @Test
    @DisplayName("A block near the tip is STANDARD")
    void recentBlockIsStandard() {
        assertEquals(WeightClass.STANDARD, classify(number(TIP - 10)));
        assertEquals(WeightClass.STANDARD, classify(number(TIP)));
    }

    @Test
    @DisplayName("A block beyond the threshold behind the tip is HEAVY")
    void oldBlockIsHeavy() {
        assertEquals(WeightClass.HEAVY, classify(number(0)));
        assertEquals(WeightClass.HEAVY, classify(number(TIP - THRESHOLD - 1)));
    }

    @Test
    @DisplayName("A block exactly at the threshold is still STANDARD")
    void boundaryIsStandard() {
        assertEquals(WeightClass.STANDARD, classify(number(TIP - THRESHOLD)));
    }

    @Test
    @DisplayName("A block ahead of the tip is STANDARD")
    void futureBlockIsStandard() {
        assertEquals(WeightClass.STANDARD, classify(number(TIP + 500)));
    }

    @Test
    @DisplayName("retrieveLatest, the max block number, and an empty request are STANDARD without reading the tip")
    void latestAndNoBlockNumberAreStandard() {
        final AtomicInteger tipReads = new AtomicInteger();
        final GetBlockWeigher counting = new GetBlockWeigher(
                () -> {
                    tipReads.incrementAndGet();
                    return TIP;
                },
                THRESHOLD);
        for (final BlockRequest request : new BlockRequest[] {
            BlockRequest.newBuilder().retrieveLatest(true).build(), number(-1L), BlockRequest.DEFAULT
        }) {
            assertEquals(WeightClass.STANDARD, counting.classify(METHOD, BlockRequest.PROTOBUF.toBytes(request)));
        }
        assertEquals(0, tipReads.get());
    }

    @Test
    @DisplayName("A truncated block number is HEAVY")
    void truncatedBlockNumberIsHeavy() {
        assertEquals(WeightClass.HEAVY, weigher.classify(METHOD, Bytes.wrap(new byte[] {0x08})));
    }

    @Test
    @DisplayName("A truncated tag is HEAVY")
    void truncatedTagIsHeavy() {
        assertEquals(WeightClass.HEAVY, weigher.classify(METHOD, Bytes.wrap(new byte[] {(byte) 0xFF, (byte) 0xFF})));
    }

    @Test
    @DisplayName("A block_number with a non-varint wire type is HEAVY, even when its length reads as a live block")
    void nonVarintBlockNumberIsHeavy() {
        final ByteArrayOutputStream delimitedFieldOne = new ByteArrayOutputStream();
        writeVarint(delimitedFieldOne, tag(1, WIRE_TYPE_DELIMITED));
        writeVarint(delimitedFieldOne, TIP);
        assertEquals(WeightClass.HEAVY, weigher.classify(METHOD, Bytes.wrap(delimitedFieldOne.toByteArray())));
    }

    @Test
    @DisplayName("A historical block_number after a live one is HEAVY: the last field wins, as in the delegate's parse")
    void lastBlockNumberWinsWhenHistorical() {
        assertEquals(WeightClass.HEAVY, weigher.classify(METHOD, concatenated(number(TIP), number(0))));
    }

    @Test
    @DisplayName(
            "A live block_number after a historical one is STANDARD: the last field wins, as in the delegate's parse")
    void lastBlockNumberWinsWhenLive() {
        assertEquals(WeightClass.STANDARD, weigher.classify(METHOD, concatenated(number(0), number(TIP))));
    }

    @Test
    @DisplayName("Random encodings the delegate parses as a historical block are never STANDARD")
    void neverStandardWhenDelegateReadsHistoricalBlock() {
        final Random random = new Random(3_531L);
        for (int i = 0; i < RANDOM_REQUESTS; i++) {
            final Bytes request = randomEncoding(random);
            if (delegateReadsHistoricalBlock(request)) {
                assertNotEquals(
                        WeightClass.STANDARD,
                        weigher.classify(METHOD, request),
                        () -> "request " + HexFormat.of().formatHex(request.toByteArray()));
            }
        }
    }

    /// Mirrors the delegate: its parse, then the block it would read and how far behind the tip that is.
    private static boolean delegateReadsHistoricalBlock(final Bytes request) {
        final BlockRequest parsed;
        try {
            parsed = standardParse(BlockRequest.PROTOBUF, request);
        } catch (final ParseException e) {
            return false;
        }
        return parsed.hasBlockNumber() && parsed.blockNumber() >= 0 && TIP - parsed.blockNumber() > THRESHOLD;
    }

    /// One to five random fields: `block_number` and `retrieve_latest` in any order and number,
    /// unknown fields of every wire type, `block_number` with the wrong wire type, and sometimes a
    /// truncated tail.
    private static Bytes randomEncoding(final Random random) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int fields = 1 + random.nextInt(5);
        for (int i = 0; i < fields; i++) {
            switch (random.nextInt(7)) {
                case 0, 1 -> {
                    writeVarint(out, tag(1, WIRE_TYPE_VARINT));
                    writeVarint(out, randomBlockNumber(random));
                }
                case 2 -> {
                    writeVarint(out, tag(2, WIRE_TYPE_VARINT));
                    writeVarint(out, random.nextInt(2));
                }
                case 3 -> {
                    writeVarint(out, tag(3 + random.nextInt(20), WIRE_TYPE_VARINT));
                    writeVarint(out, random.nextLong());
                }
                case 4 -> writeUnknownFixedOrDelimited(out, random);
                case 5 -> {
                    writeVarint(out, tag(1, WIRE_TYPE_DELIMITED));
                    writeVarint(out, 1);
                    out.write(random.nextInt(256));
                }
                default -> writeVarint(out, tag(1, WIRE_TYPE_FIXED_64 + random.nextInt(5)));
            }
        }
        final byte[] encoded = out.toByteArray();
        final int length = random.nextInt(10) == 0 ? random.nextInt(encoded.length + 1) : encoded.length;
        return Bytes.wrap(Arrays.copyOf(encoded, length));
    }

    private static long randomBlockNumber(final Random random) {
        return switch (random.nextInt(6)) {
            case 0 -> TIP;
            case 1 -> TIP - THRESHOLD;
            case 2 -> TIP - THRESHOLD - 1;
            case 3 -> 0L;
            case 4 -> -1L;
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
}
