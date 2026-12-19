// SPDX-License-Identifier: Apache-2.0

import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;
import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Live subscribers that only count what they receive, for runs that need more consumers than one machine can host as
 * simulator JVMs: a simulator consumer parses every block, which at 10K TPS costs about as much as the node spends
 * sending it. One JVM holds COUNT subscriptions to the live stream, each on its own connection, as separate clients
 * would be. It uses grpc-java like the simulator consumer, so it accepts gzip, and the node compresses for it as it
 * does for the Mirror Node importer.
 *
 * <p>Each subscription writes the simulator consumer's line, "Received block proof number N.", to its own log,
 * PREFIX-1.log to PREFIX-COUNT.log, when the end of the block arrives, so summarize.py reads them like simulator
 * consumers. A subscription the node ends logs why, and is not opened again.
 *
 * <p>A single-file program on the simulator's libraries:
 * {@code java --class-path 'tools-and-tests/simulator/build/install/simulator/lib/*' LightConsumer.java HOST:PORT COUNT
 * PREFIX}
 */
public final class LightConsumer {
    private static final String SUBSCRIBE_METHOD =
            "org.hiero.block.api.BlockStreamSubscribeService/subscribeBlockStream";
    /** SubscribeStreamResponse fields: status = 1 (varint), end_of_block = 3 (BlockEnd, length-delimited). */
    private static final int STATUS_TAG = 0x08;
    private static final int END_OF_BLOCK_TAG = 0x1A;
    /** BlockEnd field: block_number = 1 (varint). */
    private static final int BLOCK_NUMBER_TAG = 0x08;
    /** The simulator's log timestamp, e.g. 2026-12-18 16:45:32.242-0600. */
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSxx");

    private LightConsumer() {}

    public static void main(final String[] args) throws IOException, InterruptedException {
        final String target = args[0];
        final int count = Integer.parseInt(args[1]);
        final String prefix = args[2];
        final MethodDescriptor<byte[], byte[]> subscribe = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
                .setFullMethodName(SUBSCRIBE_METHOD)
                .setRequestMarshaller(new BytesMarshaller())
                .setResponseMarshaller(new BytesMarshaller())
                .build();
        final byte[] liveRequest = liveRequest();
        final List<ManagedChannel> channels = new ArrayList<>(count);
        final List<BufferedWriter> logs = new ArrayList<>(count);
        for (int number = 1; number <= count; number++) {
            final BufferedWriter log = Files.newBufferedWriter(
                    Path.of(prefix + "-" + number + ".log"), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            // A channel per subscription, so each has its own connection.
            final ManagedChannel channel = ManagedChannelBuilder.forTarget(target)
                    .usePlaintext()
                    .maxInboundMessageSize(Integer.MAX_VALUE)
                    .build();
            ClientCalls.asyncServerStreamingCall(
                    channel.newCall(subscribe, CallOptions.DEFAULT), liveRequest, new BlockEndLogger(log));
            channels.add(channel);
            logs.add(log);
        }
        Runtime.getRuntime().addShutdownHook(new Thread(new Shutdown(channels, logs)));
        new CountDownLatch(1).await();
    }

    /** SubscribeStreamRequest with start_block_number and end_block_number -1: no block range, so the live stream. */
    private static byte[] liveRequest() {
        final ByteArrayOutputStream request = new ByteArrayOutputStream();
        request.write(0x08);
        writeVarint(request, -1L);
        request.write(0x10);
        writeVarint(request, -1L);
        return request.toByteArray();
    }

    private static void writeVarint(final ByteArrayOutputStream out, final long value) {
        long remaining = value;
        while ((remaining & ~0x7FL) != 0) {
            out.write((int) ((remaining & 0x7F) | 0x80));
            remaining >>>= 7;
        }
        out.write((int) remaining);
    }

    private static Varint readVarint(final byte[] data, final int start) {
        long value = 0;
        int position = start;
        int shift = 0;
        while (true) {
            final int nextByte = data[position++] & 0xFF;
            value |= (long) (nextByte & 0x7F) << shift;
            if ((nextByte & 0x80) == 0) {
                return new Varint(value, position);
            }
            shift += 7;
        }
    }

    /** The block number of an end_of_block response; 0 when the field is left off the wire, as it is for block 0. */
    private static long endedBlock(final byte[] message) {
        final Varint length = readVarint(message, 1);
        if (length.value() > 0 && (message[length.end()] & 0xFF) == BLOCK_NUMBER_TAG) {
            return readVarint(message, length.end() + 1).value();
        }
        return 0;
    }

    private record Varint(long value, int end) {}

    private static final class BytesMarshaller implements MethodDescriptor.Marshaller<byte[]> {
        @Override
        public InputStream stream(final byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(final InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** Logs the end of every block a subscription receives, and how the subscription ends. */
    private static final class BlockEndLogger implements StreamObserver<byte[]> {
        private final BufferedWriter log;

        private BlockEndLogger(final BufferedWriter log) {
            this.log = log;
        }

        @Override
        public void onNext(final byte[] message) {
            if (message.length == 0) {
                return;
            }
            final int tag = message[0] & 0xFF;
            if (tag == END_OF_BLOCK_TAG) {
                write("INFO    LightConsumer Received block proof number " + endedBlock(message) + ".");
            } else if (tag == STATUS_TAG) {
                write("INFO    LightConsumer Stream ended with status " + readVarint(message, 1).value() + ".");
            }
        }

        @Override
        public void onError(final Throwable error) {
            write("WARNING LightConsumer Stream failed: " + error);
        }

        @Override
        public void onCompleted() {
            write("INFO    LightConsumer Stream completed.");
        }

        private void write(final String text) {
            try {
                log.write(ZonedDateTime.now().format(TIMESTAMP) + " " + text);
                log.newLine();
                log.flush();
            } catch (final IOException e) {
                // The log is closed once the process is stopping; what is lost then is after the run.
            }
        }
    }

    /** On SIGTERM: closes every connection, then the logs. */
    private static final class Shutdown implements Runnable {
        private final List<ManagedChannel> channels;
        private final List<BufferedWriter> logs;

        private Shutdown(final List<ManagedChannel> channels, final List<BufferedWriter> logs) {
            this.channels = channels;
            this.logs = logs;
        }

        @Override
        public void run() {
            for (final ManagedChannel channel : channels) {
                channel.shutdownNow();
            }
            for (final BufferedWriter log : logs) {
                try {
                    log.close();
                } catch (final IOException e) {
                    // Nothing left to do with a log that cannot be closed while the process exits.
                }
            }
        }
    }
}
