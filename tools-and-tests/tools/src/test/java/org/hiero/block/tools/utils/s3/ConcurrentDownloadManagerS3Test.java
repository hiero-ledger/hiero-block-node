// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.utils.s3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.hedera.bucky.RetryPolicy;
import com.hedera.bucky.S3ResponseException;
import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpHeaders;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.hiero.block.tools.records.model.unparsed.InMemoryFile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 30, unit = TimeUnit.SECONDS)
class ConcurrentDownloadManagerS3Test {

    private static S3ResponseException response(final int status) {
        return new S3ResponseException(status, new byte[0], HttpHeaders.of(Map.of(), (name, value) -> true));
    }

    private static ConcurrentDownloadManagerS3 manager(
            final ConcurrentDownloadManagerS3.ObjectOpener opener, final AtomicBoolean closed, final int attempts) {
        return new ConcurrentDownloadManagerS3(opener, () -> closed.set(true), 4, attempts, 1L, 5_000L);
    }

    @Test
    @DisplayName("Downloads an object into memory and counts it")
    void downloadsObject() throws Exception {
        final byte[] data = {1, 2, 3};
        try (ConcurrentDownloadManagerS3 manager =
                manager(name -> new ByteArrayInputStream(data), new AtomicBoolean(), 3)) {
            final InMemoryFile file =
                    manager.downloadAsync("ignored", "a/b.rcd").get();
            assertEquals("a/b.rcd", file.path().toString());
            assertArrayEquals(data, file.data());
            assertEquals(3L, manager.getBytesDownloaded());
            assertEquals(1L, manager.getObjectsCompleted());
        }
    }

    @Test
    @DisplayName("Downloads many objects concurrently and keeps the order of the futures")
    void downloadsMany() throws Exception {
        try (ConcurrentDownloadManagerS3 manager =
                manager(name -> new ByteArrayInputStream(name.getBytes()), new AtomicBoolean(), 3)) {
            final List<CompletableFuture<InMemoryFile>> futures = List.of(
                    manager.downloadAsync("b", "one"),
                    manager.downloadAsync("b", "two"),
                    manager.downloadAsync("b", "three"));
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
            assertEquals("one", new String(futures.get(0).get().data()));
            assertEquals("two", new String(futures.get(1).get().data()));
            assertEquals("three", new String(futures.get(2).get().data()));
            assertEquals(3L, manager.getObjectsCompleted());
        }
    }

    @Test
    @DisplayName("A missing object fails the future without a retry")
    void missingObjectFailsWithoutRetry() {
        final AtomicInteger calls = new AtomicInteger();
        try (ConcurrentDownloadManagerS3 manager = manager(
                name -> {
                    calls.incrementAndGet();
                    return null;
                },
                new AtomicBoolean(),
                5)) {
            final ExecutionException e =
                    assertThrows(ExecutionException.class, () -> manager.downloadAsync("b", "missing")
                            .get());
            assertInstanceOf(FileNotFoundException.class, rootOf(e));
            assertEquals(1, calls.get());
        }
    }

    @Test
    @DisplayName("A transient failure is retried until it succeeds")
    void transientFailureIsRetried() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        try (ConcurrentDownloadManagerS3 manager = manager(
                name -> {
                    if (calls.incrementAndGet() < 3) {
                        throw response(503);
                    }
                    return new ByteArrayInputStream(new byte[] {9});
                },
                new AtomicBoolean(),
                5)) {
            assertArrayEquals(
                    new byte[] {9}, manager.downloadAsync("b", "o").get().data());
            assertEquals(3, calls.get());
        }
    }

    @Test
    @DisplayName("A network error is retried and fails after the last attempt")
    void networkErrorFailsAfterLastAttempt() {
        final AtomicInteger calls = new AtomicInteger();
        try (ConcurrentDownloadManagerS3 manager = manager(
                name -> {
                    calls.incrementAndGet();
                    throw new IOException("connection reset");
                },
                new AtomicBoolean(),
                3)) {
            assertThrows(ExecutionException.class, () -> manager.downloadAsync("b", "o")
                    .get());
            assertEquals(3, calls.get());
        }
    }

    @Test
    @DisplayName("A client error other than throttling is not retried")
    void clientErrorIsNotRetried() {
        final AtomicInteger calls = new AtomicInteger();
        try (ConcurrentDownloadManagerS3 manager = manager(
                name -> {
                    calls.incrementAndGet();
                    throw response(403);
                },
                new AtomicBoolean(),
                5)) {
            assertThrows(ExecutionException.class, () -> manager.downloadAsync("b", "o")
                    .get());
            assertEquals(1, calls.get());
        }
    }

    @Test
    @DisplayName("Closing closes the client and rejects further downloads")
    void closeClosesClient() {
        final AtomicBoolean closed = new AtomicBoolean();
        final ConcurrentDownloadManagerS3 manager = manager(name -> null, closed, 1);
        manager.close();
        assertTrue(closed.get());
        assertThrows(IllegalStateException.class, () -> manager.downloadAsync("b", "o"));
    }

    @Test
    @DisplayName("The limits must be at least one")
    void rejectsInvalidLimits() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ConcurrentDownloadManagerS3(name -> null, () -> {}, 0, 1, 1L, 1L));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ConcurrentDownloadManagerS3(name -> null, () -> {}, 1, 0, 1L, 1L));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ConcurrentDownloadManagerS3(name -> null, () -> {}, 1, 1, 1L, 0L));
    }

    @Test
    @DisplayName("A read that stalls past the deadline is closed and retried")
    void stalledReadIsClosedAndRetried() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        try (ConcurrentDownloadManagerS3 manager = new ConcurrentDownloadManagerS3(
                name -> {
                    if (calls.incrementAndGet() == 1) {
                        return new StallingStream();
                    }
                    return new ByteArrayInputStream(new byte[] {7});
                },
                () -> {},
                1,
                3,
                1L,
                100L)) {
            assertArrayEquals(
                    new byte[] {7}, manager.downloadAsync("b", "o").get().data());
            assertEquals(2, calls.get());
        }
    }

    @Test
    @DisplayName("Credentials are detected only when both the access id and the secret are set")
    void detectsCredentials() {
        assertTrue(ConcurrentDownloadManagerS3.hasCredentials("id", "secret"));
        assertFalse(ConcurrentDownloadManagerS3.hasCredentials(null, "secret"));
        assertFalse(ConcurrentDownloadManagerS3.hasCredentials("id", null));
        assertFalse(ConcurrentDownloadManagerS3.hasCredentials(" ", "secret"));
        assertFalse(ConcurrentDownloadManagerS3.hasCredentials("id", ""));
    }

    /** A stream whose read blocks until it is closed, like a stalled connection. */
    private static final class StallingStream extends InputStream {
        private final CountDownLatch closed = new CountDownLatch(1);

        @Override
        public int read() throws IOException {
            try {
                closed.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IOException("stream closed");
        }

        @Override
        public void close() {
            closed.countDown();
        }
    }

    private static Throwable rootOf(final Throwable t) {
        Throwable cur = t;
        while (cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur;
    }

    @Test
    @DisplayName("The client is told to make one attempt per request, so only this manager retries")
    void clientPolicyHasASingleAttempt() {
        final RetryPolicy policy = ConcurrentDownloadManagerS3.singleAttempt(12_345L);
        assertEquals(1, policy.maxAttempts());
        assertEquals(12_345L, policy.requestTimeoutMs());
    }
}
