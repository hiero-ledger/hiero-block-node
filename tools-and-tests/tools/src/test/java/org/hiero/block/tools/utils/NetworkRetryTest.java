// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class NetworkRetryTest {

    private final AtomicLong now = new AtomicLong();
    private final List<Long> sleeps = new ArrayList<>();

    /** A retry helper whose sleeps advance a fake clock instead of waiting. */
    private NetworkRetry retry(final Duration maxOutage) {
        return new NetworkRetry(
                maxOutage,
                Duration.ofSeconds(5),
                Duration.ofSeconds(40),
                millis -> {
                    sleeps.add(millis);
                    now.addAndGet(millis);
                },
                now::get);
    }

    private static UncheckedIOException dnsFailure() {
        return new UncheckedIOException(new IOException(
                "Failed after 5 retries: mainnet-public.mirrornode.hedera.com",
                new UnknownHostException("mainnet-public.mirrornode.hedera.com")));
    }

    @Test
    @DisplayName("A step that succeeds runs once without waiting")
    void successRunsOnce() throws IOException, InterruptedException {
        final AtomicInteger calls = new AtomicInteger();
        final String result = retry(Duration.ofMinutes(1)).call("step", () -> {
            calls.incrementAndGet();
            return "done";
        });
        assertEquals("done", result);
        assertEquals(1, calls.get());
        assertTrue(sleeps.isEmpty());
    }

    @Test
    @DisplayName("A DNS failure is retried with doubling backoff until the step succeeds")
    void transientFailureIsRetried() throws IOException, InterruptedException {
        final AtomicInteger calls = new AtomicInteger();
        final String result = retry(Duration.ofMinutes(10)).call("step", () -> {
            if (calls.incrementAndGet() < 5) {
                throw dnsFailure();
            }
            return "back";
        });
        assertEquals("back", result);
        assertEquals(5, calls.get());
        assertEquals(List.of(5_000L, 10_000L, 20_000L, 40_000L), sleeps);
    }

    @Test
    @DisplayName("The backoff stops growing at the maximum")
    void backoffIsCapped() throws IOException, InterruptedException {
        final AtomicInteger calls = new AtomicInteger();
        retry(Duration.ofHours(1)).call("step", () -> {
            if (calls.incrementAndGet() < 8) {
                throw dnsFailure();
            }
            return null;
        });
        assertEquals(List.of(5_000L, 10_000L, 20_000L, 40_000L, 40_000L, 40_000L, 40_000L), sleeps);
    }

    @Test
    @DisplayName("A failure that is not a network error is rethrown at once")
    void otherFailureIsRethrown() {
        final IllegalStateException failure = new IllegalStateException("bad data");
        final AtomicInteger calls = new AtomicInteger();
        final IllegalStateException thrown = assertThrows(
                IllegalStateException.class, () -> retry(Duration.ofMinutes(1)).call("step", () -> {
                    calls.incrementAndGet();
                    throw failure;
                }));
        assertSame(failure, thrown);
        assertEquals(1, calls.get());
        assertTrue(sleeps.isEmpty());
    }

    @Test
    @DisplayName("An outage longer than the maximum rethrows the failure")
    void outageIsGivenUpAfterTheMaximum() {
        final AtomicInteger calls = new AtomicInteger();
        final UncheckedIOException failure = dnsFailure();
        final UncheckedIOException thrown = assertThrows(
                UncheckedIOException.class, () -> retry(Duration.ofSeconds(30)).call("step", () -> {
                    calls.incrementAndGet();
                    throw failure;
                }));
        assertSame(failure, thrown);
        // failures at 0 s, 5 s and 15 s are retried; the one at 35 s is past the 30 s maximum
        assertEquals(4, calls.get());
    }

    @Test
    @DisplayName("A zero maximum retries for ever")
    void zeroMaximumRetriesForEver() throws IOException, InterruptedException {
        final AtomicInteger calls = new AtomicInteger();
        retry(Duration.ZERO).call("step", () -> {
            if (calls.incrementAndGet() < 50) {
                throw dnsFailure();
            }
            return null;
        });
        assertEquals(50, calls.get());
    }

    @Test
    @DisplayName("Each call starts a new outage clock")
    void outageClockRestartsPerCall() throws IOException, InterruptedException {
        final NetworkRetry retry = retry(Duration.ofSeconds(30));
        for (int round = 0; round < 3; round++) {
            final AtomicInteger calls = new AtomicInteger();
            retry.call("step", () -> {
                if (calls.incrementAndGet() < 3) {
                    throw dnsFailure();
                }
                return null;
            });
        }
        assertEquals(6, sleeps.size());
    }

    @Test
    @DisplayName("Network errors are told apart through the cause chain")
    void classifiesFailures() {
        assertTrue(NetworkRetry.isTransient(dnsFailure()));
        assertTrue(NetworkRetry.isTransient(new RuntimeException(new SocketTimeoutException("read timed out"))));
        assertTrue(NetworkRetry.isTransient(new IllegalStateException("x", new ConnectException("refused"))));
        assertTrue(NetworkRetry.isTransient(new IOException("Connection reset by peer")));
        assertFalse(NetworkRetry.isTransient(new IllegalArgumentException("bad")));
        assertFalse(NetworkRetry.isTransient(new IOException("disk full")));
        assertFalse(NetworkRetry.isTransient(new RuntimeException("no cause")));
    }

    @Test
    @DisplayName("An interrupt while waiting stops the retries")
    void interruptStopsRetries() {
        final NetworkRetry retry = new NetworkRetry(
                Duration.ofMinutes(1),
                Duration.ofSeconds(5),
                Duration.ofSeconds(40),
                millis -> {
                    throw new InterruptedException();
                },
                now::get);
        assertThrows(
                InterruptedException.class,
                () -> retry.call("step", () -> {
                    throw dnsFailure();
                }));
    }
}
