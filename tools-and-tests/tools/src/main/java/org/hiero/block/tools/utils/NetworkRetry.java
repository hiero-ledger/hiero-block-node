// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.utils;

import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import javax.net.ssl.SSLException;

/**
 * Retries a step of a long-running command while the network is down, so a transient DNS or connectivity
 * outage does not terminate the process.
 *
 * <p>A failure is transient when its cause chain holds a network error: an unknown host, a connection that
 * cannot be made or was reset, a timeout. Any other failure is rethrown at once. A transient failure waits
 * with exponential backoff, capped, and tries again until the step succeeds or the outage has lasted longer
 * than the configured maximum. The outage clock starts at the first failure of a step and restarts with
 * every step, so a step that succeeds ends the outage.
 */
public final class NetworkRetry {

    /** A step that may fail. */
    @FunctionalInterface
    public interface Step<T> {
        T run() throws IOException, InterruptedException;
    }

    /** Pauses the thread; replaced in tests. */
    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    /** Reads the time in milliseconds; replaced in tests. */
    @FunctionalInterface
    interface Clock {
        long nowMillis();
    }

    private final Duration maxOutage;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final Sleeper sleeper;
    private final Clock clock;

    /**
     * Creates a retry helper.
     *
     * @param maxOutage how long one outage may last before the failure is rethrown; zero or negative retries
     *     for ever
     * @param initialBackoff the wait after the first failure
     * @param maxBackoff the longest wait between two attempts
     */
    public NetworkRetry(final Duration maxOutage, final Duration initialBackoff, final Duration maxBackoff) {
        this(maxOutage, initialBackoff, maxBackoff, Thread::sleep, System::currentTimeMillis);
    }

    NetworkRetry(
            final Duration maxOutage,
            final Duration initialBackoff,
            final Duration maxBackoff,
            final Sleeper sleeper,
            final Clock clock) {
        this.maxOutage = maxOutage;
        this.initialBackoffMs = Math.max(1L, initialBackoff.toMillis());
        this.maxBackoffMs = Math.max(this.initialBackoffMs, maxBackoff.toMillis());
        this.sleeper = sleeper;
        this.clock = clock;
    }

    /**
     * Runs a step, retrying it while the failure is a transient network error.
     *
     * @param description what the step does, for the log
     * @param step the step
     * @param <T> the result type
     * @return the result of the step
     * @throws IOException the failure of the step when it is not transient or when the outage lasted longer
     *     than the maximum
     * @throws InterruptedException when the thread is interrupted
     */
    public <T> T call(final String description, final Step<T> step) throws IOException, InterruptedException {
        long outageStartMs = -1L;
        long backoffMs = initialBackoffMs;
        while (true) {
            try {
                return step.run();
            } catch (final IOException | RuntimeException e) {
                if (!isTransient(e)) {
                    throw e;
                }
                final long now = clock.nowMillis();
                if (outageStartMs < 0) {
                    outageStartMs = now;
                }
                final long outageMs = now - outageStartMs;
                if (maxOutage.toMillis() > 0 && outageMs >= maxOutage.toMillis()) {
                    System.err.printf(
                            "[network] %s still failing after %d s, giving up: %s%n",
                            description, outageMs / 1000, rootMessage(e));
                    throw e;
                }
                System.err.printf(
                        "[network] %s failed (%s), retrying in %.1f s, outage so far %d s%n",
                        description, rootMessage(e), backoffMs / 1000.0, outageMs / 1000);
                sleeper.sleep(backoffMs);
                backoffMs = Math.min(backoffMs * 2, maxBackoffMs);
            }
        }
    }

    /**
     * Runs a step that returns nothing, retrying it while the failure is a transient network error.
     *
     * @param description what the step does, for the log
     * @param step the step
     * @throws IOException as for {@link #call(String, Step)}
     * @throws InterruptedException as for {@link #call(String, Step)}
     */
    public void run(final String description, final VoidStep step) throws IOException, InterruptedException {
        call(description, () -> {
            step.run();
            return null;
        });
    }

    /** A step with no result. */
    @FunctionalInterface
    public interface VoidStep {
        void run() throws IOException, InterruptedException;
    }

    /**
     * Whether a failure is a transient network error: its cause chain holds an unknown host, a refused,
     * reset or unreachable connection, a timeout or a TLS handshake failure.
     *
     * @param failure the failure
     * @return {@code true} when retrying may succeed once the network is back
     */
    public static boolean isTransient(final Throwable failure) {
        boolean transientFailure = false;
        Throwable cause = failure;
        // a bound stops a cycle in the cause chain
        for (int depth = 0; cause != null && depth < 20 && !transientFailure; depth++) {
            transientFailure = cause instanceof UnknownHostException
                    || cause instanceof SocketTimeoutException
                    || cause instanceof ConnectException
                    || cause instanceof NoRouteToHostException
                    || cause instanceof SSLException
                    || (cause instanceof SocketException)
                    || (cause instanceof IOException && isConnectionMessage(cause.getMessage()));
            cause = cause.getCause() == cause ? null : cause.getCause();
        }
        return transientFailure;
    }

    private static boolean isConnectionMessage(final String message) {
        return message != null
                && (message.contains("Connection reset")
                        || message.contains("Connection refused")
                        || message.contains("Network is unreachable")
                        || message.contains("Broken pipe")
                        || message.contains("timed out"));
    }

    private static String rootMessage(final Throwable failure) {
        Throwable root = failure;
        for (int depth = 0; root.getCause() != null && root.getCause() != root && depth < 20; depth++) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
