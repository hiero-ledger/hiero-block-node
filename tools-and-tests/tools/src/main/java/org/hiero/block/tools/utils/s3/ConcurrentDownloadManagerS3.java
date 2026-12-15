// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.utils.s3;

import com.hedera.bucky.S3Client;
import com.hedera.bucky.S3ResponseException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import org.hiero.block.tools.records.model.unparsed.InMemoryFile;
import org.hiero.block.tools.utils.gcp.ConcurrentDownloadManager;

/**
 * Downloads small objects from any S3-compatible bucket using the Hedera Bucky client.
 *
 * <p>The manager reads from the single bucket its {@link S3Client} was created for, so the bucket name
 * passed to {@link #downloadAsync(String, String)} is ignored. The number of downloads in flight is bounded
 * by a fixed limit. A failed download is retried with exponential backoff when the failure is transient (a
 * network error, a throttling response or a server error). A missing object fails the future with a
 * {@link FileNotFoundException} and is not retried.
 */
public final class ConcurrentDownloadManagerS3 implements ConcurrentDownloadManager {

    /** Default number of attempts for one object. */
    public static final int DEFAULT_MAX_ATTEMPTS = 5;

    /** Default delay before the first retry, in milliseconds. */
    public static final long DEFAULT_INITIAL_BACKOFF_MS = 500L;

    /** The longest delay between two attempts, in milliseconds. */
    private static final long MAX_BACKOFF_MS = 15_000L;

    /** Opens the stream of an object; {@code null} when the object does not exist. */
    @FunctionalInterface
    interface ObjectOpener {
        InputStream open(String objectName) throws IOException, S3ResponseException;
    }

    private final ObjectOpener opener;
    private final Runnable onClose;
    private final int maxConcurrency;
    private final int maxAttempts;
    private final long initialBackoffMs;
    private final Semaphore gate;
    private final ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicLong bytesDownloaded = new AtomicLong();
    private final AtomicLong objectsCompleted = new AtomicLong();
    private volatile boolean closed;

    /**
     * Creates a manager over an existing client. The manager closes the client when it is closed.
     *
     * @param s3Client the client of the bucket to read
     * @param maxConcurrency the most downloads in flight at once, at least 1
     */
    public ConcurrentDownloadManagerS3(final S3Client s3Client, final int maxConcurrency) {
        this(s3Client, maxConcurrency, DEFAULT_MAX_ATTEMPTS, DEFAULT_INITIAL_BACKOFF_MS);
    }

    /**
     * Creates a manager over an existing client. The manager closes the client when it is closed.
     *
     * @param s3Client the client of the bucket to read
     * @param maxConcurrency the most downloads in flight at once, at least 1
     * @param maxAttempts the most attempts for one object, at least 1
     * @param initialBackoffMs the delay before the first retry, in milliseconds
     */
    public ConcurrentDownloadManagerS3(
            final S3Client s3Client, final int maxConcurrency, final int maxAttempts, final long initialBackoffMs) {
        this(s3Client::openObjectStream, s3Client::close, maxConcurrency, maxAttempts, initialBackoffMs);
    }

    ConcurrentDownloadManagerS3(
            final ObjectOpener opener,
            final Runnable onClose,
            final int maxConcurrency,
            final int maxAttempts,
            final long initialBackoffMs) {
        if (maxConcurrency < 1 || maxAttempts < 1) {
            throw new IllegalArgumentException("maxConcurrency and maxAttempts must be at least 1");
        }
        this.opener = opener;
        this.onClose = onClose;
        this.maxConcurrency = maxConcurrency;
        this.maxAttempts = maxAttempts;
        this.initialBackoffMs = initialBackoffMs;
        this.gate = new Semaphore(maxConcurrency);
    }

    /**
     * Creates a manager for the bucket described by the environment: {@code GCS_ENDPOINT} (default
     * {@code https://storage.googleapis.com}), {@code GCS_HMAC_ACCESS_ID}, {@code GCS_HMAC_SECRET},
     * {@code GCS_BUCKET_NAME} and the optional {@code GCS_REGION} (default {@code us-east-1}). The variable
     * names are kept from the S3 bucket lister, so one set of variables configures both.
     *
     * @param maxConcurrency the most downloads in flight at once
     * @return the manager
     * @throws IllegalArgumentException if a required variable is missing
     */
    public static ConcurrentDownloadManagerS3 fromEnvironment(final int maxConcurrency) {
        final String endpoint = System.getenv().getOrDefault("GCS_ENDPOINT", "https://storage.googleapis.com");
        final String region = System.getenv().getOrDefault("GCS_REGION", "us-east-1");
        final String accessKey = required("GCS_HMAC_ACCESS_ID");
        final String secretKey = required("GCS_HMAC_SECRET");
        final String bucketName = required("GCS_BUCKET_NAME");
        System.out.println("[ConcurrentDownloadManagerS3] Using S3-compatible access with endpoint: " + endpoint);
        System.out.println("[ConcurrentDownloadManagerS3] Bucket: " + bucketName);
        try {
            return new ConcurrentDownloadManagerS3(
                    new S3Client(region, endpoint, bucketName, accessKey, secretKey), maxConcurrency);
        } catch (final Exception e) {
            throw new IllegalStateException("Failed to create the S3 client", e);
        }
    }

    private static String required(final String name) {
        final String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required environment variable: " + name);
        }
        return value;
    }

    /**
     * Whether the environment holds HMAC credentials, which selects S3-compatible access.
     *
     * @return {@code true} when both {@code GCS_HMAC_ACCESS_ID} and {@code GCS_HMAC_SECRET} are set
     */
    public static boolean configuredInEnvironment() {
        final String accessId = System.getenv("GCS_HMAC_ACCESS_ID");
        final String secret = System.getenv("GCS_HMAC_SECRET");
        return accessId != null && !accessId.isBlank() && secret != null && !secret.isBlank();
    }

    @Override
    public CompletableFuture<InMemoryFile> downloadAsync(final String bucketName, final String objectName) {
        if (closed) {
            throw new IllegalStateException("Download manager is closed");
        }
        return CompletableFuture.supplyAsync(() -> downloadWithRetry(objectName), exec);
    }

    private InMemoryFile downloadWithRetry(final String objectName) {
        gate.acquireUninterruptibly();
        try {
            long backoffMs = initialBackoffMs;
            for (int attempt = 1; ; attempt++) {
                try {
                    final byte[] data = download(objectName);
                    bytesDownloaded.addAndGet(data.length);
                    objectsCompleted.incrementAndGet();
                    return new InMemoryFile(Path.of(objectName), data);
                } catch (final FileNotFoundException e) {
                    throw new UncheckedIOException(e);
                } catch (final IOException | S3ResponseException | UncheckedIOException e) {
                    if (attempt >= maxAttempts || closed || !isTransient(e)) {
                        throw new RuntimeException("Download of " + objectName + " failed", e);
                    }
                    sleep(backoffMs);
                    backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
                }
            }
        } finally {
            gate.release();
        }
    }

    private byte[] download(final String objectName) throws IOException, S3ResponseException {
        try (InputStream in = opener.open(objectName)) {
            if (in == null) {
                throw new FileNotFoundException("Object not found: " + objectName);
            }
            return in.readAllBytes();
        }
    }

    /** A network error, a throttling response or a server error may succeed on another attempt. */
    private static boolean isTransient(final Exception e) {
        final boolean transientFailure;
        if (e instanceof S3ResponseException response) {
            final int status = response.getResponseStatusCode();
            transientFailure = status == 429 || status >= 500;
        } else {
            transientFailure = true;
        }
        return transientFailure;
    }

    private static void sleep(final long millis) {
        try {
            Thread.sleep(millis);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting to retry a download", e);
        }
    }

    @Override
    public long getBytesDownloaded() {
        return bytesDownloaded.get();
    }

    @Override
    public long getObjectsCompleted() {
        return objectsCompleted.get();
    }

    @Override
    public int getCurrentConcurrency() {
        return maxConcurrency;
    }

    @Override
    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    @Override
    public void close() {
        closed = true;
        exec.shutdownNow();
        onClose.run();
    }
}
