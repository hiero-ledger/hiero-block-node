// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.utils;

import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.hiero.block.tools.days.download.DownloadConstants;
import org.hiero.block.tools.records.model.unparsed.InMemoryFile;
import org.hiero.block.tools.utils.gcp.ConcurrentDownloadManager;
import org.hiero.block.tools.utils.gcp.ConcurrentDownloadManagerVirtualThreadsV3;
import org.hiero.block.tools.utils.s3.ConcurrentDownloadManagerS3;

/**
 * Creates the {@link ConcurrentDownloadManager} for the storage the environment points at.
 *
 * <p>When HMAC credentials are present ({@code GCS_HMAC_ACCESS_ID} and {@code GCS_HMAC_SECRET}), downloads
 * use S3-compatible access through the Bucky client, the same rule the day listing uses to pick its lister.
 * Otherwise downloads use Google Cloud Storage with Application Default Credentials.
 */
public final class DownloadManagerFactory {

    private DownloadManagerFactory() {}

    /**
     * Creates a download manager for the configured storage.
     *
     * @param initialConcurrency the starting number of downloads in flight (Google Cloud Storage only)
     * @param maxConcurrency the most downloads in flight at once
     * @return the manager; closing it also releases the underlying storage client
     */
    public static ConcurrentDownloadManager create(final int initialConcurrency, final int maxConcurrency) {
        return select(
                ConcurrentDownloadManagerS3.configuredInEnvironment(),
                () -> ConcurrentDownloadManagerS3.fromEnvironment(maxConcurrency),
                () -> googleCloudStorage(initialConcurrency, maxConcurrency));
    }

    /**
     * Picks the manager to create, and creates only that one.
     *
     * @param s3Configured whether the environment selects S3-compatible access
     * @param s3 creates the S3-compatible manager
     * @param gcs creates the Google Cloud Storage manager
     * @return the manager from {@code s3} when S3-compatible access is configured, otherwise from {@code gcs}
     */
    static ConcurrentDownloadManager select(
            final boolean s3Configured,
            final Supplier<ConcurrentDownloadManager> s3,
            final Supplier<ConcurrentDownloadManager> gcs) {
        return s3Configured ? s3.get() : gcs.get();
    }

    private static ConcurrentDownloadManager googleCloudStorage(
            final int initialConcurrency, final int maxConcurrency) {
        // HTTP transport for stability
        final Storage storage = StorageOptions.http()
                .setProjectId(DownloadConstants.GCP_PROJECT_ID)
                .build()
                .getService();
        return new StorageOwningManager(
                ConcurrentDownloadManagerVirtualThreadsV3.newBuilder(storage)
                        .setInitialConcurrency(initialConcurrency)
                        .setMaxConcurrency(maxConcurrency)
                        .build(),
                storage);
    }

    /** Closes the Google Cloud Storage client together with the manager that uses it. */
    static final class StorageOwningManager implements ConcurrentDownloadManager {
        private final ConcurrentDownloadManager delegate;
        private final Storage storage;

        StorageOwningManager(final ConcurrentDownloadManager delegate, final Storage storage) {
            this.delegate = delegate;
            this.storage = storage;
        }

        @Override
        public CompletableFuture<InMemoryFile> downloadAsync(final String bucketName, final String objectName) {
            return delegate.downloadAsync(bucketName, objectName);
        }

        @Override
        public long getBytesDownloaded() {
            return delegate.getBytesDownloaded();
        }

        @Override
        public long getObjectsCompleted() {
            return delegate.getObjectsCompleted();
        }

        @Override
        public int getCurrentConcurrency() {
            return delegate.getCurrentConcurrency();
        }

        @Override
        public int getMaxConcurrency() {
            return delegate.getMaxConcurrency();
        }

        @Override
        public void close() {
            try {
                delegate.close();
            } catch (final Exception e) {
                throw new IllegalStateException("Failed to close the download manager", e);
            } finally {
                try {
                    storage.close();
                } catch (final Exception e) {
                    throw new IllegalStateException("Failed to close the storage client", e);
                }
            }
        }
    }
}
