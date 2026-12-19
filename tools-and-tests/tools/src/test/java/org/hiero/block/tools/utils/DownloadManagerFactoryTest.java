// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.storage.Storage;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.hiero.block.tools.records.model.unparsed.InMemoryFile;
import org.hiero.block.tools.utils.DownloadManagerFactory.StorageOwningManager;
import org.hiero.block.tools.utils.gcp.ConcurrentDownloadManager;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class DownloadManagerFactoryTest {

    /** A manager that records how often it was closed and can fail to close. */
    private static final class StubManager implements ConcurrentDownloadManager {
        private final AtomicInteger closes = new AtomicInteger();
        private final boolean failOnClose;

        private StubManager(final boolean failOnClose) {
            this.failOnClose = failOnClose;
        }

        @Override
        public CompletableFuture<InMemoryFile> downloadAsync(final String bucketName, final String objectName) {
            return CompletableFuture.completedFuture(new InMemoryFile(Path.of(objectName), new byte[] {1, 2, 3}));
        }

        @Override
        public long getBytesDownloaded() {
            return 7L;
        }

        @Override
        public long getObjectsCompleted() {
            return 3L;
        }

        @Override
        public int getCurrentConcurrency() {
            return 5;
        }

        @Override
        public int getMaxConcurrency() {
            return 9;
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            if (failOnClose) {
                throw new IllegalArgumentException("close failed");
            }
        }
    }

    /** A storage client whose only observable behaviour is being closed. */
    private static Storage storage(final AtomicBoolean closed, final boolean failOnClose) {
        return (Storage) Proxy.newProxyInstance(
                Storage.class.getClassLoader(), new Class<?>[] {Storage.class}, (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        closed.set(true);
                        if (failOnClose) {
                            throw new IllegalArgumentException("storage close failed");
                        }
                    }
                    return null;
                });
    }

    @Nested
    @DisplayName("Choosing the storage")
    class Selection {

        @Test
        @DisplayName("Credentials in the environment select S3 and create nothing for Google Cloud Storage")
        void s3WhenConfigured() {
            final StubManager s3 = new StubManager(false);
            final AtomicBoolean gcsCreated = new AtomicBoolean();
            final ConcurrentDownloadManager chosen = DownloadManagerFactory.select(true, () -> s3, () -> {
                gcsCreated.set(true);
                return new StubManager(false);
            });
            assertSame(s3, chosen);
            assertFalse(gcsCreated.get());
        }

        @Test
        @DisplayName("No credentials select Google Cloud Storage and create nothing for S3")
        void gcsWhenNotConfigured() {
            final StubManager gcs = new StubManager(false);
            final AtomicBoolean s3Created = new AtomicBoolean();
            final ConcurrentDownloadManager chosen = DownloadManagerFactory.select(
                    false,
                    () -> {
                        s3Created.set(true);
                        return new StubManager(false);
                    },
                    () -> gcs);
            assertSame(gcs, chosen);
            assertFalse(s3Created.get());
        }
    }

    @Nested
    @DisplayName("The manager that owns the Google Cloud Storage client")
    class OwningManager {

        @Test
        @DisplayName("Downloads and counters go to the wrapped manager")
        void delegates() throws Exception {
            final StorageOwningManager manager =
                    new StorageOwningManager(new StubManager(false), storage(new AtomicBoolean(), false));
            assertEquals(3, manager.downloadAsync("bucket", "a/b.rcd.gz").get().data().length);
            assertEquals(7L, manager.getBytesDownloaded());
            assertEquals(3L, manager.getObjectsCompleted());
            assertEquals(5, manager.getCurrentConcurrency());
            assertEquals(9, manager.getMaxConcurrency());
        }

        @Test
        @DisplayName("Closing it closes the manager and the storage client")
        void closesBoth() {
            final StubManager delegate = new StubManager(false);
            final AtomicBoolean storageClosed = new AtomicBoolean();
            new StorageOwningManager(delegate, storage(storageClosed, false)).close();
            assertEquals(1, delegate.closes.get());
            assertTrue(storageClosed.get());
        }

        @Test
        @DisplayName("A manager that fails to close still has its storage client closed")
        void closesStorageWhenTheManagerFails() {
            final StubManager delegate = new StubManager(true);
            final AtomicBoolean storageClosed = new AtomicBoolean();
            final StorageOwningManager manager = new StorageOwningManager(delegate, storage(storageClosed, false));
            final IllegalStateException e = assertThrows(IllegalStateException.class, manager::close);
            assertEquals("Failed to close the download manager", e.getMessage());
            assertTrue(storageClosed.get());
        }

        @Test
        @DisplayName("A storage client that fails to close is reported")
        void reportsAStorageFailure() {
            final StorageOwningManager manager =
                    new StorageOwningManager(new StubManager(false), storage(new AtomicBoolean(), true));
            final IllegalStateException e = assertThrows(IllegalStateException.class, manager::close);
            assertEquals("Failed to close the storage client", e.getMessage());
        }
    }
}
