// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.historic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIOException;

import edu.umd.cs.findbugs.annotations.NonNull;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.ReadOnlyFileSystemException;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.blocks.files.historic.BlockFileHistoricPlugin.MetricsHolder;
import org.hiero.metrics.LongCounter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link ZipArchiveCache}, exercised directly against small real zip files.
 */
class ZipArchiveCacheTest {
    /** The content of the entry of an archive after {@link #replaceZip(Path)}. */
    private static final String REPLACED_CONTENT = "replacement.zip";

    @TempDir
    private Path tempDir;

    private final MetricsHolder metrics = MetricsHolder.createMetrics(TestUtils.createMetrics());
    /** The hit counter of every cache created by the current test. */
    private final LongCounter.Measurement hits = metrics.zipCacheHitsCounter();
    /** The miss counter of every cache created by the current test. */
    private final LongCounter.Measurement misses = metrics.zipCacheMissesCounter();

    private void assertHitsAndMisses(final long expectedHits, final long expectedMisses) {
        assertThat(hits.get()).as("hits").isEqualTo(expectedHits);
        assertThat(misses.get()).as("misses").isEqualTo(expectedMisses);
    }

    /** Creates a zip with one entry, whose content is the name of the zip. */
    private Path createZip(final String name) throws IOException {
        final Path zip = tempDir.resolve(name);
        try (final ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(zip))) {
            out.putNextEntry(new ZipEntry("entry.txt"));
            out.write(name.getBytes());
            out.closeEntry();
        }
        return zip;
    }

    /** Replaces the zip with a new file at the same path, whose entry holds {@link #REPLACED_CONTENT}. */
    private void replaceZip(final Path zip) throws IOException {
        Files.move(createZip(REPLACED_CONTENT), zip, StandardCopyOption.REPLACE_EXISTING);
    }

    private static String readEntry(final ZipArchiveCache.ArchiveHandle handle) throws IOException {
        return Files.readString(handle.fileSystem().getPath("entry.txt"));
    }

    /** A cache that runs an action right after it first opens an archive, before the handle is inserted. */
    private abstract class InterruptedOpenCache extends ZipArchiveCache {
        /** Every filesystem this cache opened, in order. */
        final List<FileSystem> opened = new ArrayList<>();

        InterruptedOpenCache() {
            super(4, hits, misses);
        }

        abstract void afterFirstOpen() throws IOException;

        @Override
        FileSystem openArchive(@NonNull final Path zipFilePath) throws IOException {
            final FileSystem fileSystem = super.openArchive(zipFilePath);
            opened.add(fileSystem);
            if (opened.size() == 1) {
                afterFirstOpen();
            }
            return fileSystem;
        }
    }

    @Test
    @DisplayName("acquire() opens and caches an archive, and release keeps its filesystem open")
    void testAcquireCachesAndReleaseKeepsOpen() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(2, hits, misses);
        final Path zip = createZip("a.zip");

        final ZipArchiveCache.ArchiveHandle handle = cache.acquire(zip);
        assertThat(cache.size()).isEqualTo(1);
        assertThat(handle.fileSystem().isOpen()).isTrue();
        assertThat(Files.readString(handle.fileSystem().getPath("entry.txt"))).isEqualTo("a.zip");

        handle.close();
        assertThat(cache.size()).isEqualTo(1);
        assertThat(handle.fileSystem().isOpen()).isTrue();
        cache.close();
    }

    @Test
    @DisplayName("acquire() of an already cached archive returns the same shared handle")
    void testAcquireTwiceSharesHandle() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(2, hits, misses);
        final Path zip = createZip("a.zip");

        final ZipArchiveCache.ArchiveHandle first = cache.acquire(zip);
        final ZipArchiveCache.ArchiveHandle second = cache.acquire(zip);
        assertThat(second).isSameAs(first);
        assertThat(cache.size()).isEqualTo(1);
        first.close();
        second.close();
        cache.close();
    }

    @Test
    @DisplayName("acquire() of a missing archive or a directory returns null and leaves the cache unchanged")
    void testAcquireMissingArchiveReturnsNull() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(2, hits, misses);

        assertThat(cache.acquire(tempDir.resolve("missing.zip"))).isNull();
        assertThat(cache.acquire(tempDir)).isNull();
        assertThat(cache.size()).isZero();
    }

    @Test
    @DisplayName("acquire() of an invalid zip throws and leaves the cache unchanged")
    void testAcquireInvalidArchiveThrows() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(2, hits, misses);
        final Path corrupt = tempDir.resolve("corrupt.zip");
        Files.writeString(corrupt, "not a zip");

        assertThatIOException().isThrownBy(() -> cache.acquire(corrupt));
        assertThat(cache.size()).isZero();
    }

    @Test
    @DisplayName("Writing through a cached filesystem fails")
    void testCachedFilesystemIsReadOnly() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(2, hits, misses);
        try (final ZipArchiveCache.ArchiveHandle handle = cache.acquire(createZip("a.zip"))) {
            final Path entry = handle.fileSystem().getPath("entry.txt");
            assertThatExceptionOfType(ReadOnlyFileSystemException.class)
                    .isThrownBy(() -> Files.writeString(entry, "changed"));
        }
        cache.close();
    }

    @Test
    @DisplayName("Exceeding the bound evicts and closes the least-recently-used idle archive")
    void testLeastRecentlyUsedIdleArchiveIsEvicted() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(2, hits, misses);
        final Path zipA = createZip("a.zip");
        final Path zipB = createZip("b.zip");
        final Path zipC = createZip("c.zip");

        final ZipArchiveCache.ArchiveHandle a = cache.acquire(zipA);
        a.close();
        final ZipArchiveCache.ArchiveHandle b = cache.acquire(zipB);
        b.close();
        // touch A so B becomes the least recently used
        cache.acquire(zipA).close();
        final ZipArchiveCache.ArchiveHandle c = cache.acquire(zipC);
        c.close();

        assertThat(cache.size()).isEqualTo(2);
        assertThat(b.fileSystem().isOpen()).isFalse();
        assertThat(a.fileSystem().isOpen()).isTrue();
        assertThat(c.fileSystem().isOpen()).isTrue();
        cache.close();
    }

    @Test
    @DisplayName("An archive with outstanding references is never evicted, even over the bound")
    void testInUseArchiveIsNotEvicted() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(1, hits, misses);
        final ZipArchiveCache.ArchiveHandle held = cache.acquire(createZip("a.zip"));

        final ZipArchiveCache.ArchiveHandle other = cache.acquire(createZip("b.zip"));
        other.close();

        assertThat(cache.size()).isEqualTo(2);
        assertThat(held.fileSystem().isOpen()).isTrue();

        // once released it becomes evictable by the next insertion
        held.close();
        cache.acquire(createZip("c.zip")).close();
        assertThat(held.fileSystem().isOpen()).isFalse();
        cache.close();
    }

    @Test
    @DisplayName("evict() closes and removes an idle archive, and ignores an unknown one")
    void testEvictIdleArchive() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle handle = cache.acquire(zip);
        handle.close();

        cache.evict(tempDir.resolve("unknown.zip"));
        assertThat(cache.size()).isEqualTo(1);

        cache.evict(zip);
        assertThat(cache.size()).isZero();
        assertThat(handle.fileSystem().isOpen()).isFalse();
    }

    @Test
    @DisplayName("evict() removes an archive in use at once and closes it when its last reference is released")
    void testEvictInUseArchive() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle handle = cache.acquire(zip);

        cache.evict(zip);
        assertThat(cache.size()).isZero();
        assertThat(handle.fileSystem().isOpen()).isTrue();
        assertThat(Files.readString(handle.fileSystem().getPath("entry.txt"))).isEqualTo("a.zip");

        // a later acquire opens a fresh handle instead of the evicted one
        final ZipArchiveCache.ArchiveHandle fresh = cache.acquire(zip);
        assertThat(fresh).isNotSameAs(handle);
        fresh.close();

        handle.close();
        assertThat(handle.fileSystem().isOpen()).isFalse();
        assertThat(fresh.fileSystem().isOpen()).isTrue();
        cache.close();
    }

    @Test
    @DisplayName("After a zip is replaced at the same path, evict() closes the old file and the new one is served")
    void testEvictAfterReplaceSeesNewFile() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle stale = cache.acquire(zip);
        stale.close();

        replaceZip(zip);
        cache.evict(zip);

        assertThat(stale.fileSystem().isOpen()).isFalse();
        try (final ZipArchiveCache.ArchiveHandle fresh = cache.acquire(zip)) {
            assertThat(readEntry(fresh)).isEqualTo(REPLACED_CONTENT);
        }
        cache.close();
    }

    @Test
    @DisplayName("After a zip is replaced at the same path, acquire() alone serves the new file")
    void testAcquireAfterReplaceSeesNewFile() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle stale = cache.acquire(zip);
        stale.close();

        replaceZip(zip);

        try (final ZipArchiveCache.ArchiveHandle fresh = cache.acquire(zip)) {
            assertThat(readEntry(fresh)).isEqualTo(REPLACED_CONTENT);
        }
        assertThat(stale.fileSystem().isOpen()).isFalse();
        assertThat(cache.size()).isEqualTo(1);
        cache.close();
    }

    @Test
    @DisplayName("A reader of a replaced archive finishes on the old file while a new reader gets the new file")
    void testReplaceWhileInUse() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle stale = cache.acquire(zip);

        replaceZip(zip);

        final ZipArchiveCache.ArchiveHandle fresh = cache.acquire(zip);
        assertThat(readEntry(fresh)).isEqualTo(REPLACED_CONTENT);
        assertThat(cache.size()).isEqualTo(1);
        assertThat(stale.referenceCount()).isEqualTo(1);
        assertThat(readEntry(stale)).isEqualTo("a.zip");

        stale.close();
        assertThat(stale.fileSystem().isOpen()).isFalse();
        assertThat(fresh.fileSystem().isOpen()).isTrue();
        fresh.close();
        cache.close();
    }

    @Test
    @DisplayName("After an interrupted reader discards its handle, the next acquire() serves the archive again")
    void testAcquireAfterInterruptedReadReopensArchive() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle interrupted = cache.acquire(zip);

        Thread.currentThread().interrupt();
        try {
            assertThatExceptionOfType(ClosedByInterruptException.class).isThrownBy(() -> readEntry(interrupted));
        } finally {
            // clears the interrupt, so it cannot affect the rest of the test or later tests
            Thread.interrupted();
        }
        // the shared channel is closed for every reader, although the filesystem still reports itself as open
        assertThat(interrupted.fileSystem().isOpen()).isTrue();
        assertThatExceptionOfType(ClosedChannelException.class).isThrownBy(() -> readEntry(interrupted));

        interrupted.discard();
        assertThat(cache.size()).isZero();
        try (final ZipArchiveCache.ArchiveHandle fresh = cache.acquire(zip)) {
            assertThat(fresh).isNotSameAs(interrupted);
            assertThat(readEntry(fresh)).isEqualTo("a.zip");
        }
        assertHitsAndMisses(0, 2);

        // the discarded handle is closed by its last release
        assertThat(cache.openHandleCount()).isEqualTo(2);
        interrupted.close();
        assertThat(interrupted.fileSystem().isOpen()).isFalse();
        assertThat(cache.openHandleCount()).isEqualTo(1);
        cache.close();
    }

    @Test
    @DisplayName("An archive replaced between open and insertion is not served from the old file")
    void testReplacedBeforeInsert() throws IOException {
        final Path zip = createZip("a.zip");
        final InterruptedOpenCache cache = new InterruptedOpenCache() {
            @Override
            void afterFirstOpen() throws IOException {
                replaceZip(zip);
            }
        };

        final ZipArchiveCache.ArchiveHandle handle = cache.acquire(zip);

        assertThat(readEntry(handle)).isEqualTo(REPLACED_CONTENT);
        assertThat(handle.referenceCount()).isEqualTo(1);
        assertThat(cache.opened).hasSize(2);
        assertThat(cache.opened.getFirst().isOpen()).isFalse();
        assertThat(cache.size()).isEqualTo(1);
        // one call that opened the archive twice
        assertHitsAndMisses(0, 1);
        assertThat(cache.openHandleCount()).isEqualTo(1);
        handle.close();
        cache.close();
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("An archive deleted between open and insertion is closed and reported as missing")
    void testDeletedBeforeInsert() throws IOException {
        final Path zip = createZip("a.zip");
        final InterruptedOpenCache cache = new InterruptedOpenCache() {
            @Override
            void afterFirstOpen() throws IOException {
                Files.delete(zip);
            }
        };

        assertThat(cache.acquire(zip)).isNull();

        assertThat(cache.opened).hasSize(1);
        assertThat(cache.opened.getFirst().isOpen()).isFalse();
        assertThat(cache.size()).isZero();
        assertHitsAndMisses(0, 0);
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("An archive deleted just before it is opened is reported as missing")
    void testDeletedBeforeOpen() throws IOException {
        final Path zip = createZip("a.zip");
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses) {
            @Override
            FileSystem openArchive(@NonNull final Path zipFilePath) throws IOException {
                Files.delete(zipFilePath);
                return super.openArchive(zipFilePath);
            }
        };

        assertThat(cache.acquire(zip)).isNull();
        assertThat(cache.size()).isZero();
    }

    @Test
    @DisplayName("A reader that loses the insertion to a handle on a replaced file is not served from that handle")
    void testLostInsertToStaleHandle() throws IOException {
        final Path zip = createZip("a.zip");
        final InterruptedOpenCache cache = new InterruptedOpenCache() {
            @Override
            void afterFirstOpen() throws IOException {
                // another reader caches the old file first, and then the archive is replaced
                acquire(zip).close();
                replaceZip(zip);
            }
        };

        final ZipArchiveCache.ArchiveHandle handle = cache.acquire(zip);

        assertThat(readEntry(handle)).isEqualTo(REPLACED_CONTENT);
        assertThat(handle.referenceCount()).isEqualTo(1);
        assertThat(cache.opened).hasSize(3);
        assertThat(cache.opened.get(0).isOpen()).isFalse();
        assertThat(cache.opened.get(1).isOpen()).isFalse();
        assertThat(cache.size()).isEqualTo(1);
        // one miss for the other reader and one for this call, which opened the archive twice
        assertHitsAndMisses(0, 2);
        assertThat(cache.openHandleCount()).isEqualTo(1);
        handle.close();
        cache.close();
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("A cache closed between open and insertion serves nothing and closes the new filesystem")
    void testClosedBeforeInsert() throws IOException {
        final Path zip = createZip("a.zip");
        final InterruptedOpenCache cache = new InterruptedOpenCache() {
            @Override
            void afterFirstOpen() {
                close();
            }
        };

        assertThat(cache.acquire(zip)).isNull();

        assertThat(cache.opened).hasSize(1);
        assertThat(cache.opened.getFirst().isOpen()).isFalse();
        assertThat(cache.size()).isZero();
        assertHitsAndMisses(0, 0);
        // zero, and not negative, only if the filesystem was closed exactly once
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("close() closes every cached filesystem, and a later acquire() returns null and opens nothing")
    void testCloseClosesAll() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zipA = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle a = cache.acquire(zipA);
        final ZipArchiveCache.ArchiveHandle b = cache.acquire(createZip("b.zip"));

        cache.close();

        assertThat(cache.size()).isZero();
        assertThat(a.fileSystem().isOpen()).isFalse();
        assertThat(b.fileSystem().isOpen()).isFalse();
        assertThat(cache.acquire(zipA)).isNull();
        assertThat(cache.size()).isZero();
    }

    @Test
    @DisplayName("Releasing a reference after close() leaves the handle closed")
    void testReleaseAfterClose() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final ZipArchiveCache.ArchiveHandle handle = cache.acquire(createZip("a.zip"));

        cache.close();
        assertThat(handle.referenceCount()).isEqualTo(-1);

        handle.close();
        assertThat(handle.referenceCount()).isEqualTo(-1);
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("Each served acquire() counts as one hit or one miss")
    void testHitAndMissCounts() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zipA = createZip("a.zip");

        cache.acquire(zipA).close();
        assertHitsAndMisses(0, 1);
        cache.acquire(zipA).close();
        cache.acquire(zipA).close();
        assertHitsAndMisses(2, 1);
        cache.acquire(createZip("b.zip")).close();
        assertHitsAndMisses(2, 2);
        cache.close();
    }

    @Test
    @DisplayName("acquire() of a missing or invalid archive, or on a closed cache, counts nothing")
    void testUnservedAcquireCountsNothing() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path corrupt = tempDir.resolve("corrupt.zip");
        Files.writeString(corrupt, "not a zip");

        assertThat(cache.acquire(tempDir.resolve("missing.zip"))).isNull();
        assertThatIOException().isThrownBy(() -> cache.acquire(corrupt));
        cache.close();
        assertThat(cache.acquire(createZip("a.zip"))).isNull();

        assertHitsAndMisses(0, 0);
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("The open handle count includes a retired handle until its last release")
    void testOpenHandleCount() throws IOException {
        final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
        final Path zip = createZip("a.zip");
        final ZipArchiveCache.ArchiveHandle retired = cache.acquire(zip);

        cache.evict(zip);
        assertThat(cache.size()).isZero();
        assertThat(cache.openHandleCount()).isEqualTo(1);

        cache.acquire(zip).close();
        assertThat(cache.openHandleCount()).isEqualTo(2);

        retired.close();
        assertThat(cache.openHandleCount()).isEqualTo(cache.size()).isEqualTo(1);

        cache.close();
        assertThat(cache.openHandleCount()).isZero();
    }

    @Test
    @DisplayName("Concurrent first acquire of one archive yields a single shared handle with balanced ref counts")
    void testConcurrentAcquireOfSameArchive() throws Exception {
        final Path zip = createZip("a.zip");
        final int threadCount = 8;
        final ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            for (int round = 0; round < 50; round++) {
                final ZipArchiveCache cache = new ZipArchiveCache(4, hits, misses);
                final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                final List<Callable<ZipArchiveCache.ArchiveHandle>> tasks = new ArrayList<>();
                for (int t = 0; t < threadCount; t++) {
                    tasks.add(() -> {
                        barrier.await(10, TimeUnit.SECONDS);
                        return cache.acquire(zip);
                    });
                }
                final List<ZipArchiveCache.ArchiveHandle> handles = new ArrayList<>();
                for (final Future<ZipArchiveCache.ArchiveHandle> future :
                        executor.invokeAll(tasks, 30, TimeUnit.SECONDS)) {
                    handles.add(future.get());
                }

                assertThat(handles).allMatch(h -> h == handles.get(0));
                assertThat(cache.size()).isEqualTo(1);
                assertThat(handles.get(0).fileSystem().isOpen()).isTrue();
                // still referenced by all threads: evict removes it at once, but closes it only on the last release
                cache.evict(zip);
                assertThat(cache.size()).isZero();
                assertThat(handles.get(0).fileSystem().isOpen()).isTrue();
                handles.forEach(ZipArchiveCache.ArchiveHandle::close);
                assertThat(handles.get(0).fileSystem().isOpen()).isFalse();
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
