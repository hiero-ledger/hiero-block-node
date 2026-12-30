// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.blocks.files.historic;

import static java.lang.System.Logger.Level.WARNING;

import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.hiero.metrics.LongCounter;

/**
 * A small, bounded, lock-free cache of open zip archive filesystems, keyed by archive path and reference-counted
 * across concurrently active readers. Used by {@link ZipBlockArchive} to back {@link CachedZipBlockAccessor}, so
 * that consecutive reads from the same archive (the common case, since archives typically hold many thousands of
 * blocks) reuse one open filesystem instead of each accessor opening and indexing its own.
 * <p>
 * Callers {@link #acquire} an {@link ArchiveHandle} and release it with {@link ArchiveHandle#close()}. Releasing
 * does not close the underlying filesystem; it stays cached for reuse until evicted.
 * <p>
 * <b>Reference counting.</b> There are no locks. Each handle's reference count is an {@link AtomicInteger} with one
 * sentinel: {@link #CLOSED} (negative) means the handle has been claimed for closing.
 * <ul>
 *   <li>Taking a reference is a compare-and-set loop that increments only while the count is zero or more.</li>
 *   <li>Releasing a reference is a compare-and-set loop that decrements only while the count is above zero, so it
 *   does nothing on a handle that {@link #close()} has already closed.</li>
 *   <li>Claiming a handle for closing is a single compare-and-set from zero to {@link #CLOSED}. It only succeeds
 *   while nobody holds a reference, and after it succeeds nobody can take one.</li>
 * </ul>
 * So a filesystem is never closed while a reader holds a reference, except by {@link #close()}, which sets
 * {@link #CLOSED} unconditionally. Only the transition into {@link #CLOSED} closes a filesystem, so each one is
 * closed exactly once.
 * <p>
 * <b>Deleted and replaced archives.</b> An open filesystem keeps reading the file it was opened on, even after that
 * file is deleted or replaced at the same path. {@link #evict} retires the handle of such an archive: the handle
 * leaves the cache at once and is closed when its last reader releases it. Each handle also stores the
 * {@linkplain BasicFileAttributes#fileKey() file key} of its file. {@link #acquire} compares it with the key of the
 * file now at the path, both on a hit and after inserting a new handle, which covers a reader that opens the old
 * file and inserts its handle only after {@link #evict} has run. Where the platform has no file keys the comparison
 * is skipped, and {@link #evict} alone applies.
 */
class ZipArchiveCache {
    /** Reference count sentinel marking a handle that has been claimed for closing. */
    private static final int CLOSED = -1;
    /** Archives are never written through the cache; opening them read-only makes any attempt fail at once. */
    private static final Map<String, String> READ_ONLY = Map.of("accessMode", "readOnly");

    /** The logger for this class. */
    private final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** Maximum number of open archive filesystems to keep cached. */
    private final int maxCachedArchives;
    /** Open archive filesystems, keyed by archive path. */
    private final Map<Path, ArchiveHandle> openArchives = new ConcurrentHashMap<>();
    /** Number of filesystems opened and not yet closed, including retired ones that are no longer cached. */
    private final AtomicInteger openHandles = new AtomicInteger();
    /** Counts the calls to {@link #acquire} served without opening the archive. */
    private final LongCounter.Measurement cacheHits;
    /** Counts the calls to {@link #acquire} that opened the archive and returned a handle. */
    private final LongCounter.Measurement cacheMisses;
    /** Set when the owning plugin stops; nothing is handed out or left open after that. */
    private volatile boolean closed;

    /**
     * @param maxCachedArchives maximum number of open archive filesystems to keep cached
     * @param cacheHits counter for the reads served from a cached handle
     * @param cacheMisses counter for the reads that opened the archive
     */
    ZipArchiveCache(
            final int maxCachedArchives,
            @NonNull final LongCounter.Measurement cacheHits,
            @NonNull final LongCounter.Measurement cacheMisses) {
        this.maxCachedArchives = maxCachedArchives;
        this.cacheHits = Objects.requireNonNull(cacheHits);
        this.cacheMisses = Objects.requireNonNull(cacheMisses);
    }

    /**
     * A shared, reference-counted handle to an open zip archive filesystem. Multiple concurrent
     * {@link CachedZipBlockAccessor}s reading from the same archive hold a reference to the same handle.
     * <p>
     * {@link #close()} releases the caller's reference; it does not necessarily close the underlying filesystem.
     * Not {@code static} so it can call back into the enclosing cache to release itself.
     */
    final class ArchiveHandle implements AutoCloseable {
        private final Path zipFilePath;
        private final FileSystem fileSystem;
        /** Identifies the file this handle was opened on, or {@code null} if the platform has no file keys. */
        @Nullable
        private final Object fileKey;
        /** Number of active references, or {@link #CLOSED} once claimed for closing. */
        private final AtomicInteger refCount;
        /** {@link System#nanoTime()} of the last acquire or release, for LRU ordering. */
        private volatile long lastUsed;
        /** Set once the handle must not be reused; the last release of a retired handle closes it. */
        private volatile boolean retired;

        /** Creates a handle with one reference, held by the caller. */
        private ArchiveHandle(
                @NonNull final Path zipFilePath, @NonNull final FileSystem fileSystem, @Nullable final Object fileKey) {
            this.zipFilePath = zipFilePath;
            this.fileSystem = fileSystem;
            this.fileKey = fileKey;
            this.refCount = new AtomicInteger(1);
            this.lastUsed = System.nanoTime();
        }

        FileSystem fileSystem() {
            return fileSystem;
        }

        /** Returns the number of active references, or -1 once closed. Package-private for testing. */
        int referenceCount() {
            return refCount.get();
        }

        /** Takes a reference unless the handle is already claimed for closing. Returns whether it did. */
        private boolean tryAcquire() {
            boolean taken = false;
            int current = refCount.get();
            while (!taken && current >= 0) {
                taken = refCount.compareAndSet(current, current + 1);
                if (!taken) {
                    current = refCount.get();
                }
            }
            if (taken) {
                lastUsed = System.nanoTime();
            }
            return taken;
        }

        /**
         * Takes this handle out of the cache, so the next {@link ZipArchiveCache#acquire} opens the archive again.
         * Must be called when a read fails with a {@link ClosedChannelException}: interrupting a thread during a
         * read closes the channel that all readers of the archive share, but the filesystem still reports itself
         * as open. Does not release the caller's reference.
         */
        void discard() {
            retire(this);
        }

        @Override
        public void close() {
            release(this);
        }
    }

    /**
     * Acquires a shared reference to an open filesystem on the file that is at the given path now, opening and
     * caching it if needed. Every handle returned must be released with exactly one {@link ArchiveHandle#close()}
     * call.
     * <p>
     * A call that returns a handle counts once: as a miss if it opened the archive at any point, even if it then
     * used another handle, and as a hit otherwise. A call that returns {@code null} or throws is not counted.
     *
     * @param zipFilePath the path to the zip archive
     * @return a handle with a reference already counted for the caller, or {@code null} if the archive does not
     * exist or this cache is closed
     * @throws IOException if the archive exists but cannot be opened
     */
    @Nullable
    ArchiveHandle acquire(@NonNull final Path zipFilePath) throws IOException {
        ArchiveHandle acquired = null;
        boolean archiveExists = true;
        boolean archiveOpened = false;
        while (acquired == null && archiveExists && !closed) {
            // Read again on every pass: a key kept from an earlier pass would retire a fresh handle.
            final BasicFileAttributes attributes = readArchiveAttributes(zipFilePath);
            archiveExists = attributes != null;
            if (archiveExists) {
                final ArchiveHandle cached = openArchives.get(zipFilePath);
                if (cached != null) {
                    acquired = acquireCached(cached, attributes.fileKey());
                } else {
                    archiveOpened = true;
                    acquired = openAndInsert(zipFilePath, attributes.fileKey());
                }
            }
        }
        if (acquired != null) {
            if (archiveOpened) {
                cacheMisses.increment();
            } else {
                cacheHits.increment();
            }
        }
        return acquired;
    }

    /**
     * Opens an archive's filesystem, which reads and indexes its whole central directory. Package-private so tests
     * can act between the open and the insertion into the cache.
     */
    FileSystem openArchive(@NonNull final Path zipFilePath) throws IOException {
        return FileSystems.newFileSystem(zipFilePath, READ_ONLY);
    }

    /** Returns the attributes of the archive now at the path, or {@code null} if there is no regular file there. */
    @Nullable
    private BasicFileAttributes readArchiveAttributes(@NonNull final Path zipFilePath) throws IOException {
        BasicFileAttributes attributes = null;
        try {
            final BasicFileAttributes current = Files.readAttributes(zipFilePath, BasicFileAttributes.class);
            if (current.isRegularFile()) {
                attributes = current;
            }
        } catch (final NoSuchFileException e) {
            // Not an error: the block was never archived, or retention has deleted its archive.
        }
        return attributes;
    }

    /**
     * Takes a reference on a cached handle. Returns {@code null}, holding nothing, if the handle can no longer be
     * used, in which case it is also out of the cache and the caller must look the archive up again.
     */
    @Nullable
    private ArchiveHandle acquireCached(@NonNull final ArchiveHandle handle, @Nullable final Object currentFileKey) {
        ArchiveHandle acquired = null;
        if (!handle.tryAcquire()) {
            // Claimed for closing by an eviction. A no-op if the evictor has already removed it.
            openArchives.remove(handle.zipFilePath, handle);
        } else if (handle.retired) {
            // Retired after we read it from the map.
            release(handle);
        } else if (isDifferentFile(handle.fileKey, currentFileKey)) {
            retire(handle);
            release(handle);
        } else {
            acquired = handle;
        }
        return acquired;
    }

    /**
     * Opens an archive and caches it. Returns {@code null}, holding nothing, if the new handle cannot be used, in
     * which case the caller must look the archive up again.
     */
    @Nullable
    private ArchiveHandle openAndInsert(@NonNull final Path zipFilePath, @Nullable final Object fileKey)
            throws IOException {
        ArchiveHandle created = null;
        try {
            final FileSystem fileSystem = openArchive(zipFilePath);
            openHandles.incrementAndGet();
            created = new ArchiveHandle(zipFilePath, fileSystem, fileKey);
        } catch (final NoSuchFileException e) {
            // Deleted since its attributes were read; the caller's next lookup finds it missing.
        }
        ArchiveHandle acquired = null;
        if (created != null) {
            if (openArchives.putIfAbsent(zipFilePath, created) != null) {
                // Another reader cached this archive first. Its handle may be on a file that has since been
                // replaced, so it has to go through the lookup and its file key check.
                forceClose(created);
            } else if (closed) {
                // close() may have swept the map before the insertion.
                openArchives.remove(zipFilePath, created);
                forceClose(created);
            } else if (archiveChanged(zipFilePath, fileKey)) {
                // evict() may have run before the insertion and found nothing to retire.
                retire(created);
                release(created);
            } else {
                evictOverflow();
                acquired = created;
            }
        }
        return acquired;
    }

    /**
     * Returns whether the file at the path is gone or is no longer the one with the given key. Never throws, since
     * the caller holds a reference: attributes that cannot be read count as a change, and the caller's next lookup
     * reports the failure.
     */
    private boolean archiveChanged(@NonNull final Path zipFilePath, @Nullable final Object fileKey) {
        boolean changed;
        try {
            final BasicFileAttributes attributes = readArchiveAttributes(zipFilePath);
            changed = attributes == null || isDifferentFile(fileKey, attributes.fileKey());
        } catch (final IOException e) {
            changed = true;
        }
        return changed;
    }

    /** Returns whether two file keys name different files. Unknown keys are not treated as different. */
    private static boolean isDifferentFile(@Nullable final Object fileKey, @Nullable final Object otherFileKey) {
        return fileKey != null && otherFileKey != null && !fileKey.equals(otherFileKey);
    }

    /**
     * Releases a reference taken by {@link #acquire}. The filesystem stays cached for reuse, unless the handle is
     * retired and this was its last reference, in which case it is closed now. Does nothing on a closed handle.
     */
    private void release(@NonNull final ArchiveHandle handle) {
        handle.lastUsed = System.nanoTime();
        boolean released = false;
        int current = handle.refCount.get();
        while (!released && current > 0) {
            released = handle.refCount.compareAndSet(current, current - 1);
            if (!released) {
                current = handle.refCount.get();
            }
        }
        if (released && current == 1 && handle.retired) {
            // Races with retire() closing the same idle handle; closeIfIdle lets only one of them close it.
            closeIfIdle(handle);
        }
    }

    /**
     * Takes a handle out of the cache because its archive was deleted or replaced, or its channel was closed. It is
     * closed now if it is idle, otherwise when its last reference is released.
     */
    private void retire(@NonNull final ArchiveHandle handle) {
        openArchives.remove(handle.zipFilePath, handle);
        handle.retired = true;
        closeIfIdle(handle);
    }

    /**
     * Evicts least-recently-used idle archives until the cache is back within its bound, or no idle archive is
     * left to evict. Archives with outstanding references are never evicted, so the cache can stay above its
     * bound while they are in use; it shrinks on a later insertion once they are released.
     */
    private void evictOverflow() {
        boolean idleArchiveFound = true;
        while (idleArchiveFound && openArchives.size() > maxCachedArchives) {
            ArchiveHandle victim = null;
            for (final ArchiveHandle candidate : openArchives.values()) {
                if (candidate.refCount.get() == 0 && (victim == null || candidate.lastUsed - victim.lastUsed < 0)) {
                    victim = candidate;
                }
            }
            idleArchiveFound = victim != null;
            if (idleArchiveFound) {
                // Does nothing if the victim was acquired since we looked; just rescan.
                closeIfIdle(victim);
            }
        }
    }

    /** Removes and closes the handle if, and only if, it has no references. */
    private void closeIfIdle(@NonNull final ArchiveHandle handle) {
        if (handle.refCount.compareAndSet(0, CLOSED)) {
            openArchives.remove(handle.zipFilePath, handle);
            closeQuietly(handle);
        }
    }

    /** Closes the handle whether or not it is referenced, unless it is already closed. */
    private void forceClose(@NonNull final ArchiveHandle handle) {
        if (handle.refCount.getAndSet(CLOSED) != CLOSED) {
            closeQuietly(handle);
        }
    }

    /** Closes the filesystem. Must only be called by the thread that moved the handle to {@link #CLOSED}. */
    private void closeQuietly(@NonNull final ArchiveHandle handle) {
        try {
            handle.fileSystem.close();
        } catch (final IOException | RuntimeException e) {
            LOGGER.log(WARNING, "Failed to close cached zip archive: %s".formatted(handle.zipFilePath), e);
        } finally {
            // A failed close is not retried, so the filesystem no longer counts as open either way.
            openHandles.decrementAndGet();
        }
    }

    /**
     * Retires the cached filesystem for the given archive path, if cached, so no later {@link #acquire} is handed
     * it. Must be called right after the archive's zip file has been deleted or replaced at the same path. The
     * filesystem is closed now if it is idle, otherwise when its last reference is released.
     *
     * @param zipFilePath the path to the archive that was deleted or replaced
     */
    void evict(@NonNull final Path zipFilePath) {
        final ArchiveHandle handle = openArchives.remove(zipFilePath);
        if (handle != null) {
            retire(handle);
        }
    }

    /**
     * Closes every cached archive filesystem, whether or not it is still referenced, and stops {@link #acquire}
     * from opening more. Retired filesystems still in use are closed by their last release. Should be called when
     * the owning plugin stops.
     */
    void close() {
        // Set before the sweep: a reader that inserts a handle too late for the sweep to see it checks this flag.
        closed = true;
        for (final ArchiveHandle handle : openArchives.values()) {
            openArchives.remove(handle.zipFilePath, handle);
            forceClose(handle);
        }
    }

    /**
     * Returns the number of filesystems this cache holds open, including retired ones that readers are still using.
     */
    int openHandleCount() {
        return openHandles.get();
    }

    /** Returns the number of archive filesystems currently cached. Package-private for testing. */
    int size() {
        return openArchives.size();
    }
}
