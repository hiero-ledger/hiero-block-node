# Historic Zip Archive Cache

## Purpose

The files historic plugin stores blocks in zip archives, 10,000 blocks per archive by default, and serves
reads one block at a time. Without a cache, every single-block read opens the archive's zip filesystem
(reading and indexing the whole central directory) to check that the entry exists, creates a hard link to
the archive, opens the zip filesystem a second time through that link to read the entry, and finally
deletes the link. A subscriber session that streams historic blocks repeats this for every block, so a
10-block chunk that sits in one archive costs about 20 zip filesystem opens and 10 hard link create and
delete pairs, all serialized, where one archive open would do.

The zip archive cache keeps a small number of opened zip filesystems and shares them across block reads,
so consecutive reads from the same archive reuse one open filesystem.

This document describes the cache and the decisions behind it, so that the team can agree on them before
the implementation is reviewed.

## Goals

* Reads of consecutive blocks from the same archive must reuse one open zip filesystem instead of opening
  the archive for every block.
* A filesystem must never be closed while a reader is using it, and a reader must never be handed a closed
  filesystem.
* The number of open filesystems kept while idle must be bounded by configuration.
* A reader must never be served from a filesystem whose archive was deleted or replaced at the same path,
  once the plugin has finished deleting or replacing it.
* A reader that is already reading an archive must be able to finish, even if retention deletes the archive
  in the meantime.
* The cache must not use locks.
* The cache must not add a dependency.
* The previous per-block accessor must remain available through configuration as a fallback.

### Non-goals

* Caching block contents. The cache keeps archives open; every read still decompresses and parses its
  block.
* Caching reads from the files recent plugin. Recent blocks are individual files and have no central
  directory to reuse.
* Changing the on-disk layout of the historic store.

## Terms

* **Archive**: One zip file of the historic plugin, holding 10^`powersOfTenPerZipFileContents` blocks.
* **Central directory**: The index at the end of a zip file listing every entry. Opening a zip filesystem
  reads it whole and builds an in-memory lookup table from it.
* **Handle**: A cached, open zip filesystem for one archive, with a reference count of the readers currently
  using it.
* **Idle handle**: A handle with a reference count of zero. Only idle handles are closed by eviction.
* **Claimed handle**: A handle whose reference count has been set to `-1` by the thread that is about to close
  it. No reference can be taken from a claimed handle.
* **Retired handle**: A handle removed from the cache because its archive was deleted or replaced. It is
  closed as soon as it becomes idle and is never handed to a new reader.

## Background

### Who reads historic blocks

Historic blocks are read through `HistoricalBlockFacility`, which asks each block provider for a
`BlockAccessor`. The readers of the historic plugin are:

* subscriber sessions that stream a range of blocks to a client, one block after another;
* the block access service, which serves single blocks on request;
* other block nodes backfilling from this one, which fetch chunks of consecutive blocks.

Most of this traffic reads consecutive blocks, and consecutive blocks almost always sit in the same archive.

### The current read path

`ZipBlockArchive.blockAccessor(blockNumber)` does the following for every block:

1. `BlockPath.computeExistingBlockPath` opens the archive with `FileSystems.newFileSystem`, checks that the
   block's entry exists, detects its compression from the entry's magic bytes, and closes the filesystem.
2. `ZipBlockAccessor` creates a hard link to the archive under `<rootPath>/links`, with a random name.
3. Reading the block opens a second zip filesystem through the link, reads the entry, and closes it.
4. Closing the accessor deletes the link.

The hard link exists so that an accessor stays readable when retention deletes the archive between the
moment the accessor is created and the moment it is read: the link keeps the file's data on disk. The links
directory is wiped on startup, so links left behind by a crash do not leak disk space.

Opening a zip filesystem is the expensive step. It reads the whole central directory, which grows with the
number of blocks per archive, and builds a hash table from it. The current path pays this twice per block,
plus two metadata operations for the link, and does the same work again for the next block in the same
archive.

## Entities

### ZipArchiveCache

A map from archive path to handle, bounded by `maxCachedZipArchives`. It offers:

* `acquire(path)`: returns a handle with a reference already taken for the caller, opening the archive on a
  miss;
* `evict(path)`: called right after an archive is deleted or replaced;
* `close()`: called when the plugin stops.

It is package-private and owned by `ZipBlockArchive`; nothing outside the historic plugin sees it.

### ArchiveHandle

The open `FileSystem` of one archive, an atomic reference count, the time it was last used (for LRU
ordering) and a retired flag. Closing a handle (`AutoCloseable.close()`) releases the caller's reference;
it does not close the filesystem by itself.

### CachedZipBlockAccessor

The `BlockAccessor` used when the cache is enabled. It reads its block's entry from the shared handle and
releases its reference exactly once on `close()`, even when `close()` is called concurrently.

### ZipBlockAccessor

The previous accessor, kept as the fallback: each accessor opens its own filesystem through a temporary
hard link.

### AbstractZipBlockAccessor

The code the two accessors share: block number, format conversion, decompression and parsing. Each subclass
only decides how to reach the entry's bytes.

## Design

### Reading a block

1. `ZipBlockArchive.blockAccessor(blockNumber)` computes the archive path and returns no accessor if the
   archive file does not exist.
2. It calls `acquire(path)` on the cache. On a hit, the cached handle's reference count is incremented. On
   a miss, the archive is opened with `FileSystems.newFileSystem(Path)` and inserted into the map.
3. It looks up the block's entry in the handle's filesystem, using the same entry and compression detection
   as today (`BlockPath.computeExistingBlockPath`, with an overload that takes an open filesystem). If the
   entry is missing, the reference is released and no accessor is returned.
4. Otherwise it returns a `CachedZipBlockAccessor` that owns the reference. Reading the block reads the entry
   from the shared filesystem. Closing the accessor releases the reference.

Any exception between steps 2 and 4 releases the reference before it is reported, so a failed lookup never
leaves a handle in use forever.

`FileSystems.newFileSystem(Path)` creates an independent zip filesystem on every call, even for a file that
is already open, so the cache needs no unique paths or hard links. The minimum and maximum stored block
lookups open archives directly and do not go through the cache: they run once, at plugin start.

### Reference counting without locks

Each handle's reference count is an `AtomicInteger` with one sentinel value, `-1`, meaning the handle has
been claimed for closing.

* Taking a reference is a compare-and-set loop that increments the count only while it is zero or more. It
  fails once the handle has been claimed.
* Claiming a handle for closing is a single compare-and-set from `0` to `-1`. It only succeeds while nobody
  holds a reference, and after it succeeds nobody can take one.
* A reader that finds a claimed handle in the map removes it and retries, opening a fresh handle.
* Two threads that miss on the same archive at the same time both open it; `putIfAbsent` keeps one, and the
  other closes its own filesystem and takes a reference on the cached one.

So a filesystem is closed only when its count goes from zero to `-1`, which no reader can race.

The table below lists the races the protocol has to survive and how each one ends.

| Race                                               | Outcome                                                                                        |
|:---------------------------------------------------|:-----------------------------------------------------------------------------------------------|
| Two readers miss on the same archive               | Both open it; one handle is cached, the other filesystem is closed at once.                    |
| A reader acquires while eviction claims the handle | Exactly one compare-and-set wins. If eviction wins, the reader retries and opens a new handle. |
| A reader acquires while `evict(path)` retires it   | The reader sees the retired flag after taking its reference, releases it and retries.          |
| The last reader releases while `evict(path)` runs  | Both try to claim the idle handle; the compare-and-set lets exactly one of them close it.      |
| One accessor is closed from two threads            | An `AtomicBoolean` in the accessor lets only the first call release the reference.             |

### Eviction

The cache is bounded by `maxCachedZipArchives`. After each insertion, while the map is larger than the
bound, the least recently used idle handle is claimed and closed. Handles in use are never evicted, so the
cache can stay above its bound while they are in use, by at most the number of archives being read at the
same moment, and it shrinks on a later insertion once they are released. There is no eviction by time.

Finding the least recently used handle scans the map. The map holds a handful of entries, so a scan is
cheaper than keeping a separate ordered structure in step with it.

### Deleted or replaced archives

A zip filesystem keeps reading the file it was opened on. If the archive is deleted, or replaced at the
same path by a new file, a cached handle would keep serving the old content. The plugin therefore calls
`evict(path)` right after it deletes an archive (retention) and right after it links a new archive into
place (moving a completed batch into the historic store). `evict(path)`:

1. removes the handle from the map, so no new reader can get it;
2. marks it retired;
3. closes it now if it is idle. Otherwise the reader that releases the last reference closes it.

A reader that took a reference just before the handle was retired sees the retired flag after taking the
reference, gives the reference back, and retries with a fresh handle opened on the new file.

A reader that is already reading when retention deletes the archive finishes its read: the open
filesystem holds the file open, and the operating system keeps a deleted file's data until the last open
descriptor on it is closed. This gives the same guarantee the hard link gives today, without creating
links.

Between deleting or replacing the file and calling `evict(path)` there is a short window in which a new
reader can still be served from the old handle. That reader gets the content of the old archive, which
held the same block numbers and was valid when it was read. The design accepts this window instead of
checking the file's identity on every read.

### Plugin stop

`stop()` closes every handle still in the cache, whether or not it is in use. Retired handles that are
still in use are no longer in the cache; the last reader's release closes them. A read that is still
running when the plugin stops fails with a closed-filesystem error, which is reported as an unavailable
block.

### Cost of an open handle

Each cached handle holds:

* one open file descriptor;
* the archive's central directory and the lookup table built from it. With the default of 10,000 blocks
  per archive this is on the order of a megabyte. With `powersOfTenPerZipFileContents` set to its maximum
  of 6 (one million blocks per archive) it grows a hundredfold, so operators who use large archives should
  keep `maxCachedZipArchives` low.

The default bound of 4 keeps both costs small compared with the rest of the node.

### Concurrent reads from one handle

The JDK zip filesystem is safe for concurrent readers. Readers of the same handle share one file channel,
and the JDK serializes the positioned reads on that channel, so concurrent readers of one archive take
turns on each read call. Each read call is short (one entry's bytes, read in buffers), so this costs far
less than opening the archive per block, which is also serialized today. Readers of different archives do
not contend at all.

## Design decisions

These are the choices the team is asked to approve. Each one lists the alternatives that were considered.

### 1. Cache open archives, not block contents

Chosen: keep open zip filesystems and read each block from them on demand.

Rejected alternatives:

* *Cache decoded blocks.* Blocks vary widely in size, so a bound in entries says little about memory, and
  each block is usually read once per reader, so the hit rate would be low. The expensive part is opening
  the archive, not reading one entry.
* *Cache only the result of the entry lookup.* It saves one of the two opens per block but keeps the second
  open and the hard link.
* *Read entries with `java.util.zip.ZipFile` instead of the zip filesystem.* It would also need a cache of
  open `ZipFile`s with the same lifecycle problems, and would duplicate the entry and compression lookup the
  plugin already does through `Path`s.

### 2. Reference counting with compare-and-set, no locks

Chosen: an `AtomicInteger` per handle with a claimed-for-closing sentinel, and a `ConcurrentHashMap` for the
map.

Rejected alternatives:

* *A lock per handle or a global lock.* The team does not use `synchronized` or explicit locks in the block
  node.
* *A cache library such as Caffeine.* It is not a dependency today, and its removal listeners close an entry
  when it is evicted, whether or not a reader is still using it. Readers would still need their own
  reference counting on top.
* *Let eviction close a handle in use and make readers retry.* A read that is half done would fail, and
  retrying a read inside an accessor hides errors that the caller should see.

### 3. A soft bound on idle handles

Chosen: the bound applies to idle handles. Handles in use are never evicted, so the map can briefly exceed
the bound.

Rejected alternative: a hard bound that makes new readers wait or fail. Waiting needs a lock or a
condition, and failing turns a busy node into one that reports blocks as unavailable.

### 4. No eviction by time

Chosen: an idle handle stays open until it is pushed out by a newer one, deleted by retention, or the
plugin stops.

Rejected alternative: a background task that closes handles idle for longer than a timeout. It adds a
thread and a configuration value to save, with the default bound, four file descriptors and a few
megabytes. It can be added later if the cost of idle handles turns out to matter.

### 5. Explicit invalidation by the plugin

Chosen: the plugin calls `evict(path)` after each delete or replace. The plugin is the only writer of the
historic store, so it knows exactly when an archive changes.

Rejected alternative: check the file's identity (for example `BasicFileAttributes.fileKey()` or the
modification time) on every acquire. It adds a file system call to every read, which is part of what the
cache is meant to remove, and it would still race with a change made just after the check.

### 6. Keep the old accessor behind a flag

Chosen: `files.historic.cachedZipAccessorEnabled`, default `true`. With `false`, reads go through
`ZipBlockAccessor` exactly as today.

Reason: a shared, long-lived zip filesystem is new to the block node. If it causes a problem in production,
operators can switch back with a configuration change instead of waiting for a release. The flag and
`ZipBlockAccessor` can be removed once the cache has run in production for a release or two.

Rejected alternative: replace `ZipBlockAccessor` outright. It is smaller, but leaves no way back without a
release.

### 7. Leave minimum and maximum block lookups outside the cache

Chosen: the lookups of the lowest and highest stored block keep opening archives directly.

Reason: they run once, when the plugin starts, and look at the archives at the two ends of the store.
Caching them would gain nothing and would fill the cache with archives no reader asked for.

## Diagram

### Handle lifecycle

```mermaid
stateDiagram-v2
    [*] --> InUse: acquire (miss, opens the filesystem)
    Idle --> InUse: acquire (hit)
    InUse --> InUse: acquire / release (count > 0)
    InUse --> Idle: last release
    Idle --> Closed: LRU eviction or evict(path)
    InUse --> Retired: evict(path)
    Retired --> Closed: last release
    InUse --> Closed: plugin stop
    Idle --> Closed: plugin stop
    Closed --> [*]
```

### Reading a block

```mermaid
sequenceDiagram
    participant R as Reader
    participant A as ZipBlockArchive
    participant C as ZipArchiveCache
    participant H as ArchiveHandle
    participant FS as Zip filesystem

    R->>A: blockAccessor(n)
    A->>A: compute archive path, check that the file exists
    A->>C: acquire(path)
    alt cache hit
        C->>H: take a reference
    else cache miss
        C->>FS: FileSystems.newFileSystem(path)
        C->>C: putIfAbsent(path, new handle)
        C->>C: evict least recently used idle handles over the bound
    end
    C-->>A: handle (reference held)
    A->>FS: find entry, detect compression
    A-->>R: CachedZipBlockAccessor
    R->>FS: read the block's entry
    R->>A: close accessor
    A->>H: release the reference
```

### Retention deletes an archive that is being read

```mermaid
sequenceDiagram
    participant R as Reader
    participant P as Historic plugin
    participant C as ZipArchiveCache
    participant H as ArchiveHandle

    R->>C: acquire(path)
    C-->>R: handle (count 1)
    P->>P: Files.delete(path)
    P->>C: evict(path)
    C->>C: remove handle from the map
    C->>H: mark retired, try to claim (fails, count is 1)
    R->>H: read the entry (file data is still on disk)
    R->>H: release (count 0, retired)
    H->>H: claim and close the filesystem
```

## Configuration

| Property                                  | Default | Description                                                                                                 |
|:------------------------------------------|--------:|:------------------------------------------------------------------------------------------------------------|
| `files.historic.cachedZipAccessorEnabled` |  `true` | Serve historic reads through the cache. `false` switches back to `ZipBlockAccessor`, which opens per block. |
| `files.historic.maxCachedZipArchives`     |     `4` | Maximum idle archives kept open. Set to about the number of concurrent historic readers plus one.           |

A reader usually has one archive in use, and two around an archive boundary, so the bound only needs room
for the readers that run at the same time. `ZipBlockAccessor` stays available while the flag exists, so
the cached path can be turned off without a release if a problem shows up in production.

`maxCachedZipArchives` has a minimum of 1. There is no maximum, because the right value depends on the
number of readers and on the archive size; see [Cost of an open handle](#cost-of-an-open-handle).

## Metrics

None. The cache adds no metrics.

Hit and miss counters and a gauge of open handles were considered and left out: the cache is small, its
behaviour follows directly from the read pattern, and `files_historic_blocks_read` already counts the reads
it serves. They can be added if operators need them to tune `maxCachedZipArchives`.

## Exceptions

* A missing archive file is reported as an unavailable block without opening anything.
* An archive that cannot be opened (corrupt, I/O error) is reported as an unavailable block: the failure is
  logged at INFO and no accessor is returned. Nothing is inserted into the cache.
* A missing entry in an archive that opened is reported as an unavailable block, and the reference taken
  for the lookup is released.
* A failure to close a filesystem, on eviction or at plugin stop, is logged at INFO and ignored.
* A failure while releasing a reference from `CachedZipBlockAccessor.close()` is logged at INFO and not
  thrown to the caller.
* A read that runs while the plugin is stopping can fail with a closed-filesystem error. It is reported to
  the reader the same way as any other read failure.

## Performance

`AccessorPerformanceComparisonTest` compares the two accessors on one archive of 2,000 blocks. It is
disabled in the normal test run and is meant to be run by hand. On a developer machine the cached accessor
was between 30 and 60 times faster for sequential chunks and single-threaded random reads. With 16 threads
reading at random from one archive, it was several hundred times faster, because the old accessor
serializes on opening the archive and on creating links. The exact numbers depend on the machine and disk.
The direction does not.

## Risks

* **Shared filesystem behaviour under load.** A long-lived zip filesystem shared by many readers is new to
  the block node. The fallback flag (decision 6) covers this.
* **Stale reads in the invalidation window.** See [Deleted or replaced archives](#deleted-or-replaced-archives).
  The data served is the old archive's, which was valid.
* **Memory with very large archives.** See [Cost of an open handle](#cost-of-an-open-handle).
* **A reader that never closes its accessor** keeps its handle open forever. This is already true of
  `ZipBlockAccessor`, whose link stays on disk until the next restart. The cache makes the cost one file
  descriptor and one central directory instead of one link.

## Open questions

* Should the cache open archives read-only through the zip filesystem's `accessMode` option? The plugin
  never writes through a cached filesystem, so it makes no functional difference, but it states the intent.
* When should the flag and `ZipBlockAccessor` be removed?

## Acceptance Tests

* Two reads of blocks in the same archive share one handle, and the archive stays cached after both are
  closed.
* Exceeding the bound closes the least recently used idle archive; an archive in use is never closed by
  eviction.
* After an archive is deleted or replaced and evicted, a new read sees the new file, and a reader still
  using the old handle can finish its read; the old filesystem closes on the last release.
* Many threads acquiring the same archive for the first time end up sharing one handle, with balanced
  reference counts.
* Closing one accessor from several threads at once releases its reference exactly once.
* A failed entry lookup releases the reference it took.
* Stopping the plugin closes every cached archive.
* With `cachedZipAccessorEnabled=false`, reads go through `ZipBlockAccessor` as before.
