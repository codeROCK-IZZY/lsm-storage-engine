# Design

## Files

```
MANIFEST       which tables are on which level, the current log, the next file number
000007.log     write-ahead log: every acknowledged write not yet in a table
000012.sst     immutable sorted table
```

### Write-ahead log

One record per batch: `crc32c(payload) | len(payload) | payload`. The payload is the batch:
a count, then kind, key and value for each write. Recovery reads records until the first one
that is short, has length zero, fails its checksum or does not decode, and stops there. Under
`SyncAlways` nothing after that point was acknowledged, so stopping is correct: the database
comes back exactly as of the last acknowledged write ("point-in-time recovery").

### Tables

```
data block | crc | data block | crc | ... | index | crc | bloom | crc | footer (40 bytes)
```

Data blocks are about 4 KiB of entries in key order. The index has each block's last key,
offset and length, so a lookup reads exactly one data block per table it checks. The bloom
filter (10 bits per key by default, 7 probes from one FNV-1a hash by double hashing) lets a
lookup skip a table without reading any block. Every chunk has a CRC-32C, and the footer has
a magic number, so a table that was cut short or damaged is reported as `ErrCorrupt`. It is
never read as data.

### Manifest

The manifest is rewritten whole on every flush and compaction. It is written to
`MANIFEST.tmp`, fsynced, renamed over `MANIFEST`, and then the directory is fsynced. Rename
is atomic, so after a crash the manifest is either the old one or the new one. The manifest
carries its own checksum.

## Write path

1. Writers queue up. The first one in the queue becomes the leader, takes the commit lock and
   takes everything queued so far (group commit).
2. The leader appends all their batches to the log in one write and fsyncs once.
3. It applies the batches to the memtable, a skiplist, and wakes the other writers with the
   result.
4. If the memtable is full, it **rotates**:
   - write the memtable to a new table and fsync it;
   - create the next log file and fsync the directory;
   - write a manifest naming the new table and the new log (the atomic swap above);
   - delete the old log.

   A crash before the manifest swap leaves the old manifest, which names the old log, which
   still holds every write. A crash after it leaves the new table.
5. If a level is over budget, it compacts (below).

If any step of the write path fails, the database records the error and refuses every later
write. After a failed fsync, memory may be ahead of the disk, and continuing could
acknowledge writes the disk will not have. (This is the lesson of PostgreSQL's "fsyncgate":
an fsync that failed cannot safely be retried.)

Flushes and compactions run inline, on the writer that filled the memtable. That writer
waits for them. A production engine runs them in the background and slows writers down
gradually. This one keeps the write path single-threaded because that makes crash points
deterministic and easy to test.

## Reads

A lookup checks, in order:

1. the memtable;
2. L0 tables from newest to oldest, skipping any whose key range doesn't contain the key;
3. on each deeper level, at most one table, found by binary search on key ranges.

In each table, the bloom filter is checked first, then the index, then one block. The first
hit wins. A deletion is a tombstone that wins like a value and reads as "not found".

`Scan` merges every source with a heap. When the same key appears in several sources, the
newest one wins. Scans hold the read lock, so writes wait while a scan runs.

## Leveled compaction

- L0 holds flushed memtables, and their key ranges overlap. When L0 reaches 4 files, all of
  L0 is merged with the overlapping L1 tables into new L1 tables.
- On L1 and deeper, tables don't overlap. Level n may hold `LevelBaseBytes * 10^(n-1)`
  bytes. When a level is over budget, one table is merged into the next level with the
  tables it overlaps. Tables are chosen round-robin through the key space, so every key range
  gets compacted in turn.
- Output tables are cut at `TargetFileSize`.
- A tombstone is dropped once no deeper level could still hold an older value for its key.
  Before that, it must stay, or the old value would come back.

## The crash model

`vfs.CrashFS` keeps what the process sees separately from what is durable:

| Operation | Durable when |
|---|---|
| bytes written to a file | after `File.Sync` |
| a new file's name, a rename, a removal | after `SyncDir` |
| truncation (Create on an existing name) | immediately (the pessimistic case) |

At the crash, each file keeps its synced bytes plus a random part of the unsynced tail. Each
512-byte sector of that tail independently either reached the disk or reads back as zeros.
`CrashAfter(n)` cuts the power at the n-th mutating operation. A write in flight may partly
land; an fsync or rename in flight does not happen.

These are the guarantees POSIX filesystems give in practice. ext4 in `data=ordered` mode gives
more, which is exactly why code that only works on ext4 breaks elsewhere. The model makes no
promise the standard doesn't make. It doesn't model one thing: a filesystem exposing stale
blocks from a deleted file in an extended file (the reason RocksDB puts the log number in
recycled log records). This engine never reuses log files.

On Windows there is no directory fsync (NTFS journals metadata), and `vfs.OS.SyncDir` does
nothing there. The crash evaluation runs on the model, so it doesn't depend on the host OS.
