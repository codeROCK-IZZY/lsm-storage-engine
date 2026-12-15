# An LSM-tree storage engine, tested against power failure

[![CI](https://github.com/codeROCK-IZZY/lsm-storage-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/codeROCK-IZZY/lsm-storage-engine/actions/workflows/ci.yml)

A key-value store built the way RocksDB, LevelDB and Cassandra build theirs: a write-ahead log, a skiplist memtable, immutable sorted tables with block indexes and bloom filters, an atomically replaced manifest, and leveled compaction. It is about 2,100 lines of Go, plus tests and the crash harness, with no dependencies.

The interesting part is the evidence that it doesn't lose data. Storage engines rarely fail in the happy path. They fail when the power goes out between two system calls. So the repository includes a simulated disk (`vfs.CrashFS`) that follows the durability rules POSIX actually guarantees:

- written bytes survive only after `fsync`;
- new file names and renames survive only after the directory is fsynced;
- an unsynced tail can be torn, sector by sector.

The test harness runs a random workload, cuts the power at a random file operation (in the middle of a flush, a compaction or a manifest swap), reopens, and checks every key against the writes that were acknowledged.

| 500 crash trials per configuration | Failed trials | What went wrong |
|---|---|---|
| **All safety measures** | **0** | nothing: no lost write, no torn batch, always reopens |
| Log not fsynced before acknowledging | 359 | 8,771 acknowledged writes lost |
| New table not fsynced before the manifest names it | 475 | database refuses to open (table is garbage) |
| Directory not fsynced after creating files | 499 | 62,641 acknowledged writes lost |
| Manifest overwritten in place, not written-then-renamed | 15 | database refuses to open |
| No checksums | 0 | see below |

Each row switches off one measure (`lsm.Unsafe`). The point of the ablations is that every safety step in the code is there because removing it breaks something you can count. CI fails if the full configuration loses anything, and also if an ablation stops failing: that would mean the test can no longer see the problem it exists to catch.

**Checksums are for bit rot, not crashes.** In 500 crash trials, turning checksums off changed nothing: the torn-write model never produced a log record that was well-formed but wrong. Their job shows up when the disk itself flips a bit. One random bit was flipped in one random table file, 500 times:

| 500 trials, one flipped bit in a table | Harmless | Detected (an error, not an answer) | Silent wrong answer |
|---|---|---|---|
| **CRC-32C on every block** | 0 | **500** | **0** |
| No checksums | 72 | 17 | **411** |

Without checksums, 82% of single-bit flips made the store silently return a wrong value, lose a key or invent one. With them, every flip was caught. The cost is that a corrupted table makes the database refuse to answer, and none of the 500 was "harmless" any more. Repairing from a replica or backup is out of scope.

## Performance, measured honestly

These run on the real disk of a Windows 11 laptop, in `cmd/evaluate`. Absolute numbers are this machine's. The ratios are the point.

**Bloom filters.** 200,000 keys spread over 22 overlapping tables, 20,000 lookups:

| Filter | Block reads per lookup, missing key | Block reads per lookup, present key | False positive rate (theory) |
|---|---|---|---|
| none | 21.99 | 11.47 | |
| 5 bits per key | 1.99 | 1.97 | 9.1% (9.2%) |
| 10 bits per key (default) | **0.18** | **1.09** | 0.81% (0.84%) |
| 16 bits per key | 0.01 | 1.00 | 0.05% (0.046%) |

The measured false-positive rates match the textbook formula, which is a good sign the hashing is right.

**Compaction.** 500,000 overwrites of 50,000 keys:

| | Leveled compaction | No compaction (flush only) |
|---|---|---|
| Write amplification (bytes written to disk / bytes written by the user) | 3.26x | 1.96x |
| Space amplification (bytes on disk / live data) | **1.86x** | 9.28x |
| Tables | 13 | 49 |
| Tables probed per point lookup | 1.65 | 4.69 |
| Block reads per point lookup | 0.85 | 0.88 |
| Block reads per 100-key range scan | **13.5** | 74.1 |
| Time per 100-key range scan | **0.55 ms** | 2.75 ms |

Bloom filters hide most of the cost of not compacting from point lookups. Compaction earns its 1.7x extra writing on space (1.9x the live data instead of 9.3x) and on range scans, which without it merge 49 tables and run 5x slower.

**Group commit.** Each write is fsynced before it returns:

| Concurrent writers | fsync per write | Group commit | Writes per fsync |
|---|---|---|---|
| 1 | 998/s | 849/s | 1.0 |
| 4 | 900/s | 1,489/s | 2.5 |
| 16 | 936/s | 4,620/s | 9.2 |
| 64 | 838/s | **12,074/s** | 33.9 |

With one writer, group commit is slightly slower: there is nobody to share an fsync with, and the queue costs a little. With 64 it does about 34 writes per fsync. Without any fsync the same code takes about 24,000 writes a second (and loses acknowledged writes in 72% of crashes, above): that gap is the price of durability, and group commit closes half of it at 64 writers.

## Found by testing

- **The fuzzer found a crash.** A table footer with huge offsets made `offset + length` overflow `int64`, pass the bounds check, and reach `make` with a negative size. The checks now compare without adding (`n <= size - off`), and the input is kept in `lsm/testdata/fuzz` as a regression test. CI fuzzes the log, manifest and table decoders on every push.
- **The bloom benchmark measured nothing at first.** Keys were inserted in order, so every table covered its own key range and a lookup only ever touched one table. They are now inserted in random order, which is the case filters exist for.

## Using it

```go
fs, _ := vfs.NewOS("data")
db, err := lsm.Open(fs, lsm.Options{}) // fsync on every write, group commit, leveled compaction
var b lsm.Batch
b.Set([]byte("user:1"), []byte("ada"))
b.Delete([]byte("user:2"))
err = db.Apply(&b)                       // atomic: all of the batch or none, even across a crash
v, ok, err := db.Get([]byte("user:1"))
err = db.Scan([]byte("user:"), []byte("user;"), func(k, v []byte) bool { return true })
```

```
go test ./...                        # unit, model-based and crash tests
go test -run='^$' -fuzz=FuzzLoadTable ./lsm/
go run ./cmd/evaluate -gate          # writes eval/reports/results.json and summary.md
```

How the files, the write path and the crash model work: [docs/DESIGN.md](docs/DESIGN.md).

## What it doesn't do

- Flushes and compactions run inline on the writer that triggered them. That writer waits; production engines run them in the background and throttle writers. Inline makes crash points deterministic, which is what this project is about.
- No snapshots or MVCC: a scan holds the read lock, so writes wait for it.
- No block cache or compression. Reads go through the OS page cache.
- Corruption is detected, not repaired.
- The crash model doesn't include a filesystem exposing stale blocks from deleted files. This engine never recycles log files, which is the case where that matters.
- Windows has no directory fsync. On real Windows disks `SyncDir` does nothing, and the guarantees in the table above rest on NTFS's metadata journal rather than on this code. The crash evaluation itself runs on the simulated disk on every OS.

## License

MIT
