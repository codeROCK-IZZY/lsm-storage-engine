package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

// Stats are cumulative counters. Byte counts let you compute write amplification
// (WALBytes+TableBytesWritten)/UserBytes and read amplification BlockReads/Gets.
type Stats struct {
	UserBytes         int64
	WALBytes          int64
	WALSyncs          int64
	TableBytesWritten int64
	CompactionRead    int64
	Flushes           int64
	Compactions       int64
	Gets              int64
	TablesProbed      int64
	BloomNegatives    int64
	BlockReads        int64
}

// LevelInfo describes one level of the tree.
type LevelInfo struct {
	Files int
	Bytes int64
}

// DB is a key-value store. All methods are safe for concurrent use.
type DB struct {
	fs   vfs.FS
	opts Options

	// commitMu serializes the write path: log appends, memtable inserts, flushes and
	// compactions. Readers never take it.
	commitMu sync.Mutex
	qmu      sync.Mutex
	queue    []*pendingWrite

	// mu guards the read view: the memtable, the manifest and the open tables.
	mu     sync.RWMutex
	mem    *memtable
	man    *manifest
	tables map[uint64]*table
	wal    *walWriter
	walF   vfs.File
	closed bool

	// failed is set by the first I/O error on the write path. After it, the in-memory state
	// may be ahead of the disk, so every later write is refused.
	failed error

	compactPtr [numLevels][]byte
	stats      Stats
}

type pendingWrite struct {
	batch *Batch
	done  chan error
}

// Open opens or creates the database stored in fs.
func Open(fs vfs.FS, opts Options) (*DB, error) {
	db := &DB{fs: fs, opts: opts.withDefaults(), tables: map[uint64]*table{}, mem: newMemtable()}
	m, err := readManifest(fs)
	if err != nil {
		return nil, err
	}
	fresh := m == nil
	if fresh {
		m = &manifest{nextFile: 1}
	}
	db.man = m
	for _, lv := range m.levels {
		for _, meta := range lv {
			t, err := openTable(fs, meta, &db.stats, !db.opts.Unsafe.NoChecksums)
			if err != nil {
				db.closeTables()
				return nil, err
			}
			db.tables[meta.num] = t
		}
	}
	// Replay the log the manifest names, plus any newer ones a crash left behind before the
	// manifest could mention them.
	names, err := fs.List()
	if err != nil {
		db.closeTables()
		return nil, err
	}
	var logs []uint64
	for _, name := range names {
		if num, ok := parseNum(name, ".log"); ok && num >= m.logNum && !fresh {
			logs = append(logs, num)
		}
	}
	sort.Slice(logs, func(i, j int) bool { return logs[i] < logs[j] })
	for _, num := range logs {
		f, err := fs.Open(logName(num))
		if err != nil {
			db.closeTables()
			return nil, err
		}
		_, err = replayWAL(f, !db.opts.Unsafe.NoChecksums, func(b *Batch) {
			for _, o := range b.ops {
				db.mem.set(o.key, o.value, o.kind)
			}
		})
		_ = f.Close()
		if err != nil {
			db.closeTables()
			return nil, err
		}
	}
	// Start a new log; the recovered writes go to an L0 table first.
	if err := db.rotate(); err != nil {
		db.closeTables()
		return nil, err
	}
	db.removeObsolete()
	if err := db.maybeCompact(); err != nil {
		db.closeTables()
		return nil, err
	}
	return db, nil
}

func parseNum(name, ext string) (uint64, bool) {
	if !strings.HasSuffix(name, ext) {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSuffix(name, ext), 10, 64)
	return n, err == nil
}

// Set writes key = value.
func (db *DB) Set(key, value []byte) error {
	var b Batch
	b.Set(key, value)
	return db.Apply(&b)
}

// Delete removes key.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Apply(&b)
}

// Apply writes a batch atomically. With SyncAlways it returns only after the batch is on disk.
// Writers that arrive while another is committing join one group: one log write, one fsync.
func (db *DB) Apply(b *Batch) error {
	if b.Len() == 0 {
		return nil
	}
	if db.opts.DisableGroupCommit {
		db.commitMu.Lock()
		defer db.commitMu.Unlock()
		return db.commit([]*Batch{b})
	}
	w := &pendingWrite{batch: b, done: make(chan error, 1)}
	db.qmu.Lock()
	db.queue = append(db.queue, w)
	leader := len(db.queue) == 1
	db.qmu.Unlock()
	if !leader {
		return <-w.done
	}
	db.commitMu.Lock()
	db.qmu.Lock()
	group := db.queue
	db.queue = nil
	db.qmu.Unlock()
	batches := make([]*Batch, len(group))
	for i, g := range group {
		batches[i] = g.batch
	}
	err := db.commit(batches)
	db.commitMu.Unlock()
	for _, g := range group {
		g.done <- err
	}
	return <-w.done
}

func (db *DB) commit(batches []*Batch) error {
	if db.closed {
		return ErrClosed
	}
	if db.failed != nil {
		return db.failed
	}
	payloads := make([][]byte, len(batches))
	user := 0
	for i, b := range batches {
		payloads[i] = b.encode(nil)
		user += b.userBytes()
	}
	before := db.wal.bytes
	err := db.wal.append(payloads)
	atomic.AddInt64(&db.stats.WALBytes, db.wal.bytes-before)
	if err == nil && db.opts.Sync == SyncAlways {
		err = db.walF.Sync()
		atomic.AddInt64(&db.stats.WALSyncs, 1)
	}
	if err != nil {
		db.failed = err
		return err
	}
	atomic.AddInt64(&db.stats.UserBytes, int64(user))
	db.mu.Lock()
	for _, b := range batches {
		for _, o := range b.ops {
			db.mem.set(o.key, o.value, o.kind)
		}
	}
	full := db.mem.size >= db.opts.MemtableSize
	db.mu.Unlock()
	if full {
		if err := db.rotate(); err != nil {
			db.failed = err
			return err
		}
		if err := db.maybeCompact(); err != nil {
			db.failed = err
			return err
		}
	}
	return nil
}

// rotate flushes the memtable (if not empty) to a new L0 table and switches to a new log.
// Order matters for crash safety: the table is fsynced, the new log created, the directory
// fsynced, and only then does the manifest name them. The old log is deleted last.
func (db *DB) rotate() error {
	m := db.man.clone()
	var meta *tableMeta
	if db.mem.count > 0 {
		meta = &tableMeta{num: m.nextFile}
		m.nextFile++
		if err := db.writeTable(meta, db.mem.iter()); err != nil {
			return err
		}
		m.levels[0] = append(m.levels[0], meta)
		atomic.AddInt64(&db.stats.Flushes, 1)
	}
	newLog := m.nextFile
	m.nextFile++
	f, err := db.fs.Create(logName(newLog))
	if err != nil {
		return err
	}
	if !db.opts.Unsafe.NoDirSync {
		if err := db.fs.SyncDir(); err != nil {
			return err
		}
	}
	m.logNum = newLog
	if err := writeManifest(db.fs, m, db.opts.Unsafe); err != nil {
		return err
	}
	var t *table
	if meta != nil {
		if t, err = openTable(db.fs, meta, &db.stats, !db.opts.Unsafe.NoChecksums); err != nil {
			return err
		}
	}
	db.mu.Lock()
	oldF := db.walF
	db.man = m
	if t != nil {
		db.tables[meta.num] = t
	}
	db.mem = newMemtable()
	db.wal, db.walF = &walWriter{f: f}, f
	db.mu.Unlock()
	if oldF != nil {
		_ = oldF.Close()
	}
	db.removeObsolete()
	return nil
}

// tableSource is anything a table can be written from.
type tableSource interface {
	first()
	valid() bool
	next()
	key() []byte
	value() []byte
	kind() byte
	err() error
}

func (db *DB) writeTable(meta *tableMeta, src tableSource) error {
	f, err := db.fs.Create(tableName(meta.num))
	if err != nil {
		return err
	}
	w := newTableWriter(f, db.opts)
	for src.first(); src.valid(); src.next() {
		if err := w.add(src.key(), src.value(), src.kind()); err != nil {
			return err
		}
	}
	if err := src.err(); err != nil {
		return err
	}
	size, err := w.finish(!db.opts.Unsafe.NoTableSync)
	if err != nil {
		return err
	}
	meta.size, meta.smallest, meta.largest = size, w.smallest, append([]byte(nil), w.largest...)
	atomic.AddInt64(&db.stats.TableBytesWritten, size)
	return nil
}

// removeObsolete deletes files the manifest no longer refers to. Failures are ignored: a
// leftover file is harmless and is retried on the next call.
func (db *DB) removeObsolete() {
	names, err := db.fs.List()
	if err != nil {
		return
	}
	db.mu.RLock()
	live := map[uint64]bool{}
	for _, lv := range db.man.levels {
		for _, t := range lv {
			live[t.num] = true
		}
	}
	logNum := db.man.logNum
	db.mu.RUnlock()
	for _, name := range names {
		if num, ok := parseNum(name, ".sst"); ok && !live[num] {
			_ = db.fs.Remove(name)
		}
		if num, ok := parseNum(name, ".log"); ok && num < logNum {
			_ = db.fs.Remove(name)
		}
		if name == manifestTemp {
			_ = db.fs.Remove(name)
		}
	}
}

// Get returns the value of key. ok is false when the key does not exist.
func (db *DB) Get(key []byte) (value []byte, ok bool, err error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, false, ErrClosed
	}
	atomic.AddInt64(&db.stats.Gets, 1)
	if v, kind, found := db.mem.get(key); found {
		return clone(v, kind)
	}
	useBloom := db.opts.BloomBitsPerKey > 0
	l0 := db.man.levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		meta := l0[i]
		if bytes.Compare(key, meta.smallest) < 0 || bytes.Compare(key, meta.largest) > 0 {
			continue
		}
		atomic.AddInt64(&db.stats.TablesProbed, 1)
		v, kind, found, err := db.tables[meta.num].get(key, useBloom)
		if err != nil || found {
			if err != nil {
				return nil, false, err
			}
			return clone(v, kind)
		}
	}
	for l := 1; l < numLevels; l++ {
		lv := db.man.levels[l]
		i := sort.Search(len(lv), func(i int) bool { return bytes.Compare(lv[i].largest, key) >= 0 })
		if i == len(lv) || bytes.Compare(key, lv[i].smallest) < 0 {
			continue
		}
		atomic.AddInt64(&db.stats.TablesProbed, 1)
		v, kind, found, err := db.tables[lv[i].num].get(key, useBloom)
		if err != nil {
			return nil, false, err
		}
		if found {
			return clone(v, kind)
		}
	}
	return nil, false, nil
}

func clone(v []byte, kind byte) ([]byte, bool, error) {
	if kind == kindDelete {
		return nil, false, nil
	}
	return append([]byte(nil), v...), true, nil
}

// Scan calls fn for each live key in [start, end) in order (end nil means no upper bound)
// until fn returns false. Writes wait while a scan runs; keep scans short.
func (db *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	it := db.mergedView()
	for it.seek(start); it.valid(); it.next() {
		if end != nil && bytes.Compare(it.key(), end) >= 0 {
			break
		}
		if it.kind() == kindDelete {
			continue
		}
		if !fn(it.key(), it.value()) {
			break
		}
	}
	return it.err()
}

// mergedView merges the memtable and every table, newest source first. Callers hold mu.
// Note: the memtable is read under mu's read lock, and writers insert under its write lock.
func (db *DB) mergedView() *mergeIter {
	srcs := []iterator{db.mem.iter()}
	l0 := db.man.levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		srcs = append(srcs, db.tables[l0[i].num].iter())
	}
	for l := 1; l < numLevels; l++ {
		for _, meta := range db.man.levels[l] {
			srcs = append(srcs, db.tables[meta.num].iter())
		}
	}
	return newMergeIter(srcs)
}

// Stats returns a snapshot of the counters.
func (db *DB) Stats() Stats {
	s := &db.stats
	return Stats{
		UserBytes: atomic.LoadInt64(&s.UserBytes), WALBytes: atomic.LoadInt64(&s.WALBytes),
		WALSyncs: atomic.LoadInt64(&s.WALSyncs), TableBytesWritten: atomic.LoadInt64(&s.TableBytesWritten),
		CompactionRead: atomic.LoadInt64(&s.CompactionRead), Flushes: atomic.LoadInt64(&s.Flushes),
		Compactions: atomic.LoadInt64(&s.Compactions), Gets: atomic.LoadInt64(&s.Gets),
		TablesProbed: atomic.LoadInt64(&s.TablesProbed), BloomNegatives: atomic.LoadInt64(&s.BloomNegatives),
		BlockReads: atomic.LoadInt64(&s.BlockReads),
	}
}

// Levels describes the files on each level.
func (db *DB) Levels() []LevelInfo {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]LevelInfo, numLevels)
	for l, lv := range db.man.levels {
		for _, t := range lv {
			out[l].Files++
			out[l].Bytes += t.size
		}
	}
	return out
}

// Close releases the files. Unflushed writes are in the log and are recovered on Open.
func (db *DB) Close() error {
	db.commitMu.Lock()
	defer db.commitMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	var errs []error
	if db.walF != nil {
		errs = append(errs, db.walF.Close())
	}
	for _, t := range db.tables {
		errs = append(errs, t.f.Close())
	}
	return errors.Join(errs...)
}

func (db *DB) closeTables() {
	for _, t := range db.tables {
		_ = t.f.Close()
	}
}

// String summarises the tree, for debugging.
func (db *DB) String() string {
	var b strings.Builder
	for l, info := range db.Levels() {
		if info.Files > 0 {
			fmt.Fprintf(&b, "L%d: %d files, %d bytes\n", l, info.Files, info.Bytes)
		}
	}
	return b.String()
}
