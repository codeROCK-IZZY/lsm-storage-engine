// Package lsm is a log-structured merge-tree key-value store: a write-ahead log, a skiplist
// memtable, immutable sorted tables with block indexes and bloom filters, an atomically
// replaced manifest, and leveled compaction.
package lsm

import "errors"

// SyncMode says when the write-ahead log is fsynced.
type SyncMode int

const (
	// SyncAlways fsyncs the log before a write returns. With group commit, writers that
	// arrive together share one fsync.
	SyncAlways SyncMode = iota
	// SyncNever leaves the log in the OS page cache. Writes acknowledged before a power
	// failure can be lost.
	SyncNever
)

// Options configures a DB. Zero values mean the defaults.
type Options struct {
	MemtableSize        int   // bytes of keys and values before a flush; default 4 MiB
	BlockSize           int   // target data block size; default 4 KiB
	BloomBitsPerKey     int   // default 10 (about 1% false positives); negative disables
	L0CompactionTrigger int   // L0 files that trigger an L0 to L1 compaction; default 4
	LevelBaseBytes      int64 // maximum size of L1; default 16 MiB
	LevelMultiplier     int64 // each level is this many times the one above; default 10
	TargetFileSize      int64 // compaction output file size; default 2 MiB
	Sync                SyncMode
	DisableGroupCommit  bool // each writer fsyncs on its own (for measurement)
	DisableCompaction   bool // flush only, never compact (for measurement)

	// Unsafe switches off one safety measure each. They exist so the crash evaluation can
	// show what each measure prevents; never set them in real use.
	Unsafe Unsafe
}

// Unsafe holds the ablation switches used by the crash evaluation.
type Unsafe struct {
	NoChecksums     bool // skip CRC checks on log records and table blocks (the manifest is always checked)
	InPlaceManifest bool // overwrite MANIFEST in place instead of write-temp-then-rename
	NoTableSync     bool // do not fsync a new table before the manifest refers to it
	NoDirSync       bool // do not fsync the directory after creating or renaming files
}

const numLevels = 7

// ErrCorrupt is returned when a file fails its checksum or cannot be decoded.
var ErrCorrupt = errors.New("lsm: corrupt file")

// ErrClosed is returned after Close.
var ErrClosed = errors.New("lsm: closed")

func (o Options) withDefaults() Options {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.BlockSize <= 0 {
		o.BlockSize = 4 << 10
	}
	if o.BloomBitsPerKey == 0 {
		o.BloomBitsPerKey = 10
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.LevelBaseBytes <= 0 {
		o.LevelBaseBytes = 16 << 20
	}
	if o.LevelMultiplier <= 1 {
		o.LevelMultiplier = 10
	}
	if o.TargetFileSize <= 0 {
		o.TargetFileSize = 2 << 20
	}
	return o
}
