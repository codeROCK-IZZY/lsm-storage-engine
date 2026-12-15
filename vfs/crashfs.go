package vfs

import (
	"errors"
	"io"
	"math/rand/v2"
	"sort"
	"sync"
)

// ErrCrashed is returned by every operation after the simulated power failure.
var ErrCrashed = errors.New("vfs: simulated crash")

// CrashFS is an in-memory filesystem that keeps two views: what the running process sees, and
// what would be on disk if the power failed now. The rules follow what POSIX filesystems
// actually promise:
//
//   - Bytes written to a file are durable only after File.Sync.
//   - Creating, renaming or removing a file is durable only after SyncDir.
//   - At a crash, a file keeps its synced bytes plus a random amount of the unsynced tail, and
//     each 512-byte sector of that tail independently either reached the disk or reads back as
//     zeros (a torn write).
//   - Truncating an existing file (Create on an existing name) takes effect immediately.
//
// CrashAfter(n) makes the n-th mutating operation (create, write, sync, rename, remove,
// directory sync) the moment of the crash: a write in flight may partly land, a sync or rename
// in flight does not happen. Every later operation returns ErrCrashed, and Image returns the
// filesystem as a restarted machine would find it.
type CrashFS struct {
	mu      sync.Mutex
	names   map[string]*node
	durable map[string]*node
	ops     int
	crashAt int
	image   *CrashFS
	rng     *rand.Rand

	// SectorSize is the unit a torn write is decided in. Default 512.
	SectorSize int
	// TornWrites, when false, keeps every byte of the unsynced tail that is kept at all
	// (prefix-only crashes). Default true.
	TornWrites bool
}

type node struct {
	data   []byte
	synced int
}

// NewCrashFS returns an empty filesystem whose crash outcomes are drawn from seed.
func NewCrashFS(seed uint64) *CrashFS {
	return &CrashFS{
		names:      map[string]*node{},
		durable:    map[string]*node{},
		rng:        rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		SectorSize: 512,
		TornWrites: true,
	}
}

// CrashAfter arms the crash at the n-th mutating operation from now (n >= 1).
func (c *CrashFS) CrashAfter(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashAt = c.ops + n
}

// Ops is the number of mutating operations performed so far.
func (c *CrashFS) Ops() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ops
}

// Crashed reports whether the crash has happened.
func (c *CrashFS) Crashed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.image != nil
}

// CrashNow simulates a power failure at this instant.
func (c *CrashFS) CrashNow() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.image == nil {
		c.image = c.snapshot()
	}
}

// Image is the filesystem after the crash, ready to be reopened. It panics if no crash happened.
func (c *CrashFS) Image() *CrashFS {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.image == nil {
		panic("vfs: Image before crash")
	}
	return c.image
}

// step counts a mutating operation and reports whether it may proceed. beforeCrash runs when
// this operation is the crash point, before the snapshot (a write in flight lands in memory).
func (c *CrashFS) step(beforeCrash func()) error {
	if c.image != nil {
		return ErrCrashed
	}
	c.ops++
	if c.crashAt > 0 && c.ops >= c.crashAt {
		if beforeCrash != nil {
			beforeCrash()
		}
		c.image = c.snapshot()
		return ErrCrashed
	}
	return nil
}

func (c *CrashFS) snapshot() *CrashFS {
	img := NewCrashFS(c.rng.Uint64())
	img.SectorSize, img.TornWrites = c.SectorSize, c.TornWrites
	copies := map[*node]*node{}
	for name, n := range c.durable {
		cp, ok := copies[n]
		if !ok {
			cp = c.survivor(n)
			copies[n] = cp
		}
		img.names[name] = cp
		img.durable[name] = cp
	}
	return img
}

// survivor is what a power failure leaves of a file.
func (c *CrashFS) survivor(n *node) *node {
	keep := n.synced
	if tail := len(n.data) - n.synced; tail > 0 {
		keep += c.rng.IntN(tail + 1)
	}
	data := append([]byte(nil), n.data[:keep]...)
	if c.TornWrites {
		ss := c.SectorSize
		for start := (n.synced / ss) * ss; start < keep; start += ss {
			if c.rng.IntN(2) == 0 {
				continue
			}
			from, to := max(start, n.synced), min(start+ss, keep)
			clear(data[from:to])
		}
	}
	return &node{data: data, synced: len(data)}
}

type crashFile struct {
	fs   *CrashFS
	n    *node
	read bool
}

func (c *CrashFS) Create(name string) (File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.step(nil); err != nil {
		return nil, err
	}
	if n, ok := c.names[name]; ok {
		n.data, n.synced = nil, 0
		return &crashFile{fs: c, n: n}, nil
	}
	n := &node{}
	c.names[name] = n
	return &crashFile{fs: c, n: n}, nil
}

func (c *CrashFS) Open(name string) (File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.image != nil {
		return nil, ErrCrashed
	}
	n, ok := c.names[name]
	if !ok {
		return nil, ErrNotExist
	}
	return &crashFile{fs: c, n: n, read: true}, nil
}

func (c *CrashFS) Remove(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.step(nil); err != nil {
		return err
	}
	if _, ok := c.names[name]; !ok {
		return ErrNotExist
	}
	delete(c.names, name)
	return nil
}

func (c *CrashFS) Rename(oldname, newname string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.step(nil); err != nil {
		return err
	}
	n, ok := c.names[oldname]
	if !ok {
		return ErrNotExist
	}
	delete(c.names, oldname)
	c.names[newname] = n
	return nil
}

func (c *CrashFS) List() ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.image != nil {
		return nil, ErrCrashed
	}
	names := make([]string, 0, len(c.names))
	for name := range c.names {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (c *CrashFS) SyncDir() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.step(nil); err != nil {
		return err
	}
	c.durable = make(map[string]*node, len(c.names))
	for name, n := range c.names {
		c.durable[name] = n
	}
	return nil
}

func (f *crashFile) Write(p []byte) (int, error) {
	if f.read {
		return 0, errors.New("vfs: write to read-only file")
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.fs.step(func() { f.n.data = append(f.n.data, p...) }); err != nil {
		return 0, err
	}
	f.n.data = append(f.n.data, p...)
	return len(p), nil
}

func (f *crashFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.image != nil {
		return 0, ErrCrashed
	}
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *crashFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.fs.step(nil); err != nil {
		return err
	}
	f.n.synced = len(f.n.data)
	return nil
}

func (f *crashFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	return int64(len(f.n.data)), nil
}

func (f *crashFile) Close() error { return nil }

// FlipBit inverts one bit of a file in place, durably: media corruption ("bit rot") rather
// than a crash.
func (c *CrashFS) FlipBit(name string, off int64, bit uint) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.names[name]
	if !ok {
		return ErrNotExist
	}
	if off < 0 || off >= int64(len(n.data)) {
		return errors.New("vfs: FlipBit offset out of range")
	}
	n.data[off] ^= 1 << (bit % 8)
	return nil
}
