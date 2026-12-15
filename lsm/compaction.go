package lsm

import (
	"bytes"
	"container/heap"
	"sort"
	"sync/atomic"
)

// iterator is implemented by the memtable, table and merge iterators.
type iterator interface {
	first()
	seek(key []byte)
	next()
	valid() bool
	key() []byte
	value() []byte
	kind() byte
	err() error
}

// mergeIter merges sorted sources into one sorted stream. Sources are given newest first;
// when several hold the same key, the newest one's entry is returned and the rest skipped.
type mergeIter struct {
	srcs []iterator
	h    []int
	e    error
}

func newMergeIter(srcs []iterator) *mergeIter { return &mergeIter{srcs: srcs} }

func (m *mergeIter) Len() int { return len(m.h) }
func (m *mergeIter) Less(i, j int) bool {
	if c := bytes.Compare(m.srcs[m.h[i]].key(), m.srcs[m.h[j]].key()); c != 0 {
		return c < 0
	}
	return m.h[i] < m.h[j]
}
func (m *mergeIter) Swap(i, j int) { m.h[i], m.h[j] = m.h[j], m.h[i] }
func (m *mergeIter) Push(x any)    { m.h = append(m.h, x.(int)) }
func (m *mergeIter) Pop() any {
	x := m.h[len(m.h)-1]
	m.h = m.h[:len(m.h)-1]
	return x
}

func (m *mergeIter) rebuild() {
	m.h = m.h[:0]
	for i, s := range m.srcs {
		if s.valid() {
			m.h = append(m.h, i)
		} else if err := s.err(); err != nil && m.e == nil {
			m.e = err
		}
	}
	heap.Init(m)
}

func (m *mergeIter) first() {
	for _, s := range m.srcs {
		s.first()
	}
	m.rebuild()
}

func (m *mergeIter) seek(key []byte) {
	for _, s := range m.srcs {
		s.seek(key)
	}
	m.rebuild()
}

func (m *mergeIter) valid() bool   { return m.e == nil && len(m.h) > 0 }
func (m *mergeIter) key() []byte   { return m.srcs[m.h[0]].key() }
func (m *mergeIter) value() []byte { return m.srcs[m.h[0]].value() }
func (m *mergeIter) kind() byte    { return m.srcs[m.h[0]].kind() }
func (m *mergeIter) err() error    { return m.e }

func (m *mergeIter) next() {
	cur := append([]byte(nil), m.key()...)
	for len(m.h) > 0 && bytes.Equal(m.srcs[m.h[0]].key(), cur) {
		s := m.srcs[m.h[0]]
		s.next()
		if s.valid() {
			heap.Fix(m, 0)
			continue
		}
		if err := s.err(); err != nil {
			m.e = err
			return
		}
		heap.Pop(m)
	}
}

type compaction struct {
	level  int             // inputs[0] are on level, inputs[1] on level+1
	inputs [2][]*tableMeta // outputs go to level+1
}

func (db *DB) maxBytes(level int) int64 {
	b := db.opts.LevelBaseBytes
	for l := 1; l < level; l++ {
		b *= db.opts.LevelMultiplier
	}
	return b
}

func levelBytes(lv []*tableMeta) int64 {
	var n int64
	for _, t := range lv {
		n += t.size
	}
	return n
}

func overlapping(lv []*tableMeta, lo, hi []byte) []*tableMeta {
	var out []*tableMeta
	for _, t := range lv {
		if bytes.Compare(t.largest, lo) >= 0 && bytes.Compare(t.smallest, hi) <= 0 {
			out = append(out, t)
		}
	}
	return out
}

func keyRange(ts []*tableMeta) (lo, hi []byte) {
	for _, t := range ts {
		if lo == nil || bytes.Compare(t.smallest, lo) < 0 {
			lo = t.smallest
		}
		if hi == nil || bytes.Compare(t.largest, hi) > 0 {
			hi = t.largest
		}
	}
	return lo, hi
}

// pickCompaction: all of L0 once it has L0CompactionTrigger files; otherwise one file from the
// first level over its size budget, chosen round-robin through the key space.
func (db *DB) pickCompaction() *compaction {
	m := db.man
	if len(m.levels[0]) >= db.opts.L0CompactionTrigger {
		c := &compaction{level: 0}
		c.inputs[0] = append(c.inputs[0], m.levels[0]...)
		lo, hi := keyRange(c.inputs[0])
		c.inputs[1] = overlapping(m.levels[1], lo, hi)
		return c
	}
	for l := 1; l < numLevels-1; l++ {
		lv := m.levels[l]
		if len(lv) == 0 || levelBytes(lv) <= db.maxBytes(l) {
			continue
		}
		i := 0
		if ptr := db.compactPtr[l]; ptr != nil {
			i = sort.Search(len(lv), func(i int) bool { return bytes.Compare(lv[i].smallest, ptr) > 0 })
			if i == len(lv) {
				i = 0
			}
		}
		c := &compaction{level: l, inputs: [2][]*tableMeta{{lv[i]}, nil}}
		c.inputs[1] = overlapping(m.levels[l+1], lv[i].smallest, lv[i].largest)
		return c
	}
	return nil
}

func (db *DB) maybeCompact() error {
	if db.opts.DisableCompaction {
		return nil
	}
	for c := db.pickCompaction(); c != nil; c = db.pickCompaction() {
		if err := db.runCompaction(c); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) runCompaction(c *compaction) error {
	m := db.man.clone()
	out := c.level + 1
	var srcs []iterator
	l0 := append([]*tableMeta(nil), c.inputs[0]...)
	if c.level == 0 {
		sort.Slice(l0, func(i, j int) bool { return l0[i].num > l0[j].num }) // newest first
	}
	for _, t := range append(l0, c.inputs[1]...) {
		srcs = append(srcs, db.tables[t.num].iter())
		atomic.AddInt64(&db.stats.CompactionRead, t.size)
	}
	// A tombstone can be dropped once no deeper level may still hold an older value for it.
	isBase := func(key []byte) bool {
		for l := out + 1; l < numLevels; l++ {
			for _, t := range m.levels[l] {
				if bytes.Compare(key, t.smallest) >= 0 && bytes.Compare(key, t.largest) <= 0 {
					return false
				}
			}
		}
		return true
	}
	var outputs []*tableMeta
	var w *tableWriter
	var meta *tableMeta
	finish := func() error {
		size, err := w.finish(!db.opts.Unsafe.NoTableSync)
		if err != nil {
			return err
		}
		meta.size, meta.smallest, meta.largest = size, w.smallest, append([]byte(nil), w.largest...)
		atomic.AddInt64(&db.stats.TableBytesWritten, size)
		outputs = append(outputs, meta)
		w, meta = nil, nil
		return nil
	}
	it := newMergeIter(srcs)
	for it.first(); it.valid(); it.next() {
		if it.kind() == kindDelete && isBase(it.key()) {
			continue
		}
		if w == nil {
			meta = &tableMeta{num: m.nextFile}
			m.nextFile++
			f, err := db.fs.Create(tableName(meta.num))
			if err != nil {
				return err
			}
			w = newTableWriter(f, db.opts)
		}
		if err := w.add(it.key(), it.value(), it.kind()); err != nil {
			return err
		}
		if w.estimatedSize() >= db.opts.TargetFileSize {
			if err := finish(); err != nil {
				return err
			}
		}
	}
	if err := it.err(); err != nil {
		return err
	}
	if w != nil {
		if err := finish(); err != nil {
			return err
		}
	}
	if !db.opts.Unsafe.NoDirSync {
		if err := db.fs.SyncDir(); err != nil {
			return err
		}
	}
	gone := map[uint64]bool{}
	for _, in := range c.inputs {
		for _, t := range in {
			gone[t.num] = true
		}
	}
	for _, l := range []int{c.level, out} {
		kept := m.levels[l][:0:0]
		for _, t := range m.levels[l] {
			if !gone[t.num] {
				kept = append(kept, t)
			}
		}
		m.levels[l] = kept
	}
	m.levels[out] = append(m.levels[out], outputs...)
	m.sortLevels()
	if err := writeManifest(db.fs, m, db.opts.Unsafe); err != nil {
		return err
	}
	opened := make([]*table, 0, len(outputs))
	for _, meta := range outputs {
		t, err := openTable(db.fs, meta, &db.stats, !db.opts.Unsafe.NoChecksums)
		if err != nil {
			return err
		}
		opened = append(opened, t)
	}
	db.mu.Lock()
	db.man = m
	for _, t := range opened {
		db.tables[t.meta.num] = t
	}
	for num := range gone {
		if t, ok := db.tables[num]; ok {
			_ = t.f.Close()
			delete(db.tables, num)
		}
	}
	db.mu.Unlock()
	if c.level > 0 {
		_, hi := keyRange(c.inputs[0])
		db.compactPtr[c.level] = hi
	}
	atomic.AddInt64(&db.stats.Compactions, 1)
	db.removeObsolete()
	return nil
}
