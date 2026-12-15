package lsm

import (
	"bytes"
	"math/rand/v2"
)

// memtable is a skiplist of the newest writes. A key appears once; a later write replaces
// the earlier one in place. Deletions are kept as tombstones so they hide older values in the
// tables below.
type memtable struct {
	head   *skipNode
	height int
	rng    *rand.Rand
	size   int // bytes of keys and values
	count  int
}

const maxHeight = 12

type skipNode struct {
	key, value []byte
	kind       byte
	next       []*skipNode
}

func newMemtable() *memtable {
	return &memtable{
		head:   &skipNode{next: make([]*skipNode, maxHeight)},
		height: 1,
		rng:    rand.New(rand.NewPCG(1, 2)),
	}
}

func (m *memtable) randomHeight() int {
	h := 1
	for h < maxHeight && m.rng.IntN(4) == 0 {
		h++
	}
	return h
}

// findGreaterOrEqual returns the first node with key >= key and fills prev with the last node
// before it on each level.
func (m *memtable) findGreaterOrEqual(key []byte, prev []*skipNode) *skipNode {
	x := m.head
	for level := m.height - 1; level >= 0; level-- {
		for next := x.next[level]; next != nil && bytes.Compare(next.key, key) < 0; next = x.next[level] {
			x = next
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0]
}

func (m *memtable) set(key, value []byte, kind byte) {
	var prev [maxHeight]*skipNode
	n := m.findGreaterOrEqual(key, prev[:])
	if n != nil && bytes.Equal(n.key, key) {
		m.size += len(value) - len(n.value)
		n.value, n.kind = value, kind
		return
	}
	h := m.randomHeight()
	if h > m.height {
		for level := m.height; level < h; level++ {
			prev[level] = m.head
		}
		m.height = h
	}
	n = &skipNode{key: key, value: value, kind: kind, next: make([]*skipNode, h)}
	for level := 0; level < h; level++ {
		n.next[level] = prev[level].next[level]
		prev[level].next[level] = n
	}
	m.size += len(key) + len(value)
	m.count++
}

func (m *memtable) get(key []byte) (value []byte, kind byte, ok bool) {
	n := m.findGreaterOrEqual(key, nil)
	if n != nil && bytes.Equal(n.key, key) {
		return n.value, n.kind, true
	}
	return nil, 0, false
}

type memIter struct {
	m *memtable
	n *skipNode
}

func (m *memtable) iter() *memIter { return &memIter{m: m} }

func (it *memIter) seek(key []byte) { it.n = it.m.findGreaterOrEqual(key, nil) }
func (it *memIter) first()          { it.n = it.m.head.next[0] }
func (it *memIter) next()           { it.n = it.n.next[0] }
func (it *memIter) valid() bool     { return it.n != nil }
func (it *memIter) key() []byte     { return it.n.key }
func (it *memIter) value() []byte   { return it.n.value }
func (it *memIter) kind() byte      { return it.n.kind }
func (it *memIter) err() error      { return nil }
