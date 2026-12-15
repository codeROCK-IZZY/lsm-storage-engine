package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"sync/atomic"

	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

// Table file layout:
//
//	data block 0 | crc ... data block n | crc | index | crc | bloom | crc | footer
//
// A data block is a run of entries (kind, key length, value length, key, value) in key order.
// The index holds each block's last key, offset and length. The footer (40 bytes) holds the
// index and bloom offsets and lengths and a magic number. Every block carries a CRC-32C, so
// a table that was not fully written is detected when it is opened or read.

const (
	tableMagic   uint64 = 0x4c534d5441424c31 // "LSMTABL1"
	footerSize          = 40
	blockTrailer        = 4
	maxChunk            = 64 << 20 // no block, index or filter is anywhere near this
)

type tableMeta struct {
	num               uint64
	size              int64
	smallest, largest []byte
}

type indexEntry struct {
	lastKey      []byte
	offset, size int64 // size includes the CRC trailer
}

type tableWriter struct {
	f         vfs.File
	blockSize int
	bloomBits int
	block     []byte
	blockLast []byte
	index     []indexEntry
	hashes    []uint64
	offset    int64
	smallest  []byte
	largest   []byte
}

func newTableWriter(f vfs.File, o Options) *tableWriter {
	return &tableWriter{f: f, blockSize: o.BlockSize, bloomBits: o.BloomBitsPerKey}
}

func (w *tableWriter) add(key, value []byte, kind byte) error {
	if w.smallest == nil {
		w.smallest = append([]byte(nil), key...)
	}
	w.largest = append(w.largest[:0], key...)
	w.block = append(w.block, kind)
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, key...)
	w.block = append(w.block, value...)
	w.blockLast = append(w.blockLast[:0], key...)
	if w.bloomBits > 0 {
		w.hashes = append(w.hashes, keyHash(key))
	}
	if len(w.block) >= w.blockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *tableWriter) writeChunk(p []byte) (int64, int64, error) {
	p = binary.LittleEndian.AppendUint32(p, crc32.Checksum(p, castagnoli))
	off := w.offset
	n, err := w.f.Write(p)
	w.offset += int64(n)
	return off, int64(len(p)), err
}

func (w *tableWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	off, size, err := w.writeChunk(w.block)
	if err != nil {
		return err
	}
	w.index = append(w.index, indexEntry{lastKey: append([]byte(nil), w.blockLast...), offset: off, size: size})
	w.block = w.block[:0]
	return nil
}

func (w *tableWriter) estimatedSize() int64 { return w.offset + int64(len(w.block)) }

// finish writes the index, bloom filter and footer, and fsyncs unless sync is false.
func (w *tableWriter) finish(sync bool) (int64, error) {
	if err := w.flushBlock(); err != nil {
		return 0, err
	}
	var idx []byte
	idx = binary.AppendUvarint(idx, uint64(len(w.index)))
	for _, e := range w.index {
		idx = binary.AppendUvarint(idx, uint64(len(e.lastKey)))
		idx = append(idx, e.lastKey...)
		idx = binary.AppendUvarint(idx, uint64(e.offset))
		idx = binary.AppendUvarint(idx, uint64(e.size))
	}
	idxOff, idxLen, err := w.writeChunk(idx)
	if err != nil {
		return 0, err
	}
	var filter []byte
	if w.bloomBits > 0 {
		filter = buildBloom(w.hashes, w.bloomBits)
	}
	bloomOff, bloomLen, err := w.writeChunk(filter)
	if err != nil {
		return 0, err
	}
	var footer [footerSize]byte
	binary.LittleEndian.PutUint64(footer[0:], uint64(idxOff))
	binary.LittleEndian.PutUint64(footer[8:], uint64(idxLen))
	binary.LittleEndian.PutUint64(footer[16:], uint64(bloomOff))
	binary.LittleEndian.PutUint64(footer[24:], uint64(bloomLen))
	binary.LittleEndian.PutUint64(footer[32:], tableMagic)
	n, err := w.f.Write(footer[:])
	w.offset += int64(n)
	if err != nil {
		return 0, err
	}
	if sync {
		if err := w.f.Sync(); err != nil {
			return 0, err
		}
	}
	return w.offset, w.f.Close()
}

type table struct {
	meta   *tableMeta
	f      vfs.File
	index  []indexEntry
	bloom  []byte
	stats  *Stats
	verify bool
}

func readChunk(f vfs.File, off, size int64, verify bool) ([]byte, error) {
	if off < 0 || size < blockTrailer || size > maxChunk {
		return nil, fmt.Errorf("%w: chunk at %d size %d", ErrCorrupt, off, size)
	}
	buf := make([]byte, size)
	if _, err := f.ReadAt(buf, off); err != nil && err != io.EOF {
		return nil, err
	}
	body := buf[:size-blockTrailer]
	if verify && crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(buf[size-blockTrailer:]) {
		return nil, fmt.Errorf("%w: chunk checksum at %d", ErrCorrupt, off)
	}
	return body, nil
}

func openTable(fs vfs.FS, meta *tableMeta, stats *Stats, verify bool) (*table, error) {
	f, err := fs.Open(tableName(meta.num))
	if err != nil {
		return nil, err
	}
	t, err := loadTable(f, meta, stats, verify)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("table %d: %w", meta.num, err)
	}
	return t, nil
}

func loadTable(f vfs.File, meta *tableMeta, stats *Stats, verify bool) (*table, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < footerSize {
		return nil, fmt.Errorf("%w: table shorter than footer", ErrCorrupt)
	}
	var footer [footerSize]byte
	if _, err := f.ReadAt(footer[:], size-footerSize); err != nil && err != io.EOF {
		return nil, err
	}
	if binary.LittleEndian.Uint64(footer[32:]) != tableMagic {
		return nil, fmt.Errorf("%w: bad table magic", ErrCorrupt)
	}
	get := func(i int) int64 { return int64(binary.LittleEndian.Uint64(footer[i:])) }
	idxOff, idxLen, bloomOff, bloomLen := get(0), get(8), get(16), get(24)
	// Compare without adding, so huge values from a damaged footer cannot overflow.
	inFile := func(off, n int64) bool { return off >= 0 && n >= 0 && off <= size && n <= size-off }
	if !inFile(idxOff, idxLen) || !inFile(bloomOff, bloomLen) {
		return nil, fmt.Errorf("%w: footer offsets", ErrCorrupt)
	}
	idx, err := readChunk(f, idxOff, idxLen, verify)
	if err != nil {
		return nil, err
	}
	filter, err := readChunk(f, bloomOff, bloomLen, verify)
	if err != nil {
		return nil, err
	}
	t := &table{meta: meta, f: f, bloom: filter, stats: stats, verify: verify}
	n, k := binary.Uvarint(idx)
	if k <= 0 {
		return nil, fmt.Errorf("%w: index count", ErrCorrupt)
	}
	idx = idx[k:]
	for i := uint64(0); i < n; i++ {
		l, k := binary.Uvarint(idx)
		if k <= 0 || int(l) > len(idx)-k {
			return nil, fmt.Errorf("%w: index key", ErrCorrupt)
		}
		e := indexEntry{lastKey: idx[k : k+int(l)]}
		idx = idx[k+int(l):]
		off, k1 := binary.Uvarint(idx)
		if k1 <= 0 {
			return nil, fmt.Errorf("%w: index offset", ErrCorrupt)
		}
		sz, k2 := binary.Uvarint(idx[k1:])
		if k2 <= 0 {
			return nil, fmt.Errorf("%w: index size", ErrCorrupt)
		}
		idx = idx[k1+k2:]
		e.offset, e.size = int64(off), int64(sz)
		t.index = append(t.index, e)
	}
	return t, nil
}

type blockEntry struct {
	kind       byte
	key, value []byte
}

func (t *table) readBlock(i int) ([]blockEntry, error) {
	atomic.AddInt64(&t.stats.BlockReads, 1)
	body, err := readChunk(t.f, t.index[i].offset, t.index[i].size, t.verify)
	if err != nil {
		return nil, fmt.Errorf("table %d: %w", t.meta.num, err)
	}
	var out []blockEntry
	for len(body) > 0 {
		kind := body[0]
		kl, k1 := binary.Uvarint(body[1:])
		if k1 <= 0 {
			return nil, fmt.Errorf("%w: block entry", ErrCorrupt)
		}
		vl, k2 := binary.Uvarint(body[1+k1:])
		if k2 <= 0 {
			return nil, fmt.Errorf("%w: block entry", ErrCorrupt)
		}
		start := 1 + k1 + k2
		end := start + int(kl) + int(vl)
		if end > len(body) || end < start {
			return nil, fmt.Errorf("%w: block entry bounds", ErrCorrupt)
		}
		out = append(out, blockEntry{kind: kind, key: body[start : start+int(kl)], value: body[start+int(kl) : end]})
		body = body[end:]
	}
	return out, nil
}

// get looks the key up in this table. The bloom filter is consulted first when useBloom.
func (t *table) get(key []byte, useBloom bool) (value []byte, kind byte, found bool, err error) {
	if useBloom && len(t.bloom) > 0 && !bloomMayContain(t.bloom, keyHash(key)) {
		atomic.AddInt64(&t.stats.BloomNegatives, 1)
		return nil, 0, false, nil
	}
	i := sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].lastKey, key) >= 0 })
	if i == len(t.index) {
		return nil, 0, false, nil
	}
	entries, err := t.readBlock(i)
	if err != nil {
		return nil, 0, false, err
	}
	j := sort.Search(len(entries), func(j int) bool { return bytes.Compare(entries[j].key, key) >= 0 })
	if j < len(entries) && bytes.Equal(entries[j].key, key) {
		return entries[j].value, entries[j].kind, true, nil
	}
	return nil, 0, false, nil
}

// tableIter walks a table in key order, one block in memory at a time.
type tableIter struct {
	t       *table
	block   int
	entries []blockEntry
	pos     int
	e       error
}

func (t *table) iter() *tableIter { return &tableIter{t: t, block: -1} }

func (it *tableIter) load(block int) {
	it.block, it.pos, it.entries = block, 0, nil
	for it.block < len(it.t.index) {
		it.entries, it.e = it.t.readBlock(it.block)
		if it.e != nil || len(it.entries) > 0 {
			return
		}
		it.block++
	}
}

func (it *tableIter) first() { it.load(0) }

func (it *tableIter) seek(key []byte) {
	i := sort.Search(len(it.t.index), func(i int) bool { return bytes.Compare(it.t.index[i].lastKey, key) >= 0 })
	it.load(i)
	if it.valid() {
		it.pos = sort.Search(len(it.entries), func(j int) bool { return bytes.Compare(it.entries[j].key, key) >= 0 })
		if it.pos == len(it.entries) {
			it.load(it.block + 1)
		}
	}
}

func (it *tableIter) next() {
	it.pos++
	if it.pos >= len(it.entries) {
		it.load(it.block + 1)
	}
}

func (it *tableIter) valid() bool {
	return it.e == nil && it.block < len(it.t.index) && it.pos < len(it.entries)
}
func (it *tableIter) key() []byte   { return it.entries[it.pos].key }
func (it *tableIter) value() []byte { return it.entries[it.pos].value }
func (it *tableIter) kind() byte    { return it.entries[it.pos].kind }
func (it *tableIter) err() error    { return it.e }
