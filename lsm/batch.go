package lsm

import (
	"encoding/binary"
	"fmt"
)

const (
	kindDelete byte = 0
	kindSet    byte = 1
)

// Batch is a group of writes applied atomically: after a crash either all of them are there
// or none.
type Batch struct {
	ops []op
}

type op struct {
	kind       byte
	key, value []byte
}

// Set adds a write of key to value.
func (b *Batch) Set(key, value []byte) {
	b.ops = append(b.ops, op{kindSet, append([]byte(nil), key...), append([]byte(nil), value...)})
}

// Delete adds a deletion of key.
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, op{kindDelete, append([]byte(nil), key...), nil})
}

// Len is the number of writes in the batch.
func (b *Batch) Len() int { return len(b.ops) }

func (b *Batch) userBytes() int {
	n := 0
	for _, o := range b.ops {
		n += len(o.key) + len(o.value)
	}
	return n
}

// encode is the log record payload: count, then kind, key and (for a set) value per write.
func (b *Batch) encode(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b.ops)))
	for _, o := range b.ops {
		dst = append(dst, o.kind)
		dst = binary.AppendUvarint(dst, uint64(len(o.key)))
		dst = append(dst, o.key...)
		if o.kind == kindSet {
			dst = binary.AppendUvarint(dst, uint64(len(o.value)))
			dst = append(dst, o.value...)
		}
	}
	return dst
}

func decodeBatch(p []byte) (*Batch, error) {
	n, k := binary.Uvarint(p)
	if k <= 0 || n > uint64(len(p)) {
		return nil, fmt.Errorf("%w: batch count", ErrCorrupt)
	}
	p = p[k:]
	b := &Batch{ops: make([]op, 0, n)}
	readBytes := func() ([]byte, bool) {
		l, k := binary.Uvarint(p)
		if k <= 0 || l > uint64(len(p)-k) {
			return nil, false
		}
		v := p[k : k+int(l)]
		p = p[k+int(l):]
		return v, true
	}
	for i := uint64(0); i < n; i++ {
		if len(p) == 0 {
			return nil, fmt.Errorf("%w: batch truncated", ErrCorrupt)
		}
		kind := p[0]
		p = p[1:]
		if kind != kindSet && kind != kindDelete {
			return nil, fmt.Errorf("%w: batch op kind %d", ErrCorrupt, kind)
		}
		key, ok := readBytes()
		if !ok {
			return nil, fmt.Errorf("%w: batch key", ErrCorrupt)
		}
		o := op{kind: kind, key: key}
		if kind == kindSet {
			if o.value, ok = readBytes(); !ok {
				return nil, fmt.Errorf("%w: batch value", ErrCorrupt)
			}
		}
		b.ops = append(b.ops, o)
	}
	if len(p) != 0 {
		return nil, fmt.Errorf("%w: batch trailing bytes", ErrCorrupt)
	}
	return b, nil
}
