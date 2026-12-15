package lsm

import (
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

// Write-ahead log records: crc32c(payload) uint32, len(payload) uint32, payload. A crash can
// leave a torn record at the tail (short, or with sectors that read back as zeros); recovery
// stops at the first record that is short or fails its checksum, because nothing after it
// was ever acknowledged under SyncAlways.

const walHeader = 8

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type walWriter struct {
	f     vfs.File
	bytes int64
}

func (w *walWriter) append(payloads [][]byte) error {
	var buf []byte
	for _, p := range payloads {
		var h [walHeader]byte
		binary.LittleEndian.PutUint32(h[0:4], crc32.Checksum(p, castagnoli))
		binary.LittleEndian.PutUint32(h[4:8], uint32(len(p)))
		buf = append(buf, h[:]...)
		buf = append(buf, p...)
	}
	n, err := w.f.Write(buf)
	w.bytes += int64(n)
	return err
}

// replayWAL calls fn for each intact record in order and returns how many were read.
func replayWAL(f vfs.File, verify bool, fn func(*Batch)) (int, error) {
	size, err := f.Size()
	if err != nil {
		return 0, err
	}
	var off int64
	records := 0
	for off+walHeader <= size {
		var h [walHeader]byte
		if _, err := f.ReadAt(h[:], off); err != nil && err != io.EOF {
			return records, err
		}
		n := int64(binary.LittleEndian.Uint32(h[4:8]))
		if n == 0 || off+walHeader+n > size {
			break
		}
		p := make([]byte, n)
		if _, err := f.ReadAt(p, off+walHeader); err != nil && err != io.EOF {
			return records, err
		}
		if verify && crc32.Checksum(p, castagnoli) != binary.LittleEndian.Uint32(h[0:4]) {
			break
		}
		b, err := decodeBatch(p)
		if err != nil {
			break
		}
		fn(b)
		records++
		off += walHeader + n
	}
	return records, nil
}
