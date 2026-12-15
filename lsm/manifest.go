package lsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"

	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

// The manifest is the single source of truth for which files make up the database: the
// tables on each level, the current log file and the next file number. It is small and is
// rewritten whole on every change: written to MANIFEST.tmp, fsynced, renamed over MANIFEST,
// then the directory is fsynced. A crash at any point leaves either the old or the new
// manifest, never a mix.

const (
	manifestName  = "MANIFEST"
	manifestTemp  = "MANIFEST.tmp"
	manifestMagic = "LSMMANI1"
)

type manifest struct {
	nextFile uint64
	logNum   uint64
	levels   [numLevels][]*tableMeta
}

func tableName(num uint64) string { return fmt.Sprintf("%06d.sst", num) }
func logName(num uint64) string   { return fmt.Sprintf("%06d.log", num) }

func (m *manifest) clone() *manifest {
	c := &manifest{nextFile: m.nextFile, logNum: m.logNum}
	for i := range m.levels {
		c.levels[i] = append([]*tableMeta(nil), m.levels[i]...)
	}
	return c
}

// sortLevels keeps L0 in file-number order (oldest first) and deeper levels in key order.
func (m *manifest) sortLevels() {
	sort.Slice(m.levels[0], func(i, j int) bool { return m.levels[0][i].num < m.levels[0][j].num })
	for l := 1; l < numLevels; l++ {
		lv := m.levels[l]
		sort.Slice(lv, func(i, j int) bool { return string(lv[i].smallest) < string(lv[j].smallest) })
	}
}

func (m *manifest) encode() []byte {
	b := []byte(manifestMagic)
	b = binary.AppendUvarint(b, m.nextFile)
	b = binary.AppendUvarint(b, m.logNum)
	for l, lv := range m.levels {
		for _, t := range lv {
			b = append(b, byte(l))
			b = binary.AppendUvarint(b, t.num)
			b = binary.AppendUvarint(b, uint64(t.size))
			b = binary.AppendUvarint(b, uint64(len(t.smallest)))
			b = append(b, t.smallest...)
			b = binary.AppendUvarint(b, uint64(len(t.largest)))
			b = append(b, t.largest...)
		}
	}
	b = append(b, 0xff)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

func decodeManifest(b []byte) (*manifest, error) {
	if len(b) < len(manifestMagic)+5 || string(b[:len(manifestMagic)]) != manifestMagic {
		return nil, fmt.Errorf("%w: manifest header", ErrCorrupt)
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, fmt.Errorf("%w: manifest checksum", ErrCorrupt)
	}
	p := body[len(manifestMagic):]
	uv := func() uint64 {
		v, k := binary.Uvarint(p)
		if k <= 0 {
			p = nil
			return 0
		}
		p = p[k:]
		return v
	}
	bs := func() []byte {
		l := uv()
		if l > uint64(len(p)) {
			p = nil
			return nil
		}
		v := append([]byte(nil), p[:l]...)
		p = p[l:]
		return v
	}
	m := &manifest{nextFile: uv(), logNum: uv()}
	for len(p) > 0 && p[0] != 0xff {
		level := int(p[0])
		p = p[1:]
		if level >= numLevels {
			return nil, fmt.Errorf("%w: manifest level", ErrCorrupt)
		}
		t := &tableMeta{num: uv(), size: int64(uv()), smallest: bs(), largest: bs()}
		if p == nil {
			return nil, fmt.Errorf("%w: manifest entry", ErrCorrupt)
		}
		m.levels[level] = append(m.levels[level], t)
	}
	if len(p) != 1 {
		return nil, fmt.Errorf("%w: manifest trailer", ErrCorrupt)
	}
	m.sortLevels()
	return m, nil
}

// readManifest returns nil, nil when there is no manifest (a new database).
func readManifest(fs vfs.FS) (*manifest, error) {
	f, err := fs.Open(manifestName)
	if errors.Is(err, vfs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	b := make([]byte, size)
	if _, err := f.ReadAt(b, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return decodeManifest(b)
}

func writeManifest(fs vfs.FS, m *manifest, u Unsafe) error {
	name := manifestTemp
	if u.InPlaceManifest {
		name = manifestName
	}
	f, err := fs.Create(name)
	if err != nil {
		return err
	}
	if _, err := f.Write(m.encode()); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if !u.InPlaceManifest {
		if err := fs.Rename(manifestTemp, manifestName); err != nil {
			return err
		}
	}
	if u.NoDirSync {
		return nil
	}
	return fs.SyncDir()
}
