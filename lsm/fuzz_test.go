package lsm

import (
	"testing"

	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

// FuzzReplayWAL feeds arbitrary bytes to log recovery: it must never panic, and with
// checksums on it must only return batches that decode cleanly.
func FuzzReplayWAL(f *testing.F) {
	var b Batch
	b.Set([]byte("k"), []byte("v"))
	b.Delete([]byte("gone"))
	fs := vfs.NewCrashFS(1)
	file, _ := fs.Create("x")
	w := &walWriter{f: file}
	_ = w.append([][]byte{b.encode(nil), b.encode(nil)})
	size, _ := file.Size()
	good := make([]byte, size)
	_, _ = file.ReadAt(good, 0)
	f.Add(good)
	f.Add(good[:len(good)-3])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		fs := vfs.NewCrashFS(1)
		file, _ := fs.Create("x")
		_, _ = file.Write(data)
		for _, verify := range []bool{true, false} {
			_, _ = replayWAL(file, verify, func(b *Batch) {
				for _, o := range b.ops {
					if o.kind != kindSet && o.kind != kindDelete {
						t.Fatalf("bad kind %d", o.kind)
					}
				}
			})
		}
	})
}

// FuzzDecodeManifest: arbitrary bytes must be rejected or decoded, never panic.
func FuzzDecodeManifest(f *testing.F) {
	m := &manifest{nextFile: 9, logNum: 8}
	m.levels[0] = []*tableMeta{{num: 3, size: 100, smallest: []byte("a"), largest: []byte("z")}}
	m.levels[2] = []*tableMeta{{num: 5, size: 900, smallest: []byte("b"), largest: []byte("c")}}
	f.Add(m.encode())
	f.Add([]byte(manifestMagic))
	f.Fuzz(func(t *testing.T, data []byte) {
		if got, err := decodeManifest(data); err == nil {
			if again, err := decodeManifest(got.encode()); err != nil || again.nextFile != got.nextFile {
				t.Fatalf("round trip failed: %v", err)
			}
		}
	})
}

// FuzzLoadTable: a table file of arbitrary bytes must fail to open or read cleanly.
func FuzzLoadTable(f *testing.F) {
	fs := vfs.NewCrashFS(1)
	file, _ := fs.Create("t")
	w := newTableWriter(file, Options{}.withDefaults())
	for _, k := range []string{"a", "b", "c"} {
		_ = w.add([]byte(k), []byte("value-"+k), kindSet)
	}
	_, _ = w.finish(true)
	size, _ := file.Size()
	good := make([]byte, size)
	_, _ = file.ReadAt(good, 0)
	f.Add(good)
	f.Fuzz(func(t *testing.T, data []byte) {
		fs := vfs.NewCrashFS(1)
		file, _ := fs.Create("t")
		_, _ = file.Write(data)
		tb, err := loadTable(file, &tableMeta{num: 1}, &Stats{}, true)
		if err != nil {
			return
		}
		it := tb.iter()
		for it.first(); it.valid(); it.next() {
			_, _, _, _ = tb.get(it.key(), true)
		}
	})
}
