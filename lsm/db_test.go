package lsm_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"testing"

	"github.com/codeROCK-IZZY/lsm-storage-engine/crashcheck"
	"github.com/codeROCK-IZZY/lsm-storage-engine/lsm"
	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

func mustOpen(t *testing.T, fs vfs.FS, o lsm.Options) *lsm.DB {
	t.Helper()
	db, err := lsm.Open(fs, o)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func get(t *testing.T, db *lsm.DB, k string) (string, bool) {
	t.Helper()
	v, ok, err := db.Get([]byte(k))
	if err != nil {
		t.Fatal(err)
	}
	return string(v), ok
}

func TestSetGetDeleteAcrossReopen(t *testing.T) {
	fs, err := vfs.NewOS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	db := mustOpen(t, fs, crashcheck.SmallOptions())
	for i := 0; i < 2000; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k%05d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2000; i += 3 {
		if err := db.Delete([]byte(fmt.Sprintf("k%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if db.Stats().Compactions == 0 {
		t.Fatal("expected compactions with the small options")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, fs, crashcheck.SmallOptions())
	defer db.Close()
	for i := 0; i < 2000; i++ {
		v, ok := get(t, db, fmt.Sprintf("k%05d", i))
		if i%3 == 0 {
			if ok {
				t.Fatalf("k%05d should be deleted, got %q", i, v)
			}
			continue
		}
		if !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%05d = %q, %v", i, v, ok)
		}
	}
	n := 0
	err = db.Scan([]byte("k00100"), []byte("k00200"), func(k, v []byte) bool { n++; return true })
	if err != nil {
		t.Fatal(err)
	}
	if want := 100 - 34 + 1; n != want-1 && n != want { // 100 keys, a third deleted
		t.Fatalf("scan returned %d keys", n)
	}
}

// TestModel drives random operations, reopens and scans against a map.
func TestModel(t *testing.T) {
	for seed := uint64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 3))
			fs := vfs.NewCrashFS(seed)
			opts := crashcheck.SmallOptions()
			if seed%2 == 0 {
				opts.BloomBitsPerKey = -1
			}
			db := mustOpen(t, fs, opts)
			model := map[string]string{}
			for i := 0; i < 4000; i++ {
				k := fmt.Sprintf("key%03d", rng.IntN(300))
				switch r := rng.IntN(100); {
				case r < 60:
					v := fmt.Sprintf("%d-%s", i, bytes.Repeat([]byte("x"), rng.IntN(100)))
					if err := db.Set([]byte(k), []byte(v)); err != nil {
						t.Fatal(err)
					}
					model[k] = v
				case r < 75:
					if err := db.Delete([]byte(k)); err != nil {
						t.Fatal(err)
					}
					delete(model, k)
				case r < 98:
					v, ok := get(t, db, k)
					if mv, mok := model[k]; ok != mok || v != mv {
						t.Fatalf("op %d: get %s = %q,%v want %q,%v", i, k, v, ok, mv, mok)
					}
				default:
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
					db = mustOpen(t, fs, opts)
				}
			}
			var keys []string
			for k := range model {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var scanned []string
			if err := db.Scan(nil, nil, func(k, v []byte) bool {
				if model[string(k)] != string(v) {
					t.Fatalf("scan %s = %q want %q", k, v, model[string(k)])
				}
				scanned = append(scanned, string(k))
				return true
			}); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(scanned) != fmt.Sprint(keys) {
				t.Fatalf("scan returned %d keys, model has %d", len(scanned), len(keys))
			}
			_ = db.Close()
		})
	}
}

func TestConcurrentWritersGroupCommit(t *testing.T) {
	fs := vfs.NewCrashFS(1)
	opts := crashcheck.SmallOptions()
	db := mustOpen(t, fs, opts)
	var wg sync.WaitGroup
	const writers, each = 16, 300
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				k := fmt.Sprintf("w%02d-%04d", w, i)
				if err := db.Set([]byte(k), []byte(k)); err != nil {
					t.Error(err)
					return
				}
				if _, _, err := db.Get([]byte(k)); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	s := db.Stats()
	if s.WALSyncs >= writers*each {
		t.Errorf("group commit should share fsyncs: %d syncs for %d writes", s.WALSyncs, writers*each)
	}
	_ = db.Close()
	db = mustOpen(t, fs, opts)
	defer db.Close()
	n := 0
	if err := db.Scan(nil, nil, func(k, v []byte) bool { n++; return bytes.Equal(k, v) }); err != nil {
		t.Fatal(err)
	}
	if n != writers*each {
		t.Fatalf("got %d keys after reopen, want %d", n, writers*each)
	}
}

// TestCrashSafety is a short version of the crash evaluation: no trial may lose an
// acknowledged write, return a value never written, tear a batch or fail to open.
func TestCrashSafety(t *testing.T) {
	trials := 150
	if testing.Short() {
		trials = 30
	}
	s := crashcheck.Run("full", crashcheck.SmallOptions(), trials, 1000, 600)
	if s.Failed > 0 {
		t.Fatalf("%d/%d crash trials failed: %+v", s.Failed, s.Trials, s)
	}
}
