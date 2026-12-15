package vfs_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/codeROCK-IZZY/lsm-storage-engine/vfs"
)

func write(t *testing.T, f vfs.File, s string) {
	t.Helper()
	if _, err := f.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
}

func contents(t *testing.T, fs vfs.FS, name string) (string, bool) {
	t.Helper()
	f, err := fs.Open(name)
	if errors.Is(err, vfs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	n, _ := f.Size()
	b := make([]byte, n)
	_, _ = f.ReadAt(b, 0)
	return string(b), true
}

func TestSyncedDataAndDirectorySurvive(t *testing.T) {
	fs := vfs.NewCrashFS(1)
	f, _ := fs.Create("a")
	write(t, f, "durable")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := fs.SyncDir(); err != nil {
		t.Fatal(err)
	}
	write(t, f, "-maybe")
	fs.CrashNow()
	got, ok := contents(t, fs.Image(), "a")
	if !ok || !bytes.HasPrefix([]byte(got), []byte("durable")) || len(got) > len("durable-maybe") {
		t.Fatalf("after crash: %q, %v", got, ok)
	}
}

func TestUnsyncedDirectoryEntryIsLost(t *testing.T) {
	fs := vfs.NewCrashFS(1)
	f, _ := fs.Create("a")
	write(t, f, "data")
	_ = f.Sync() // the bytes are durable, but the name is not
	fs.CrashNow()
	if _, ok := contents(t, fs.Image(), "a"); ok {
		t.Fatal("a file whose directory entry was never synced should not survive")
	}
}

func TestRenameIsDurableOnlyAfterSyncDir(t *testing.T) {
	fs := vfs.NewCrashFS(1)
	old, _ := fs.Create("m")
	write(t, old, "old")
	_ = old.Sync()
	_ = fs.SyncDir()
	tmp, _ := fs.Create("m.tmp")
	write(t, tmp, "new")
	_ = tmp.Sync()
	_ = fs.Rename("m.tmp", "m")
	fs.CrashNow()
	if got, _ := contents(t, fs.Image(), "m"); got != "old" {
		t.Fatalf("rename without directory sync survived: %q", got)
	}
}

func TestCrashAfterStopsTheWorld(t *testing.T) {
	fs := vfs.NewCrashFS(1)
	fs.CrashAfter(2)
	f, err := fs.Create("a") // op 1
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("x")); !errors.Is(err, vfs.ErrCrashed) { // op 2: the crash
		t.Fatalf("want ErrCrashed, got %v", err)
	}
	if err := f.Sync(); !errors.Is(err, vfs.ErrCrashed) {
		t.Fatalf("want ErrCrashed after the crash, got %v", err)
	}
	if !fs.Crashed() {
		t.Fatal("Crashed should report true")
	}
}

func TestTornTailOnlyTouchesUnsyncedBytes(t *testing.T) {
	synced := bytes.Repeat([]byte{'s'}, 1000)
	for seed := uint64(0); seed < 200; seed++ {
		fs := vfs.NewCrashFS(seed)
		f, _ := fs.Create("a")
		_, _ = f.Write(synced)
		_ = f.Sync()
		_ = fs.SyncDir()
		_, _ = f.Write(bytes.Repeat([]byte{'u'}, 3000))
		fs.CrashNow()
		got, _ := contents(t, fs.Image(), "a")
		if len(got) < len(synced) || got[:len(synced)] != string(synced) {
			t.Fatalf("seed %d: synced prefix damaged", seed)
		}
		for i, c := range got[len(synced):] {
			if c != 'u' && c != 0 {
				t.Fatalf("seed %d: byte %d is %q", seed, i, c)
			}
		}
	}
}
