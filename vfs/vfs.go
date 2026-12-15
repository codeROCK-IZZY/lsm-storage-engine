// Package vfs is the small filesystem surface the storage engine uses: append-only files,
// reads at an offset, fsync, rename, and a directory sync. It has two implementations: OS,
// which is the real disk, and CrashFS, an in-memory filesystem that models what survives a
// power failure so crash consistency can be tested thousands of times a minute.
package vfs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
)

// File is an append-only file that can also be read at any offset.
type File interface {
	io.Writer
	io.ReaderAt
	Sync() error
	Close() error
	Size() (int64, error)
}

// FS is a flat directory of files.
type FS interface {
	// Create makes an empty file, truncating it if it exists, open for appending.
	Create(name string) (File, error)
	// Open opens an existing file for reading.
	Open(name string) (File, error)
	Remove(name string) error
	// Rename replaces newname atomically in the directory.
	Rename(oldname, newname string) error
	List() ([]string, error)
	// SyncDir makes file creations, renames and removals durable.
	SyncDir() error
}

// ErrNotExist is returned by Open for a missing file.
var ErrNotExist = os.ErrNotExist

// OS is a directory on the real filesystem.
type OS struct{ Dir string }

// NewOS creates dir if needed.
func NewOS(dir string) (*OS, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &OS{Dir: dir}, nil
}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (o *OS) Create(name string) (File, error) {
	f, err := os.OpenFile(filepath.Join(o.Dir, name), os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (o *OS) Open(name string) (File, error) {
	f, err := os.Open(filepath.Join(o.Dir, name))
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (o *OS) Remove(name string) error { return os.Remove(filepath.Join(o.Dir, name)) }

func (o *OS) Rename(oldname, newname string) error {
	return os.Rename(filepath.Join(o.Dir, oldname), filepath.Join(o.Dir, newname))
}

func (o *OS) List() ([]string, error) {
	entries, err := os.ReadDir(o.Dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

// SyncDir fsyncs the directory. Windows has no directory fsync (NTFS journals metadata), so
// there it is a no-op.
func (o *OS) SyncDir() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(o.Dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if errors.Is(err, os.ErrInvalid) {
		return nil
	}
	return err
}
