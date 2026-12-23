package outjournal

import (
	"errors"
	"io"
	"io/fs"
	"os"
)

// file is an open file of the store.
type file interface {
	io.Writer
	io.ReaderAt
	io.WriterAt
	io.Closer
	Sync() error
}

// filesystem is what the store does with its directory. Production uses
// rootFS; tests wrap it to make single operations fail.
type filesystem interface {
	create(name string) (file, error)    // write-only, must not exist
	openState(name string) (file, error) // write-only, created when missing
	open(name string) (file, error)      // read-only; also a directory, to sync it
	size(name string) (int64, error)
	mkdir(name string) error
	readDir(name string) ([]fs.DirEntry, error)
	truncate(name string, size int64) error
	rename(from, to string) error
	remove(name string) error
	removeAll(name string) error
	close() error
}

// rootFS is the real directory, confined by an os.Root.
type rootFS struct{ root *os.Root }

func openRootFS(dir string) (*rootFS, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	// The directory may be older than this package or made by a role.
	if err := root.Chmod(".", 0o700); err != nil {
		return nil, errors.Join(err, root.Close())
	}
	return &rootFS{root}, nil
}

func (r *rootFS) create(name string) (file, error) {
	return asFile(r.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600))
}

func (r *rootFS) openState(name string) (file, error) {
	return asFile(r.root.OpenFile(name, os.O_WRONLY|os.O_CREATE, 0o600))
}

func (r *rootFS) open(name string) (file, error) { return asFile(r.root.Open(name)) }

// asFile keeps a nil *os.File from becoming a non-nil file.
func asFile(f *os.File, err error) (file, error) {
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (r *rootFS) size(name string) (int64, error) {
	fi, err := r.root.Lstat(name)
	if err != nil {
		return 0, err
	}
	if !fi.Mode().IsRegular() {
		return 0, &fs.PathError{Op: "size", Path: name, Err: errors.New("not a regular file")}
	}
	return fi.Size(), nil
}

func (r *rootFS) mkdir(name string) error { return r.root.Mkdir(name, 0o700) }

func (r *rootFS) readDir(name string) ([]fs.DirEntry, error) {
	return fs.ReadDir(r.root.FS(), name)
}

func (r *rootFS) truncate(name string, size int64) error {
	f, err := r.root.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	return errors.Join(f.Truncate(size), f.Close())
}

func (r *rootFS) rename(from, to string) error { return r.root.Rename(from, to) }
func (r *rootFS) remove(name string) error     { return r.root.Remove(name) }
func (r *rootFS) removeAll(name string) error  { return r.root.RemoveAll(name) }

func (r *rootFS) close() error { return r.root.Close() }
