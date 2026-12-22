package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"syscall"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/manifest"
)

// Uploads is how many chunks go up at once.
const Uploads = 8

// Backup is what a backup stored.
type Backup struct {
	ID       chunk.Hash // the manifest's hash: the backup's name
	Manifest manifest.Manifest
	Files    int
	Bytes    int64 // in the files
	Chunks   int   // chunks the files are made of, repeats included
	Unique   int   // distinct chunks
	Sent     int   // chunks uploaded, the rest were already stored
	SentSize int64 // bytes uploaded
	// Skipped are paths that are neither files nor directories: links,
	// sockets, devices.
	Skipped []string
}

// Put backs up the file or directory at src and returns the backup. A
// chunk already stored is not sent again.
func Put(ctx context.Context, cs Chunks, src string) (Backup, error) {
	var b Backup
	up := newUploader(ctx, cs, &b)
	info, err := os.Lstat(src)
	if err != nil {
		return b, err
	}
	var entries []manifest.Entry
	switch {
	case info.Mode().IsRegular():
		f, err := openRegular(os.OpenFile, src, info)
		if err != nil {
			return b, err
		}
		e, err := up.file(f, filepath.Base(src), info)
		if err != nil {
			return b, errors.Join(err, up.wait())
		}
		entries = append(entries, e)
	case info.IsDir():
		// Through os.Root, a directory swapped for a link mid-walk cannot
		// take the backup outside src.
		root, err := os.OpenRoot(src)
		if err != nil {
			return b, err
		}
		defer root.Close()
		err = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
			if err != nil || rel == "." {
				return err
			}
			info, err := root.Lstat(rel)
			if err != nil {
				return err
			}
			switch {
			case info.IsDir():
				entries = append(entries, manifest.Entry{Path: rel, Kind: manifest.Dir, Mode: uint32(info.Mode().Perm())})
			case info.Mode().IsRegular():
				f, err := openRegular(root.OpenFile, rel, info)
				if err != nil {
					return fmt.Errorf("%s: %w", rel, err)
				}
				e, err := up.file(f, rel, info)
				if err != nil {
					return err
				}
				entries = append(entries, e)
			default:
				b.Skipped = append(b.Skipped, rel)
			}
			return nil
		})
		if err != nil {
			return b, errors.Join(err, up.wait())
		}
	default:
		return b, fmt.Errorf("%s is neither a file nor a directory", src)
	}
	if err := up.wait(); err != nil {
		return b, err
	}
	raw, err := manifest.Encode(manifest.Manifest{Entries: entries})
	if err != nil {
		return b, err
	}
	b.ID = chunk.Sum(raw)
	b.Manifest, _ = manifest.Decode(raw)
	if err := cs.Put(ctx, b.ID, raw); err != nil {
		return b, fmt.Errorf("storing the manifest: %w", err)
	}
	return b, nil
}

// uploader sends chunks a few at a time, once each, and stops at the first
// error.
type uploader struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	cs     Chunks
	b      *Backup
	slots  chan struct{}
	wg     sync.WaitGroup

	mu   sync.Mutex
	seen map[chunk.Hash]bool
}

func newUploader(ctx context.Context, cs Chunks, b *Backup) *uploader {
	ctx, cancel := context.WithCancelCause(ctx)
	return &uploader{ctx: ctx, cancel: cancel, cs: cs, b: b, slots: make(chan struct{}, Uploads), seen: map[chunk.Hash]bool{}}
}

// openRegular opens the file that was walked, and nothing else: not a link
// put in its place since, nor a FIFO that would block the read.
func openRegular(open func(string, int, fs.FileMode) (*os.File, error), name string, walked fs.FileInfo) (*os.File, error) {
	f, err := open(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && (!info.Mode().IsRegular() || !os.SameFile(info, walked)) {
		err = errors.New("it changed while the backup ran")
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (u *uploader) file(f *os.File, rel string, info fs.FileInfo) (manifest.Entry, error) {
	defer f.Close()
	e := manifest.Entry{Path: rel, Kind: manifest.File, Mode: uint32(info.Mode().Perm())}
	err := chunk.Split(f, func(c []byte) error {
		h := chunk.Sum(c)
		e.Chunks = append(e.Chunks, h)
		e.Size += int64(len(c))
		return u.send(h, c)
	})
	u.mu.Lock()
	u.b.Files++
	u.b.Bytes += e.Size
	u.b.Chunks += len(e.Chunks)
	u.mu.Unlock()
	return e, err
}

func (u *uploader) send(h chunk.Hash, c []byte) error {
	u.mu.Lock()
	dup := u.seen[h]
	u.seen[h] = true
	if !dup {
		u.b.Unique++
	}
	u.mu.Unlock()
	if dup {
		return nil
	}
	select {
	case u.slots <- struct{}{}:
	case <-u.ctx.Done():
		return context.Cause(u.ctx)
	}
	data := bytes.Clone(c)
	u.wg.Go(func() {
		defer func() { <-u.slots }()
		have, err := u.cs.Has(u.ctx, h)
		if err == nil && !have {
			err = u.cs.Put(u.ctx, h, data)
			if err == nil {
				u.mu.Lock()
				u.b.Sent++
				u.b.SentSize += int64(len(data))
				u.mu.Unlock()
			}
		}
		if err != nil {
			u.cancel(fmt.Errorf("chunk %s: %w", h, err))
		}
	})
	return nil
}

// wait waits for the uploads and returns the first failure, if any.
func (u *uploader) wait() error {
	u.wg.Wait()
	err := context.Cause(u.ctx)
	u.cancel(nil)
	return err
}

// Open reads a backup's manifest.
func Open(ctx context.Context, cs Chunks, id chunk.Hash) (manifest.Manifest, error) {
	raw, err := cs.Get(ctx, id)
	if err != nil {
		return manifest.Manifest{}, fmt.Errorf("backup %s: %w", id, err)
	}
	return manifest.Decode(raw)
}

// Get restores a backup into dest, which must not exist yet. Every chunk
// is checked as it is read and every file's size as it is written; nothing
// is written outside dest.
func Get(ctx context.Context, cs Chunks, id chunk.Hash, dest string) error {
	return GetWith(ctx, cs, id, dest, DefaultPrefetch)
}

// GetWith is Get that keeps prefetch chunks in flight ahead of the one being
// written (1 reads them one at a time).
func GetWith(ctx context.Context, cs Chunks, id chunk.Hash, dest string, prefetch int) error {
	m, err := Open(ctx, cs, id)
	if err != nil {
		return err
	}
	// Every file's chunks, in the order they will be written, are read ahead
	// through one queue, so a tree of small files is overlapped too.
	var all []chunk.Hash
	for _, e := range m.Entries {
		if e.Kind == manifest.File {
			all = append(all, e.Chunks...)
		}
	}
	pf := newPrefetcher(ctx, cs, all, prefetch)
	defer pf.stop()
	if err := os.Mkdir(dest, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	var dirs []manifest.Entry
	for _, e := range m.Entries {
		if e.Kind == manifest.Dir {
			if err := root.MkdirAll(e.Path, 0o700); err != nil {
				return err
			}
			dirs = append(dirs, e)
			continue
		}
		if d := path.Dir(e.Path); d != "." {
			if err := root.MkdirAll(d, 0o700); err != nil {
				return err
			}
		}
		if err := restoreFile(root, e, pf.next); err != nil {
			return fmt.Errorf("%s: %w", e.Path, err)
		}
	}
	// Directory modes last, deepest first, so a read-only one is filled
	// before it is closed.
	slices.Reverse(dirs)
	for _, d := range dirs {
		if err := root.Chmod(d.Path, fs.FileMode(d.Mode)); err != nil {
			return err
		}
	}
	return nil
}

func restoreFile(root *os.Root, e manifest.Entry, next func() ([]byte, error)) error {
	f, err := root.OpenFile(e.Path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	var n int64
	for _, h := range e.Chunks {
		c, err := next()
		if err != nil {
			f.Close()
			return fmt.Errorf("chunk %s: %w", h, err)
		}
		if _, err := f.Write(c); err != nil {
			f.Close()
			return err
		}
		n += int64(len(c))
	}
	if n != e.Size {
		f.Close()
		return fmt.Errorf("its chunks hold %d bytes, the manifest says %d", n, e.Size)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return root.Chmod(e.Path, fs.FileMode(e.Mode))
}
