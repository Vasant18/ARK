// Package node is a storage node: chunks on local disk, named by their
// hash, written once, checked on every read, and served over HTTP.
package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vasant18/ark/chunk"
)

var (
	// ErrNotFound means the node has no good copy of the chunk.
	ErrNotFound = errors.New("chunk not here")
	// ErrMismatch means data sent under a name does not hash to it.
	ErrMismatch = errors.New("chunk does not match its name")
	// ErrTooBig means a chunk is over chunk.Max.
	ErrTooBig = fmt.Errorf("chunk is over %d bytes", chunk.Max)
)

// Store keeps chunks under dir:
//
//	chunks/ab/abcd…  one read-only file per chunk, named by its hash
//	tmp/             writes in progress; emptied on open
//	quarantine/      copies that failed their hash, kept for a look
type Store struct {
	dir   string
	epoch uint64
	// locks serialize a put and a delete of one chunk, so a delete never
	// takes a copy a put has just counted as stored.
	locks [256]sync.Mutex

	chunks, bytes, quarantined atomic.Int64
	changes                    atomic.Uint64

	jmu     sync.Mutex
	journal [journalSize]Change
}

// Gen names what a store holds: it changes whenever a chunk arrives, is
// quarantined or is dropped, and its epoch whenever the store is opened. An
// inventory listed between two equal gens is exact.
type Gen struct {
	Epoch uint64 `json:"epoch"`
	N     uint64 `json:"n"`
}

// Gen is the store's gen now.
func (s *Store) Gen() Gen { return Gen{s.epoch, s.changes.Load()} }

// Open opens or creates a store, and drops what interrupted writes left.
func Open(dir string) (*Store, error) {
	for _, d := range []string{"chunks", "tmp", "quarantine"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return nil, err
		}
	}
	var e [8]byte
	rand.Read(e[:])
	s := &Store{dir: dir, epoch: binary.LittleEndian.Uint64(e[:])}
	tmp, err := os.ReadDir(s.path("tmp"))
	if err != nil {
		return nil, err
	}
	for _, e := range tmp {
		os.Remove(filepath.Join(s.path("tmp"), e.Name()))
	}
	q, err := os.ReadDir(s.path("quarantine"))
	if err != nil {
		return nil, err
	}
	s.quarantined.Store(int64(len(q)))
	err = s.walk("", func(_ chunk.Hash, info fs.FileInfo) bool {
		s.chunks.Add(1)
		s.bytes.Add(info.Size())
		return true
	})
	return s, err
}

func (s *Store) path(parts ...string) string {
	return filepath.Join(append([]string{s.dir}, parts...)...)
}

func (s *Store) chunkPath(h chunk.Hash) string {
	name := h.String()
	return s.path("chunks", name[:2], name)
}

// Has reports whether the node holds a copy of h. The copy is checked when
// it is read, not here.
func (s *Store) Has(h chunk.Hash) bool {
	info, err := os.Lstat(s.chunkPath(h))
	return err == nil && info.Mode().IsRegular()
}

// Put stores the chunk named h, read from r, and reports whether it was
// new. The data is hashed as it arrives and refused if it is not h. A copy
// already here is kept if it checks, and replaced if it does not.
func (s *Store) Put(h chunk.Hash, r io.Reader) (bool, error) {
	f, err := os.CreateTemp(s.path("tmp"), "put-")
	if err != nil {
		return false, err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	sum := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, sum), io.LimitReader(r, chunk.Max+1))
	if err == nil && n > chunk.Max {
		err = ErrTooBig
	}
	if err == nil && chunk.Hash(sum.Sum(nil)) != h {
		err = ErrMismatch
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp, 0o444)
	}
	if err != nil {
		return false, err
	}
	dest := s.chunkPath(h)
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return false, err
	}
	mu := &s.locks[h[0]]
	mu.Lock()
	defer mu.Unlock()
	// A link never replaces a file, so a chunk is only ever written once.
	// A copy's time is when it was last put, by link or by a put that
	// found it: a delete for collection takes only copies older than it.
	for range 3 {
		err = os.Link(tmp, dest)
		if !errors.Is(err, fs.ErrExist) {
			break
		}
		if _, gerr := s.Get(h); gerr == nil {
			return false, touch(dest)
		} else if !errors.Is(gerr, ErrNotFound) {
			return false, gerr
		}
		// The copy here was bad and is now in quarantine: take this one.
	}
	if err == nil {
		err = touch(dest)
	}
	if err != nil {
		return false, err
	}
	// Counted once linked, whether or not the sync goes through: a listing
	// must never look exact across a change on disk.
	s.chunks.Add(1)
	s.bytes.Add(n)
	s.changed(h, true)
	if err := syncDir(filepath.Dir(dest)); err != nil {
		return false, err
	}
	return true, nil
}

// Get reads the chunk named h. A copy that does not hash to h is never
// returned: it is moved into quarantine, and Get reports ErrNotFound, so
// the caller takes another copy.
func (s *Store) Get(h chunk.Hash) ([]byte, error) {
	f, err := os.Open(s.chunkPath(h))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, chunk.Max+1))
	if err != nil {
		return nil, err
	}
	if len(b) > chunk.Max || chunk.Sum(b) != h {
		s.quarantine(h, "it does not hash to its name")
		return nil, ErrNotFound
	}
	return b, nil
}

// quarantine moves a bad copy aside, where it is kept but never served.
func (s *Store) quarantine(h chunk.Hash, why string) {
	src := s.chunkPath(h)
	info, err := os.Lstat(src)
	if err != nil {
		return
	}
	dst := s.path("quarantine", fmt.Sprintf("%s.%d", h, time.Now().UnixNano()))
	if err := os.Rename(src, dst); errors.Is(err, fs.ErrNotExist) {
		return // another read moved it first
	} else if err != nil {
		log.Printf("ark: could not quarantine %s: %v", h, err)
		return
	}
	syncDir(filepath.Dir(src))
	s.chunks.Add(-1)
	s.bytes.Add(-info.Size())
	s.quarantined.Add(1)
	s.changed(h, false)
	log.Printf("ark: quarantined chunk %s: %s", h, why)
}

// Drop removes the node's copy of h. Nothing on the HTTP API calls it: only
// repair does, once other nodes hold checked copies.
func (s *Store) Drop(h chunk.Hash) error { return s.drop(h, time.Time{}) }

// ErrNewer is a copy written after the time a delete was asked to keep to.
var ErrNewer = errors.New("the copy is newer than the delete")

// DropOlder removes the node's copy of h only if it was written before
// before: collection deletes the copies a sweep doomed, never one written
// again since, for a backup that needs it.
func (s *Store) DropOlder(h chunk.Hash, before time.Time) error { return s.drop(h, before) }

func (s *Store) drop(h chunk.Hash, before time.Time) error {
	mu := &s.locks[h[0]]
	mu.Lock()
	defer mu.Unlock()
	p := s.chunkPath(h)
	info, err := os.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if !before.IsZero() && !info.ModTime().Before(before) {
		return ErrNewer
	}
	if err := os.Remove(p); errors.Is(err, fs.ErrNotExist) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	s.chunks.Add(-1)
	s.bytes.Add(-info.Size())
	s.changed(h, false)
	return syncDir(filepath.Dir(p))
}

// List returns up to limit chunks after the one named after, in order.
func (s *Store) List(after string, limit int) ([]chunk.Hash, error) {
	var out []chunk.Hash
	err := s.walk(after, func(h chunk.Hash, _ fs.FileInfo) bool {
		out = append(out, h)
		return len(out) < limit
	})
	return out, err
}

// walk visits chunks in hash order, from just after after, until fn
// returns false. Files that are not chunks are skipped.
func (s *Store) walk(after string, fn func(chunk.Hash, fs.FileInfo) bool) error {
	shards, err := os.ReadDir(s.path("chunks"))
	if err != nil {
		return err
	}
	for _, sh := range shards {
		if !sh.IsDir() || len(sh.Name()) != 2 || (len(after) >= 2 && sh.Name() < after[:2]) {
			continue
		}
		names, err := os.ReadDir(s.path("chunks", sh.Name()))
		if err != nil {
			return err
		}
		slices.SortFunc(names, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
		for _, n := range names {
			h, err := chunk.ParseHash(n.Name())
			if err != nil || n.Name() <= after || !strings.HasPrefix(n.Name(), sh.Name()) {
				continue
			}
			info, err := n.Info()
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			if !fn(h, info) {
				return nil
			}
		}
	}
	return nil
}

// Stats is what a store holds.
type Stats struct {
	Chunks      int64 `json:"chunks"`
	Bytes       int64 `json:"bytes"`
	Quarantined int64 `json:"quarantined"`
	Gen         Gen   `json:"gen"`
}

// Stats counts the store's chunks, their bytes, and the copies quarantined.
func (s *Store) Stats() Stats {
	return Stats{Chunks: s.chunks.Load(), Bytes: s.bytes.Load(), Quarantined: s.quarantined.Load(), Gen: s.Gen()}
}

// Scrub rehashes every chunk, at no more than rate bytes a second (0 for
// no limit), and returns those it found bad, now in quarantine.
func (s *Store) Scrub(ctx context.Context, rate int64) ([]chunk.Hash, error) {
	var bad []chunk.Hash
	start := time.Now()
	var done int64
	var werr error
	err := s.walk("", func(h chunk.Hash, info fs.FileInfo) bool {
		if werr = ctx.Err(); werr != nil {
			return false
		}
		if _, err := s.Get(h); errors.Is(err, ErrNotFound) {
			bad = append(bad, h)
		} else if err != nil {
			werr = err
			return false
		}
		done += info.Size()
		if rate > 0 {
			if ahead := pace(done, rate) - time.Since(start); ahead > 0 {
				select {
				case <-time.After(ahead):
				case <-ctx.Done():
				}
			}
		}
		return true
	})
	return bad, errors.Join(err, werr)
}

// pace is how long reading done bytes should take at rate bytes a second.
// In floating point: done times a second in nanoseconds overflows past 9 GB.
func pace(done, rate int64) time.Duration {
	return time.Duration(float64(done) / float64(rate) * float64(time.Second))
}

// touch sets a copy's time to now.
func touch(p string) error {
	now := time.Now()
	return os.Chtimes(p, now, now)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
