package raft

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
)

// WAL keeps a node's Raft state on disk: one file, one record per Ready,
// each record checksummed and synced before the Ready's messages go out.
// A record holds everything its Ready persisted, so a crash leaves a Ready
// either wholly on disk or not at all: a snapshot is never kept without
// the cut of the log that came with it.
//
// When a Ready carries a snapshot, the file is rewritten as one record
// (the hard state, the snapshot and the entries after it) into a temporary
// file, synced, and renamed over the old one, so the log does not grow
// without end.
type WAL struct {
	dir   string
	f     *os.File
	lock  *os.File
	state Stored
}

const (
	walFile    = "wal"
	maxRecord  = 1 << 30
	hasHard    = 1
	hasSnap    = 2
	hasEntries = 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// OpenWAL opens the log in dir, creating it if need be, and returns what
// it holds. A record cut short at the end, as a crash leaves, is dropped;
// a damaged record anywhere else cannot come from a crash and is an error.
func OpenWAL(dir string) (*WAL, Stored, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, Stored{}, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, Stored{}, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, Stored{}, fmt.Errorf("raft: %s is in use by another process", dir)
	}
	w := &WAL{dir: dir, lock: lock}
	if err := w.load(); err != nil {
		lock.Close()
		return nil, Stored{}, err
	}
	return w, w.Stored(), nil
}

// Stored is what the log holds now.
func (w *WAL) Stored() Stored {
	s := w.state
	s.Entries = slices.Clone(s.Entries)
	return s
}

func (w *WAL) load() error {
	path := filepath.Join(w.dir, walFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	r := bufio.NewReader(f)
	var good int64
	for {
		body, n, err := readRecord(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// A bad record is a torn write only if nothing follows it.
			if _, perr := r.Peek(1); perr == io.EOF {
				break
			}
			f.Close()
			return fmt.Errorf("raft: %s: a damaged record at byte %d, with more after it: %w", path, good, err)
		}
		rd, err := decodeRecord(body)
		if err != nil {
			f.Close()
			return fmt.Errorf("raft: %s: record at byte %d: %w", path, good, err)
		}
		if err := apply(&w.state, rd); err != nil {
			f.Close()
			return fmt.Errorf("raft: %s: record at byte %d: %w", path, good, err)
		}
		good += n
	}
	if err := f.Truncate(good); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	w.f = f
	return syncDir(w.dir)
}

// apply folds one Ready's persisted part into s, checking the log stays
// whole.
func apply(s *Stored, rd Ready) error {
	if rd.HardState != nil {
		s.Hard = *rd.HardState
	}
	if snap := rd.Snapshot; snap != nil {
		s.Snapshot = snap
		s.Entries = slices.DeleteFunc(s.Entries, func(e Entry) bool { return e.Index <= snap.Index })
	}
	if rd.From != 0 {
		s.Entries = slices.DeleteFunc(s.Entries, func(e Entry) bool { return e.Index >= rd.From })
		s.Entries = append(s.Entries, rd.Entries...)
	}
	base := uint64(0)
	if s.Snapshot != nil {
		base = s.Snapshot.Index
	}
	for i, e := range s.Entries {
		if e.Index != base+uint64(i)+1 {
			return fmt.Errorf("entry %d where %d belongs", e.Index, base+uint64(i)+1)
		}
	}
	return nil
}

// Save persists what rd asks to, and syncs. Call it before sending rd's
// messages.
func (w *WAL) Save(rd Ready) error {
	if rd.HardState == nil && rd.Snapshot == nil && rd.From == 0 {
		return nil
	}
	next := w.Stored()
	if err := apply(&next, rd); err != nil {
		return fmt.Errorf("raft: refusing to save: %w", err)
	}
	if rd.Snapshot != nil {
		if err := w.rewrite(next); err != nil {
			return err
		}
		w.state = next
		return nil
	}
	if _, err := w.f.Write(encodeRecord(rd)); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.state = next
	return nil
}

// rewrite replaces the file with one record holding all of s.
func (w *WAL) rewrite(s Stored) error {
	hs := s.Hard
	rd := Ready{HardState: &hs, Snapshot: s.Snapshot}
	if len(s.Entries) > 0 {
		rd.From, rd.Entries = s.Entries[0].Index, s.Entries
	}
	tmp := filepath.Join(w.dir, walFile+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(encodeRecord(rd))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, filepath.Join(w.dir, walFile))
	}
	if err == nil {
		err = syncDir(w.dir)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	w.f.Close()
	w.f, err = os.OpenFile(filepath.Join(w.dir, walFile), os.O_RDWR|os.O_APPEND, 0o600)
	return err
}

// Close closes the log and lets another process open it.
func (w *WAL) Close() error { return errors.Join(w.f.Close(), w.lock.Close()) }

// A record is its body's length and CRC-32C, then the body: a flags byte,
// then the hard state, the snapshot and the entries, those the flags name.
func encodeRecord(rd Ready) []byte {
	var b bytes.Buffer
	var flags byte
	if rd.HardState != nil {
		flags |= hasHard
	}
	if rd.Snapshot != nil {
		flags |= hasSnap
	}
	if rd.From != 0 {
		flags |= hasEntries
	}
	b.WriteByte(flags)
	u64 := func(v uint64) { binary.Write(&b, binary.BigEndian, v) }
	data := func(d []byte) { binary.Write(&b, binary.BigEndian, uint32(len(d))); b.Write(d) }
	if h := rd.HardState; h != nil {
		u64(h.Term)
		u64(h.Vote)
		u64(h.Commit)
	}
	if s := rd.Snapshot; s != nil {
		u64(s.Index)
		u64(s.Term)
		data(s.Data)
	}
	if rd.From != 0 {
		u64(rd.From)
		binary.Write(&b, binary.BigEndian, uint32(len(rd.Entries)))
		for _, e := range rd.Entries {
			u64(e.Term)
			u64(e.Index)
			data(e.Data)
		}
	}
	body := b.Bytes()
	out := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(body, castagnoli))
	return append(out, body...)
}

func readRecord(r io.Reader) ([]byte, int64, error) {
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, 0, errors.New("a cut-short header")
		}
		return nil, 0, err
	}
	n := binary.BigEndian.Uint32(head[:4])
	if n == 0 || n > maxRecord {
		return nil, 0, fmt.Errorf("a record of %d bytes", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, 0, errors.New("a cut-short record")
	}
	if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(head[4:]) {
		return nil, 0, errors.New("a checksum mismatch")
	}
	return body, int64(8 + n), nil
}

func decodeRecord(body []byte) (Ready, error) {
	var rd Ready
	r := bytes.NewReader(body)
	flags, _ := r.ReadByte()
	if flags == 0 || flags&^(hasHard|hasSnap|hasEntries) != 0 {
		return rd, fmt.Errorf("flags %#x", flags)
	}
	var err error
	u64 := func() uint64 {
		var v uint64
		if e := binary.Read(r, binary.BigEndian, &v); e != nil && err == nil {
			err = e
		}
		return v
	}
	u32 := func() uint32 {
		var v uint32
		if e := binary.Read(r, binary.BigEndian, &v); e != nil && err == nil {
			err = e
		}
		return v
	}
	data := func() []byte {
		n := u32()
		if err != nil || int64(n) > int64(r.Len()) {
			if err == nil {
				err = errors.New("data longer than its record")
			}
			return nil
		}
		d := make([]byte, n)
		io.ReadFull(r, d)
		if n == 0 {
			return nil
		}
		return d
	}
	if flags&hasHard != 0 {
		rd.HardState = &HardState{Term: u64(), Vote: u64(), Commit: u64()}
	}
	if flags&hasSnap != 0 {
		rd.Snapshot = &Snapshot{Index: u64(), Term: u64(), Data: data()}
	}
	if flags&hasEntries != 0 {
		rd.From = u64()
		if err == nil && rd.From == 0 {
			err = errors.New("entries from index 0")
		}
		n := u32()
		if err == nil && int64(n)*20 > int64(r.Len()) {
			err = errors.New("more entries than the record holds")
		}
		for i := uint32(0); i < n && err == nil; i++ {
			e := Entry{Term: u64(), Index: u64(), Data: data()}
			if err == nil && e.Index != rd.From+uint64(i) {
				err = fmt.Errorf("entry %d where %d belongs", e.Index, rd.From+uint64(i))
			}
			rd.Entries = append(rd.Entries, e)
		}
	}
	if err == nil && r.Len() != 0 {
		err = errors.New("bytes left over")
	}
	return rd, err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
