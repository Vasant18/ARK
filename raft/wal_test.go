package raft

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func openWAL(t *testing.T, dir string) (*WAL, Stored) {
	t.Helper()
	w, st, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	return w, st
}

// readies records what one node of a simulated cluster persisted: real
// Readys, with elections, cuts of the log, compactions and installed
// snapshots among them.
func readies(t *testing.T, seed uint64) []Ready {
	s := newSim(t, seed, 3)
	var out []Ready
	s.onReady = func(id uint64, rd Ready) {
		if id == 2 {
			out = append(out, rd)
		}
	}
	s.run(1500)
	if s.failed != "" {
		t.Fatal(s.report())
	}
	return out
}

func same(a, b Stored) bool {
	norm := func(s Stored) Stored {
		if len(s.Entries) == 0 {
			s.Entries = nil
		}
		return s
	}
	return reflect.DeepEqual(norm(a), norm(b))
}

// The log holds what the simulator's disk holds, after every Ready, and
// after reopening.
func TestTheWALKeepsWhatEachReadyPersists(t *testing.T) {
	dir := t.TempDir()
	w, _ := openWAL(t, dir)
	var want Stored
	rs := readies(t, 7)
	snaps, cuts := 0, 0
	for i, rd := range rs {
		if err := w.Save(rd); err != nil {
			t.Fatal(err)
		}
		apply(&want, rd)
		if rd.Snapshot != nil {
			snaps++
		}
		if rd.From != 0 && len(rd.Entries) == 0 {
			cuts++
		}
		if !same(w.Stored(), want) {
			t.Fatalf("after Ready %d the log holds something else", i)
		}
		if i%97 == 0 {
			w.Close()
			var got Stored
			w, got = openWAL(t, dir)
			if !same(got, want) {
				t.Fatalf("reopened after Ready %d, the log holds something else", i)
			}
		}
	}
	w.Close()
	if snaps == 0 {
		t.Fatal("the run had no snapshot to save")
	}
	t.Logf("%d Readys, %d with a snapshot, %d cuts alone", len(rs), snaps, cuts)
}

// A crash cuts the last record anywhere; what is left is every Ready
// before it, whole.
func TestATornRecordLosesItsWholeReady(t *testing.T) {
	dir := t.TempDir()
	w, _ := openWAL(t, dir)
	var before Stored
	rs := readies(t, 11)
	// Up to the last snapshot is rewritten into one record; the tail after
	// it is appended record by record.
	last := len(rs) - 1
	for last > 0 && rs[last].HardState == nil && rs[last].From == 0 {
		last--
	}
	for _, rd := range rs[:last] {
		must(t, w.Save(rd))
		apply(&before, rd)
	}
	w.Close()
	path := filepath.Join(dir, walFile)
	whole, _ := os.ReadFile(path)
	w, _ = openWAL(t, dir)
	must(t, w.Save(rs[last]))
	w.Close()
	full, _ := os.ReadFile(path)
	if len(full) <= len(whole) {
		t.Skip("the last Ready was a rewrite")
	}
	for cut := len(whole); cut < len(full); cut++ {
		must(t, os.WriteFile(path, full[:cut], 0o600))
		w, got := openWAL(t, dir)
		if !same(got, before) {
			t.Fatalf("cut at byte %d of %d: the log holds part of the torn Ready", cut, len(full))
		}
		if info, _ := os.Stat(path); info.Size() != int64(len(whole)) {
			t.Fatalf("cut at %d: the torn tail was not dropped", cut)
		}
		w.Close()
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Damage before the last record cannot be a torn write, and is refused.
func TestDamageInsideTheLogIsAnError(t *testing.T) {
	dir := t.TempDir()
	w, _ := openWAL(t, dir)
	for i := range 3 {
		hs := HardState{Term: uint64(i + 1)}
		must(t, w.Save(Ready{HardState: &hs, From: uint64(i + 1), Entries: []Entry{{Term: 1, Index: uint64(i + 1), Data: []byte("data")}}}))
	}
	w.Close()
	path := filepath.Join(dir, walFile)
	b, _ := os.ReadFile(path)
	b[12] ^= 1
	must(t, os.WriteFile(path, b, 0o600))
	if _, _, err := OpenWAL(dir); err == nil {
		t.Fatal("opened a log damaged before its end")
	}
}

// A Ready that would break the log is refused before anything is written.
func TestTheWALRefusesAGap(t *testing.T) {
	w, _ := openWAL(t, t.TempDir())
	defer w.Close()
	if err := w.Save(Ready{From: 3, Entries: []Entry{{Term: 1, Index: 3}}}); err == nil {
		t.Fatal("saved an entry 3 with nothing before it")
	}
}

func TestOneProcessAtATime(t *testing.T) {
	dir := t.TempDir()
	w, _ := openWAL(t, dir)
	defer w.Close()
	if _, _, err := OpenWAL(dir); err == nil {
		t.Fatal("opened twice")
	}
}

// A node restarted from its log goes on where it was.
func TestANodeRestartsFromItsWAL(t *testing.T) {
	dir := t.TempDir()
	w, st := openWAL(t, dir)
	cfg := Config{ID: 1, Peers: []uint64{1}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 8, Rand: rand.New(rand.NewPCG(1, 2))}
	n, err := New(cfg, st)
	must(t, err)
	for range 30 {
		n.Tick()
	}
	for i := range 10 {
		n.Propose(fmt.Appendf(nil, "entry %d", i))
	}
	must(t, w.Save(n.Ready()))
	must(t, n.Compact(6, []byte("state at 6")))
	must(t, w.Save(n.Ready()))
	n.Propose([]byte("after the snapshot"))
	must(t, w.Save(n.Ready()))
	before := n.Status()
	w.Close()

	w, st = openWAL(t, dir)
	defer w.Close()
	n, err = New(cfg, st)
	must(t, err)
	after := n.Status()
	if after.Term != before.Term || after.Commit != before.Commit || after.LastIndex != before.LastIndex || after.SnapshotIndex != 6 {
		t.Fatalf("before %+v, after %+v", before, after)
	}
	rd := n.Ready()
	if !rd.Restore || string(rd.Snapshot.Data) != "state at 6" || len(rd.Committed) != int(before.Commit-6) {
		t.Fatalf("on restart: restore %v, %d entries to apply", rd.Restore, len(rd.Committed))
	}
	if last := rd.Committed[len(rd.Committed)-1]; string(last.Data) != "after the snapshot" {
		t.Fatalf("the last entry applied is %q", last.Data)
	}
}

func FuzzWALRecord(f *testing.F) {
	hs := HardState{Term: 3, Vote: 1, Commit: 2}
	f.Add(encodeRecord(Ready{HardState: &hs, From: 1, Entries: []Entry{{Term: 1, Index: 1, Data: []byte("x")}}})[8:])
	f.Add(encodeRecord(Ready{Snapshot: &Snapshot{Index: 4, Term: 2, Data: []byte("s")}, From: 5})[8:])
	f.Fuzz(func(t *testing.T, body []byte) {
		rd, err := decodeRecord(body)
		if err != nil {
			return
		}
		// What decodes encodes back to the same bytes.
		if again := encodeRecord(rd)[8:]; !slices.Equal(again, body) {
			t.Fatalf("decoded %+v, which encodes differently", rd)
		}
	})
}
