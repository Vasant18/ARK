package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	must(t, err)
	return s
}

func put(t *testing.T, s *Store, data string) chunk.Hash {
	t.Helper()
	h := chunk.Sum([]byte(data))
	_, err := s.Put(h, bytes.NewReader([]byte(data)))
	must(t, err)
	return h
}

// damage flips a byte of the stored copy, as rot on the disk would.
func damage(t *testing.T, s *Store, h chunk.Hash) {
	t.Helper()
	p := s.chunkPath(h)
	b, err := os.ReadFile(p)
	must(t, err)
	b[0] ^= 1
	must(t, os.Chmod(p, 0o644))
	must(t, os.WriteFile(p, b, 0o644))
}

func TestChunksAreWrittenOnceAndReadOnly(t *testing.T) {
	s := open(t, t.TempDir())
	h := chunk.Sum([]byte("hello"))
	if created, err := s.Put(h, bytes.NewReader([]byte("hello"))); err != nil || !created {
		t.Fatalf("first put: %v %v", created, err)
	}
	if created, err := s.Put(h, bytes.NewReader([]byte("hello"))); err != nil || created {
		t.Fatalf("second put: %v %v", created, err)
	}
	info, err := os.Stat(s.chunkPath(h))
	must(t, err)
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("mode %v", info.Mode())
	}
	if b, err := s.Get(h); err != nil || string(b) != "hello" {
		t.Fatalf("%q %v", b, err)
	}
	if st := s.Stats(); st.Chunks != 1 || st.Bytes != 5 {
		t.Fatalf("%+v", st)
	}
}

func TestDataThatIsNotItsNameIsRefused(t *testing.T) {
	s := open(t, t.TempDir())
	h := chunk.Sum([]byte("hello"))
	if _, err := s.Put(h, bytes.NewReader([]byte("HELLO"))); !errors.Is(err, ErrMismatch) {
		t.Fatalf("%v", err)
	}
	if s.Has(h) {
		t.Fatal("a mismatched chunk was kept")
	}
	big := make([]byte, chunk.Max+1)
	if _, err := s.Put(chunk.Sum(big), bytes.NewReader(big)); !errors.Is(err, ErrTooBig) {
		t.Fatalf("%v", err)
	}
	if left, _ := os.ReadDir(filepath.Join(s.dir, "tmp")); len(left) != 0 {
		t.Fatalf("%d temp files left", len(left))
	}
}

// A damaged copy is never served: it goes to quarantine, and a good copy
// sent again replaces it.
func TestADamagedCopyIsQuarantinedAndCanBeReplaced(t *testing.T) {
	s := open(t, t.TempDir())
	h := put(t, s, "important")
	damage(t, s, h)
	if _, err := s.Get(h); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a damaged copy was read: %v", err)
	}
	if s.Has(h) {
		t.Fatal("the damaged copy is still in place")
	}
	if q, _ := os.ReadDir(filepath.Join(s.dir, "quarantine")); len(q) != 1 {
		t.Fatalf("%d in quarantine", len(q))
	}
	if st := s.Stats(); st.Chunks != 0 || st.Quarantined != 1 {
		t.Fatalf("%+v", st)
	}
	put(t, s, "important")
	if b, err := s.Get(h); err != nil || string(b) != "important" {
		t.Fatalf("after a fresh copy: %q %v", b, err)
	}
	// Damaged while a put of the same chunk is coming in: the put checks
	// the copy it finds, and replaces it.
	damage(t, s, h)
	if created, err := s.Put(h, bytes.NewReader([]byte("important"))); err != nil || !created {
		t.Fatalf("put over a damaged copy: %v %v", created, err)
	}
	if b, err := s.Get(h); err != nil || string(b) != "important" {
		t.Fatalf("%q %v", b, err)
	}
}

func TestPutsOfOneChunkRaceSafely(t *testing.T) {
	s := open(t, t.TempDir())
	data := bytes.Repeat([]byte("x"), 1<<20)
	h := chunk.Sum(data)
	var wg sync.WaitGroup
	var created sync.Map
	for i := range 16 {
		wg.Go(func() {
			c, err := s.Put(h, bytes.NewReader(data))
			if err != nil {
				t.Error(err)
			}
			created.Store(i, c)
		})
	}
	wg.Wait()
	n := 0
	created.Range(func(_, v any) bool {
		if v.(bool) {
			n++
		}
		return true
	})
	if n != 1 || s.Stats().Chunks != 1 {
		t.Fatalf("%d puts created it; stats %+v", n, s.Stats())
	}
}

func TestOpenDropsInterruptedWritesAndCounts(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	put(t, s, "a")
	put(t, s, "bb")
	must(t, os.WriteFile(filepath.Join(dir, "tmp", "put-123"), []byte("half a chu"), 0o600))
	must(t, os.WriteFile(filepath.Join(dir, "chunks", "README"), []byte("not a chunk"), 0o600))
	s = open(t, dir)
	if left, _ := os.ReadDir(filepath.Join(dir, "tmp")); len(left) != 0 {
		t.Fatal("an interrupted write was left")
	}
	if st := s.Stats(); st.Chunks != 2 || st.Bytes != 3 {
		t.Fatalf("%+v", st)
	}
}

func TestListPagesThroughInOrder(t *testing.T) {
	s := open(t, t.TempDir())
	want := map[chunk.Hash]bool{}
	for i := range 300 {
		want[put(t, s, fmt.Sprint("chunk ", i))] = true
	}
	var got []chunk.Hash
	after := ""
	for {
		page, err := s.List(after, 64)
		must(t, err)
		got = append(got, page...)
		if len(page) < 64 {
			break
		}
		after = page[len(page)-1].String()
	}
	if len(got) != 300 {
		t.Fatalf("%d listed", len(got))
	}
	for i, h := range got {
		if !want[h] || (i > 0 && got[i-1].String() >= h.String()) {
			t.Fatalf("listing out of order or unknown at %d", i)
		}
	}
}

func TestScrubFindsRot(t *testing.T) {
	s := open(t, t.TempDir())
	var hs []chunk.Hash
	for i := range 20 {
		hs = append(hs, put(t, s, fmt.Sprint("chunk ", i)))
	}
	damage(t, s, hs[3])
	damage(t, s, hs[17])
	bad, err := s.Scrub(context.Background(), 0)
	must(t, err)
	if len(bad) != 2 || s.Stats().Chunks != 18 {
		t.Fatalf("bad %v, stats %+v", bad, s.Stats())
	}
	if bad, _ := s.Scrub(context.Background(), 0); len(bad) != 0 {
		t.Fatalf("a second scrub found %v", bad)
	}
}

// Pacing holds well past the 9 GB where done×1e9 would overflow.
func TestScrubPacingHoldsForBigStores(t *testing.T) {
	for _, c := range []struct {
		done, rate int64
		want       time.Duration
	}{
		{50 << 20, 50 << 20, time.Second},
		{20 << 30, 50 << 20, 409600 * time.Millisecond},
		{8 << 40, 100 << 20, 83886080 * time.Millisecond},
	} {
		if got := pace(c.done, c.rate); got < c.want-time.Millisecond || got > c.want+time.Millisecond {
			t.Errorf("pace(%d, %d) = %v, want %v", c.done, c.rate, got, c.want)
		}
	}
}

// The gen changes with every chunk that comes or goes, and only then; a
// store opened again gets a new epoch, so no listing from before matches.
func TestTheGenFollowsEveryChange(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	g := s.Gen()
	step := func(what string, changed bool) {
		t.Helper()
		now := s.Gen()
		if (now != g) != changed {
			t.Fatalf("%s: gen %v → %v", what, g, now)
		}
		g = now
	}
	h := put(t, s, "one")
	step("a new chunk", true)
	put(t, s, "one")
	step("the same chunk again", false)
	s.Get(h)
	s.List("", 10)
	step("reads", false)
	damage(t, s, h)
	s.Get(h)
	step("a quarantine", true)
	h = put(t, s, "one")
	step("a fresh copy", true)
	must(t, s.Drop(h))
	step("a drop", true)
	if err := s.Drop(h); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dropping it twice: %v", err)
	}
	step("a drop of nothing", false)
	if st := s.Stats(); st.Chunks != 0 || st.Bytes != 0 || st.Gen != g {
		t.Fatalf("%+v", st)
	}
	put(t, s, "two")
	if again := open(t, dir).Gen(); again.Epoch == g.Epoch {
		t.Fatal("a store opened again kept its epoch")
	}
}

// A copy's time is when it was last put: a put that finds it, or links
// it, counts as writing it now, so a delete older than the put keeps it.
func TestAPutRenewsTheCopyForCollection(t *testing.T) {
	s := open(t, t.TempDir())
	h := put(t, s, "kept")
	asked := time.Now()
	time.Sleep(20 * time.Millisecond)
	put(t, s, "kept") // found, and renewed
	if err := s.DropOlder(h, asked); !errors.Is(err, ErrNewer) {
		t.Fatalf("a copy put again after the delete was asked: %v", err)
	}
	if err := s.DropOlder(h, time.Now().Add(time.Second)); err != nil || s.Has(h) {
		t.Fatalf("a copy older than the delete: %v", err)
	}
	// Written before the delete came, linked after: it counts from the
	// link.
	f := chunk.Sum([]byte("fresh"))
	asked = time.Now()
	time.Sleep(20 * time.Millisecond)
	if _, err := s.Put(f, bytes.NewReader([]byte("fresh"))); err != nil {
		t.Fatal(err)
	}
	if err := s.DropOlder(f, asked); !errors.Is(err, ErrNewer) {
		t.Fatalf("a copy linked after the delete was asked: %v", err)
	}
}
