package node

import (
	"bytes"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/Vasant18/ark/chunk"
)

func listAll(t testing.TB, s *Store) map[chunk.Hash]struct{} {
	t.Helper()
	hs, err := s.List("", 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	m := map[chunk.Hash]struct{}{}
	for _, h := range hs {
		m[h] = struct{}{}
	}
	return m
}

func apply(set map[chunk.Hash]struct{}, c Changes) {
	for _, ch := range c.Changes {
		if ch.Add {
			set[ch.Chunk] = struct{}{}
		} else {
			delete(set, ch.Chunk)
		}
	}
}

func TestTheJournalHasEachChangeInOrder(t *testing.T) {
	s := open(t, t.TempDir())
	g0 := s.Gen()
	a, b := put(t, s, "a"), put(t, s, "b")
	must(t, s.Drop(a))
	damage(t, s, b)
	if _, err := s.Get(b); err == nil {
		t.Fatal("a damaged chunk was read")
	}
	c := s.Changes(g0)
	want := []Change{{a, true}, {b, true}, {a, false}, {b, false}}
	if c.Full || !slices.Equal(c.Changes, want) || c.Gen != s.Gen() {
		t.Fatalf("%+v, want %+v at %+v", c, want, s.Gen())
	}
	// Nothing since the latest gen; a put of what is there changes nothing.
	if c := s.Changes(s.Gen()); c.Full || len(c.Changes) != 0 {
		t.Errorf("since now: %+v", c)
	}
	put(t, s, "c")
	g := s.Gen()
	put(t, s, "c")
	if c := s.Changes(g); len(c.Changes) != 0 {
		t.Errorf("a chunk put twice was a change: %+v", c)
	}
}

func TestTheJournalSaysWhenItCannotTell(t *testing.T) {
	s := open(t, t.TempDir())
	g := s.Gen()
	h := chunk.Sum([]byte("x"))
	for range 70000 {
		s.changed(h, true)
	}
	for name, since := range map[string]Gen{
		"another epoch":              {g.Epoch + 1, s.Gen().N},
		"a gen from the future":      {g.Epoch, s.Gen().N + 1},
		"more than one answer has":   {g.Epoch, s.Gen().N - MaxChanges - 1},
		"further back than it keeps": g,
	} {
		if c := s.Changes(since); !c.Full || c.Changes != nil {
			t.Errorf("%s: %d changes, full=%v", name, len(c.Changes), c.Full)
		}
	}
	// Just inside what it keeps, the ring has wrapped and still answers.
	if c := s.Changes(Gen{g.Epoch, s.Gen().N - MaxChanges}); c.Full || len(c.Changes) != MaxChanges {
		t.Errorf("at the edge: full=%v %d changes", c.Full, len(c.Changes))
	}
}

// Whatever happens to a store, a listing from a gen plus the changes since is the
// listing of the store now: the property the leader relies on.
func FuzzChangesReproduceTheListing(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 0, 0, 1, 2, 7, 8})
	f.Add([]byte{0, 0, 0, 3, 3, 3, 1, 1, 1})
	f.Fuzz(func(t *testing.T, ops []byte) {
		s := open(t, t.TempDir())
		var snapshots []struct {
			gen Gen
			set map[chunk.Hash]struct{}
		}
		names := make([]string, 6)
		for i := range names {
			names[i] = fmt.Sprintf("chunk %d", i)
		}
		for _, op := range ops {
			data := names[int(op>>4)%len(names)]
			h := chunk.Sum([]byte(data))
			switch op % 4 {
			case 0:
				s.Put(h, bytes.NewReader([]byte(data)))
			case 1:
				s.Drop(h)
			case 2:
				if s.Has(h) {
					damage(t, s, h)
					s.Get(h)
				}
			default:
				snapshots = append(snapshots, struct {
					gen Gen
					set map[chunk.Hash]struct{}
				}{s.Gen(), listAll(t, s)})
			}
		}
		now := listAll(t, s)
		for _, sn := range snapshots {
			c := s.Changes(sn.gen)
			if c.Full {
				t.Fatalf("a short history cannot be too long to tell: %+v", sn.gen)
			}
			apply(sn.set, c)
			if len(sn.set) != len(now) {
				t.Fatalf("from %+v: %d chunks, the store has %d", sn.gen, len(sn.set), len(now))
			}
			for h := range now {
				if _, ok := sn.set[h]; !ok {
					t.Fatalf("from %+v: %s is missing", sn.gen, h)
				}
			}
		}
	})
}

func TestTheChangesRoute(t *testing.T) {
	s := open(t, t.TempDir())
	srv, err := NewServer(s, "a-long-enough-token")
	must(t, err)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	g := s.Gen()
	h := put(t, s, "x")

	get := func(path string, token bool) (int, string) {
		req := httptest.NewRequest("GET", path, nil)
		if token {
			req.Header.Set("Authorization", "Bearer a-long-enough-token")
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	if code, _ := get(fmt.Sprintf("/v1/changes?epoch=%d&since=%d", g.Epoch, g.N), false); code != 401 {
		t.Errorf("no token: %d", code)
	}
	for _, bad := range []string{"", "?epoch=x&since=1", "?epoch=1", "?since=1", "?epoch=-1&since=0"} {
		if code, _ := get("/v1/changes"+bad, true); code != 400 {
			t.Errorf("%q: %d, want 400", bad, code)
		}
	}
	code, body := get(fmt.Sprintf("/v1/changes?epoch=%d&since=%d", g.Epoch, g.N), true)
	if code != 200 || !bytes.Contains([]byte(body), []byte(h.String())) {
		t.Errorf("%d %s", code, body)
	}
}
