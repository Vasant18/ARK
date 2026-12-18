package client

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/place"
)

const (
	up = iota
	down
	hung
)

// testNode is a real storage node that a test can take down, by dropping
// every connection, or hang, by never answering, and bring back.
type testNode struct {
	id   string
	dir  string
	st   *node.Store
	mode atomic.Int32
}

func (n *testNode) set(mode int32) { n.mode.Store(mode) }

func newCluster(t *testing.T, size int) ([]*testNode, *Cluster) {
	t.Helper()
	var nodes []*testNode
	var ms []place.Member
	for i := range size {
		n := &testNode{id: fmt.Sprintf("node-%d", i), dir: t.TempDir()}
		st, err := node.Open(n.dir)
		must(t, err)
		n.st = st
		srv, err := node.NewServer(st, token)
		must(t, err)
		h := srv.Handler()
		// A hung handler that has not read the body never sees the client
		// give up, so the test lets it go before closing the server.
		end := make(chan struct{})
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch n.mode.Load() {
			case down:
				conn, _, _ := w.(http.Hijacker).Hijack()
				conn.Close()
			case hung:
				select {
				case <-r.Context().Done():
				case <-end:
				}
			default:
				h.ServeHTTP(w, r)
			}
		}))
		t.Cleanup(ts.Close)
		t.Cleanup(func() { close(end) })
		nodes = append(nodes, n)
		ms = append(ms, place.Member{ID: n.id, URL: ts.URL})
	}
	c, err := NewCluster(ms, token, 3, 2)
	must(t, err)
	c.Timeout = 5 * time.Second
	return nodes, c
}

// holders is which nodes have a copy of h on disk.
func holders(nodes []*testNode, h chunk.Hash) []string {
	var out []string
	for _, n := range nodes {
		if n.st.Has(h) {
			out = append(out, n.id)
		}
	}
	return out
}

// everyChunk is a backup's manifest and every chunk its files are made of.
func everyChunk(b Backup) []chunk.Hash {
	hs := []chunk.Hash{b.ID}
	for _, e := range b.Manifest.Entries {
		hs = append(hs, e.Chunks...)
	}
	return hs
}

func smallTree(t *testing.T) string {
	return tree(t, map[string][]byte{
		"a.bin":      random(10, 3<<20),
		"b/c.bin":    random(11, 2<<20),
		"b/note.txt": []byte("a note"),
	})
}

func TestEachChunkIsOnItsRNodes(t *testing.T) {
	nodes, c := newCluster(t, 5)
	ctx := context.Background()
	b, err := Put(ctx, c, smallTree(t))
	must(t, err)
	var ms []place.Member
	for _, n := range nodes {
		ms = append(ms, place.Member{ID: n.id})
	}
	for _, h := range everyChunk(b) {
		var want []string
		for _, m := range place.Pick(h, ms, 3) {
			want = append(want, m.ID)
		}
		slices.Sort(want)
		if got := holders(nodes, h); !slices.Equal(got, want) {
			t.Fatalf("%s is on %v, want %v", h, got, want)
		}
	}
}

// With R = 3, any two nodes can be down and every backup still restores.
func TestABackupSurvivesAnyTwoNodesDown(t *testing.T) {
	nodes, c := newCluster(t, 5)
	ctx := context.Background()
	src := smallTree(t)
	b, err := Put(ctx, c, src)
	must(t, err)
	want := state(t, src)
	for i := range nodes {
		for j := i + 1; j < len(nodes); j++ {
			nodes[i].set(down)
			nodes[j].set(down)
			dest := filepath.Join(t.TempDir(), "r")
			if err := Get(ctx, c, b.ID, dest); err != nil {
				t.Fatalf("%s and %s down: %v", nodes[i].id, nodes[j].id, err)
			}
			same(t, state(t, dest), want)
			nodes[i].set(up)
			nodes[j].set(up)
		}
	}
}

// A write goes on down the ranking past nodes that are down, and a read
// finds the copies there once they are back.
func TestWritesGoOnPastNodesThatAreDown(t *testing.T) {
	nodes, c := newCluster(t, 5)
	ctx := context.Background()
	for _, n := range nodes[:3] {
		n.set(down)
	}
	src := smallTree(t)
	b, err := Put(ctx, c, src)
	must(t, err)
	for _, h := range everyChunk(b) {
		if got := holders(nodes, h); len(got) != 2 {
			t.Fatalf("%s has %d copies with 3 nodes down: %v", h, len(got), got)
		}
	}
	for _, n := range nodes[:3] {
		n.set(up)
	}
	dest := filepath.Join(t.TempDir(), "r")
	must(t, Get(ctx, c, b.ID, dest))
	same(t, state(t, dest), state(t, src))

	// One node left cannot make W.
	for _, n := range nodes[1:] {
		n.set(down)
	}
	_, err = Put(ctx, c, tree(t, map[string][]byte{"new.bin": random(12, 1<<20)}))
	if err == nil || !strings.Contains(err.Error(), "of the 2 copies needed were stored") {
		t.Fatalf("a write with one node up: %v", err)
	}
}

// A damaged copy is skipped for the next one, and put in quarantine.
func TestAReadSkipsADamagedCopy(t *testing.T) {
	nodes, c := newCluster(t, 5)
	ctx := context.Background()
	src := smallTree(t)
	b, err := Put(ctx, c, src)
	must(t, err)
	h := b.Manifest.Entries[0].Chunks[0]
	first := place.Rank(h, c.members)[0].ID
	var victim *testNode
	for _, n := range nodes {
		if n.id == first {
			victim = n
		}
	}
	p := filepath.Join(victim.dir, "chunks", h.String()[:2], h.String())
	raw, _ := os.ReadFile(p)
	raw[7] ^= 1
	os.Chmod(p, 0o644)
	must(t, os.WriteFile(p, raw, 0o644))
	dest := filepath.Join(t.TempDir(), "r")
	must(t, Get(ctx, c, b.ID, dest))
	same(t, state(t, dest), state(t, src))
	if q := victim.st.Stats().Quarantined; q != 1 {
		t.Fatalf("%d quarantined on %s", q, victim.id)
	}
}

// A node that never answers costs each call a timeout, and no more.
func TestAHungNodeCostsATimeout(t *testing.T) {
	nodes, c := newCluster(t, 5)
	c.Timeout = 300 * time.Millisecond
	nodes[1].set(hung)
	ctx := context.Background()
	src := tree(t, map[string][]byte{"a.bin": random(13, 2<<20), "b.txt": []byte("b")})
	start := time.Now()
	b, err := Put(ctx, c, src)
	must(t, err)
	dest := filepath.Join(t.TempDir(), "r")
	must(t, Get(ctx, c, b.ID, dest))
	same(t, state(t, dest), state(t, src))
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("a hung node held things up for %v", took)
	}
}

func TestASecondBackupSendsNothingAcrossTheCluster(t *testing.T) {
	_, c := newCluster(t, 5)
	ctx := context.Background()
	src := smallTree(t)
	first, err := Put(ctx, c, src)
	must(t, err)
	again, err := Put(ctx, c, src)
	must(t, err)
	if again.ID != first.ID || again.Sent != 0 {
		t.Fatalf("sent %d", again.Sent)
	}
}

func TestClusterSettingsAreChecked(t *testing.T) {
	ms := []place.Member{{ID: "a", URL: "http://a"}, {ID: "b", URL: "http://b"}, {ID: "c", URL: "http://c"}}
	for _, rw := range [][2]int{{4, 2}, {3, 4}, {3, 0}, {0, 0}} {
		if _, err := NewCluster(ms, token, rw[0], rw[1]); err == nil {
			t.Errorf("R=%d W=%d accepted", rw[0], rw[1])
		}
	}
	if _, err := NewCluster(append(ms, place.Member{ID: "a", URL: "http://d"}), token, 3, 2); err == nil {
		t.Error("an id twice accepted")
	}
}

// A chunk with fewer than W copies on its nodes is sent again, which puts
// the missing copies back; one with W is not.
func TestABackupResendsAChunkShortOfWCopies(t *testing.T) {
	nodes, c := newCluster(t, 5)
	ctx := context.Background()
	src := tree(t, map[string][]byte{"a.bin": random(14, 1<<20)})
	b, err := Put(ctx, c, src)
	must(t, err)
	h := b.Manifest.Entries[0].Chunks[0]
	holding := holders(nodes, h)
	// Lose two of the three copies.
	for _, n := range nodes {
		if n.id == holding[0] || n.id == holding[1] {
			p := filepath.Join(n.dir, "chunks", h.String()[:2], h.String())
			must(t, os.Remove(p))
		}
	}
	again, err := Put(ctx, c, src)
	must(t, err)
	if again.Sent != 1 || len(holders(nodes, h)) != 3 {
		t.Fatalf("sent %d; holders %v", again.Sent, holders(nodes, h))
	}
}

// A node to avoid gets no writes, but is still read from: its copies are
// as good as any.
func TestAnAvoidedNodeIsReadNotWritten(t *testing.T) {
	nodes, c := newCluster(t, 5)
	c.Avoid(nodes[0].id)
	ctx := context.Background()
	src := smallTree(t)
	b, err := Put(ctx, c, src)
	must(t, err)
	if n := nodes[0].st.Stats().Chunks; n != 0 {
		t.Fatalf("the avoided node took %d chunks", n)
	}
	for _, h := range everyChunk(b) {
		if got := holders(nodes, h); len(got) < 2 {
			t.Fatalf("%s has %d copies", h, len(got))
		}
	}
	// What it holds still serves: give it a copy, take every other node
	// down, and the read comes from it.
	h := b.Manifest.Entries[0].Chunks[0]
	data, err := c.Get(ctx, h)
	must(t, err)
	_, err = nodes[0].st.Put(h, bytes.NewReader(data))
	must(t, err)
	for _, n := range nodes[1:] {
		n.set(down)
	}
	if _, err := c.Get(ctx, h); err != nil {
		t.Fatalf("a read from the avoided node: %v", err)
	}
}
