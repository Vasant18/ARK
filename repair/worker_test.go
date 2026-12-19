package repair

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/place"
)

const token = "a-cluster-token-for-tests"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type testNode struct {
	place.Member
	dir  string
	st   *node.Store
	hits atomic.Int64
}

func nodes(t *testing.T, n int) []*testNode {
	t.Helper()
	var out []*testNode
	for i := range n {
		tn := &testNode{dir: t.TempDir()}
		st, err := node.Open(tn.dir)
		must(t, err)
		tn.st = st
		srv, err := node.NewServer(st, token)
		must(t, err)
		srv.ID = fmt.Sprintf("n%d", i)
		h := srv.Handler()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tn.hits.Add(1)
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)
		tn.Member = place.Member{ID: fmt.Sprintf("n%d", i), URL: ts.URL}
		out = append(out, tn)
	}
	return out
}

func (n *testNode) put(t *testing.T, data string) chunk.Hash {
	t.Helper()
	h := chunk.Sum([]byte(data))
	_, err := n.st.Put(h, strings.NewReader(data))
	must(t, err)
	return h
}

// damage flips a byte of the node's copy, as rot would.
func (n *testNode) damage(t *testing.T, h chunk.Hash) {
	t.Helper()
	p := filepath.Join(n.dir, "chunks", h.String()[:2], h.String())
	b, err := os.ReadFile(p)
	must(t, err)
	b[0] ^= 1
	must(t, os.Chmod(p, 0o644))
	must(t, os.WriteFile(p, b, 0o644))
}

// run starts a worker for n and returns it.
func run(t *testing.T, n *testNode) *Worker {
	t.Helper()
	w := NewWorker(n.ID, n.st, token)
	w.Timeout = 5 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx, 2); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return w
}

// settle waits for the worker's counts to reach want.
func settle(t *testing.T, w *Worker, want Counts) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); w.Counts() != want; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("counts %+v, want %+v", w.Counts(), want)
		}
	}
}

// A copy comes from the first node that serves a good one, and is checked
// on arrival.
func TestACopyComesFromTheFirstGoodHolder(t *testing.T) {
	ns := nodes(t, 3)
	h := ns[1].put(t, "precious")
	ns[2].put(t, "precious")
	ns[1].damage(t, h)
	w := run(t, ns[0])
	if took := w.Give([]Task{{Kind: Copy, Chunk: h, Nodes: []place.Member{ns[1].Member, ns[2].Member}}}); took != 1 {
		t.Fatalf("took %d", took)
	}
	settle(t, w, Counts{Copied: 1})
	if b, err := ns[0].st.Get(h); err != nil || string(b) != "precious" {
		t.Fatalf("%q %v", b, err)
	}
	if ns[1].st.Has(h) {
		t.Fatal("the source's damaged copy was not quarantined when read")
	}
	// Already here and good: nothing is fetched.
	before := ns[2].hits.Load()
	w.Give([]Task{{Kind: Copy, Chunk: h, Nodes: []place.Member{ns[2].Member}}})
	time.Sleep(100 * time.Millisecond)
	if ns[2].hits.Load() != before || w.Counts().Copied != 1 {
		t.Fatal("a copy already held was fetched again")
	}
}

// No good copy anywhere: nothing is stored, and the failure is counted.
func TestACopyWithNoGoodSourceFails(t *testing.T) {
	ns := nodes(t, 2)
	h := ns[1].put(t, "doomed")
	ns[1].damage(t, h)
	w := run(t, ns[0])
	w.Give([]Task{{Kind: Copy, Chunk: h, Nodes: []place.Member{ns[1].Member}}})
	settle(t, w, Counts{Failed: 1})
	if ns[0].st.Has(h) {
		t.Fatal("a bad copy was stored")
	}
}

// A drop goes ahead only once every holder named serves a copy that
// checks: one missing or damaged, and the copy stays.
func TestADropWaitsForEveryHolder(t *testing.T) {
	for what, spoil := range map[string]func(*testing.T, *testNode, chunk.Hash){
		"missing": func(t *testing.T, n *testNode, h chunk.Hash) { must(t, n.st.Drop(h)) },
		"damaged": func(t *testing.T, n *testNode, h chunk.Hash) { n.damage(t, h) },
	} {
		t.Run(what, func(t *testing.T) {
			ns := nodes(t, 4)
			var h chunk.Hash
			for _, n := range ns {
				h = n.put(t, "data")
			}
			spoil(t, ns[3], h)
			w := run(t, ns[0])
			holders := []place.Member{ns[1].Member, ns[2].Member, ns[3].Member}
			w.Give([]Task{{Kind: Drop, Chunk: h, Nodes: holders}})
			settle(t, w, Counts{Failed: 1})
			if !ns[0].st.Has(h) {
				t.Fatal("dropped while a holder had no good copy")
			}
			_, err := ns[3].st.Put(h, bytes.NewReader([]byte("data")))
			must(t, err)
			w.Give([]Task{{Kind: Drop, Chunk: h, Nodes: holders}})
			settle(t, w, Counts{Failed: 1, Dropped: 1})
			if ns[0].st.Has(h) {
				t.Fatal("not dropped once every holder had it")
			}
		})
	}
}

// An address is not a node: a holder must answer with the id it is named
// by. One reached under another spelling of this node's own address, or of
// another holder's, does not count, so a node never drops its copy on its
// own word.
func TestADropChecksWhoAnswers(t *testing.T) {
	ns := nodes(t, 3)
	var h chunk.Hash
	for _, n := range ns {
		h = n.put(t, "data")
	}
	w := run(t, ns[0])
	alias := func(n *testNode, id string) place.Member {
		return place.Member{ID: id, URL: strings.Replace(n.URL, "127.0.0.1", "localhost", 1)}
	}
	for what, holders := range map[string][]place.Member{
		"itself, spelled otherwise":     {alias(ns[0], "n9"), ns[1].Member},
		"a holder, spelled otherwise":   {ns[1].Member, alias(ns[1], "n9")},
		"a holder under another's name": {alias(ns[1], "n2"), ns[1].Member},
		"two holders swapped":           {{ID: "n2", URL: ns[1].URL}, {ID: "n1", URL: ns[2].URL}},
	} {
		before := w.Counts().Failed
		if took := w.Give([]Task{{Kind: Drop, Chunk: h, Nodes: holders}}); took != 1 {
			t.Fatalf("%s: took %d", what, took)
		}
		settle(t, w, Counts{Failed: before + 1})
		if !ns[0].st.Has(h) {
			t.Fatalf("%s: dropped", what)
		}
	}
}

// The id is checked on the answer that carries the copy, not on an
// earlier one: an address that answers as n1 but, by the time the copy is
// read, reaches this node's own disk (a name that resolves anew, say)
// does not count.
func TestADropChecksTheAnswerThatCarriesTheCopy(t *testing.T) {
	ns := nodes(t, 3)
	var h chunk.Hash
	for _, n := range ns {
		h = n.put(t, "data")
	}
	self, _ := url.Parse(ns[0].URL)
	toSelf := httputil.NewSingleHostReverseProxy(self)
	rebound := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set(node.IDHeader, "n1")
			w.Write([]byte(`{"id":"n1"}`))
			return
		}
		toSelf.ServeHTTP(w, r)
	}))
	t.Cleanup(rebound.Close)
	w := run(t, ns[0])
	w.Give([]Task{{Kind: Drop, Chunk: h, Nodes: []place.Member{{ID: "n1", URL: rebound.URL}, ns[2].Member}}})
	settle(t, w, Counts{Failed: 1})
	if !ns[0].st.Has(h) {
		t.Fatal("dropped on a copy read from its own disk")
	}
}

// Tasks a worker must not trust are refused before anything is done.
func TestABadTaskIsRefused(t *testing.T) {
	ns := nodes(t, 3)
	h := ns[0].put(t, "mine")
	w := run(t, ns[0])
	other := ns[1].Member
	for what, task := range map[string]Task{
		"an unknown kind":           {Kind: "wipe", Chunk: h, Nodes: []place.Member{other}},
		"no chunk":                  {Kind: Copy, Nodes: []place.Member{other}},
		"no nodes":                  {Kind: Copy, Chunk: h},
		"too many nodes":            {Kind: Copy, Chunk: h, Nodes: make([]place.Member, MaxNodes+1)},
		"a bad id":                  {Kind: Copy, Chunk: h, Nodes: []place.Member{{ID: "Bad!", URL: other.URL}}},
		"the same node twice":       {Kind: Drop, Chunk: h, Nodes: []place.Member{other, other}},
		"not an http URL":           {Kind: Copy, Chunk: h, Nodes: []place.Member{{ID: "x", URL: "file:///etc/passwd"}}},
		"itself as a holder":        {Kind: Drop, Chunk: h, Nodes: []place.Member{ns[0].Member, other}},
		"one holder":                {Kind: Drop, Chunk: h, Nodes: []place.Member{other}},
		"two names for one address": {Kind: Drop, Chunk: h, Nodes: []place.Member{other, {ID: "alias", URL: other.URL}}},
	} {
		before := w.Counts().Failed
		if took := w.Give([]Task{task}); took != 0 || w.Counts().Failed != before+1 {
			t.Errorf("%s: took %d", what, took)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if !ns[0].st.Has(h) || ns[1].hits.Load() != 0 {
		t.Fatal("a refused task did something")
	}
}

// A chunk already queued is not queued twice.
func TestAChunkIsQueuedOnce(t *testing.T) {
	ns := nodes(t, 2)
	h := ns[1].put(t, "once")
	w := NewWorker(ns[0].ID, ns[0].st, token) // not running: tasks stay queued
	task := Task{Kind: Copy, Chunk: h, Nodes: []place.Member{ns[1].Member}}
	if took := w.Give([]Task{task, task}); took != 1 {
		t.Fatalf("took %d", took)
	}
	if took := w.Give([]Task{task}); took != 0 {
		t.Fatalf("took %d more", took)
	}
}

// A delete for collection takes a copy written before it came, never one
// written since, and none at all once it has waited past Expire.
func TestACollectTakesOnlyWhatWasThereWhenItCame(t *testing.T) {
	ns := nodes(t, 1)
	old := ns[0].put(t, "doomed")
	fresh := chunk.Sum([]byte("written again"))
	w := NewWorker(ns[0].ID, ns[0].st, token) // not running yet: tasks wait
	if took := w.Give([]Task{{Kind: Collect, Chunk: old, Round: 1, Within: time.Minute}, {Kind: Collect, Chunk: fresh, Round: 1, Within: time.Minute}}); took != 2 {
		t.Fatalf("took %d", took)
	}
	time.Sleep(20 * time.Millisecond)
	ns[0].put(t, "written again") // after its delete came
	run := func(w *Worker) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { w.Run(ctx, 1); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	run(w)
	settle(t, w, Counts{Collected: 1})
	time.Sleep(50 * time.Millisecond)
	if ns[0].st.Has(old) || !ns[0].st.Has(fresh) || w.Counts().Collected != 1 {
		t.Fatalf("old kept %v, fresh kept %v, %+v", ns[0].st.Has(old), ns[0].st.Has(fresh), w.Counts())
	}

	stale := ns[0].put(t, "waited too long")
	late := NewWorker(ns[0].ID, ns[0].st, token)
	late.Expire = 100 * time.Millisecond
	late.Give([]Task{{Kind: Collect, Chunk: stale, Round: 2, Within: time.Minute}})
	time.Sleep(200 * time.Millisecond)
	run(late)
	time.Sleep(100 * time.Millisecond)
	if !ns[0].st.Has(stale) || late.Counts().Collected != 0 {
		t.Fatal("a delete that waited past Expire was carried out")
	}
	if took := late.Give([]Task{{Kind: Collect, Chunk: stale, Nodes: []place.Member{ns[0].Member}, Round: 1}, {Kind: Collect, Chunk: stale}}); took != 0 {
		t.Fatal("a malformed collect was taken")
	}
}

// A collect is timed from the heartbeat whose answer carried it, and by
// the shorter of the node's Expire and the leader's Within.
func TestACollectExpiresFromItsHeartbeat(t *testing.T) {
	ns := nodes(t, 1)
	a := ns[0].put(t, "sent long ago")
	b := ns[0].put(t, "within too short")
	w := NewWorker(ns[0].ID, ns[0].st, token)
	w.GiveAt([]Task{{Kind: Collect, Chunk: a, Round: 1, Within: time.Minute}}, time.Now().Add(-time.Minute))
	w.Give([]Task{{Kind: Collect, Chunk: b, Round: 1, Within: time.Nanosecond}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx, 1)
	time.Sleep(100 * time.Millisecond)
	if !ns[0].st.Has(a) || !ns[0].st.Has(b) || w.Counts().Collected != 0 {
		t.Fatal("an expired collect was carried out")
	}
}
