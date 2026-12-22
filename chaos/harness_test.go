package chaos

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/client"
	"github.com/Vasant18/ark/meta"
	"github.com/Vasant18/ark/node"
	"github.com/Vasant18/ark/place"
	"github.com/Vasant18/ark/repair"
)

const (
	token    = "a-cluster-token-for-tests"
	replicas = 3
	beat     = 50 * time.Millisecond
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// storage is a storage node a test can kill and start again from its
// directory: killed, it drops every connection and stops beating,
// repairing and scrubbing, as a process killed with kill -9 would.
type storage struct {
	id  string
	dir string
	key ed25519.PrivateKey // signs the node's heartbeats
	ts  *httptest.Server
	h   atomic.Pointer[http.Handler]

	mu   sync.Mutex
	st   *node.Store
	stop context.CancelFunc
	wg   sync.WaitGroup
}

func (s *storage) store() *node.Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st
}

func (s *storage) up() bool { return s.h.Load() != nil }

type replica struct {
	ts  *httptest.Server
	cfg meta.Config
	srv atomic.Pointer[meta.Server]
}

type cluster struct {
	t     *testing.T
	reps  []*replica
	nodes []*storage
	meta  *meta.Client
}

// newCluster starts three metadata replicas and n storage nodes, each
// added through the metadata.
func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	return newClusterWith(t, n, func(*meta.Config) {})
}

// quickGC collects every 200 ms, with a grace of 300 ms.
func quickGC(c *meta.Config) { c.GCEvery, c.Grace = 200*time.Millisecond, 300*time.Millisecond }

func newClusterWith(t *testing.T, n int, opts func(*meta.Config)) *cluster {
	t.Helper()
	c := &cluster{t: t}
	peers := map[uint64]string{}
	keys := map[uint64]ed25519.PublicKey{}
	privs := map[uint64]ed25519.PrivateKey{}
	for i := uint64(1); i <= 3; i++ {
		r := &replica{}
		r.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if s := r.srv.Load(); s != nil {
				s.Handler().ServeHTTP(w, req)
				return
			}
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
		}))
		t.Cleanup(r.ts.Close)
		priv, pub, err := meta.NewRaftKey()
		must(t, err)
		peers[i], keys[i], privs[i] = r.ts.URL, pub, priv
		c.reps = append(c.reps, r)
	}
	var urls []string
	for i, r := range c.reps {
		id := uint64(i + 1)
		r.cfg = meta.Config{ID: id, Peers: peers, Dir: t.TempDir(), Token: token, Key: privs[id], PeerKeys: keys,
			Tick: 20 * time.Millisecond, SuspectAfter: 300 * time.Millisecond, DeadAfter: 900 * time.Millisecond, DetectEvery: 50 * time.Millisecond,
			Replicas: replicas, RepairEvery: 100 * time.Millisecond, ListEvery: 200 * time.Millisecond, TaskTimeout: 3 * time.Second, TasksPerBeat: 64}
		opts(&r.cfg)
		srv, err := meta.Open(r.cfg)
		must(t, err)
		r.srv.Store(srv)
		urls = append(urls, r.ts.URL)
	}
	t.Cleanup(func() {
		for _, r := range c.reps {
			if s := r.srv.Swap(nil); s != nil {
				s.Close()
			}
		}
	})
	c.meta = meta.NewClient(urls, token)
	for range n {
		c.add()
	}
	return c
}

func (c *cluster) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	c.t.Cleanup(cancel)
	return ctx
}

// add starts a new storage node and adds it to the cluster.
func (c *cluster) add() *storage {
	c.t.Helper()
	s := &storage{id: fmt.Sprintf("n%d", len(c.nodes)), dir: c.t.TempDir()}
	s.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := s.h.Load(); h != nil {
			(*h).ServeHTTP(w, r)
			return
		}
		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()
	}))
	c.t.Cleanup(func() { c.kill(s); s.ts.Close() })
	c.nodes = append(c.nodes, s)
	// Every node has a key, so the whole suite runs on signed heartbeats.
	priv, pub, err := meta.NewRaftKey()
	must(c.t, err)
	s.key = priv
	c.start(s)
	must(c.t, c.meta.AddMemberWithKey(c.ctx(), s.id, s.ts.URL, hex.EncodeToString(pub)))
	return s
}

// start opens the node's store and runs it: its API, its heartbeats with
// the worker they feed, and the scrubber.
func (c *cluster) start(s *storage) {
	c.t.Helper()
	st, err := node.Open(s.dir)
	must(c.t, err)
	srv, err := node.NewServer(st, token)
	must(c.t, err)
	srv.ID = s.id
	ctx, cancel := context.WithCancel(context.Background())
	w := repair.NewWorker(s.id, st, token)
	// A delete expires well inside the leader's 3 s wait, a heartbeat's
	// answer taking up to 1 s to come.
	w.Timeout, w.Expire = 2*time.Second, time.Second
	s.mu.Lock()
	s.st, s.stop = st, cancel
	s.mu.Unlock()
	s.wg.Go(func() { w.Run(ctx, 4) })
	s.wg.Go(func() { c.meta.WithKey(s.key).Beat(ctx, s.id, st, w, beat) })
	s.wg.Go(func() { srv.Scrub(ctx, 300*time.Millisecond, 0) })
	h := srv.Handler()
	s.h.Store(&h)
}

// kill stops the node at once; its disk stays.
func (c *cluster) kill(s *storage) {
	if s.h.Swap(nil) == nil {
		return
	}
	s.ts.CloseClientConnections()
	s.mu.Lock()
	stop := s.stop
	s.mu.Unlock()
	stop()
	s.wg.Wait()
}

// chunks is a client for the cluster as the metadata has it, as ark builds
// one: dead nodes left out, suspect ones not written to.
func (c *cluster) chunks(ctx context.Context) (*client.Cluster, error) {
	all, err := c.meta.Members(ctx)
	if err != nil {
		return nil, err
	}
	var ms []place.Member
	var avoid []string
	for _, m := range all {
		switch m.Health {
		case meta.Dead:
			continue
		case meta.Suspect:
			avoid = append(avoid, m.ID)
		}
		ms = append(ms, place.Member{ID: m.ID, URL: m.URL})
	}
	cl, err := client.NewCluster(ms, token, min(replicas, len(ms)), min(2, len(ms)))
	if err != nil {
		return nil, err
	}
	cl.Avoid(avoid...)
	cl.Timeout = 5 * time.Second
	return cl, nil
}

func (c *cluster) health(id string) meta.Health {
	ms, err := c.meta.Members(c.ctx())
	must(c.t, err)
	for _, m := range ms {
		if m.ID == id {
			return m.Health
		}
	}
	c.t.Fatalf("no member %s", id)
	return ""
}

func (c *cluster) waitHealth(id string, h meta.Health) {
	c.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); c.health(id) != h; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s did not turn %s; it is %s", id, h, c.health(id))
		}
	}
}

// placement is the nodes chunks belong on: those not dead.
func (c *cluster) placement() []place.Member {
	ms, err := c.meta.Members(c.ctx())
	must(c.t, err)
	var out []place.Member
	for _, m := range ms {
		if m.Health != meta.Dead {
			out = append(out, place.Member{ID: m.ID, URL: m.URL})
		}
	}
	return out
}

// misplaced checks the disks themselves, not the leader's view: every
// chunk on any node in placement is on exactly its R nodes, each copy
// good. A dead node's disk does not count: it is out of placement until
// it is heard again. It says what is wrong, or "" if nothing is. Reading a
// copy checks it, and quarantines it if bad.
func (c *cluster) misplaced() string {
	placed := c.placement()
	var nodes []*storage
	for _, s := range c.nodes {
		if slices.ContainsFunc(placed, func(m place.Member) bool { return m.ID == s.id }) {
			nodes = append(nodes, s)
		}
	}
	all := map[chunk.Hash]bool{}
	for _, s := range nodes {
		hs, err := s.store().List("", 1<<30)
		must(c.t, err)
		for _, h := range hs {
			all[h] = true
		}
	}
	var wrong []string
	for h := range all {
		want := place.Pick(h, placed, min(replicas, len(placed)))
		for _, s := range nodes {
			in := slices.ContainsFunc(want, func(m place.Member) bool { return m.ID == s.id })
			switch _, err := s.store().Get(h); {
			case in && err != nil:
				wrong = append(wrong, fmt.Sprintf("%s lacks %s", s.id, h.String()[:8]))
			case !in && s.store().Has(h):
				wrong = append(wrong, fmt.Sprintf("%s has a surplus %s", s.id, h.String()[:8]))
			}
		}
	}
	slices.Sort(wrong)
	if len(wrong) > 6 {
		wrong = append(wrong[:6], fmt.Sprintf("and %d more", len(wrong)-6))
	}
	return strings.Join(wrong, "; ")
}

// waitWhole waits until the leader says every chunk is on its R nodes,
// every node it places on is listed and fresh, and the disks agree.
func (c *cluster) waitWhole(within time.Duration) meta.RepairStatus {
	c.t.Helper()
	start := time.Now()
	var st meta.RepairStatus
	var why string
	for time.Since(start) < within {
		var err error
		st, err = c.meta.Repair(c.ctx())
		if err == nil && st.Healthy {
			if why = c.misplaced(); why == "" {
				c.t.Logf("whole after %v: %d chunks", time.Since(start).Round(time.Millisecond), st.Report.Chunks)
				return st
			}
		} else if err != nil {
			why = err.Error()
		} else {
			why = fmt.Sprintf("the leader says %+v", st.Report)
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("not whole within %v: %s", within, why)
	return st
}

// tree writes files of random data under a new directory, size bytes in
// all, and returns it.
func tree(t *testing.T, rng *rand.Rand, size int) string {
	t.Helper()
	dir := t.TempDir()
	for i := 0; size > 0; i++ {
		n := min(size, 256<<10+rng.IntN(3<<20))
		b := make([]byte, n)
		for j := range b {
			b[j] = byte(rng.Uint32())
		}
		p := filepath.Join(dir, fmt.Sprintf("d%d", i%3), fmt.Sprintf("f%d", i))
		must(t, os.MkdirAll(filepath.Dir(p), 0o755))
		must(t, os.WriteFile(p, b, 0o644))
		size -= n
	}
	return dir
}

// same says whether two trees hold the same files.
func same(a, b string) error {
	var diffs []string
	err := filepath.WalkDir(a, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(a, p)
		x, _ := os.ReadFile(p)
		y, err := os.ReadFile(filepath.Join(b, rel))
		if err != nil || !bytes.Equal(x, y) {
			diffs = append(diffs, rel)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(diffs) > 0 {
		return errors.New("differs: " + strings.Join(diffs, ", "))
	}
	return nil
}

// restore restores a backup and compares it with src.
func (c *cluster) restore(id chunk.Hash, src string) error {
	ctx := c.ctx()
	cl, err := c.chunks(ctx)
	if err != nil {
		return err
	}
	dest := filepath.Join(c.t.TempDir(), "restored")
	if err := client.Get(ctx, cl, id, dest); err != nil {
		return err
	}
	return same(src, dest)
}

// damage flips a byte of a node's copy of h, as rot would.
func damage(t *testing.T, s *storage, h chunk.Hash) {
	t.Helper()
	if !rot(s, h) {
		t.Fatalf("%s has no copy of %s to damage", s.id, h)
	}
}

// rot damages a node's copy of h, if it still has one.
func rot(s *storage, h chunk.Hash) bool {
	p := filepath.Join(s.dir, "chunks", h.String()[:2], h.String())
	b, err := os.ReadFile(p)
	if err != nil || len(b) == 0 {
		return false
	}
	b[len(b)/2] ^= 1
	return os.Chmod(p, 0o644) == nil && os.WriteFile(p, b, 0o644) == nil
}
