package chaos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/client"
	"github.com/Vasant18/vaultmesh/meta"
	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/repair"
)

func (c *cluster) backup(src string) chunk.Hash {
	c.t.Helper()
	ctx := c.ctx()
	cl, err := c.chunks(ctx)
	must(c.t, err)
	b, err := c.meta.Backup(ctx, cl, "s", src)
	must(c.t, err)
	return b.ID
}

// A dead node's chunks are copied to the nodes that take its place, and
// every backup still restores.
func TestADeadNodesChunksFindNewHomes(t *testing.T) {
	c := newCluster(t, 4)
	src := tree(t, rand.New(rand.NewPCG(1, 1)), 12<<20)
	id := c.backup(src)
	c.waitWhole(20 * time.Second)
	gone := c.nodes[3]
	c.kill(gone)
	c.waitHealth(gone.id, meta.Dead)
	c.waitWhole(20 * time.Second)
	if c.done().Copied == 0 {
		t.Fatal("nothing was copied, yet the dead node held a share")
	}
	must(t, c.restore(id, src))
}

// done adds up what the nodes report doing. Their counts come with their
// next heartbeat, so it waits a few beats first.
func (c *cluster) done() repair.Counts {
	c.t.Helper()
	time.Sleep(10 * beat)
	st, err := c.meta.Repair(c.ctx())
	must(c.t, err)
	var sum repair.Counts
	for _, n := range st.Nodes {
		sum.Copied += n.Done.Copied
		sum.Dropped += n.Done.Dropped
		sum.Collected += n.Done.Collected
		sum.Failed += n.Done.Failed
	}
	return sum
}

// Rot found by the scrubber is quarantined and copied back from the other
// copies.
func TestRotIsFoundAndRepaired(t *testing.T) {
	c := newCluster(t, 4)
	src := tree(t, rand.New(rand.NewPCG(2, 2)), 8<<20)
	id := c.backup(src)
	c.waitWhole(20 * time.Second)
	victim := c.nodes[0]
	hs, err := victim.store().List("", 1<<20)
	must(t, err)
	for _, h := range hs {
		damage(t, victim, h)
	}
	for deadline := time.Now().Add(10 * time.Second); victim.store().Stats().Quarantined < int64(len(hs)); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d damaged copies quarantined", victim.store().Stats().Quarantined, len(hs))
		}
	}
	c.waitWhole(20 * time.Second)
	if got := victim.store().Stats().Chunks; got != int64(len(hs)) {
		t.Fatalf("%d of %d chunks back", got, len(hs))
	}
	must(t, c.restore(id, src))
}

// Nodes that join take their share; the copies they replace are dropped,
// but only once the new ones are in place.
func TestJoiningNodesTakeTheirShareAndTheOldCopiesGo(t *testing.T) {
	c := newCluster(t, 3)
	src := tree(t, rand.New(rand.NewPCG(3, 3)), 16<<20)
	id := c.backup(src)
	before := c.waitWhole(20 * time.Second)
	total := before.Report.Chunks
	c.add()
	c.add()
	st := c.waitWhole(30 * time.Second)
	dropped := c.done().Dropped
	for _, n := range st.Nodes {
		t.Logf("%s: %d chunks", n.ID, n.Listed)
	}
	// On three nodes every chunk was everywhere; on five, each holds about
	// three fifths.
	if dropped == 0 || st.Report.Chunks != total {
		t.Fatalf("dropped %d; %d chunks, %d before", dropped, st.Report.Chunks, total)
	}
	for _, n := range st.Nodes {
		if n.Listed == 0 || n.Listed == total {
			t.Errorf("%s holds %d of %d chunks", n.ID, n.Listed, total)
		}
	}
	must(t, c.restore(id, src))
}

func seeds(t *testing.T, def int) []uint64 {
	if s := os.Getenv("VAULTMESH_SEED"); s != "" {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return []uint64{n}
	}
	n := def
	if s := os.Getenv("VAULTMESH_CHAOS_SEEDS"); s != "" {
		n, _ = strconv.Atoi(s)
	}
	var out []uint64
	for i := range n {
		out = append(out, uint64(i+1))
	}
	return out
}

// The milestone's test. Five nodes; while backups upload, nodes are
// killed and started again, two down at most, and copies rot, at most one
// copy of any chunk. Then everything comes back: every backup restores,
// byte for byte, and every chunk is on exactly its R nodes, each copy
// good.
func TestChaos(t *testing.T) {
	for _, seed := range seeds(t, 2) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) { chaos(t, seed) })
	}
}

func chaos(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 42))
	c := newCluster(t, 5)
	type kept struct {
		id  chunk.Hash
		src string
	}
	var backups []kept
	first := tree(t, rng, 10<<20)
	backups = append(backups, kept{c.backup(first), first})

	var srcs []string
	for range 5 {
		srcs = append(srcs, tree(t, rng, 6<<20))
	}
	var mu sync.Mutex
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, src := range srcs {
			// A backup that cannot reach W copies of a chunk fails; it is
			// tried again, as a user would.
			for try := 0; ; try++ {
				ctx := c.ctx()
				cl, err := c.chunks(ctx)
				if err == nil {
					var b client.Backup
					if b, err = c.meta.Backup(ctx, cl, "s", src); err == nil {
						mu.Lock()
						backups = append(backups, kept{b.ID, src})
						mu.Unlock()
						break
					}
				}
				if try == 20 {
					t.Errorf("a backup failed 20 times: %v", err)
					return
				}
				time.Sleep(200 * time.Millisecond)
			}
		}
	}()

	// The chaos itself: from the seed, until the backups are in, and for
	// three seconds at least.
	rotted := map[chunk.Hash]bool{}
	var killed, rots int
	start := time.Now()
	for finished := false; !finished || time.Since(start) < 3*time.Second; {
		select {
		case <-done:
			finished, done = true, nil
		case <-time.After(time.Duration(50+rng.IntN(200)) * time.Millisecond):
		}
		s := c.nodes[rng.IntN(len(c.nodes))]
		switch down := countDown(c); {
		case rng.IntN(3) == 0:
			// Rot one copy of a chunk no copy of which has rotted yet.
			hs, err := s.store().List("", 1<<20)
			must(t, err)
			for _, i := range rng.Perm(len(hs)) {
				if !rotted[hs[i]] && rot(s, hs[i]) {
					rotted[hs[i]] = true
					rots++
					break
				}
			}
		case s.up() && down < 2:
			c.kill(s)
			killed++
		case !s.up():
			c.start(s)
		}
	}
	for _, s := range c.nodes {
		if !s.up() {
			c.start(s)
		}
	}
	t.Logf("seed %d: %d kills, %d copies rotted, %d backups", seed, killed, rots, len(backups))
	if killed == 0 || rots == 0 {
		t.Fatalf("no chaos: %d kills, %d rots", killed, rots)
	}
	for _, s := range c.nodes {
		c.waitHealth(s.id, meta.Alive)
	}
	c.waitWhole(60 * time.Second)
	for i, b := range backups {
		if err := c.restore(b.id, b.src); err != nil {
			t.Fatalf("backup %d: %v", i, err)
		}
	}
	if len(backups) != 1+len(srcs) {
		t.Fatalf("%d backups", len(backups))
	}
}

func countDown(c *cluster) int {
	n := 0
	for _, s := range c.nodes {
		if !s.up() {
			n++
		}
	}
	return n
}

// A node that hangs when listed holds up only its own listing: the leader
// goes on planning for the rest.
func TestAHungNodeDoesNotHoldUpPlanning(t *testing.T) {
	c := newCluster(t, 3)
	release := make(chan struct{})
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(hung.Close)
	t.Cleanup(func() { close(release) })
	must(t, c.meta.AddMember(c.ctx(), "slow", hung.URL))
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go func() {
		for ctx.Err() == nil {
			hctx, cancel := context.WithTimeout(ctx, time.Second)
			c.meta.Heartbeat(hctx, meta.Heartbeat{ID: "slow", Stats: node.Stats{Gen: node.Gen{Epoch: 1}}})
			cancel()
			time.Sleep(beat)
		}
	}()
	c.waitHealth("slow", meta.Alive)
	time.Sleep(500 * time.Millisecond) // the leader is listing it by now
	first, err := c.meta.Repair(c.ctx())
	must(t, err)
	time.Sleep(500 * time.Millisecond)
	then, err := c.meta.Repair(c.ctx())
	must(t, err)
	if !then.PlannedAt.After(first.PlannedAt) || then.Report.Unlisted != 1 {
		t.Fatalf("planned at %v, then %v; %d unlisted", first.PlannedAt, then.PlannedAt, then.Report.Unlisted)
	}
}

// A member added under another spelling of a node's address, with the
// cluster token, would count that node's disk twice, and let repair drop
// copies it thinks are surplus. The leader lists a member only if the node
// there answers with the member's id; the alias stays unlisted, and the
// copies stay.
func TestAnAliasForANodeCountsForNothing(t *testing.T) {
	c := newCluster(t, 3)
	src := tree(t, rand.New(rand.NewPCG(4, 4)), 8<<20)
	id := c.backup(src)
	c.waitWhole(20 * time.Second)
	n0 := c.nodes[0]
	alias := strings.Replace(n0.ts.URL, "127.0.0.1", "localhost", 1)
	must(t, c.meta.AddMember(c.ctx(), "alias", alias))
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go func() {
		for ctx.Err() == nil {
			hctx, cancel := context.WithTimeout(ctx, time.Second)
			c.meta.Heartbeat(hctx, meta.Heartbeat{ID: "alias", Stats: n0.store().Stats()})
			cancel()
			time.Sleep(beat)
		}
	}()
	c.waitHealth("alias", meta.Alive)
	time.Sleep(time.Second)
	st, err := c.meta.Repair(c.ctx())
	must(t, err)
	if st.Report.Unlisted != 1 || st.Healthy {
		t.Fatalf("the alias was listed: %+v", st.Report)
	}
	if d := c.done(); d.Dropped != 0 {
		t.Fatalf("%d copies dropped", d.Dropped)
	}
	for _, n := range c.nodes {
		if got := n.store().Stats().Chunks; got != int64(st.Report.Chunks) {
			t.Fatalf("%s holds %d of %d chunks", n.id, got, st.Report.Chunks)
		}
	}
	must(t, c.restore(id, src))
}
