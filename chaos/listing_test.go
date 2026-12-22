package chaos

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/meta"
)

// listings returns how each node's listing has been kept: in full, and by changes.
func (c *cluster) listings() (full, delta map[string]int) {
	c.t.Helper()
	st, err := c.meta.Repair(c.ctx())
	must(c.t, err)
	full, delta = map[string]int{}, map[string]int{}
	for _, n := range st.Nodes {
		full[n.ID], delta[n.ID] = n.FullListings, n.DeltaListings
	}
	return
}

func sum(m map[string]int) (n int) {
	for _, v := range m {
		n += v
	}
	return
}

// After the first listing the leader reads only what changed: new backups, a dead
// node's repair and a rotted chunk are all followed from the journals, and the
// result is what the disks hold (waitWhole checks the disks themselves).
func TestListingsFollowTheChangesWithoutReadingEverythingAgain(t *testing.T) {
	c := newClusterWith(t, 4, func(cfg *meta.Config) { cfg.FullListEvery = time.Hour })
	rng := rand.New(rand.NewPCG(3, 3))
	src1 := tree(t, rng, 8<<20)
	c.backup(src1)
	c.waitWhole(30 * time.Second)
	full0, delta0 := c.listings()

	src2 := tree(t, rng, 8<<20)
	id2 := c.backup(src2)
	hs, err := c.nodes[1].store().List("", 10)
	must(t, err)
	damage(t, c.nodes[1], hs[0])
	c.waitWhole(30 * time.Second)
	gone := c.nodes[3]
	c.kill(gone)
	c.waitHealth(gone.id, meta.Dead)
	c.waitWhole(30 * time.Second)
	must(t, c.restore(id2, src2))

	full1, delta1 := c.listings()
	if sum(delta1) <= sum(delta0) {
		t.Errorf("no listing was kept from changes: %v then %v", delta0, delta1)
	}
	for id := range full0 {
		if id != gone.id && full1[id] != full0[id] {
			t.Errorf("%s was listed in full again (%d then %d) inside the hour", id, full0[id], full1[id])
		}
	}
	t.Logf("full listings %v then %v; by changes %v then %v", full0, full1, delta0, delta1)
}

// A change nobody counted is found by the full listing, however long the changes
// have been followed: a copy removed from a disk behind the node's back is put back.
func TestAFullListingFindsWhatTheJournalNeverSaw(t *testing.T) {
	c := newClusterWith(t, 4, func(cfg *meta.Config) { cfg.FullListEvery = 2 * time.Second })
	src := tree(t, rand.New(rand.NewPCG(4, 4)), 6<<20)
	id := c.backup(src)
	c.waitWhole(30 * time.Second)
	full0, _ := c.listings()

	hs, err := c.nodes[0].store().List("", 5)
	must(t, err)
	h := hs[0]
	p := filepath.Join(c.nodes[0].dir, "chunks", h.String()[:2], h.String())
	// Behind the node's back: its gen does not move, so nothing says the copy is gone.
	must(t, os.Remove(p))
	if c.nodes[0].store().Has(h) {
		t.Fatal("the copy is still there")
	}
	c.waitWhole(40 * time.Second)
	if _, err := os.Stat(p); err != nil {
		t.Errorf("the copy was not put back: %v", err)
	}
	must(t, c.restore(id, src))
	full1, _ := c.listings()
	if sum(full1) <= sum(full0) {
		t.Errorf("no full listing since: %v then %v", full0, full1)
	}
	var _ chunk.Hash
}
