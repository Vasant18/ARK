package chaos

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/client"
	"github.com/Vasant18/vaultmesh/manifest"
	"github.com/Vasant18/vaultmesh/meta"
)

// uses is every chunk a backup needs, its manifest included.
func (c *cluster) uses(id chunk.Hash) map[chunk.Hash]bool {
	c.t.Helper()
	ctx := c.ctx()
	cl, err := c.chunks(ctx)
	must(c.t, err)
	m, err := client.Open(ctx, cl, id)
	must(c.t, err)
	out := map[chunk.Hash]bool{id: true}
	for _, e := range m.Entries {
		if e.Kind == manifest.File {
			for _, h := range e.Chunks {
				out[h] = true
			}
		}
	}
	return out
}

// onDisk is every chunk any node holds.
func (c *cluster) onDisk() map[chunk.Hash]bool {
	out := map[chunk.Hash]bool{}
	for _, s := range c.nodes {
		hs, err := s.store().List("", 1<<30)
		must(c.t, err)
		for _, h := range hs {
			out[h] = true
		}
	}
	return out
}

// waitCollected waits until the disks hold exactly what the backups use.
func (c *cluster) waitCollected(keep map[chunk.Hash]bool, within time.Duration) {
	c.t.Helper()
	start := time.Now()
	for {
		disk := c.onDisk()
		extra, missing := 0, 0
		for h := range disk {
			if !keep[h] {
				extra++
			}
		}
		for h := range keep {
			if !disk[h] {
				missing++
			}
		}
		if missing > 0 {
			c.t.Fatalf("%d chunks a backup uses are gone from every disk", missing)
		}
		if extra == 0 {
			c.t.Logf("collected after %v", time.Since(start).Round(time.Millisecond))
			return
		}
		if time.Since(start) > within {
			g, _ := c.meta.GC(c.ctx())
			c.t.Fatalf("%d unused chunks still on disk after %v; gc: %+v", extra, within, g)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A forgotten backup's chunks go from every disk; those another backup
// shares stay, and it restores.
func TestCollectionDeletesWhatNoBackupUses(t *testing.T) {
	c := newClusterWith(t, 4, quickGC)
	rng := rand.New(rand.NewPCG(5, 5))
	shared := tree(t, rng, 4<<20)
	a := filepath.Join(t.TempDir(), "a")
	must(t, os.CopyFS(a, os.DirFS(shared)))
	must(t, os.WriteFile(filepath.Join(a, "only-a"), randomBytes(rng, 3<<20), 0o644))
	idA, idB := c.backup(a), c.backup(shared)
	usesB := c.uses(idB)
	onlyA := 0
	for h := range c.uses(idA) {
		if !usesB[h] {
			onlyA++
		}
	}
	if onlyA == 0 {
		t.Fatal("the backups share everything: nothing to collect")
	}
	must(t, c.meta.Forget(c.ctx(), "s", idA))
	c.waitCollected(usesB, 30*time.Second)
	must(t, c.restore(idB, shared))
	if d := c.done(); d.Collected < int64(onlyA) {
		t.Fatalf("%d copies collected, for %d chunks only A used", d.Collected, onlyA)
	}
}

func randomBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	return b
}

// With the cluster token, everything a client may ask, against a locked
// set: no backup goes, no lock shortens, no chunk is collected; the node
// API deletes nothing. Once the locks end, retention lets them go.
func TestATokenCannotDestroyLockedBackups(t *testing.T) {
	c := newClusterWith(t, 3, quickGC)
	ctx := c.ctx()
	// Long enough to outlast the attacks, even under the race detector.
	lock := 15 * time.Second
	must(t, c.meta.SetPolicy(ctx, "s", meta.Policy{Lock: lock}))
	rng := rand.New(rand.NewPCG(6, 6))
	var ids []chunk.Hash
	var srcs []string
	for range 3 {
		src := tree(t, rng, 2<<20)
		ids, srcs = append(ids, c.backup(src)), append(srcs, src)
	}
	keep := map[chunk.Hash]bool{}
	for _, id := range ids {
		for h := range c.uses(id) {
			keep[h] = true
		}
	}
	for _, id := range ids {
		if err := c.meta.Forget(ctx, "s", id); !errors.Is(err, meta.ErrLocked) {
			t.Fatalf("forgetting a locked backup: %v", err)
		}
		must(t, c.meta.Lock(ctx, "s", id, time.Now())) // shorter: no effect
	}
	for _, p := range []meta.Policy{{Lock: lock - time.Second}, {}} {
		if err := c.meta.SetPolicy(ctx, "s", p); !errors.Is(err, meta.ErrConflict) {
			t.Fatalf("shortening the set's lock: %v", err)
		}
	}
	// Rules that keep only the newest: retention may not take the others
	// while they are locked.
	must(t, c.meta.SetPolicy(ctx, "s", meta.Policy{Lock: lock, KeepLast: 1}))
	for _, s := range c.nodes {
		req, _ := http.NewRequest(http.MethodDelete, s.ts.URL+"/v1/chunks/"+ids[0].String(), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		must(t, err)
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("a node's API took a delete: %d", resp.StatusCode)
		}
	}
	time.Sleep(2 * time.Second) // ten rounds of collection and retention
	bs, err := c.meta.Backups(ctx, "s")
	must(t, err)
	for _, b := range bs {
		if !time.Now().Before(b.LockUntil) {
			t.Fatalf("the test ran past a lock before it looked: it proves nothing; lengthen the lock")
		}
	}
	if len(bs) != 3 {
		t.Fatalf("%d of 3 locked backups left", len(bs))
	}
	disk := c.onDisk()
	for h := range keep {
		if !disk[h] {
			t.Fatal("a locked backup's chunk was collected")
		}
	}
	for i, id := range ids {
		must(t, c.restore(id, srcs[i]))
	}
	// The locks end: retention keeps the newest, and the rest is collected.
	for deadline := time.Now().Add(lock + 20*time.Second); ; time.Sleep(100 * time.Millisecond) {
		if bs, err = c.meta.Backups(ctx, "s"); err == nil && len(bs) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("retention left %d backups once their locks ended", len(bs))
		}
	}
	if bs[0].ID != ids[2] {
		t.Fatal("retention kept the wrong backup")
	}
	c.waitCollected(c.uses(ids[2]), 30*time.Second)
	must(t, c.restore(ids[2], srcs[2]))
}

// The milestone's second test. Uploads of trees that share files run
// while collection runs every 200 ms, and backups are forgotten as they
// go, so collection keeps deleting chunks new uploads are counting on, or
// sending again. Every backup still in the catalog restores, the disks
// end holding only what those use, and some commits were refused as swept
// and sent again.
func TestCollectionRacesUploadsAndLosesNothing(t *testing.T) {
	for _, seed := range seeds(t, 1) {
		t.Run("", func(t *testing.T) { gcChaos(t, seed) })
	}
}

func gcChaos(t *testing.T, seed uint64) {
	c := newClusterWith(t, 4, quickGC)
	rng := rand.New(rand.NewPCG(seed, 7))
	// A pool of files: each upload takes some, so uploads share chunks.
	pool := tree(t, rng, 12<<20)
	files, err := filepath.Glob(filepath.Join(pool, "*", "*"))
	must(t, err)
	type kept struct {
		id  chunk.Hash
		src string
	}
	var mu sync.Mutex
	var live []kept
	var wg sync.WaitGroup
	start := time.Now()
	for u := range 3 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(seed, uint64(u)))
			for i := 0; time.Since(start) < 6*time.Second; i++ {
				src := filepath.Join(t.TempDir(), "src")
				must(t, os.MkdirAll(src, 0o755))
				for _, j := range r.Perm(len(files))[:1+r.IntN(4)] {
					b, _ := os.ReadFile(files[j])
					must(t, os.WriteFile(filepath.Join(src, filepath.Base(files[j])), b, 0o644))
				}
				// One small file of its own, so no two uploads are one
				// backup: the test's list then matches the catalog.
				must(t, os.WriteFile(filepath.Join(src, "upload"), fmt.Appendf(nil, "%d.%d", u, i), 0o644))
				ctx := c.ctx()
				cl, err := c.chunks(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				b, err := c.meta.Backup(ctx, cl, "s", src)
				if err != nil {
					t.Errorf("upload %d.%d: %v", u, i, err)
					return
				}
				mu.Lock()
				live = append(live, kept{b.ID, src})
				// Forget an older one now and then, so there is garbage.
				if len(live) > 2 && r.IntN(2) == 0 {
					k := r.IntN(len(live) - 1)
					old := live[k]
					live = append(live[:k], live[k+1:]...)
					mu.Unlock()
					must(t, c.meta.Forget(ctx, "s", old.id))
					continue
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	bs, err := c.meta.Backups(c.ctx(), "s")
	must(t, err)
	inCatalog := map[chunk.Hash]bool{}
	for _, b := range bs {
		inCatalog[b.ID] = true
	}
	if len(bs) != len(live) {
		t.Fatalf("the catalog holds %d backups, the test kept %d", len(bs), len(live))
	}
	keep := map[chunk.Hash]bool{}
	for _, k := range live {
		if !inCatalog[k.id] {
			t.Fatalf("backup %s is not in the catalog", k.id)
		}
		for h := range c.uses(k.id) {
			keep[h] = true
		}
	}
	c.waitCollected(keep, 60*time.Second)
	for i, k := range live {
		if err := c.restore(k.id, k.src); err != nil {
			t.Fatalf("backup %d: %v", i, err)
		}
	}
	g, err := c.meta.GC(c.ctx())
	must(t, err)
	d := c.done()
	t.Logf("%d backups kept; %d rounds; %d copies collected", len(live), g.Round, d.Collected)
	if g.Round < 2 || d.Collected == 0 {
		t.Fatalf("collection hardly ran: %+v, %+v", g, d)
	}
}
