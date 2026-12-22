package chaos

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/client"
	"github.com/Vasant18/ark/meta"
)

// TestNumbers measures a five-node cluster in one process, over loopback and
// real disks: backup and restore throughput, how read-ahead changes a restore,
// the latency of single chunks, and how long repair takes once a node is declared
// dead. It is a measurement, not a check, so it only runs when asked:
//
//	ARK_NUMBERS=1 go test ./chaos -run TestNumbers -v
//
// The timers are the tests' (a node is dead after 0.9 s, not 30), so the repair
// figure is the copying, after the detection.
func TestNumbers(t *testing.T) {
	if os.Getenv("ARK_NUMBERS") == "" {
		t.Skip("set ARK_NUMBERS=1 to measure")
	}
	const size = 256 << 20
	c := newCluster(t, 5)
	rng := rand.New(rand.NewPCG(9, 9))
	src := tree(t, rng, size)
	ctx := c.ctx()
	cl, err := c.chunks(ctx)
	must(t, err)

	mbps := func(bytes int64, d time.Duration) float64 { return float64(bytes) / 1e6 / d.Seconds() }

	start := time.Now()
	b, err := c.meta.Backup(ctx, cl, "s", src)
	must(t, err)
	first := time.Since(start)
	fmt.Printf("backup, first time: %d MB in %v (%.0f MB/s), %d chunks, each on %d nodes\n", b.Bytes>>20, first.Round(time.Millisecond), mbps(b.Bytes, first), b.Chunks, replicas)

	start = time.Now()
	b2, err := c.meta.Backup(ctx, cl, "s", src)
	must(t, err)
	again := time.Since(start)
	fmt.Printf("backup again, nothing changed: %v, %d chunks sent\n", again.Round(time.Millisecond), b2.Sent)

	for _, w := range []int{1, 2, 4, 8, 16, 32} {
		var best time.Duration
		for range 3 {
			dest := filepath.Join(t.TempDir(), "restored")
			start = time.Now()
			must(t, client.GetWith(ctx, cl, b.ID, dest, w))
			if d := time.Since(start); best == 0 || d < best {
				best = d
			}
			os.RemoveAll(dest)
		}
		fmt.Printf("restore, read ahead %2d: %v (%.0f MB/s)\n", w, best.Round(time.Millisecond), mbps(b.Bytes, best))
	}

	// Single chunks, one at a time: the latency of a read from the cluster and of a
	// write of a chunk it does not have.
	var gets, puts []time.Duration
	ids := make([]chunk.Hash, 0, 200)
	for range 200 {
		data := make([]byte, chunk.Avg)
		for j := range data {
			data[j] = byte(rng.Uint32())
		}
		h := chunk.Sum(data)
		s := time.Now()
		must(t, cl.Put(ctx, h, data))
		puts = append(puts, time.Since(s))
		ids = append(ids, h)
	}
	for _, h := range ids {
		s := time.Now()
		_, err := cl.Get(ctx, h)
		must(t, err)
		gets = append(gets, time.Since(s))
	}
	pct := func(d []time.Duration, p float64) time.Duration {
		d = slices.Clone(d)
		slices.Sort(d)
		return d[int(float64(len(d)-1)*p)].Round(10 * time.Microsecond)
	}
	fmt.Printf("one 1 MiB chunk, put (R=%d, W=2): p50 %v  p99 %v\n", replicas, pct(puts, .5), pct(puts, .99))
	fmt.Printf("one 1 MiB chunk, get:             p50 %v  p99 %v\n", pct(gets, .5), pct(gets, .99))

	// Repair: stop a node, and time from the leader declaring it dead to every
	// chunk being on three nodes again.
	c.waitWhole(60 * time.Second)
	gone := c.nodes[4]
	held := gone.st.Stats()
	c.kill(gone)
	c.waitHealth(gone.id, meta.Dead)
	start = time.Now()
	c.waitWhole(5 * time.Minute)
	took := time.Since(start)
	fmt.Printf("repair: a node holding %d chunks (%d MB) died; every chunk back on %d nodes %v after it was declared dead (%.0f MB/s of copying across the other four)\n",
		held.Chunks, held.Bytes>>20, replicas, took.Round(time.Millisecond), mbps(held.Bytes, took))
}
