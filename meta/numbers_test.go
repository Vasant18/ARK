package meta

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
)

// TestCommitNumbers measures how long a backup takes to commit through three
// replicas with a real WAL (an fsync per batch): one at a time, then sixteen at
// once. It only runs when asked:
//
//	ARK_NUMBERS=1 go test ./meta -run TestCommitNumbers -v
func TestCommitNumbers(t *testing.T) {
	if os.Getenv("ARK_NUMBERS") == "" {
		t.Skip("set ARK_NUMBERS=1 to measure")
	}
	c := newMetaCluster(t, 3, 0)
	c.leader()
	cl := c.client()

	var lat []time.Duration
	for i := range 300 {
		s := time.Now()
		must(t, record(t, cl, backup("s", i)))
		lat = append(lat, time.Since(s))
	}
	slices.Sort(lat)
	fmt.Printf("commit a backup (begin + commit, two Raft round trips), one at a time: p50 %v  p99 %v\n",
		lat[len(lat)/2].Round(10*time.Microsecond), lat[len(lat)*99/100].Round(10*time.Microsecond))

	var wg sync.WaitGroup
	start := time.Now()
	const workers, each = 16, 60
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				must(t, record(t, cl, backup(fmt.Sprintf("w%d", w), i)))
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	fmt.Printf("sixteen at once: %d commits in %v (%.0f commits/s; each is two proposals)\n", workers*each, took.Round(time.Millisecond), float64(workers*each)/took.Seconds())
}

// BenchmarkApply is the state machine alone: a backup recorded in a session, with
// no network and no log.
func BenchmarkApply(b *testing.B) {
	s := NewState()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		sess := sid(i)
		s.Apply(mustJSON(Command{Op: OpBegin, At: t0.Add(time.Duration(i) * time.Millisecond), Session: sess, TTL: time.Minute}))
		s.Apply(mustJSON(Command{Op: OpBackup, At: t0.Add(time.Duration(i) * time.Millisecond), Session: sess,
			Backup: &Backup{Set: fmt.Sprintf("set%d", i%100), ID: backup("x", i).ID, Files: 3}}))
	}
}
