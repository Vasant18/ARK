package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vasant18/ark/chunk"
)

// slowStore is a Chunks whose reads take a random time and that counts how many
// are going on at once.
type slowStore struct {
	mu      sync.Mutex
	data    map[chunk.Hash][]byte
	rnd     *rand.Rand
	running atomic.Int32
	peak    atomic.Int32
	failOn  chunk.Hash
}

func newSlowStore() *slowStore {
	return &slowStore{data: map[chunk.Hash][]byte{}, rnd: rand.New(rand.NewSource(1))}
}

func (s *slowStore) Has(_ context.Context, h chunk.Hash) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.data[h]
	return ok, nil
}
func (s *slowStore) Put(_ context.Context, h chunk.Hash, d []byte) error {
	s.mu.Lock()
	s.data[h] = bytes.Clone(d)
	s.mu.Unlock()
	return nil
}
func (s *slowStore) Get(ctx context.Context, h chunk.Hash) ([]byte, error) {
	n := s.running.Add(1)
	defer s.running.Add(-1)
	for {
		p := s.peak.Load()
		if n <= p || s.peak.CompareAndSwap(p, n) {
			break
		}
	}
	s.mu.Lock()
	d, ok := s.data[h]
	delay := time.Duration(s.rnd.Intn(4)) * time.Millisecond
	s.mu.Unlock()
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	if h == s.failOn {
		return nil, errors.New("the node is gone")
	}
	if !ok {
		return nil, ErrNotFound
	}
	return d, nil
}

func hashesOf(s *slowStore, n int) []chunk.Hash {
	var hs []chunk.Hash
	for i := 0; i < n; i++ {
		d := []byte(fmt.Sprintf("chunk %d", i))
		h := chunk.Sum(d)
		s.Put(context.Background(), h, d)
		hs = append(hs, h)
	}
	return hs
}

// Chunks come back in the order asked for, though they are read out of order and
// at once, and no more than the window are ever in flight.
func TestPrefetchKeepsTheOrderAndTheWindow(t *testing.T) {
	for _, window := range []int{1, 3, 8} {
		s := newSlowStore()
		hs := hashesOf(s, 60)
		p := newPrefetcher(context.Background(), s, hs, window)
		for i, h := range hs {
			d, err := p.next()
			if err != nil || chunk.Sum(d) != h {
				t.Fatalf("window %d: chunk %d: %v", window, i, err)
			}
		}
		p.stop()
		if peak := int(s.peak.Load()); peak > window+1 || (window > 1 && peak < 2) {
			t.Errorf("window %d: %d reads at once", window, peak)
		}
	}
}

// A failed read is reported at its place in the order, the readers stop, and no
// goroutine is left behind.
func TestPrefetchReportsAFailureAtItsPlaceAndStops(t *testing.T) {
	before := runtime.NumGoroutine()
	s := newSlowStore()
	hs := hashesOf(s, 40)
	s.failOn = hs[10]
	p := newPrefetcher(context.Background(), s, hs, 6)
	for i := 0; i < 10; i++ {
		if _, err := p.next(); err != nil {
			t.Fatalf("chunk %d failed early: %v", i, err)
		}
	}
	if _, err := p.next(); err == nil {
		t.Fatal("the failure was not reported")
	}
	p.stop()
	time.Sleep(20 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Errorf("%d goroutines before, %d after", before, after)
	}
}

// Stopping early, with the consumer gone, does not hang or leak.
func TestPrefetchStopsWhenTheConsumerLeaves(t *testing.T) {
	before := runtime.NumGoroutine()
	s := newSlowStore()
	hs := hashesOf(s, 100)
	p := newPrefetcher(context.Background(), s, hs, 4)
	p.next()
	done := make(chan struct{})
	go func() { p.stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stop hangs")
	}
	time.Sleep(20 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Errorf("%d goroutines before, %d after", before, after)
	}
}

// A restore with read-ahead writes the same tree as one that reads a chunk at a
// time, files of one chunk and of many, empty ones and directories included.
func TestRestoreWithReadAheadIsTheSameTree(t *testing.T) {
	src := t.TempDir()
	rnd := rand.New(rand.NewSource(5))
	write := func(name string, size int) {
		b := make([]byte, size)
		rnd.Read(b)
		os.MkdirAll(filepath.Dir(filepath.Join(src, name)), 0o755)
		os.WriteFile(filepath.Join(src, name), b, 0o644)
	}
	write("big", 9<<20)
	write("a/small", 1000)
	write("a/b/empty", 0)
	write("z", 3<<20)
	os.MkdirAll(filepath.Join(src, "emptydir"), 0o755)

	s := newSlowStore()
	b, err := Put(context.Background(), s, src)
	if err != nil {
		t.Fatal(err)
	}
	var trees []string
	for _, window := range []int{1, 2, DefaultPrefetch, 64} {
		dest := filepath.Join(t.TempDir(), "out")
		if err := GetWith(context.Background(), s, b.ID, dest, window); err != nil {
			t.Fatalf("window %d: %v", window, err)
		}
		trees = append(trees, dumpTree(t, dest))
	}
	want := dumpTree(t, src)
	for i, got := range trees {
		if got != want {
			t.Errorf("tree %d differs from the source", i)
		}
	}
}

func dumpTree(t *testing.T, dir string) string {
	t.Helper()
	var out bytes.Buffer
	filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		rel, _ := filepath.Rel(dir, p)
		if info.IsDir() {
			fmt.Fprintf(&out, "d %s\n", rel)
			return nil
		}
		b, _ := os.ReadFile(p)
		fmt.Fprintf(&out, "f %s %x\n", rel, chunk.Sum(b))
		return nil
	})
	return out.String()
}
