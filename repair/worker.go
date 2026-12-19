package repair

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/client"
	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/place"
)

// MaxNodes is the most nodes a task may name.
const MaxNodes = 8

// Worker carries out one storage node's tasks on its store. Tasks come from
// the metadata leader, in its answers to the node's heartbeats, and name
// only nodes in the membership; still, each is checked before it is done:
// a copy is checked against its name on arrival, and a drop goes ahead only
// once every node named has served a copy that checks.
type Worker struct {
	self  string
	st    *node.Store
	token string
	q     chan Task
	// Timeout bounds each call to another node.
	Timeout time.Duration
	// Holders is the fewest nodes, at distinct addresses, a drop must name.
	Holders int

	mu    sync.Mutex
	busy  map[chunk.Hash]bool
	nodes map[string]*client.Node

	copied, dropped, failed atomic.Int64
}

// Counts are what a worker has done since it started.
type Counts struct {
	Copied  int64 `json:"copied"`
	Dropped int64 `json:"dropped"`
	Failed  int64 `json:"failed"`
}

// NewWorker carries out tasks for node self on st, reaching other nodes
// with the cluster token.
func NewWorker(self string, st *node.Store, token string) *Worker {
	return &Worker{self: self, st: st, token: token, q: make(chan Task, 1024), Timeout: 30 * time.Second, Holders: 2,
		busy: map[chunk.Hash]bool{}, nodes: map[string]*client.Node{}}
}

// Counts says what the worker has done.
func (w *Worker) Counts() Counts {
	return Counts{Copied: w.copied.Load(), Dropped: w.dropped.Load(), Failed: w.failed.Load()}
}

// Give queues tasks and says how many it took: a task for a chunk already
// queued, or past a full queue, is left for the leader to give again.
func (w *Worker) Give(ts []Task) int {
	took := 0
	for _, t := range ts {
		if err := w.check(t); err != nil {
			w.failed.Add(1)
			log.Printf("vaultmesh: repair: refused a task: %v", err)
			continue
		}
		w.mu.Lock()
		if w.busy[t.Chunk] {
			w.mu.Unlock()
			continue
		}
		select {
		case w.q <- t:
			w.busy[t.Chunk] = true
			took++
		default:
		}
		w.mu.Unlock()
	}
	return took
}

// Run carries out queued tasks, n at a time, until ctx ends.
func (w *Worker) Run(ctx context.Context, n int) {
	var wg sync.WaitGroup
	for range max(n, 1) {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case t := <-w.q:
					err := w.do(ctx, t)
					w.mu.Lock()
					delete(w.busy, t.Chunk)
					w.mu.Unlock()
					if err != nil && ctx.Err() == nil {
						w.failed.Add(1)
						log.Printf("vaultmesh: repair: %s %s: %v", t.Kind, t.Chunk, err)
					}
				}
			}
		})
	}
	wg.Wait()
}

func (w *Worker) check(t Task) error {
	if t.Kind != Copy && t.Kind != Drop {
		return fmt.Errorf("kind %q", t.Kind)
	}
	if t.Chunk.IsZero() || len(t.Nodes) == 0 || len(t.Nodes) > MaxNodes {
		return fmt.Errorf("%s %s: a chunk and 1 to %d nodes", t.Kind, t.Chunk, MaxNodes)
	}
	if err := place.Check(t.Nodes); err != nil {
		return fmt.Errorf("%s %s: %w", t.Kind, t.Chunk, err)
	}
	urls := map[string]bool{}
	for _, m := range t.Nodes {
		urls[m.URL] = true
		u, err := url.Parse(m.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%s %s: node %s is not at an http URL", t.Kind, t.Chunk, m.ID)
		}
		// A drop counts only other nodes' copies.
		if t.Kind == Drop && m.ID == w.self {
			return fmt.Errorf("drop %s names this node as a holder", t.Chunk)
		}
	}
	if t.Kind == Drop && len(urls) < w.Holders {
		return fmt.Errorf("drop %s names %d holders; it needs %d", t.Chunk, len(urls), w.Holders)
	}
	return nil
}

func (w *Worker) node(u string) *client.Node {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, ok := w.nodes[u]
	if !ok {
		n = client.NewNode(u, w.token)
		w.nodes[u] = n
	}
	return n
}

// fetch reads h from the node at u, checked against h.
func (w *Worker) fetch(ctx context.Context, u string, h chunk.Hash) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, w.Timeout)
	defer cancel()
	return w.node(u).Get(ctx, h)
}

// identify asks the node at u its id.
func (w *Worker) identify(ctx context.Context, u string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, w.Timeout)
	defer cancel()
	st, err := w.node(u).Status(ctx)
	return st.ID, err
}

func (w *Worker) do(ctx context.Context, t Task) error {
	switch t.Kind {
	case Copy:
		return w.copy(ctx, t)
	default:
		return w.drop(ctx, t)
	}
}

// copy fetches the chunk from the first node that serves a good copy. A
// copy already here is kept if it checks; one that does not is quarantined
// by the read, and replaced.
func (w *Worker) copy(ctx context.Context, t Task) error {
	if _, err := w.st.Get(t.Chunk); err == nil {
		return nil
	}
	var errs []string
	for _, m := range t.Nodes {
		if m.ID == w.self {
			continue
		}
		b, err := w.fetch(ctx, m.URL, t.Chunk)
		if err != nil {
			errs = append(errs, fmt.Sprintf("from %s: %v", m.ID, err))
			continue
		}
		if _, err := w.st.Put(t.Chunk, bytes.NewReader(b)); err != nil {
			return err
		}
		w.copied.Add(1)
		return nil
	}
	return fmt.Errorf("no node named served a good copy: %s", strings.Join(errs, "; "))
}

// drop removes the copy here once every node named has said it is the node
// it was named as, and served a copy that checks. A copy only claimed does
// not count, nor one served under another node's name: an address that is
// another spelling of this node's, or of another holder's, answers with
// the id of the node really there.
func (w *Worker) drop(ctx context.Context, t Task) error {
	for _, m := range t.Nodes {
		id, err := w.identify(ctx, m.URL)
		switch {
		case err != nil:
			return fmt.Errorf("kept: %s did not say who it is: %w", m.ID, err)
		case id == w.self:
			return fmt.Errorf("kept: %s's address reaches this node", m.ID)
		case id != m.ID:
			return fmt.Errorf("kept: %s's address reaches %q", m.ID, id)
		}
		if _, err := w.fetch(ctx, m.URL, t.Chunk); err != nil {
			return fmt.Errorf("kept: %s did not serve a good copy: %w", m.ID, err)
		}
	}
	err := w.st.Drop(t.Chunk)
	if errors.Is(err, node.ErrNotFound) {
		return nil
	}
	if err == nil {
		w.dropped.Add(1)
	}
	return err
}
