package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/place"
)

// Cluster keeps each chunk on the R nodes that rank highest for it, and
// takes a write once W of them have it. A node that is down is passed over:
// a write goes on down the ranking until W hold the chunk, and a read takes
// the first copy, in ranking order, that checks.
type Cluster struct {
	members []place.Member
	nodes   map[string]*Node
	r, w    int
	avoid   map[string]bool
	// Timeout bounds each call to a node, so a hung node costs a timeout,
	// not a stalled backup.
	Timeout time.Duration
}

// NewCluster reaches the members with the cluster token, keeping r copies
// of each chunk and needing w for a write.
func NewCluster(ms []place.Member, token string, r, w int) (*Cluster, error) {
	if err := place.Check(ms); err != nil {
		return nil, err
	}
	if w < 1 || w > r || r > len(ms) {
		return nil, fmt.Errorf("need 1 ≤ writes (%d) ≤ replicas (%d) ≤ members (%d)", w, r, len(ms))
	}
	c := &Cluster{members: ms, nodes: map[string]*Node{}, r: r, w: w, avoid: map[string]bool{}, Timeout: 30 * time.Second}
	for _, m := range ms {
		c.nodes[m.ID] = NewNode(m.URL, token)
	}
	return c, nil
}

// Avoid marks members not to write to, such as those the leader suspects:
// they stay in the ranking, and are read from, so placement does not move.
func (c *Cluster) Avoid(ids ...string) {
	for _, id := range ids {
		c.avoid[id] = true
	}
}

// Replicas and Writes are R and W.
func (c *Cluster) Replicas() int { return c.r }
func (c *Cluster) Writes() int   { return c.w }

func (c *Cluster) call(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, c.Timeout)
}

// Has reports whether at least W of the chunk's R nodes hold it, so a
// backup need not send it again. Fewer, and it is sent: storing a chunk a
// node already has costs nothing, and puts the missing copies back.
func (c *Cluster) Has(ctx context.Context, h chunk.Hash) (bool, error) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	held := 0
	for _, m := range place.Pick(h, c.members, c.r) {
		wg.Go(func() {
			ctx, cancel := c.call(ctx)
			defer cancel()
			if ok, err := c.nodes[m.ID].Has(ctx, h); ok && err == nil {
				mu.Lock()
				held++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return held >= c.w, ctx.Err()
}

// Put stores a chunk on its R nodes at once, then, if fewer than W took
// it, on the next ones down the ranking, one at a time, until W have it.
func (c *Cluster) Put(ctx context.Context, h chunk.Hash, data []byte) error {
	ranked := place.Rank(h, c.members)
	var mu sync.Mutex
	var wg sync.WaitGroup
	var failed []string
	stored := 0
	put := func(m place.Member) {
		if c.avoid[m.ID] {
			mu.Lock()
			failed = append(failed, m.ID+": avoided")
			mu.Unlock()
			return
		}
		ctx, cancel := c.call(ctx)
		defer cancel()
		err := c.nodes[m.ID].Put(ctx, h, data)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			failed = append(failed, fmt.Sprintf("%s: %v", m.ID, err))
			return
		}
		stored++
	}
	for _, m := range ranked[:c.r] {
		wg.Go(func() { put(m) })
	}
	wg.Wait()
	for _, m := range ranked[c.r:] {
		if stored >= c.w || ctx.Err() != nil {
			break
		}
		put(m)
	}
	if stored < c.w {
		return fmt.Errorf("%d of the %d copies needed were stored: %s", stored, c.w, strings.Join(failed, "; "))
	}
	return nil
}

// Get returns the first copy, in ranking order, that checks against h.
func (c *Cluster) Get(ctx context.Context, h chunk.Hash) ([]byte, error) {
	var tried []string
	for _, m := range place.Rank(h, c.members) {
		cctx, cancel := c.call(ctx)
		b, err := c.nodes[m.ID].Get(cctx, h)
		cancel()
		if err == nil {
			return b, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, ErrNotFound) {
			tried = append(tried, m.ID+": not there")
		} else {
			tried = append(tried, fmt.Sprintf("%s: %v", m.ID, err))
		}
	}
	return nil, fmt.Errorf("no node has a good copy (%s): %w", strings.Join(tried, "; "), ErrNotFound)
}

// MemberStatus is one node's status, or why it could not be had.
type MemberStatus struct {
	Member place.Member `json:"member"`
	Status *node.Status `json:"status,omitempty"`
	Error  string       `json:"error,omitempty"`
}

// Status asks every member for its status.
func (c *Cluster) Status(ctx context.Context) []MemberStatus {
	out := make([]MemberStatus, len(c.members))
	var wg sync.WaitGroup
	for i, m := range c.members {
		wg.Go(func() {
			ctx, cancel := c.call(ctx)
			defer cancel()
			out[i].Member = m
			s, err := c.nodes[m.ID].Status(ctx)
			if err != nil {
				out[i].Error = err.Error()
				return
			}
			out[i].Status = &s
		})
	}
	wg.Wait()
	return out
}
