package meta

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/client"
	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/place"
	"github.com/Vasant18/vaultmesh/raft"
	"github.com/Vasant18/vaultmesh/repair"
)

// The leader keeps every chunk on its R nodes. It lists a node's chunks
// whenever the node's heartbeat says its store changed, at most once every
// ListEvery; plans from those listings every RepairEvery; and hands each
// node its tasks in the answers to its heartbeats. Like when each node was
// last heard, none of this goes through Raft: it is rebuilt from the nodes
// themselves, and a new leader starts it afresh.
type repairer struct {
	mu     sync.Mutex
	term   uint64
	gens   map[string]node.Gen // the last gen each node's heartbeat said
	counts map[string]repair.Counts
	lists  map[string]*listing
	plan   repair.Plan
	at     time.Time // when the plan was made
	given  map[given]time.Time
	// listing marks the nodes being listed now; slots bounds how many at
	// once. A slow node's listing holds up only its own.
	listing map[string]bool
	slots   chan struct{}
}

// listing is one node's chunks, as the leader last listed them.
type listing struct {
	gen    node.Gen // the store's gen before the listing began
	exact  bool     // and still its gen once it ended
	at     time.Time
	chunks map[chunk.Hash]struct{}
}

// given is a task handed out and not yet seen done: it is not handed out
// again before TaskTimeout.
type given struct {
	node  string
	kind  repair.Kind
	chunk chunk.Hash
}

// maxListed bounds one node's listing in the leader's memory, about 100 MB
// with the plan's copy of it; listWithin bounds the time it may take.
const (
	maxListed  = 1 << 20
	listWithin = 30 * time.Second
)

func (r *repairer) reset(term uint64) {
	if r.term != term || r.gens == nil {
		r.term = term
		r.gens, r.counts, r.lists = map[string]node.Gen{}, map[string]repair.Counts{}, map[string]*listing{}
		r.plan, r.at, r.given = repair.Plan{}, time.Time{}, map[given]time.Time{}
		r.listing = map[string]bool{}
	}
	if r.slots == nil {
		r.slots = make(chan struct{}, 4)
	}
}

func (r *repairer) heard(term uint64, hb Heartbeat) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reset(term)
	r.gens[hb.ID] = hb.Stats.Gen
	r.counts[hb.ID] = hb.Repair
}

// take hands out up to n of a node's tasks, most urgent first, skipping
// those given lately.
func (r *repairer) take(term uint64, id string, n int, now time.Time, timeout time.Duration) []repair.Task {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reset(term)
	var out []repair.Task
	for _, t := range r.plan.Tasks[id] {
		if len(out) == n {
			break
		}
		g := given{id, t.Kind, t.Chunk}
		if until, ok := r.given[g]; ok && now.Before(until) {
			continue
		}
		r.given[g] = now.Add(timeout)
		out = append(out, t)
	}
	return out
}

// RepairStatus is the leader's view of the cluster's copies.
type RepairStatus struct {
	PlannedAt time.Time     `json:"planned_at,omitzero"`
	Replicas  int           `json:"replicas"`
	Report    repair.Report `json:"report"`
	Healthy   bool          `json:"healthy"`
	Nodes     []RepairNode  `json:"nodes"`
}

// RepairNode is one node's part in repair.
type RepairNode struct {
	ID       string        `json:"id"`
	Health   Health        `json:"health"`
	Listed   int           `json:"listed"` // chunks in its last listing
	ListedAt time.Time     `json:"listed_at,omitzero"`
	Fresh    bool          `json:"fresh"` // listed exactly, and unchanged since
	Tasks    int           `json:"tasks"` // in the plan for it
	Done     repair.Counts `json:"done"`  // what it reports doing
}

// repairLoop lists and plans while this replica leads.
func (s *Server) repairLoop() {
	defer s.detectDone.Done()
	t := time.NewTicker(s.cfg.RepairEvery)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		st := s.Status()
		if st.State != raft.Leader {
			continue
		}
		s.repairRound(st.Term)
	}
}

func (s *Server) repairRound(term uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), max(s.cfg.RepairEvery*5, 10*time.Second))
	defer cancel()
	var members []Member
	got := make(chan struct{})
	if s.do(ctx, func() { members = s.state.MemberList(); close(got) }) != nil {
		return
	}
	select {
	case <-got:
	case <-ctx.Done():
		return
	}
	now := time.Now()
	s.rep.mu.Lock()
	defer s.rep.mu.Unlock()
	s.rep.reset(term)
	for g, until := range s.rep.given {
		if !now.Before(until) {
			delete(s.rep.given, g)
		}
	}
	var ms []repair.Member
	for _, m := range members {
		if m.Health == Dead {
			continue
		}
		gen, heard := s.rep.gens[m.ID]
		l := s.rep.lists[m.ID]
		if heard && !s.rep.listing[m.ID] && (l == nil || !l.exact || l.gen != gen) && (l == nil || now.Sub(l.at) >= s.cfg.ListEvery) {
			s.rep.listing[m.ID] = true
			go s.listInto(term, m)
		}
		rm := repair.Member{Member: place.Member{ID: m.ID, URL: m.URL}, Writable: m.Health == Alive}
		if l != nil {
			rm.Inv = &repair.Inventory{Chunks: l.chunks, Fresh: l.exact && l.gen == gen}
		}
		ms = append(ms, rm)
	}
	s.rep.plan, s.rep.at = repair.Make(ms, s.cfg.Replicas), now
}

// listInto lists a node, a few at a time, and keeps the listing if this
// replica still leads in the term it was asked in.
func (s *Server) listInto(term uint64, m Member) {
	s.rep.mu.Lock()
	slots := s.rep.slots
	s.rep.mu.Unlock()
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-s.stop:
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), listWithin)
	defer cancel()
	go func() {
		select {
		case <-s.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	l, err := s.list(ctx, m.ID, m.URL)
	if err != nil && ctx.Err() == nil {
		log.Printf("vaultmesh: repair: listing %s: %v", m.ID, err)
	}
	s.rep.mu.Lock()
	defer s.rep.mu.Unlock()
	if s.rep.term != term {
		return
	}
	delete(s.rep.listing, m.ID)
	if err == nil {
		s.rep.lists[m.ID] = l
	} else if old := s.rep.lists[m.ID]; old != nil {
		// Tried and failed: wait ListEvery before trying again.
		old.at = time.Now()
	}
}

// list reads a node's whole inventory, once the node at url says it is id.
// It is exact if the store's gen was the same before the first page and
// after the last.
func (s *Server) list(ctx context.Context, id, url string) (*listing, error) {
	n := client.NewNode(url, s.cfg.Token)
	l := &listing{chunks: map[chunk.Hash]struct{}{}}
	after := ""
	for first := true; ; first = false {
		inv, err := n.List(ctx, after, 10000)
		if err != nil {
			return nil, err
		}
		if first {
			l.gen = inv.Gen
		}
		for _, h := range inv.Chunks {
			l.chunks[h] = struct{}{}
		}
		if len(l.chunks) > maxListed {
			return nil, fmt.Errorf("over %d chunks: more than the leader lists", maxListed)
		}
		if inv.Next == "" {
			break
		}
		if inv.Next <= after {
			return nil, errors.New("an inventory that does not move on")
		}
		after = inv.Next
	}
	st, err := n.Status(ctx)
	if err != nil {
		return nil, err
	}
	// An address that reaches another node, under another spelling, must
	// not count that node's chunks twice.
	if st.ID != id {
		return nil, fmt.Errorf("the node at its address says it is %q", printable(st.ID))
	}
	l.exact, l.at = st.Gen == l.gen, time.Now()
	return l, nil
}

func (s *Server) repairStatus(w http.ResponseWriter, r *http.Request) {
	st := s.Status()
	if st.State != raft.Leader {
		s.fail(w, raft.ErrNotLeader{Leader: st.Lead})
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	var members []Member
	if err := s.Read(ctx, func(state *State) { members = state.MemberList() }); err != nil {
		s.fail(w, err)
		return
	}
	s.rep.mu.Lock()
	s.rep.reset(st.Term)
	out := RepairStatus{PlannedAt: s.rep.at, Replicas: s.cfg.Replicas, Report: s.rep.plan.Report,
		Healthy: !s.rep.at.IsZero() && s.rep.plan.Report.Healthy(), Nodes: []RepairNode{}}
	for _, m := range members {
		n := RepairNode{ID: m.ID, Health: m.Health, Tasks: len(s.rep.plan.Tasks[m.ID]), Done: s.rep.counts[m.ID]}
		if l := s.rep.lists[m.ID]; l != nil {
			n.Listed, n.ListedAt, n.Fresh = len(l.chunks), l.at, l.exact && l.gen == s.rep.gens[m.ID]
		}
		out.Nodes = append(out.Nodes, n)
	}
	s.rep.mu.Unlock()
	slices.SortFunc(out.Nodes, func(a, b RepairNode) int {
		if a.ID < b.ID {
			return -1
		}
		return 1
	})
	reply(w, http.StatusOK, out)
}
