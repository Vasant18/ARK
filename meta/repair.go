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

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/client"
	"github.com/Vasant18/ark/node"
	"github.com/Vasant18/ark/place"
	"github.com/Vasant18/ark/raft"
	"github.com/Vasant18/ark/repair"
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
	// fulls and deltas count how each node was last listed this term: in
	// full, or by what changed.
	fulls, deltas map[string]int
	// pending is the chunks of the sweep under way, by round: repair
	// leaves them alone, and the nodes listing them are told to delete
	// them. sweepSeen is when this leader first saw each sweep, and
	// collectGiven when it last handed out a delete.
	pending      map[chunk.Hash]uint64
	sweepSeen    map[uint64]time.Time
	collectGiven time.Time
}

// listing is one node's chunks, as the leader last listed them.
type listing struct {
	gen    node.Gen // the store's gen before the listing began
	exact  bool     // and still its gen once it ended
	at     time.Time
	fullAt time.Time // when the whole inventory was last read, not just what changed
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
		r.fulls, r.deltas = map[string]int{}, map[string]int{}
		r.pending, r.sweepSeen, r.collectGiven = map[chunk.Hash]uint64{}, map[uint64]time.Time{}, time.Time{}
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
// those given lately: its repairs, then deletes for the chunks of the
// sweep under way that its listing holds.
func (r *repairer) take(term uint64, id string, n int, now time.Time, timeout time.Duration) []repair.Task {
	// A node drops a delete past two thirds of the leader's wait, counted
	// from before it was given.
	within := timeout * 2 / 3
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reset(term)
	var out []repair.Task
	give := func(t repair.Task) bool {
		if len(out) == n {
			return false
		}
		g := given{id, t.Kind, t.Chunk}
		if until, ok := r.given[g]; ok && now.Before(until) {
			return true
		}
		r.given[g] = now.Add(timeout)
		out = append(out, t)
		if t.Kind == repair.Collect {
			r.collectGiven = now
		}
		return true
	}
	for _, t := range r.plan.Tasks[id] {
		if !give(t) {
			return out
		}
	}
	if l := r.lists[id]; l != nil {
		for h, round := range r.pending {
			if _, held := l.chunks[h]; held && !give(repair.Task{Kind: repair.Collect, Chunk: h, Round: round, Within: within}) {
				break
			}
		}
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
	ID       string    `json:"id"`
	Health   Health    `json:"health"`
	Listed   int       `json:"listed"` // chunks in its last listing
	ListedAt time.Time `json:"listed_at,omitzero"`
	Fresh    bool      `json:"fresh"` // listed exactly, and unchanged since
	Tasks    int       `json:"tasks"` // in the plan for it
	// How this node's listing has been kept this term: read in full, or by
	// what changed since the last.
	FullListings  int           `json:"full_listings"`
	DeltaListings int           `json:"delta_listings"`
	Done          repair.Counts `json:"done"` // what it reports doing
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
	var pending map[chunk.Hash]uint64
	got := make(chan struct{})
	if s.do(ctx, func() { members, pending = s.state.MemberList(), s.state.Pending(); close(got) }) != nil {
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
	s.rep.pending = pending
	var sweepSince time.Time
	for _, round := range pending {
		if t := s.rep.sweepSeen[round]; t.After(sweepSince) {
			sweepSince = t
		}
	}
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
		// A sweep is finished only on listings taken since it was seen.
		// Besides a changed gen, a listing read in full long ago is read again: what the
		// node counts is not all that can happen on its disk.
		changed := l == nil || !l.exact || l.gen != gen || (!sweepSince.IsZero() && !l.at.After(sweepSince)) || now.Sub(l.fullAt) >= s.fullListEvery()
		if heard && !s.rep.listing[m.ID] && changed && (l == nil || now.Sub(l.at) >= s.cfg.ListEvery) {
			s.rep.listing[m.ID] = true
			go s.listInto(term, m)
		}
		rm := repair.Member{Member: place.Member{ID: m.ID, URL: m.URL}, Writable: m.Health == Alive}
		if l != nil {
			rm.Inv = &repair.Inventory{Chunks: l.chunks, Fresh: l.exact && l.gen == gen}
		}
		ms = append(ms, rm)
	}
	s.rep.plan, s.rep.at = repair.Make(ms, s.cfg.Replicas, func(h chunk.Hash) bool { _, doomed := pending[h]; return doomed }), now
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
	s.rep.mu.Lock()
	old := s.rep.lists[m.ID]
	var base node.Gen
	canDelta := old != nil && time.Since(old.fullAt) < s.fullListEvery()
	if canDelta {
		base = old.gen
	}
	s.rep.mu.Unlock()
	var l *listing
	var d *node.Changes
	var err error
	if canDelta {
		d, err = s.changes(ctx, m.ID, m.URL, base)
		if err != nil && ctx.Err() == nil {
			log.Printf("ark: repair: changes of %s: %v (listing it in full)", m.ID, err)
		}
	}
	if d == nil {
		l, err = s.list(ctx, m.ID, m.URL)
		if err != nil && ctx.Err() == nil {
			log.Printf("ark: repair: listing %s: %v", m.ID, err)
		}
	}
	s.rep.mu.Lock()
	defer s.rep.mu.Unlock()
	if s.rep.term != term {
		return
	}
	delete(s.rep.listing, m.ID)
	switch {
	case d != nil && s.rep.lists[m.ID] == old && old != nil && old.gen == base:
		// What changed is applied to the listing in place: every reader of it
		// holds this lock.
		if !old.apply(d) {
			// A node that keeps adding chunks has more than the leader lists: its
			// listing is dropped, and the next one in full says so.
			log.Printf("ark: repair: %s holds over %d chunks: more than the leader lists", m.ID, maxListed)
			delete(s.rep.lists, m.ID)
			break
		}
		old.gen, old.exact, old.at = d.Gen, true, time.Now()
		s.rep.deltas[m.ID]++
	case d != nil:
		// The listing moved on while this was asked: the next round asks again.
	case err == nil:
		l.fullAt = l.at
		s.rep.lists[m.ID] = l
		s.rep.fulls[m.ID]++
	default:
		if old != nil {
			// Tried and failed: wait ListEvery before trying again.
			old.at = time.Now()
		}
	}
}

// apply puts what changed into the listing, in order. It says false if that left
// more chunks than the leader lists.
func (l *listing) apply(d *node.Changes) bool {
	for _, c := range d.Changes {
		if c.Add {
			l.chunks[c.Chunk] = struct{}{}
		} else {
			delete(l.chunks, c.Chunk)
		}
	}
	return len(l.chunks) <= maxListed
}

// checkChanges holds a node's answer to what a gen allows: the same epoch, no
// change counted twice (each is one step of the gen, so there are no more than
// the gen moved by), and no more than the node ever sends. A node cannot grow the
// leader's memory by saying more than happened.
func checkChanges(c node.Changes, since node.Gen) error {
	switch {
	case c.Gen.Epoch != since.Epoch || c.Gen.N < since.N:
		return errors.New("a gen that is not after the one asked from")
	case uint64(len(c.Changes)) > c.Gen.N-since.N:
		return fmt.Errorf("%d changes in %d steps of the gen", len(c.Changes), c.Gen.N-since.N)
	case len(c.Changes) > node.MaxChanges:
		return fmt.Errorf("%d changes, more than a node sends", len(c.Changes))
	}
	return nil
}

// fullListEvery is how often a node's whole inventory is read again, whatever the
// changes say: they are what the node counted, and the listing is what is on its disk.
func (s *Server) fullListEvery() time.Duration {
	if s.cfg.FullListEvery > 0 {
		return s.cfg.FullListEvery
	}
	return 10 * time.Minute
}

// changes asks a node what happened since gen, once the node at url says it is id.
// It returns nil if the node cannot tell, and the caller lists it in full.
func (s *Server) changes(ctx context.Context, id, url string, since node.Gen) (*node.Changes, error) {
	n := client.NewNode(url, s.cfg.Token)
	n.Expect = id
	c, err := n.Changes(ctx, since)
	if err != nil || c.Full {
		return nil, err
	}
	if err := checkChanges(c, since); err != nil {
		return nil, fmt.Errorf("%s: %w", id, err)
	}
	return &c, nil
}

// list reads a node's whole inventory, once the node at url says it is id.
// It is exact if the store's gen was the same before the first page and
// after the last.
func (s *Server) list(ctx context.Context, id, url string) (*listing, error) {
	// Every page must come from the node itself: an address that is
	// another spelling of another node's must not count its chunks twice.
	n := client.NewNode(url, s.cfg.Token)
	n.Expect = id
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
		n := RepairNode{ID: m.ID, Health: m.Health, Tasks: len(s.rep.plan.Tasks[m.ID]), Done: s.rep.counts[m.ID],
			FullListings: s.rep.fulls[m.ID], DeltaListings: s.rep.deltas[m.ID]}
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
