package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Vasant18/ark/node"
	"github.com/Vasant18/ark/raft"
	"github.com/Vasant18/ark/repair"
)

// The leader judges storage nodes by their heartbeats. When each was last
// heard is kept in the leader's memory only, since it changes every second;
// only a change of health goes through Raft. A new leader has heard nobody
// yet, so it gives every node a full window before judging it.
type detector struct {
	suspectAfter, deadAfter time.Duration

	mu    sync.Mutex
	term  uint64 // the term the times below were heard in
	since time.Time
	seen  map[string]time.Time
	stats map[string]node.Stats
	beats map[string]int64 // the latest signed heartbeat accepted from each node, as nanoseconds
}

// Heartbeat is what a storage node sends the leader every second: how its
// store is, its gen included, and what repair it has done.
type Heartbeat struct {
	ID     string        `json:"id"`
	Stats  node.Stats    `json:"stats"`
	Repair repair.Counts `json:"repair"`
}

// Beaten is the leader's answer: the node's next repair tasks.
type Beaten struct {
	Tasks []repair.Task `json:"tasks"`
}

// Seen is the leader's view of one storage node.
type Seen struct {
	Member
	// Signed says the member has a key, so its heartbeats are believed only when signed.
	Signed    bool        `json:"signed"`
	SilentFor string      `json:"silent_for,omitempty"`
	Stats     *node.Stats `json:"stats,omitempty"`
}

// errNotMember refuses a heartbeat from a node nobody added: a node
// joins only when an operator adds it.
var errNotMember = errors.New("not a member: add it first")

// fresh says whether a signed heartbeat is later than any accepted from the node
// before, and notes it. It outlives terms, so a heartbeat captured under one
// leader is not played to the next while this process runs.
func (d *detector) fresh(id string, nanos int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.beats == nil {
		d.beats = map[string]int64{}
	}
	if nanos <= d.beats[id] {
		return false
	}
	d.beats[id] = nanos
	return true
}

// heard notes a heartbeat in the current term.
func (d *detector) heard(term uint64, hb Heartbeat, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reset(term, now)
	d.seen[hb.ID] = now
	d.stats[hb.ID] = hb.Stats
}

func (d *detector) reset(term uint64, now time.Time) {
	if d.term != term || d.seen == nil {
		d.term, d.since = term, now
		d.seen, d.stats = map[string]time.Time{}, map[string]node.Stats{}
	}
}

// lastHeard is when a node was last heard this term; a node not heard yet
// counts from when the term began here.
func (d *detector) lastHeard(term uint64, id string, now time.Time) time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reset(term, now)
	if t, ok := d.seen[id]; ok {
		return t
	}
	return d.since
}

// judge is the health a member should have, silent since last.
func (d *detector) judge(m Member, last, now time.Time) Health {
	switch silent := now.Sub(last); {
	case silent >= d.deadAfter:
		return Dead
	case silent >= d.suspectAfter:
		if m.Health == Dead {
			return Dead // a dead node comes back by being heard, not by time
		}
		return Suspect
	}
	return m.Health
}

func (s *Server) detect() {
	defer s.detectDone.Done()
	t := time.NewTicker(s.cfg.DetectEvery)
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
		ctx, cancel := context.WithTimeout(context.Background(), s.cfg.DetectEvery*5)
		var members []Member
		got := make(chan struct{})
		if s.do(ctx, func() { members = s.state.MemberList(); close(got) }) == nil {
			select {
			case <-got:
			case <-ctx.Done():
			}
		}
		now := time.Now()
		for _, m := range members {
			h := s.det.judge(m, s.det.lastHeard(st.Term, m.ID, now), now)
			if h != m.Health && h != Alive {
				s.Propose(ctx, Command{Op: OpSetHealth, At: now.UTC(), Member: &Member{ID: m.ID, Health: h}})
			}
		}
		cancel()
	}
}

func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<10))
	var hb Heartbeat
	if err == nil {
		err = json.NewDecoder(bytes.NewReader(body)).Decode(&hb)
	}
	if err != nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	st := s.Status()
	if st.State != raft.Leader {
		s.fail(w, raft.ErrNotLeader{Leader: st.Lead})
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	var m *Member
	if err := s.Read(ctx, func(state *State) {
		if have, ok := state.Members[hb.ID]; ok {
			c := *have
			m = &c
		}
	}); err != nil {
		s.fail(w, err)
		return
	}
	if m == nil {
		reply(w, http.StatusNotFound, map[string]string{"error": errNotMember.Error()})
		return
	}
	now := time.Now()
	if m.Key != "" {
		pub, _ := ParsePublicKey(m.Key)
		at, err := checkBeat(r.Header.Get(nodeHeader), pub, hb.ID, now, body)
		// A heartbeat signed before this replica became leader may have been
		// heard by the leader before, and is not taken on from a replay.
		if err == nil && time.Unix(0, at).Before(s.leaderSince()) {
			err = errors.New("signed before this leader's term began: signed again, it will be taken")
		}
		if err == nil && !s.det.fresh(hb.ID, at) {
			err = errors.New("a heartbeat no later than the last one: replayed")
		}
		if err != nil {
			reply(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
			return
		}
	}
	s.det.heard(st.Term, hb, now)
	s.rep.heard(st.Term, hb)
	if m.Health != Alive {
		if err := s.Propose(ctx, Command{Op: OpSetHealth, At: now.UTC(), Member: &Member{ID: hb.ID, Health: Alive}}); err != nil {
			s.fail(w, err)
			return
		}
	}
	out := Beaten{Tasks: s.rep.take(st.Term, hb.ID, s.cfg.TasksPerBeat, now, s.cfg.TaskTimeout)}
	if out.Tasks == nil {
		out.Tasks = []repair.Task{}
	}
	reply(w, http.StatusOK, out)
}

// health is the leader's view of every node: its health, how long it has
// been silent, and what it last reported.
func (s *Server) health(w http.ResponseWriter, r *http.Request) {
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
	now := time.Now()
	out := []Seen{}
	for _, m := range members {
		v := Seen{Member: m, Signed: m.Key != "", SilentFor: now.Sub(s.det.lastHeard(st.Term, m.ID, now)).Round(time.Millisecond).String()}
		s.det.mu.Lock()
		if stats, ok := s.det.stats[m.ID]; ok {
			v.Stats = &stats
		}
		s.det.mu.Unlock()
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b Seen) int {
		if a.ID < b.ID {
			return -1
		}
		return 1
	})
	reply(w, http.StatusOK, out)
}
