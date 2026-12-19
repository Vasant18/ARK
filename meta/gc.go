package meta

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/client"
	"github.com/Vasant18/vaultmesh/place"
	"github.com/Vasant18/vaultmesh/raft"
)

// Collection, run by the leader every GCEvery:
//
//  1. Retention: each set's backups its rules do not keep, and whose locks
//     have ended, are forgotten.
//  2. If a sweep is pending, the nodes are given its chunks to delete, in
//     the answers to their heartbeats, and once no live node lists any of
//     them, and no task for it has been handed out for TaskTimeout, it is
//     finished. Nothing else happens until then.
//  3. Otherwise the references are read: every chunk of every backup's
//     manifest, the manifests too. If nothing is condemned, the chunks the
//     nodes list that no backup uses are condemned, up to MaxCondemn. If a
//     round is condemned and its grace has passed, those of its chunks
//     still unused are swept, as of the catalog the references were read
//     from: a backup committed since makes the state refuse the sweep, and
//     the next round works it out again.
//
// A manifest that cannot be read stops the round: what it uses is unknown.
type collector struct {
	mu        sync.Mutex
	manifests map[chunk.Hash][]chunk.Hash // what each manifest uses, never changing
	last      GCStatus
}

// GCStatus is how far collection has got.
type GCStatus struct {
	At        time.Time `json:"at,omitzero"` // the last round
	Round     uint64    `json:"round"`
	Condemned int       `json:"condemned"` // chunks condemned, waiting for the grace
	Since     time.Time `json:"since,omitzero"`
	Sweeping  int       `json:"sweeping"` // chunks of the sweep pending
	Sessions  int       `json:"sessions"` // uploads open
	Forgotten int       `json:"forgotten"`
	Error     string    `json:"error,omitempty"`
}

// maxForget bounds what one round of retention forgets.
const maxForget = 256

func (s *Server) gcLoop() {
	defer s.detectDone.Done()
	t := time.NewTicker(s.cfg.GCEvery)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		if st := s.Status(); st.State == raft.Leader {
			err := s.gcRound(st.Term)
			s.gc.mu.Lock()
			s.gc.last.At, s.gc.last.Error = time.Now().UTC(), ""
			if err != nil {
				s.gc.last.Error = err.Error()
			}
			s.gc.mu.Unlock()
		}
	}
}

// view is what a round reads of the state, at one point.
type view struct {
	seq       uint64
	members   []Member
	backups   []Backup
	expired   []Backup
	condemned *Condemned
	pending   map[chunk.Hash]uint64
	round     uint64
	sessions  int
}

func (s *Server) gcRound(term uint64) error {
	ctx, cancel := context.WithTimeout(context.Background(), max(5*s.cfg.GCEvery, time.Minute))
	defer cancel()
	read := func() (view, error) {
		var v view
		err := s.Read(ctx, func(st *State) {
			v = view{seq: st.Seq, members: st.MemberList(), backups: st.BackupList(""), expired: st.Expired(time.Now()),
				pending: st.Pending(), round: st.Round, sessions: len(st.Sessions)}
			if st.Condemned != nil {
				c := *st.Condemned
				v.condemned = &c
			}
		})
		return v, err
	}
	v, err := read()
	if err != nil {
		return err
	}
	forgot := 0
	for _, b := range v.expired[:min(len(v.expired), maxForget)] {
		if err := s.Propose(ctx, Command{Op: OpForget, At: time.Now().UTC(), Set: b.Set, Backup: &Backup{ID: b.ID}}); err != nil {
			return fmt.Errorf("forgetting %s in %q: %w", b.ID, b.Set, err)
		}
		forgot++
	}
	if forgot > 0 {
		if v, err = read(); err != nil {
			return err
		}
	}
	s.gc.mu.Lock()
	s.gc.last.Round, s.gc.last.Sessions, s.gc.last.Sweeping, s.gc.last.Condemned = v.round, v.sessions, len(v.pending), 0
	s.gc.last.Forgotten += forgot
	s.gc.last.Since = time.Time{}
	if v.condemned != nil {
		s.gc.last.Condemned, s.gc.last.Since = len(v.condemned.Chunks), v.condemned.At
	}
	s.gc.mu.Unlock()

	if len(v.pending) > 0 {
		return s.finishSweep(ctx, term, v)
	}
	refs, err := s.references(ctx, v)
	if err != nil {
		return err
	}
	if v.condemned == nil {
		unused := s.unlisted(term, refs)
		if len(unused) == 0 {
			return nil
		}
		return s.Propose(ctx, Command{Op: OpCondemn, At: time.Now().UTC(), Round: v.round + 1, Chunks: unused[:min(len(unused), MaxCondemn)]})
	}
	if time.Since(v.condemned.At) < s.cfg.Grace {
		return nil
	}
	var still []chunk.Hash
	for _, h := range v.condemned.Chunks {
		if !refs[h] {
			still = append(still, h)
		}
	}
	err = s.Propose(ctx, Command{Op: OpSweep, At: time.Now().UTC(), TTL: s.cfg.Grace, Round: v.condemned.Round, AsOf: v.seq, Chunks: still})
	if err != nil {
		return fmt.Errorf("sweeping round %d: %w", v.condemned.Round, err)
	}
	return nil
}

// references is every chunk the catalog's backups use, their manifests
// included, read from the cluster. Manifests never change, so each is read
// once.
func (s *Server) references(ctx context.Context, v view) (map[chunk.Hash]bool, error) {
	var placed []place.Member
	for _, m := range v.members {
		if m.Health != Dead {
			placed = append(placed, place.Member{ID: m.ID, URL: m.URL})
		}
	}
	refs := map[chunk.Hash]bool{}
	live := map[chunk.Hash]bool{}
	for _, b := range v.backups {
		live[b.ID] = true
	}
	s.gc.mu.Lock()
	maps.DeleteFunc(s.gc.manifests, func(id chunk.Hash, _ []chunk.Hash) bool { return !live[id] })
	s.gc.mu.Unlock()
	var cl *client.Cluster
	for id := range live {
		s.gc.mu.Lock()
		uses, ok := s.gc.manifests[id]
		s.gc.mu.Unlock()
		if !ok {
			if cl == nil {
				if len(placed) == 0 {
					return nil, fmt.Errorf("manifest %s: no node to read it from", id)
				}
				var err error
				if cl, err = client.NewCluster(placed, s.cfg.Token, min(s.cfg.Replicas, len(placed)), 1); err != nil {
					return nil, err
				}
			}
			m, err := client.Open(ctx, cl, id)
			if err != nil {
				return nil, fmt.Errorf("reading manifest %s, so what it uses is unknown: %w", id, err)
			}
			for _, e := range m.Entries {
				uses = append(uses, e.Chunks...)
			}
			s.gc.mu.Lock()
			s.gc.manifests[id] = uses
			s.gc.mu.Unlock()
		}
		refs[id] = true
		for _, h := range uses {
			refs[h] = true
		}
	}
	return refs, nil
}

// unlisted is the chunks the nodes list that refs does not hold, in order.
func (s *Server) unlisted(term uint64, refs map[chunk.Hash]bool) []chunk.Hash {
	s.rep.mu.Lock()
	defer s.rep.mu.Unlock()
	s.rep.reset(term)
	seen := map[chunk.Hash]bool{}
	for _, l := range s.rep.lists {
		for h := range l.chunks {
			if !refs[h] {
				seen[h] = true
			}
		}
	}
	return slices.SortedFunc(maps.Keys(seen), func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) })
}

// finishSweep records the pending sweep finished once every live node has
// been listed since this leader first saw the sweep, none lists any of its
// chunks, and no delete for it has been handed out for TaskTimeout: a
// node's queued delete is dropped past that, so none can still land.
func (s *Server) finishSweep(ctx context.Context, term uint64, v view) error {
	var round uint64
	for _, r := range v.pending {
		round = r
	}
	s.rep.mu.Lock()
	s.rep.reset(term)
	seen, ok := s.rep.sweepSeen[round]
	if !ok {
		seen = time.Now()
		s.rep.sweepSeen[round] = seen
	}
	last := seen
	if s.rep.collectGiven.After(last) {
		last = s.rep.collectGiven
	}
	quiet := time.Since(last) >= s.cfg.TaskTimeout
	done := quiet
	for _, m := range v.members {
		if m.Health != Alive || !done {
			continue
		}
		l := s.rep.lists[m.ID]
		if l == nil || !l.at.After(seen) {
			done = false // not listed since
			continue
		}
		for h := range v.pending {
			if _, held := l.chunks[h]; held {
				done = false
				break
			}
		}
	}
	s.rep.mu.Unlock()
	if !done {
		return nil
	}
	log.Printf("vaultmesh: gc: round %d swept: %d chunks gone from every live node", round, len(v.pending))
	return s.Propose(ctx, Command{Op: OpSwept, At: time.Now().UTC(), Round: round})
}

func (s *Server) gcStatus(w http.ResponseWriter, r *http.Request) {
	st := s.Status()
	if st.State != raft.Leader {
		s.fail(w, raft.ErrNotLeader{Leader: st.Lead})
		return
	}
	s.gc.mu.Lock()
	out := s.gc.last
	s.gc.mu.Unlock()
	reply(w, http.StatusOK, out)
}
