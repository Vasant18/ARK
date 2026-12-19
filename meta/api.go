package meta

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/raft"
)

// Handler serves the replica's HTTP API, behind the cluster token. Raft's
// own traffic must also be signed by the replica it is from:
//
//	POST /v1/raft             messages from the other replicas, signed
//	POST /v1/meta/members     add a storage node: {"id", "url"}
//	GET  /v1/meta/members     the storage nodes, read through the leader
//	POST /v1/meta/backups     record a backup: {"set", "id", "files", "bytes"}
//	GET  /v1/meta/backups     the backups, ?set= for one set
//	POST /v1/meta/heartbeat   a storage node's heartbeat: {"id", "stats", "repair"};
//	                          answered with its repair tasks: {"tasks"}
//	GET  /v1/meta/health      the leader's view of every node
//	GET  /v1/meta/repair      the leader's view of every chunk's copies
//	GET  /v1/meta/status      this replica's view of Raft, for display
//
// A replica that does not lead answers writes and reads with 421 and where
// the leader is, if it knows; with 503 if it does not.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/raft", s.raftIn)
	mux.HandleFunc("POST /v1/meta/members", s.addMember)
	mux.HandleFunc("GET /v1/meta/members", s.members)
	mux.HandleFunc("POST /v1/meta/backups", s.addBackup)
	mux.HandleFunc("GET /v1/meta/backups", s.backups)
	mux.HandleFunc("POST /v1/meta/heartbeat", s.heartbeat)
	mux.HandleFunc("GET /v1/meta/health", s.health)
	mux.HandleFunc("GET /v1/meta/repair", s.repairStatus)
	mux.HandleFunc("GET /v1/meta/status", s.statusOut)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r, s.cfg.Token) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="vaultmesh"`)
			reply(w, http.StatusUnauthorized, map[string]string{"error": "a cluster token is needed"})
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// NotLeader is what a replica that does not lead answers.
type NotLeader struct {
	Error  string `json:"error"`
	Leader string `json:"leader,omitempty"`
}

// fail answers an error with the status that tells a client what to do.
func (s *Server) fail(w http.ResponseWriter, err error) {
	var nl raft.ErrNotLeader
	switch {
	case errors.As(err, &nl) && s.cfg.Peers[nl.Leader] != "":
		reply(w, http.StatusMisdirectedRequest, NotLeader{Error: err.Error(), Leader: s.cfg.Peers[nl.Leader]})
	case errors.As(err, &nl), errors.Is(err, errLost), errors.Is(err, errUnknown), errors.Is(err, errDropped):
		reply(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	case errors.Is(err, ErrRefused):
		reply(w, http.StatusConflict, map[string]string{"error": err.Error()})
	case errors.Is(err, context.DeadlineExceeded):
		reply(w, http.StatusGatewayTimeout, map[string]string{"error": "no answer in time: the cluster may have no quorum"})
	default:
		reply(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
}

func timeout(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 10*time.Second)
}

// maxRaftBody bounds a batch, snapshots included; senders split batches to
// fit it, and the state's byte budget keeps a snapshot under it. Bodies
// read at once are bounded by Server.verifying, each by readWithin.
const (
	maxRaftBody = 16 << 20
	readWithin  = 5 * time.Second
)

func (s *Server) raftIn(w http.ResponseWriter, r *http.Request) {
	refuse := func() {
		reply(w, http.StatusUnauthorized, map[string]string{"error": "raft messages must be signed by the replica they are from"})
	}
	// The header is signed: no slot goes to a claim nobody made.
	c, err := parseClaim(r.Header.Get(raftHeader), s.cfg.PeerKeys, s.cfg.ID, time.Now(), maxRaftBody)
	if err != nil {
		refuse()
		return
	}
	slots := s.verifying[c.from]
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-time.After(time.Second):
		reply(w, http.StatusServiceUnavailable, map[string]string{"error": "too many batches being read from that replica"})
		return
	case <-r.Context().Done():
		return
	}
	// A slow sender loses its slot: a real peer sends a batch in well under
	// its own five-second timeout.
	http.NewResponseController(w).SetReadDeadline(time.Now().Add(readWithin))
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, c.length))
	if err != nil || c.matches(body) != nil {
		refuse()
		return
	}
	from := c.from
	var ms []raft.Message
	if err := json.Unmarshal(body, &ms); err != nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	for _, m := range ms {
		// A replica speaks only for itself.
		if m.To != s.cfg.ID || m.From != from {
			continue
		}
		select {
		case s.in <- m:
		case <-r.Context().Done():
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) addMember(w http.ResponseWriter, r *http.Request) {
	var m Member
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&m); err != nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := s.Propose(ctx, Command{Op: OpAddMember, At: time.Now().UTC(), Member: &Member{ID: m.ID, URL: m.URL}}); err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]string{"added": m.ID})
}

func (s *Server) members(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := timeout(r)
	defer cancel()
	var out []Member
	if err := s.Read(ctx, func(st *State) { out = st.MemberList() }); err != nil {
		s.fail(w, err)
		return
	}
	if out == nil {
		out = []Member{}
	}
	reply(w, http.StatusOK, out)
}

func (s *Server) addBackup(w http.ResponseWriter, r *http.Request) {
	var b Backup
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&b); err != nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ctx, cancel := timeout(r)
	defer cancel()
	if err := s.Propose(ctx, Command{Op: OpBackup, At: time.Now().UTC(), Backup: &b}); err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]chunk.Hash{"recorded": b.ID})
}

func (s *Server) backups(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := timeout(r)
	defer cancel()
	set := r.URL.Query().Get("set")
	var out []Backup
	if err := s.Read(ctx, func(st *State) { out = st.BackupList(set) }); err != nil {
		s.fail(w, err)
		return
	}
	if out == nil {
		out = []Backup{}
	}
	reply(w, http.StatusOK, out)
}

// ReplicaStatus is what GET /v1/meta/status says.
type ReplicaStatus struct {
	ID        uint64 `json:"id"`
	State     string `json:"state"`
	Term      uint64 `json:"term"`
	Leader    uint64 `json:"leader"`
	LeaderURL string `json:"leader_url,omitempty"`
	Commit    uint64 `json:"commit"`
	Applied   uint64 `json:"applied"`
	Snapshot  uint64 `json:"snapshot"`
	Broken    string `json:"broken,omitempty"`
}

func (s *Server) statusOut(w http.ResponseWriter, r *http.Request) {
	st := s.Status()
	out := ReplicaStatus{ID: st.ID, State: st.State.String(), Term: st.Term, Leader: st.Lead, LeaderURL: s.cfg.Peers[st.Lead],
		Commit: st.Commit, Applied: st.Applied, Snapshot: st.SnapshotIndex}
	if err := s.broken.Load(); err != nil {
		out.Broken = (*err).Error()
	}
	reply(w, http.StatusOK, out)
}
