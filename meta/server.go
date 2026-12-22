package meta

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	mrand "math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/raft"
)

// Config is one metadata replica.
type Config struct {
	ID    uint64            // this replica's Raft id
	Peers map[uint64]string // every replica's Raft id → base URL, this one's included
	Dir   string            // where its write-ahead log lives
	Token string            // the cluster token, for the API
	// Key signs what this replica sends the others; PeerKeys are every
	// replica's public keys, this one's included, to check what arrives.
	Key      ed25519.PrivateKey
	PeerKeys map[uint64]ed25519.PublicKey
	// Tick is Raft's clock: an election takes 10 to 20 ticks, a heartbeat
	// goes every tick. 100 ms if unset.
	Tick time.Duration
	// CompactEvery is how many applied entries are folded into a snapshot
	// at a time. 1000 if unset.
	CompactEvery uint64
	// A storage node silent for SuspectAfter (5 s) is suspect, and for
	// DeadAfter (30 s) dead. The leader looks every DetectEvery (1 s).
	SuspectAfter, DeadAfter, DetectEvery time.Duration
	// Replicas is how many copies of each chunk repair keeps (3); it must
	// be what clients write with.
	Replicas int
	// The leader plans repairs every RepairEvery (2 s), lists a node's
	// chunks at most once every ListEvery (5 s), and gives each node up to
	// TasksPerBeat tasks a heartbeat (32), none again before TaskTimeout
	// (30 s).
	RepairEvery, ListEvery, TaskTimeout time.Duration
	TasksPerBeat                        int
	// A node's listing is kept up to date from what changed, and read in full
	// again every FullListEvery (10 min), since the changes are what the node
	// counted and the listing is what is on its disk.
	FullListEvery time.Duration
	// An upload's session lasts SessionTTL (24 h). The leader collects
	// every GCEvery (1 h): it condemns what no backup uses, and sweeps
	// what is still unused after Grace (24 h). Retention runs as often.
	SessionTTL, GCEvery, Grace time.Duration
}

var (
	// errLost means a proposal's entry was replaced by another leader's: it
	// did not take effect. Sending it again is safe.
	errLost = errors.New("the proposal was lost to a change of leader; send it again")
	// errUnknown means a snapshot overtook a proposal: it may or may not
	// have taken effect. Commands are idempotent, so sending it again is safe.
	errUnknown = errors.New("a snapshot overtook the proposal; send it again")
	errDropped = errors.New("the replica stopped leading before it could confirm the read; ask again")
	errStopped = errors.New("the metadata replica has stopped")
)

type waiter struct {
	term uint64
	res  chan error
}

type pendingRead struct {
	fn  func(*State)
	res chan error
}

// Server is one metadata replica. One goroutine owns the Raft node and the
// state; everything else reaches them through ops.
type Server struct {
	cfg    Config
	wal    *raft.WAL
	node   *raft.Node
	state  *State
	in     chan raft.Message
	ops    chan func()
	stop   chan struct{}
	done   chan struct{}
	peers  map[uint64]*sender
	saves  atomic.Uint64 // writes of the log, for the tests
	broken atomic.Pointer[error]
	det    *detector
	rep    *repairer
	gc     *collector
	// verifying holds, for each peer, the slots for its batches being read
	// before their signatures can be checked: a forged claim in one peer's
	// name cannot crowd out the others.
	verifying map[uint64]chan struct{}

	detectDone sync.WaitGroup

	// Owned by the loop.
	waiting   map[uint64]waiter
	reads     map[uint64]pendingRead
	confirmed []raft.ReadState
	applied   uint64
	nextRead  uint64

	mu     sync.Mutex
	status raft.Status
	// ledTerm is the term this replica last became leader in, and ledSince when it
	// did, by its own clock.
	ledTerm  uint64
	ledSince time.Time
}

// Open starts a replica from its log, and its loop and senders.
func Open(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.CompactEvery == 0 {
		cfg.CompactEvery = 1000
	}
	if cfg.SuspectAfter == 0 {
		cfg.SuspectAfter = 5 * time.Second
	}
	if cfg.DeadAfter == 0 {
		cfg.DeadAfter = 30 * time.Second
	}
	if cfg.DetectEvery == 0 {
		cfg.DetectEvery = time.Second
	}
	if cfg.Replicas == 0 {
		cfg.Replicas = 3
	}
	if cfg.RepairEvery == 0 {
		cfg.RepairEvery = 2 * time.Second
	}
	if cfg.ListEvery == 0 {
		cfg.ListEvery = 5 * time.Second
	}
	if cfg.TaskTimeout == 0 {
		cfg.TaskTimeout = 30 * time.Second
	}
	if cfg.TasksPerBeat == 0 {
		cfg.TasksPerBeat = 32
	}
	if cfg.SessionTTL == 0 {
		cfg.SessionTTL = 24 * time.Hour
	}
	if cfg.GCEvery == 0 {
		cfg.GCEvery = time.Hour
	}
	if cfg.Grace == 0 {
		cfg.Grace = 24 * time.Hour
	}
	if cfg.SessionTTL > MaxTTL {
		return nil, fmt.Errorf("meta: a session may last up to %v", MaxTTL)
	}
	if cfg.DeadAfter <= cfg.SuspectAfter {
		return nil, errors.New("meta: a node must be suspect before it is dead")
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("meta: replica %d is not one of its peers", cfg.ID)
	}
	if cfg.Key == nil {
		return nil, errors.New("meta: a replica needs its own key to sign with")
	}
	for id := range cfg.Peers {
		if len(cfg.PeerKeys[id]) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("meta: no public key for replica %d", id)
		}
	}
	if !cfg.Key.Public().(ed25519.PublicKey).Equal(cfg.PeerKeys[cfg.ID]) {
		return nil, errors.New("meta: this replica's key is not the one its peers know it by")
	}
	wal, stored, err := raft.OpenWAL(cfg.Dir)
	if err != nil {
		return nil, err
	}
	var seed [16]byte
	rand.Read(seed[:])
	peers := slices.Sorted(func(yield func(uint64) bool) {
		for id := range cfg.Peers {
			if !yield(id) {
				return
			}
		}
	})
	node, err := raft.New(raft.Config{
		ID: cfg.ID, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 256,
		Rand:    mrand.New(mrand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:]))),
		PreVote: true, CheckQuorum: true,
	}, stored)
	if err != nil {
		wal.Close()
		return nil, err
	}
	s := &Server{cfg: cfg, wal: wal, node: node, state: NewState(), in: make(chan raft.Message, 1024), ops: make(chan func()),
		stop: make(chan struct{}), done: make(chan struct{}), peers: map[uint64]*sender{},
		waiting: map[uint64]waiter{}, reads: map[uint64]pendingRead{},
		det: &detector{suspectAfter: cfg.SuspectAfter, deadAfter: cfg.DeadAfter}, rep: &repairer{}, gc: &collector{manifests: map[chunk.Hash][]chunk.Hash{}}, verifying: map[uint64]chan struct{}{}}
	client := &http.Client{Timeout: 5 * time.Second}
	for id, url := range cfg.Peers {
		if id != cfg.ID {
			s.peers[id] = newSender(url, cfg.ID, id, cfg.Key, cfg.Token, client)
			s.verifying[id] = make(chan struct{}, 2)
		}
	}
	if err := s.ready(); err != nil {
		s.closePeers()
		wal.Close()
		return nil, err
	}
	go s.run()
	s.detectDone.Add(3)
	go s.detect()
	go s.repairLoop()
	go s.gcLoop()
	return s, nil
}

// Close stops the replica. Its log stays, to start from again.
func (s *Server) Close() error {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	<-s.done
	s.detectDone.Wait()
	s.closePeers()
	return s.wal.Close()
}

func (s *Server) closePeers() {
	for _, p := range s.peers {
		p.close()
	}
}

func (s *Server) run() {
	defer close(s.done)
	t := time.NewTicker(s.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			s.node.Tick()
		case m := <-s.in:
			s.node.Step(m)
		case f := <-s.ops:
			f()
		}
		// Whatever else is waiting is handled before the log is written, so a
		// burst of proposals or messages costs one write and one fsync, and goes
		// out as one batch, instead of one each.
		s.drain()
		if err := s.ready(); err != nil {
			// The log could not be written: going on would promise what a
			// crash could take back.
			log.Printf("ark: metadata replica %d stops: %v", s.cfg.ID, err)
			s.broken.Store(&err)
			return
		}
		s.mu.Lock()
		s.status = s.node.Status()
		if s.status.State == raft.Leader && (s.ledSince.IsZero() || s.status.Term != s.ledTerm) {
			s.ledTerm, s.ledSince = s.status.Term, time.Now()
		}
		s.mu.Unlock()
	}
}

// leaderSince is when this replica last became leader, by its own clock.
func (s *Server) leaderSince() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ledSince
}

// maxDrain bounds how much is taken in before the log is written, so a flood
// cannot keep ticks, and the replies that wait on the write, from running.
const maxDrain = 256

// drain handles the messages and operations that are already waiting.
func (s *Server) drain() {
	for range maxDrain {
		select {
		case m := <-s.in:
			s.node.Step(m)
		case f := <-s.ops:
			f()
		default:
			return
		}
	}
}

func empty(rd raft.Ready) bool {
	return rd.HardState == nil && rd.Snapshot == nil && rd.From == 0 && len(rd.Messages) == 0 &&
		len(rd.Committed) == 0 && len(rd.ReadStates) == 0 && len(rd.DroppedReads) == 0
}

// ready carries out what Raft asks: persist, send, apply; then it answers
// whoever waits on what was applied, and compacts the log now and then.
func (s *Server) ready() error {
	for {
		rd := s.node.Ready()
		if empty(rd) {
			return nil
		}
		if err := s.wal.Save(rd); err != nil {
			return err
		}
		s.saves.Add(1)
		s.send(rd.Messages)
		if rd.Restore {
			st, err := Restore(rd.Snapshot.Data)
			if err != nil {
				return err
			}
			s.state, s.applied = st, rd.Snapshot.Index
			for i, w := range s.waiting {
				if i <= s.applied {
					w.res <- errUnknown
					delete(s.waiting, i)
				}
			}
		}
		for _, e := range rd.Committed {
			var res error
			if e.Data != nil {
				res = s.state.Apply(e.Data)
			}
			s.applied = e.Index
			if w, ok := s.waiting[e.Index]; ok {
				if w.term != e.Term {
					res = errLost
				}
				w.res <- res
				delete(s.waiting, e.Index)
			}
		}
		s.confirmed = append(s.confirmed, rd.ReadStates...)
		for _, id := range rd.DroppedReads {
			if r, ok := s.reads[id]; ok {
				r.res <- errDropped
				delete(s.reads, id)
			}
		}
		k := 0
		for ; k < len(s.confirmed) && s.confirmed[k].Index <= s.applied; k++ {
			if r, ok := s.reads[s.confirmed[k].ID]; ok {
				r.fn(s.state)
				r.res <- nil
				delete(s.reads, s.confirmed[k].ID)
			}
		}
		s.confirmed = s.confirmed[k:]
		if st := s.node.Status(); s.applied >= st.SnapshotIndex+s.cfg.CompactEvery {
			data, err := s.state.Snapshot()
			if err != nil {
				return err
			}
			if err := s.node.Compact(s.applied, data); err != nil {
				return err
			}
		}
	}
}

// do runs f in the loop, which owns the node and the state.
func (s *Server) do(ctx context.Context, f func()) error {
	if err := s.broken.Load(); err != nil {
		return *err
	}
	select {
	case s.ops <- f:
		return nil
	case <-s.done:
		return errStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Propose puts c in the log and waits until it is applied, returning what
// applying it said.
func (s *Server) Propose(ctx context.Context, c Command) error {
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	res := make(chan error, 1)
	if err := s.do(ctx, func() {
		i, t, err := s.node.Propose(data)
		if err != nil {
			res <- err
			return
		}
		s.waiting[i] = waiter{t, res}
	}); err != nil {
		return err
	}
	select {
	case err := <-res:
		return err
	case <-s.done:
		return errStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Read runs fn on the state once the leader has confirmed it still leads
// and has applied everything committed when the read was asked: what fn
// sees includes every write acknowledged before.
func (s *Server) Read(ctx context.Context, fn func(*State)) error {
	for {
		res := make(chan error, 1)
		if err := s.do(ctx, func() {
			s.nextRead++
			id := s.nextRead
			if err := s.node.ReadIndex(id); err != nil {
				res <- err
				return
			}
			s.reads[id] = pendingRead{fn, res}
		}); err != nil {
			return err
		}
		var err error
		select {
		case err = <-res:
		case <-s.done:
			return errStopped
		case <-ctx.Done():
			return ctx.Err()
		}
		if !errors.Is(err, raft.ErrNotReady) {
			return err
		}
		// A new leader: wait for its first entry to commit.
		select {
		case <-time.After(s.cfg.Tick):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Status is this replica's view, which may be stale: for display, not for
// decisions.
func (s *Server) Status() raft.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// LeaderURL is where this replica believes the leader is, or "".
func (s *Server) LeaderURL() string { return s.cfg.Peers[s.Status().Lead] }

func (s *Server) send(ms []raft.Message) {
	by := map[uint64][]raft.Message{}
	for _, m := range ms {
		by[m.To] = append(by[m.To], m)
	}
	for to, batch := range by {
		if p, ok := s.peers[to]; ok {
			p.send(batch)
		}
	}
}

// sender posts one peer's messages, a batch at a time. Raft copes with any
// message lost, so a peer too slow to keep up loses some, rather than
// holding up the loop.
type sender struct {
	url, token string
	from, to   uint64
	key        ed25519.PrivateKey
	http       *http.Client
	ch         chan []raft.Message
	done       chan struct{}
}

func newSender(url string, from, to uint64, key ed25519.PrivateKey, token string, client *http.Client) *sender {
	p := &sender{url: url, token: token, from: from, to: to, key: key, http: client, ch: make(chan []raft.Message, 256), done: make(chan struct{})}
	go p.run()
	return p
}

func (p *sender) send(ms []raft.Message) {
	select {
	case p.ch <- ms:
	default:
	}
}

func (p *sender) close() {
	close(p.ch)
	<-p.done
}

func (p *sender) run() {
	defer close(p.done)
	for batch := range p.ch {
		// Whatever else is waiting goes in the same request.
	more:
		for len(batch) < 1024 {
			select {
			case b, ok := <-p.ch:
				if !ok {
					break more
				}
				batch = append(batch, b...)
			default:
				break more
			}
		}
		for _, body := range pack(batch, maxRaftBody) {
			req, err := http.NewRequest(http.MethodPost, p.url+"/v1/raft", bytes.NewReader(body))
			if err != nil {
				continue
			}
			req.Header.Set("Authorization", "Bearer "+p.token)
			req.Header.Set(raftHeader, sign(p.key, p.from, p.to, time.Now(), body))
			req.Header.Set("Content-Type", "application/json")
			if resp, err := p.http.Do(req); err == nil {
				resp.Body.Close()
			}
		}
	}
}

// pack encodes messages into bodies no larger than limit, as many to a
// body as fit. A message too large for any body is dropped and logged:
// the state's caps keep a snapshot from ever being one.
func pack(ms []raft.Message, limit int) [][]byte {
	var out [][]byte
	body := []byte{'['}
	for _, m := range ms {
		b, err := json.Marshal(m)
		if err != nil {
			continue
		}
		if len(b)+2 > limit {
			log.Printf("ark: a %s message of %d bytes is over the %d a peer takes; dropped", m.Type, len(b), limit)
			continue
		}
		if len(body) > 1 && len(body)+len(b)+2 > limit {
			out = append(out, append(body, ']'))
			body = []byte{'['}
		}
		if len(body) > 1 {
			body = append(body, ',')
		}
		body = append(body, b...)
	}
	if len(body) > 1 {
		out = append(out, append(body, ']'))
	}
	return out
}

// authorized checks the cluster token, in constant time.
func authorized(r *http.Request, token string) bool {
	const prefix = "Bearer "
	got := r.Header.Get("Authorization")
	return len(got) > len(prefix) && got[:len(prefix)] == prefix &&
		subtle.ConstantTimeCompare([]byte(got[len(prefix):]), []byte(token)) == 1
}
