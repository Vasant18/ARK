package raft

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The simulator runs a cluster from a seed: messages delayed, reordered,
// dropped and duplicated; nodes crashed, losing all but their disk, and
// restarted; the network split and healed; entries proposed and logs
// compacted. Raft's safety properties are checked after every step, and a
// failing seed replays exactly:
//
//	VAULTMESH_SEED=1234 go test ./raft -run TestSimulation -v

// disk is what a node keeps through a crash: what each Ready persisted,
// folded in as the WAL folds it.
type disk struct{ Stored }

func (d *disk) save(rd Ready) error { return apply(&d.Stored, rd) }

// machine is the state machine: a hash chain over every entry applied, so
// two machines agree on an index only if they applied the same entries up
// to it.
type machine struct {
	index  uint64
	digest [32]byte
}

func (m *machine) apply(e Entry) {
	h := sha256.New()
	h.Write(m.digest[:])
	binary.Write(h, binary.BigEndian, [2]uint64{e.Index, e.Term})
	h.Write(e.Data)
	copy(m.digest[:], h.Sum(nil))
	m.index = e.Index
}

func (m machine) encode() []byte {
	return binary.BigEndian.AppendUint64(m.digest[:], m.index)
}

func decode(b []byte) machine {
	var m machine
	copy(m.digest[:], b[:32])
	m.index = binary.BigEndian.Uint64(b[32:])
	return m
}

type simNode struct {
	id   uint64
	core *Node // nil while crashed
	disk disk
	sm   machine
}

type inflight struct {
	at, seq int
	m       Message
}

type sim struct {
	t     testing.TB
	seed  uint64
	rng   *rand.Rand
	peers []uint64
	nodes map[uint64]*simNode
	now   int
	seq   int
	net   []inflight
	group map[uint64]int // nodes talk only within a group
	// faults
	drop, dup            float64
	crashRate            float64 // per step; a reboot (a crash and an instant restart) is as likely
	batch                int     // MaxEntries: small batches replicate logs in pieces
	preVote, checkQuorum bool
	// reads asked and not yet answered: id → the highest index any node
	// had applied when it was asked, which the answer must cover
	reads  map[uint64]uint64
	readID uint64
	delay  int
	trace  []string
	// what the checks hold the cluster to
	leaderOf  map[uint64]uint64   // term → leader
	digestAt  map[uint64][32]byte // index → state machine digest after it
	committed map[uint64]uint64   // index → term of the entry applied there
	// by is, for each committed index, a term no earlier than the one it
	// was committed in: the lowest term of a node that applied it. Only
	// leaders of later terms must hold it; a stale leader cut off since
	// need not.
	by       map[uint64]uint64
	proposed int
	failed   string
	stats    map[string]int            // how much of each fault the seed threw
	onReady  func(id uint64, rd Ready) // sees every Ready, for tests of the WAL
}

func newSim(t testing.TB, seed uint64, size int) *sim {
	s := &sim{t: t, seed: seed, rng: rand.New(rand.NewPCG(seed, 0x5241_4654)), nodes: map[uint64]*simNode{}, group: map[uint64]int{},
		leaderOf: map[uint64]uint64{}, digestAt: map[uint64][32]byte{}, committed: map[uint64]uint64{}, by: map[uint64]uint64{}, stats: map[string]int{}}
	for i := range size {
		s.peers = append(s.peers, uint64(i+1))
	}
	s.drop = s.rng.Float64() * 0.15
	s.dup = s.rng.Float64() * 0.05
	s.delay = 1 + s.rng.IntN(6)
	s.crashRate = []float64{0.002, 0.006, 0.02}[s.rng.IntN(3)]
	s.batch = 1 + s.rng.IntN(4)
	s.preVote, s.checkQuorum = seed%4 == 1 || seed%4 == 3, seed%4 >= 2
	s.reads = map[uint64]uint64{}
	for _, id := range s.peers {
		s.nodes[id] = &simNode{id: id}
		s.start(id)
	}
	return s
}

func (s *sim) logf(format string, a ...any) {
	s.trace = append(s.trace, fmt.Sprintf("t%-5d ", s.now)+fmt.Sprintf(format, a...))
	if len(s.trace) > 400 {
		s.trace = s.trace[len(s.trace)-300:]
	}
}

func (s *sim) fail(format string, a ...any) {
	if s.failed == "" {
		s.failed = fmt.Sprintf(format, a...)
	}
}

func (s *sim) start(id uint64) {
	n := s.nodes[id]
	core, err := New(Config{ID: id, Peers: s.peers, ElectionTicks: 10, HeartbeatTicks: 2, MaxEntries: s.batch, PreVote: s.preVote, CheckQuorum: s.checkQuorum,
		Rand: rand.New(rand.NewPCG(s.rng.Uint64(), id))},
		Stored{Hard: n.disk.Hard, Snapshot: n.disk.Snapshot, Entries: slices.Clone(n.disk.Entries)})
	if err != nil {
		s.fail("node %d does not start from its disk: %v", id, err)
		return
	}
	n.core, n.sm = core, machine{}
	s.logf("start %d (term %d, %d entries on disk)", id, n.disk.Hard.Term, len(n.disk.Entries))
	s.process(n)
}

func (s *sim) crash(id uint64) {
	s.nodes[id].core = nil
	s.stats["crash"]++
	s.logf("crash %d", id)
}

// process carries out a Ready: persist, then send, then apply.
func (s *sim) process(n *simNode) {
	rd := n.core.Ready()
	if s.onReady != nil {
		s.onReady(n.id, rd)
	}
	if err := n.disk.save(rd); err != nil {
		s.fail("node %d's disk: %v", n.id, err)
		return
	}
	for _, m := range rd.Messages {
		if s.rng.Float64() < s.drop {
			continue
		}
		copies := 1
		if s.rng.Float64() < s.dup {
			copies = 2
		}
		for range copies {
			s.seq++
			s.net = append(s.net, inflight{at: s.now + 1 + s.rng.IntN(s.delay), seq: s.seq, m: m})
		}
	}
	for _, rs := range rd.ReadStates {
		if min, ok := s.reads[rs.ID]; ok && rs.Index < min {
			s.fail("linearizability: node %d answers read %d at index %d, but entry %d was applied before it was asked", n.id, rs.ID, rs.Index, min)
		}
		delete(s.reads, rs.ID)
		s.stats["reads"]++
	}
	for _, id := range rd.DroppedReads {
		delete(s.reads, id)
	}
	if rd.Restore {
		n.sm = decode(rd.Snapshot.Data)
		if n.sm.index != rd.Snapshot.Index {
			s.fail("node %d restored a snapshot of %d labelled %d", n.id, n.sm.index, rd.Snapshot.Index)
		}
		s.logf("node %d restores the snapshot at %d", n.id, n.sm.index)
	}
	for _, e := range rd.Committed {
		if e.Index != n.sm.index+1 {
			s.fail("node %d applies %d after %d", n.id, e.Index, n.sm.index)
			return
		}
		n.sm.apply(e)
		if d, ok := s.digestAt[e.Index]; ok && d != n.sm.digest {
			s.fail("state machine safety: node %d applied a different history up to %d", n.id, e.Index)
		}
		s.digestAt[e.Index] = n.sm.digest
		if t, ok := s.committed[e.Index]; ok && t != e.Term {
			s.fail("state machine safety: node %d applied term %d at %d, others term %d", n.id, e.Term, e.Index, t)
		}
		s.committed[e.Index] = e.Term
		if b, ok := s.by[e.Index]; !ok || n.core.term < b {
			s.by[e.Index] = n.core.term
		}
	}
}

func (s *sim) deliver() {
	slices.SortFunc(s.net, func(a, b inflight) int {
		if a.at != b.at {
			return a.at - b.at
		}
		return a.seq - b.seq
	})
	k := 0
	for k < len(s.net) && s.net[k].at <= s.now {
		k++
	}
	due := s.net[:k]
	s.net = slices.Clone(s.net[k:])
	for _, f := range due {
		to := s.nodes[f.m.To]
		if to.core == nil || s.group[f.m.From] != s.group[f.m.To] {
			continue
		}
		if f.m.Type == MsgSnap {
			s.stats["snapshot sent"]++
		}
		to.core.Step(f.m)
		s.process(to)
	}
}

func (s *sim) up() []uint64 {
	var ids []uint64
	for _, id := range s.peers {
		if s.nodes[id].core != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

func (s *sim) down() []uint64 {
	var ids []uint64
	for _, id := range s.peers {
		if s.nodes[id].core == nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// fault does one random thing to the cluster, now and then.
func (s *sim) fault() {
	switch r := s.rng.Float64(); {
	case r < s.crashRate:
		if up := s.up(); len(up) > 0 {
			s.crash(up[s.rng.IntN(len(up))])
		}
	case r < 2*s.crashRate:
		// A reboot: back within the same term, with only its disk.
		if up := s.up(); len(up) > 0 {
			id := up[s.rng.IntN(len(up))]
			s.crash(id)
			s.start(id)
		}
	case r < 2*s.crashRate+0.024:
		if down := s.down(); len(down) > 0 {
			s.start(down[s.rng.IntN(len(down))])
		}
	case r < 2*s.crashRate+0.028:
		for _, id := range s.peers {
			s.group[id] = s.rng.IntN(2)
		}
		s.stats["partition"]++
		s.logf("partition %v", s.group)
	case r < 2*s.crashRate+0.038:
		clear(s.group)
		s.logf("heal")
	}
}

func (s *sim) propose() {
	for _, id := range s.up() {
		n := s.nodes[id]
		if n.core.state != Leader {
			continue
		}
		s.proposed++
		data := []byte(fmt.Sprintf("entry %d", s.proposed))
		if i, t, err := n.core.Propose(data); err == nil {
			s.logf("propose %q to %d: index %d term %d", data, id, i, t)
		}
		s.process(n)
		return
	}
}

// read asks a random node for a consistent read. Only a leader can take
// one; whatever it answers must cover every entry applied so far.
func (s *sim) read() {
	up := s.up()
	if len(up) == 0 {
		return
	}
	n := s.nodes[up[s.rng.IntN(len(up))]]
	var applied uint64
	for _, o := range s.nodes {
		applied = max(applied, o.sm.index)
	}
	s.readID++
	if n.core.ReadIndex(s.readID) == nil {
		s.reads[s.readID] = applied
	}
	s.process(n)
}

func (s *sim) compact() {
	up := s.up()
	if len(up) == 0 {
		return
	}
	n := s.nodes[up[s.rng.IntN(len(up))]]
	if n.sm.index > n.core.log.snapIndex+8 {
		if err := n.core.Compact(n.sm.index, n.sm.encode()); err != nil {
			s.fail("compact: %v", err)
		}
		s.logf("node %d compacts to %d", n.id, n.sm.index)
		s.process(n)
	}
}

func (s *sim) tick() {
	s.now++
	s.deliver()
	for _, id := range s.up() {
		s.nodes[id].core.Tick()
		s.process(s.nodes[id])
	}
}

// logOf is a node's log as the checks see it: in memory if it is up, on
// disk if not.
func (s *sim) logOf(n *simNode) raftLog {
	if n.core != nil {
		return n.core.log
	}
	l := raftLog{entries: n.disk.Entries}
	if n.disk.Snapshot != nil {
		l.snapIndex, l.snapTerm = n.disk.Snapshot.Index, n.disk.Snapshot.Term
	}
	return l
}

func (s *sim) check(full bool) {
	for _, id := range s.up() {
		n := s.nodes[id].core
		if n.state != Leader {
			continue
		}
		// Election safety: one leader a term.
		if l, ok := s.leaderOf[n.term]; ok && l != id {
			s.fail("election safety: %d and %d both led term %d", l, id, n.term)
		}
		s.leaderOf[n.term] = id
		// Leader completeness: a leader holds every committed entry.
		for i, t := range s.committed {
			if i <= n.log.snapIndex || n.term <= s.by[i] {
				continue
			}
			if got, ok := n.log.term(i); !ok || got != t {
				s.fail("leader completeness: leader %d of term %d lacks committed entry %d (term %d)", id, n.term, i, t)
			}
		}
	}
	if !full {
		return
	}
	// Log matching: two logs with an entry of the same term at an index
	// agree on everything before it.
	for a := range s.peers {
		for b := a + 1; b < len(s.peers); b++ {
			la, lb := s.logOf(s.nodes[s.peers[a]]), s.logOf(s.nodes[s.peers[b]])
			lo, hi := max(la.snapIndex, lb.snapIndex)+1, min(la.lastIndex(), lb.lastIndex())
			matched := false
			for i := hi; i >= lo && i > 0; i-- {
				ta, _ := la.term(i)
				tb, _ := lb.term(i)
				if ta == tb {
					matched = true
				} else if matched {
					s.fail("log matching: nodes %d and %d agree at a later index but not at %d", s.peers[a], s.peers[b], i)
				}
			}
		}
	}
}

// run takes the cluster through steps of chaos, then heals it and checks
// it still elects a leader and commits.
func (s *sim) run(steps int) {
	for step := 0; step < steps && s.failed == ""; step++ {
		s.fault()
		if s.rng.Float64() < 0.3 {
			s.propose()
		}
		if s.rng.Float64() < 0.02 {
			s.compact()
		}
		if s.rng.Float64() < 0.2 {
			s.read()
		}
		s.tick()
		s.check(step%20 == 0)
	}
	if s.failed != "" {
		return
	}
	// Liveness: with every node up and the network whole, a leader is
	// elected and a new entry reaches every state machine.
	for _, id := range s.down() {
		s.start(id)
	}
	clear(s.group)
	s.drop, s.dup = 0, 0
	s.logf("heal everything")
	// The entry goes to whoever leads; if that node stops leading its term
	// before the entry commits, it may be lost, and goes to the next one.
	var want, wantTerm, by uint64
	for range 2000 {
		if s.failed != "" {
			return
		}
		if want != 0 {
			if t, ok := s.committed[want]; ok && t != wantTerm {
				want = 0
			} else if n := s.nodes[by].core; !ok && (n == nil || n.state != Leader || n.term != wantTerm) {
				want = 0
			}
		}
		if want == 0 {
			for _, id := range s.up() {
				if n := s.nodes[id].core; n.state == Leader {
					if i, t, err := n.Propose([]byte("the last entry")); err == nil {
						want, wantTerm, by = i, t, id
						s.logf("propose the last entry to %d: index %d term %d", id, i, t)
						s.process(s.nodes[id])
					}
					break
				}
			}
		}
		s.tick()
		s.check(false)
		if want != 0 && s.allApplied(want) && s.committed[want] == wantTerm {
			s.check(true)
			return
		}
	}
	s.fail("liveness: no entry committed on every node within 2000 ticks of healing")
}

func (s *sim) allApplied(i uint64) bool {
	for _, id := range s.peers {
		if s.nodes[id].sm.index < i {
			return false
		}
	}
	return true
}

func (s *sim) report() string {
	return fmt.Sprintf("seed %d (%d nodes, drop %.2f, dup %.2f, delay ≤%d, crashes %.3f, batch %d, prevote %v, checkquorum %v): %s\nreplay: VAULTMESH_SEED=%d go test ./raft -run TestSimulation -v\nlast events:\n%s",
		s.seed, len(s.peers), s.drop, s.dup, s.delay, s.crashRate, s.batch, s.preVote, s.checkQuorum, s.failed, s.seed, strings.Join(s.trace[max(0, len(s.trace)-60):], "\n"))
}

func seeds() (from, n uint64) {
	if v, err := strconv.ParseUint(os.Getenv("VAULTMESH_SEED"), 10, 64); err == nil {
		return v, 1
	}
	if v, err := strconv.ParseUint(os.Getenv("VAULTMESH_SEEDS"), 10, 64); err == nil {
		return 1, v
	}
	return 1, 300
}

func TestSimulation(t *testing.T) {
	from, n := seeds()
	for seed := from; seed < from+n; seed++ {
		size := []int{3, 5}[seed%2]
		t.Run(fmt.Sprint("seed-", seed), func(t *testing.T) {
			t.Parallel()
			s := newSim(t, seed, size)
			s.run(3000)
			if s.failed != "" {
				t.Fatal(s.report())
			}
			if n == 1 {
				t.Logf("%d entries committed, %d terms led", len(s.committed), len(s.leaderOf))
			}
		})
	}
}
