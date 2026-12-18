package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// cluster is a hand-driven cluster: messages wait in a queue until a test
// delivers or drops them, so a scenario plays out exactly as written.
type cluster struct {
	t       *testing.T
	peers   []uint64
	batch   int
	opts    func(*Config)
	nodes   map[uint64]*Node // nil while crashed
	disks   map[uint64]*disk
	queue   []Message
	applied map[uint64]map[uint64]Entry // node → index → entry it applied
	reads   []ReadState                 // confirmed, by any node
	dropped []uint64
}

func newCluster(t *testing.T, size, batch int) *cluster {
	return newClusterWith(t, size, batch, nil)
}

func newClusterWith(t *testing.T, size, batch int, opts func(*Config)) *cluster {
	c := &cluster{t: t, batch: batch, opts: opts, nodes: map[uint64]*Node{}, disks: map[uint64]*disk{}, applied: map[uint64]map[uint64]Entry{}}
	for i := range size {
		c.peers = append(c.peers, uint64(i+1))
	}
	for _, id := range c.peers {
		c.disks[id] = &disk{}
		c.applied[id] = map[uint64]Entry{}
		c.start(id)
	}
	return c
}

func (c *cluster) start(id uint64) {
	d := c.disks[id]
	cfg := Config{ID: id, Peers: c.peers, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: c.batch, Rand: rand.New(rand.NewPCG(id, 1))}
	if c.opts != nil {
		c.opts(&cfg)
	}
	n, err := New(cfg, Stored{Hard: d.Hard, Snapshot: d.Snapshot, Entries: slices.Clone(d.Entries)})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = n
	c.process(id)
}

// crash stops a node. What it already sent is on the wire, and stays.
func (c *cluster) crash(id uint64) { c.nodes[id] = nil }

func (c *cluster) process(id uint64) {
	rd := c.nodes[id].Ready()
	if err := c.disks[id].save(rd); err != nil {
		c.t.Fatal(err)
	}
	c.queue = append(c.queue, rd.Messages...)
	c.reads = append(c.reads, rd.ReadStates...)
	c.dropped = append(c.dropped, rd.DroppedReads...)
	for _, e := range rd.Committed {
		c.applied[id][e.Index] = e
	}
}

func (c *cluster) campaign(id uint64) {
	c.nodes[id].campaign()
	c.process(id)
}

// elect has id campaign, over the links ok allows and without letting any
// entries through, until it leads: a term at a time, as a node whose
// voters already voted in its term must wait for the next.
func (c *cluster) elect(id uint64, ok func(Message) bool) {
	c.t.Helper()
	votes := func(m Message) bool { return (m.Type == MsgVote || m.Type == MsgVoteResp) && ok(m) }
	for range 3 {
		c.campaign(id)
		c.deliver(votes, nil)
		if c.nodes[id].state == Leader {
			return
		}
	}
	c.t.Fatalf("node %d was not elected: %v in term %d", id, c.nodes[id].state, c.nodes[id].term)
}

func (c *cluster) propose(id uint64, data string) {
	if _, _, err := c.nodes[id].Propose([]byte(data)); err != nil {
		c.t.Fatal(err)
	}
	c.process(id)
}

// deliver hands over, one at a time, the queued messages ok allows,
// including those they lead to, until none is left or stop says so. The
// rest stay queued.
func (c *cluster) deliver(ok func(Message) bool, stop func() bool) {
	for {
		i := slices.IndexFunc(c.queue, ok)
		if i < 0 || (stop != nil && stop()) {
			return
		}
		m := c.queue[i]
		c.queue = slices.Delete(c.queue, i, i+1)
		if n := c.nodes[m.To]; n != nil {
			n.Step(m)
			c.process(m.To)
		}
	}
}

func (c *cluster) drop(ok func(Message) bool) { c.queue = slices.DeleteFunc(c.queue, ok) }

// among allows messages between the given nodes only.
func among(ids ...uint64) func(Message) bool {
	return func(m Message) bool { return slices.Contains(ids, m.From) && slices.Contains(ids, m.To) }
}

func all(Message) bool { return true }

// agree fails if two nodes applied different entries at one index.
func (c *cluster) agree() {
	c.t.Helper()
	at := map[uint64]Entry{}
	for _, id := range c.peers {
		for i, e := range c.applied[id] {
			if o, ok := at[i]; ok && (o.Term != e.Term || string(o.Data) != string(e.Data)) {
				c.t.Fatalf("index %d: one node applied term %d %q, another term %d %q", i, o.Term, o.Data, e.Term, e.Data)
			}
			at[i] = e
		}
	}
}

func TestALeaderIsElectedAndEntriesCommit(t *testing.T) {
	c := newCluster(t, 3, 64)
	c.campaign(1)
	c.deliver(all, nil)
	if s := c.nodes[1].Status(); s.State != Leader || s.Term != 1 {
		t.Fatalf("%+v", s)
	}
	c.propose(1, "x")
	c.propose(1, "y")
	c.deliver(all, nil)
	for _, n := range c.nodes {
		n.Tick()
	}
	for _, id := range c.peers {
		c.process(id)
	}
	c.deliver(all, nil)
	for _, id := range c.peers {
		if e := c.applied[id][3]; string(e.Data) != "y" {
			t.Fatalf("node %d applied %+v at 3", id, c.applied[id])
		}
	}
}

// One vote a term, and it survives a crash: a node that voted, crashed and
// came back in the same term must not vote again.
func TestAVoteSurvivesACrash(t *testing.T) {
	c := newCluster(t, 3, 64)
	c.campaign(1)
	// Node 2 votes for 1; the vote is held on its way back.
	c.deliver(func(m Message) bool { return m.Type == MsgVote && m.To == 2 }, nil)
	c.drop(func(m Message) bool { return m.Type == MsgVote })
	c.crash(2)
	c.start(2)
	// Node 3 asks node 2 for the same term's vote.
	c.campaign(3)
	c.deliver(func(m Message) bool { return m.From == 3 && m.To == 2 || m.From == 2 && m.To == 3 }, nil)
	c.deliver(func(m Message) bool { return m.Type == MsgVoteResp && m.To == 1 }, nil)
	leaders := 0
	for _, id := range c.peers {
		if n := c.nodes[id]; n.state == Leader && n.term == 1 {
			leaders++
		}
	}
	if leaders > 1 {
		t.Fatal("two leaders in term 1: node 2 voted twice")
	}
}

// Figure 8 of the Raft paper: a leader must not commit an entry of an
// earlier term by counting its copies. If it did, a later leader could
// still overwrite the entry.
func TestAnOldTermsEntryIsNotCommittedByCountingCopies(t *testing.T) {
	c := newCluster(t, 5, 1)
	// Node 1 leads term 1, and its no-op commits everywhere.
	c.campaign(1)
	c.deliver(all, nil)
	for range 3 {
		c.nodes[1].Tick()
		c.process(1)
		c.deliver(all, nil)
	}
	// (a) Node 1 writes x at index 2, which reaches node 2 only; then it
	// crashes.
	c.propose(1, "x")
	c.deliver(among(1, 2), nil)
	c.drop(all)
	c.crash(1)
	// (b) Node 5 is elected by 3 and 4 and writes its no-op at index 2,
	// which reaches nobody; then it crashes.
	c.elect(5, among(3, 4, 5))
	c.drop(all)
	c.crash(5)
	// (c) Node 1 comes back and is elected by 2 and 3. It gets x to node 3,
	// so x is on a majority (1, 2, 3), but nothing of its own term is.
	c.start(1)
	c.elect(1, among(1, 2, 3))
	// Node 2 already has x and says so; node 3 gets x and stops there.
	has := func(id, i uint64, term uint64) bool { return c.nodes[id].log.matchTerm(i, term) }
	c.deliver(among(1, 2), nil)
	c.deliver(among(1, 3), func() bool { return has(3, 2, 1) })
	c.deliver(func(m Message) bool { return m.Type == MsgAppResp && m.From == 3 }, nil)
	if c.nodes[1].commit >= 2 {
		t.Fatal("node 1 committed x, an entry of an earlier term, by counting copies")
	}
	// (d) Node 1 crashes; node 5 comes back and is elected by 3 and 4 (its
	// last term beats theirs), and replaces x with its own entry.
	c.drop(all)
	c.crash(1)
	c.start(5)
	c.elect(5, among(3, 4, 5))
	c.deliver(among(3, 4, 5), nil)
	for range 4 {
		c.nodes[5].Tick()
		c.process(5)
		c.deliver(among(3, 4, 5), nil)
	}
	c.agree()
	if !has(3, 2, 2) {
		t.Fatal("node 5 did not take over index 2")
	}
}

// A follower commits only what it knows matches the leader: the commit
// index in a message counts only up to the last entry that message matched.
func TestAFollowerCommitsOnlyWhatMatches(t *testing.T) {
	st := Stored{Hard: HardState{Term: 2}, Entries: []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 2, Index: 3, Data: []byte("stale")}}}
	n, err := New(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 1, Rand: rand.New(rand.NewPCG(1, 1))}, st)
	if err != nil {
		t.Fatal(err)
	}
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, Index: 1, LogTerm: 1, Entries: []Entry{{Term: 1, Index: 2}}, Commit: 3})
	if n.commit != 2 {
		t.Fatalf("committed %d: past index 2, the last entry the leader's message matched", n.commit)
	}
}

// A message that is out of date, overtaken by a newer one, must not cut
// what the newer one added.
func TestAStaleAppendDoesNotShortenTheLog(t *testing.T) {
	n, _ := New(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 4, Rand: rand.New(rand.NewPCG(1, 1))}, Stored{})
	es := []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 1, Index: 3}}
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: es})
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: es[:1]})
	if n.log.lastIndex() != 3 {
		t.Fatalf("the log was cut to %d", n.log.lastIndex())
	}
}

// A follower too far behind gets the snapshot, and its state machine
// starts from it.
func TestAFollowerBehindASnapshotCatchesUp(t *testing.T) {
	c := newCluster(t, 3, 64)
	c.campaign(1)
	c.deliver(all, nil)
	c.crash(3)
	for i := range 20 {
		c.propose(1, string(rune('a'+i)))
		c.deliver(all, nil)
	}
	if err := c.nodes[1].Compact(c.nodes[1].applied, []byte("state at 21")); err != nil {
		t.Fatal(err)
	}
	c.process(1)
	c.start(3)
	for range 3 {
		c.nodes[1].Tick()
		c.process(1)
		c.deliver(all, nil)
	}
	d := c.disks[3]
	if d.Snapshot == nil || string(d.Snapshot.Data) != "state at 21" || c.nodes[3].commit < 21 {
		t.Fatalf("node 3: snapshot %+v, commit %d", d.Snapshot, c.nodes[3].commit)
	}
}

func TestConfigsAreChecked(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for what, cfg := range map[string]Config{
		"not a peer":       {ID: 4, Peers: []uint64{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 1, Rand: r},
		"id 0":             {ID: 0, Peers: []uint64{0, 1}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 1, Rand: r},
		"heartbeat ≥ term": {ID: 1, Peers: []uint64{1}, ElectionTicks: 3, HeartbeatTicks: 3, MaxEntries: 1, Rand: r},
		"no rand":          {ID: 1, Peers: []uint64{1}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 1},
	} {
		if _, err := New(cfg, Stored{}); err == nil {
			t.Errorf("%s: accepted", what)
		}
	}
	if _, err := New(Config{ID: 1, Peers: []uint64{1}, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntries: 1, Rand: r},
		Stored{Entries: []Entry{{Index: 2, Term: 1}}}); err == nil {
		t.Error("a stored log with a gap was accepted")
	}
}

// tickAll ticks every running node k times, delivering what ok allows
// after each tick and dropping the rest.
func (c *cluster) tickAll(k int, ok func(Message) bool) {
	for range k {
		for _, id := range c.peers {
			if c.nodes[id] != nil {
				c.nodes[id].Tick()
				c.process(id)
			}
		}
		c.deliver(ok, nil)
		c.drop(all)
	}
}

func except(id uint64) func(Message) bool {
	return func(m Message) bool { return m.From != id && m.To != id }
}

// With PreVote, a node cut off from the rest asks before it raises its
// term, is refused, and on rejoining leaves the leader be. Without it, the
// same node comes back with a higher term and deposes the leader.
func TestPreVoteKeepsARejoiningNodeFromDeposingTheLeader(t *testing.T) {
	for _, preVote := range []bool{true, false} {
		c := newClusterWith(t, 3, 64, func(cfg *Config) { cfg.PreVote, cfg.CheckQuorum = preVote, preVote })
		c.elect(1, all)
		c.tickAll(3, all)
		term := c.nodes[1].term
		c.tickAll(100, except(3)) // node 3 is cut off
		c.tickAll(30, all)
		switch {
		case preVote && (c.nodes[3].term != term || c.nodes[1].state != Leader || c.nodes[1].term != term):
			t.Fatalf("with pre-vote: node 3 at term %d, node 1 %v at term %d, was %d", c.nodes[3].term, c.nodes[1].state, c.nodes[1].term, term)
		case !preVote && c.nodes[1].term == term:
			t.Fatalf("without pre-vote the rejoining node should have raised the term; it is still %d", term)
		}
	}
}

// With CheckQuorum, a leader that hears from no quorum for an election
// timeout steps down, and so stops answering reads it cannot confirm.
func TestCheckQuorumStepsDownALeaderCutOff(t *testing.T) {
	c := newClusterWith(t, 3, 64, func(cfg *Config) { cfg.CheckQuorum = true })
	c.elect(1, all)
	c.tickAll(3, all)
	c.tickAll(25, except(1))
	if c.nodes[1].state == Leader {
		t.Fatal("a leader cut off from both followers still leads")
	}
}

// A read is confirmed only once a quorum answers after it was asked; a
// leader cut off never confirms it, and drops it when it stops leading.
func TestAReadWaitsForAQuorum(t *testing.T) {
	c := newCluster(t, 3, 64)
	c.campaign(1)
	if err := c.nodes[1].ReadIndex(1); err == nil {
		t.Fatal("a candidate took a read")
	}
	c.deliver(all, nil)
	c.tickAll(2, all)
	must(t, c.nodes[1].ReadIndex(7))
	c.process(1)
	if len(c.reads) != 0 {
		t.Fatal("a read was confirmed before any follower answered")
	}
	c.deliver(all, nil)
	if len(c.reads) != 1 || c.reads[0].ID != 7 || c.reads[0].Index != c.nodes[1].commit {
		t.Fatalf("confirmed %+v", c.reads)
	}
	// Cut off, the leader cannot confirm; once deposed, it drops the read.
	must(t, c.nodes[1].ReadIndex(8))
	c.process(1)
	c.drop(all)
	c.campaign(2)
	c.deliver(among(2, 3), nil)
	c.deliver(all, nil)
	if len(c.reads) != 1 || !slices.Contains(c.dropped, 8) {
		t.Fatalf("a deposed leader: confirmed %+v, dropped %v", c.reads, c.dropped)
	}
}

// A new leader cannot answer reads until an entry of its term commits: it
// does not yet know how far the log is committed.
func TestANewLeaderReadsOnlyOnceItsTermCommits(t *testing.T) {
	c := newCluster(t, 3, 64)
	c.elect(1, all)
	if err := c.nodes[1].ReadIndex(1); err != ErrNotReady {
		t.Fatalf("before its no-op committed: %v", err)
	}
	c.deliver(all, nil)
	if err := c.nodes[1].ReadIndex(2); err != nil {
		t.Fatalf("after: %v", err)
	}
}

// A pre-vote is refused by a node that still hears from its leader: here
// the link between nodes 1 and 3 is cut, so node 3 never hears the leader
// and asks node 2, which still does.
func TestAPreVoteIsRefusedWhileTheLeaderIsHeard(t *testing.T) {
	c := newClusterWith(t, 3, 64, func(cfg *Config) { cfg.PreVote, cfg.CheckQuorum = true, true })
	c.elect(1, all)
	c.tickAll(3, all)
	term := c.nodes[1].term
	cut13 := func(m Message) bool { return !among(1, 3)(m) }
	c.tickAll(60, cut13)
	if c.nodes[3].term != term || c.nodes[1].state != Leader || c.nodes[1].term != term {
		t.Fatalf("node 3 at term %d; node 1 %v at term %d, was %d", c.nodes[3].term, c.nodes[1].state, c.nodes[1].term, term)
	}
}
