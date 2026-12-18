// Package raft is the Raft consensus algorithm, as a deterministic state
// machine: no goroutines, no clock, no network. The caller drives it with
// Tick and Step and carries out what Ready asks, in order:
//
//  1. persist the hard state, the snapshot and the entries, and sync;
//  2. send the messages;
//  3. apply the committed entries.
//
// Nothing is sent before it is on disk, so a node never promises what a
// crash could make it forget. Because the core does nothing by itself, a
// simulator can run a whole cluster from a seed, and a failure replays
// exactly.
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// None is no node.
const None uint64 = 0

// State is a node's role.
type State int

const (
	Follower State = iota
	Candidate
	Leader
	PreCandidate // asking whether it could win, before it raises the term
)

func (s State) String() string {
	return [...]string{"follower", "candidate", "leader", "pre-candidate"}[s]
}

// MsgType is what a message is.
type MsgType int

const (
	MsgVote     MsgType = iota // a candidate asks for a vote
	MsgVoteResp                // a vote, or a refusal
	MsgApp                     // a leader's entries, or a heartbeat
	MsgAppResp                 // a follower's answer to MsgApp or MsgSnap
	MsgSnap                    // a leader's snapshot, for a follower too far behind
	MsgPreVote                 // would you vote for me in the next term?
	MsgPreVoteResp
)

func (t MsgType) String() string {
	return [...]string{"vote", "vote-resp", "app", "app-resp", "snap", "pre-vote", "pre-vote-resp"}[t]
}

// Message is what nodes send each other.
type Message struct {
	Type MsgType `json:"type"`
	From uint64  `json:"from"`
	To   uint64  `json:"to"`
	Term uint64  `json:"term"`
	// Index and LogTerm are, in MsgVote, the candidate's last entry; in
	// MsgApp, the entry before Entries. In MsgAppResp, Index is the last
	// entry the follower now matches the leader up to.
	Index    uint64    `json:"index"`
	LogTerm  uint64    `json:"log_term"`
	Entries  []Entry   `json:"entries,omitempty"`
	Commit   uint64    `json:"commit"`
	Reject   bool      `json:"reject,omitempty"`
	Hint     uint64    `json:"hint,omitempty"` // with Reject: where to try from
	Snapshot *Snapshot `json:"snapshot,omitempty"`
	// Seq is the leader's latest read, in MsgApp and MsgSnap, and echoed
	// back: a quorum echoing it confirms the leader still led after it.
	Seq uint64 `json:"seq,omitempty"`
}

// ReadState says a read may be answered once the state machine has applied
// Index: after the read was asked, a quorum still followed the leader.
type ReadState struct {
	ID    uint64
	Index uint64
}

type pendingRead struct{ id, index, seq uint64 }

// ErrNotReady means a new leader has not yet committed an entry of its own
// term, so it does not yet know how far the log is committed. Retry soon.
var ErrNotReady = errors.New("raft: the leader has no entry of its term committed yet")

// HardState is what must survive a crash besides the log.
type HardState struct {
	Term   uint64 `json:"term"`
	Vote   uint64 `json:"vote"`
	Commit uint64 `json:"commit"`
}

// Stored is what a node finds on disk when it starts.
type Stored struct {
	Hard     HardState
	Snapshot *Snapshot
	Entries  []Entry // those after the snapshot, in order
}

// Ready is what the caller must do, in this order: persist HardState,
// Snapshot, and the log from From on (cutting what was there), and sync;
// send Messages; then apply Committed, or first load Snapshot into the
// state machine if Restore is set.
type Ready struct {
	HardState *HardState
	Snapshot  *Snapshot
	Restore   bool
	// From is where the stored log must be cut before Entries are added;
	// 0 when it is unchanged. Entries may be empty: a cut alone.
	From      uint64
	Entries   []Entry
	Messages  []Message
	Committed []Entry
	// ReadStates are reads now confirmed; DroppedReads are reads this node
	// will never confirm, because it stopped leading. Retry those.
	ReadStates   []ReadState
	DroppedReads []uint64
}

// Config is one node's place in the cluster.
type Config struct {
	ID    uint64
	Peers []uint64 // every voter, this node included
	// ElectionTicks is the shortest election timeout; each one is drawn
	// from [ElectionTicks, 2×ElectionTicks). HeartbeatTicks is how often a
	// leader sends.
	ElectionTicks  int
	HeartbeatTicks int
	// MaxEntries bounds the entries in one MsgApp.
	MaxEntries int
	// Rand draws election timeouts. A simulator seeds it.
	Rand *rand.Rand
	// PreVote has a node whose election timer runs out ask first whether it
	// could win, so one coming back from a partition does not raise the
	// term and depose a leader the rest still follow.
	PreVote bool
	// CheckQuorum has a leader step down when it has not heard from a quorum
	// within an election timeout, and a follower that has heard from its
	// leader within one ignore requests to vote.
	CheckQuorum bool
}

// ErrNotLeader means a proposal reached a node that cannot take it.
type ErrNotLeader struct{ Leader uint64 }

func (e ErrNotLeader) Error() string {
	if e.Leader == None {
		return "not the leader, and no leader is known"
	}
	return fmt.Sprintf("not the leader; node %d is", e.Leader)
}

type progress struct{ match, next uint64 }

// Node is one Raft node.
type Node struct {
	cfg    Config
	quorum int

	term, vote, lead uint64
	state            State
	log              raftLog
	snap             *Snapshot // the latest, sent to followers too far behind
	commit, applied  uint64
	votes            map[uint64]bool
	prs              map[uint64]*progress

	electionElapsed, timeout, heartbeatElapsed int

	// As leader: who has answered since the last quorum check, the latest
	// read, the highest read each follower echoed, reads waiting for a
	// quorum, and what Ready has yet to report.
	active       map[uint64]bool
	readSeq      uint64
	acked        map[uint64]uint64
	reads        []pendingRead
	readStates   []ReadState
	droppedReads []uint64

	msgs      []Message
	prevHard  HardState
	dirtyFrom uint64 // the lowest log index changed since the last Ready
	newSnap   bool
	restore   bool
}

// New starts a node from what it stored.
func New(cfg Config, st Stored) (*Node, error) {
	switch {
	case cfg.ID == None || !slices.Contains(cfg.Peers, cfg.ID):
		return nil, errors.New("raft: the node's id must be one of its peers, and not 0")
	case cfg.ElectionTicks < 2 || cfg.HeartbeatTicks < 1 || cfg.HeartbeatTicks >= cfg.ElectionTicks:
		return nil, errors.New("raft: need 1 ≤ heartbeat ticks < election ticks, and election ticks ≥ 2")
	case cfg.MaxEntries < 1:
		return nil, errors.New("raft: MaxEntries must be at least 1")
	case cfg.Rand == nil:
		return nil, errors.New("raft: Rand must be set")
	}
	n := &Node{cfg: cfg, quorum: len(cfg.Peers)/2 + 1}
	if s := st.Snapshot; s != nil {
		n.snap = s
		n.log.snapIndex, n.log.snapTerm = s.Index, s.Term
	}
	for i, e := range st.Entries {
		if e.Index != n.log.snapIndex+uint64(i)+1 {
			return nil, fmt.Errorf("raft: stored entry %d is not the one after %d", e.Index, n.log.snapIndex+uint64(i))
		}
	}
	n.log.entries = slices.Clone(st.Entries)
	n.term, n.vote, n.commit = st.Hard.Term, st.Hard.Vote, st.Hard.Commit
	if n.commit > n.log.lastIndex() || n.commit < n.log.snapIndex {
		n.commit = max(n.log.snapIndex, min(n.commit, n.log.lastIndex()))
	}
	n.applied = n.log.snapIndex
	n.prevHard = st.Hard
	if n.snap != nil {
		// The state machine starts empty: it loads the snapshot first.
		n.newSnap, n.restore = false, true
	}
	n.becomeFollower(n.term, None)
	return n, nil
}

// Status is a node's view of the cluster.
type Status struct {
	ID, Term, Lead           uint64
	State                    State
	Commit, Applied          uint64
	LastIndex, SnapshotIndex uint64
}

func (n *Node) Status() Status {
	return Status{n.cfg.ID, n.term, n.lead, n.state, n.commit, n.applied, n.log.lastIndex(), n.log.snapIndex}
}

func (n *Node) hard() HardState { return HardState{n.term, n.vote, n.commit} }

// Ready collects what the caller must now persist, send and apply.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if hs := n.hard(); hs != n.prevHard {
		rd.HardState = &hs
		n.prevHard = hs
	}
	if n.newSnap || n.restore {
		s := *n.snap
		rd.Snapshot, rd.Restore = &s, n.restore
		n.newSnap = false
		if n.restore {
			n.restore = false
			n.applied = n.snap.Index
		}
	}
	if n.dirtyFrom != 0 {
		from := max(n.dirtyFrom, n.log.snapIndex+1)
		rd.From, rd.Entries = from, n.log.slice(from, n.log.lastIndex()+1)
		n.dirtyFrom = 0
	}
	if n.commit > n.applied {
		rd.Committed = n.log.slice(n.applied+1, n.commit+1)
		n.applied = n.commit
	}
	rd.ReadStates, n.readStates = n.readStates, nil
	rd.DroppedReads, n.droppedReads = n.droppedReads, nil
	return rd
}

func (n *Node) dirty(from uint64) {
	if n.dirtyFrom == 0 || from < n.dirtyFrom {
		n.dirtyFrom = from
	}
}

// send stamps a message with this node and its term, unless the message
// names a term itself, as a pre-vote does.
func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	if m.Term == 0 {
		m.Term = n.term
	}
	n.msgs = append(n.msgs, m)
}

func (n *Node) resetTimers() {
	n.electionElapsed, n.heartbeatElapsed = 0, 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

func (n *Node) becomeFollower(term, lead uint64) {
	if n.state == Leader {
		for _, r := range n.reads {
			n.droppedReads = append(n.droppedReads, r.id)
		}
		n.reads = nil
	}
	if term != n.term {
		n.term, n.vote = term, None
	}
	n.state, n.lead = Follower, lead
	n.resetTimers()
}

// preCampaign asks whether this node could win the next term, without
// entering it.
func (n *Node) preCampaign() {
	n.state, n.lead = PreCandidate, None
	n.votes = map[uint64]bool{n.cfg.ID: true}
	n.resetTimers()
	if n.quorum == 1 {
		n.campaign()
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.send(Message{Type: MsgPreVote, To: p, Term: n.term + 1, Index: n.log.lastIndex(), LogTerm: n.log.lastTerm()})
		}
	}
}

func (n *Node) campaign() {
	n.state, n.lead = Candidate, None
	n.term++
	n.vote = n.cfg.ID
	n.votes = map[uint64]bool{n.cfg.ID: true}
	n.resetTimers()
	if n.quorum == 1 {
		n.becomeLeader()
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.send(Message{Type: MsgVote, To: p, Index: n.log.lastIndex(), LogTerm: n.log.lastTerm()})
		}
	}
}

func (n *Node) becomeLeader() {
	n.state, n.lead = Leader, n.cfg.ID
	n.resetTimers()
	n.prs = map[uint64]*progress{}
	for _, p := range n.cfg.Peers {
		n.prs[p] = &progress{next: n.log.lastIndex() + 1}
	}
	n.active, n.acked, n.reads = map[uint64]bool{}, map[uint64]uint64{}, nil
	// A leader commits nothing from earlier terms by counting copies; an
	// entry of its own term, once committed, commits everything before it.
	n.appendEntry(nil)
	n.bcastAppend()
}

func (n *Node) appendEntry(data []byte) Entry {
	e := Entry{Term: n.term, Index: n.log.lastIndex() + 1, Data: data}
	n.log.entries = append(n.log.entries, e)
	n.dirty(e.Index)
	n.prs[n.cfg.ID].match = e.Index
	n.maybeCommit()
	return e
}

// Tick moves the node's clock on by one tick.
func (n *Node) Tick() {
	if n.state == Leader {
		n.heartbeatElapsed++
		n.electionElapsed++
		if n.cfg.CheckQuorum && n.electionElapsed >= n.cfg.ElectionTicks {
			n.electionElapsed = 0
			if !n.quorumActive() {
				n.becomeFollower(n.term, None)
				return
			}
		}
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.heartbeatElapsed = 0
			n.bcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.timeout {
		if n.cfg.PreVote {
			n.preCampaign()
		} else {
			n.campaign()
		}
	}
}

// quorumActive reports whether a quorum, this node included, answered
// since the last check, and starts the count again.
func (n *Node) quorumActive() bool {
	k := 1
	for p, ok := range n.active {
		if ok && p != n.cfg.ID {
			k++
		}
	}
	clear(n.active)
	return k >= n.quorum
}

// inLease reports whether this node has heard from a leader, or is one,
// within the last election timeout.
func (n *Node) inLease() bool {
	return n.state == Leader || (n.lead != None && n.electionElapsed < n.cfg.ElectionTicks)
}

// ReadIndex asks to answer a read, named id, consistently: the leader
// notes its commit index, then confirms with a quorum that it still leads.
// ReadStates in a later Ready say when; DroppedReads, if it stops leading.
func (n *Node) ReadIndex(id uint64) error {
	if n.state != Leader {
		return ErrNotLeader{n.lead}
	}
	if !n.log.matchTerm(n.commit, n.term) {
		return ErrNotReady
	}
	if n.quorum == 1 {
		n.readStates = append(n.readStates, ReadState{id, n.commit})
		return nil
	}
	n.readSeq++
	n.reads = append(n.reads, pendingRead{id, n.commit, n.readSeq})
	n.bcastAppend()
	return nil
}

// confirmReads releases, in order, the reads a quorum has acknowledged.
func (n *Node) confirmReads() {
	k := 0
	for ; k < len(n.reads); k++ {
		c := 1
		for p, s := range n.acked {
			if p != n.cfg.ID && s >= n.reads[k].seq {
				c++
			}
		}
		if c < n.quorum {
			break
		}
		n.readStates = append(n.readStates, ReadState{n.reads[k].id, n.reads[k].index})
	}
	n.reads = n.reads[k:]
}

// Propose adds data to the log, if this node leads. It returns the entry's
// index and term: the proposal took effect if and only if the entry
// committed at that index has that term.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.state != Leader {
		return 0, 0, ErrNotLeader{n.lead}
	}
	e := n.appendEntry(slices.Clone(data))
	n.bcastAppend()
	return e.Index, e.Term, nil
}

// Compact folds the entries up to index, already applied, into a snapshot
// of the state machine's state, data.
func (n *Node) Compact(index uint64, data []byte) error {
	if index <= n.log.snapIndex || index > n.applied {
		return fmt.Errorf("raft: cannot compact to %d: the snapshot is at %d, applied %d", index, n.log.snapIndex, n.applied)
	}
	t, _ := n.log.term(index)
	n.log.compact(index, t)
	n.snap = &Snapshot{Index: index, Term: t, Data: slices.Clone(data)}
	n.newSnap = true
	return nil
}

// Step takes in a message from another node. One from a node that is not
// a peer, or not addressed to this one, is dropped.
func (n *Node) Step(m Message) {
	if m.To != n.cfg.ID || m.From == n.cfg.ID || !slices.Contains(n.cfg.Peers, m.From) || (m.Type == MsgSnap && m.Snapshot == nil) {
		return
	}
	switch {
	case m.Term > n.term:
		// A pre-vote, or one granted, is about a term nobody has entered:
		// it moves no one's term.
		if m.Type == MsgPreVote || (m.Type == MsgPreVoteResp && !m.Reject) {
			break
		}
		// A node that heard from its leader just now does not let a
		// candidate depose it.
		if m.Type == MsgVote && n.cfg.CheckQuorum && n.inLease() {
			return
		}
		lead := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// A leader or candidate from an old term learns the new one.
		switch m.Type {
		case MsgApp, MsgSnap:
			n.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}
	switch m.Type {
	case MsgPreVote:
		// The same test as a vote, and no leader heard from lately; nothing
		// is recorded.
		if m.Term > n.term && n.upToDate(m) && !n.inLease() {
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Term: m.Term})
		} else {
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
	case MsgPreVoteResp:
		if n.state == PreCandidate && m.Term == n.term+1 {
			n.votes[m.From] = !m.Reject
			if granted(n.votes) >= n.quorum {
				n.campaign()
			}
		}
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		if n.state == Candidate {
			n.votes[m.From] = !m.Reject
			if granted(n.votes) >= n.quorum {
				n.becomeLeader()
			}
		}
	case MsgApp:
		n.becomeFollower(m.Term, m.From)
		n.handleAppend(m)
	case MsgSnap:
		n.becomeFollower(m.Term, m.From)
		n.handleSnapshot(m)
	case MsgAppResp:
		if n.state == Leader {
			n.handleAppResp(m)
		}
	}
}

func granted(votes map[uint64]bool) int {
	k := 0
	for _, v := range votes {
		if v {
			k++
		}
	}
	return k
}

func (n *Node) handleVote(m Message) {
	// One vote a term, and only for a log at least as up to date as ours:
	// so a leader always holds every committed entry.
	if (n.vote == None || n.vote == m.From) && n.upToDate(m) && n.state != Leader {
		n.vote = m.From
		n.electionElapsed = 0
		n.send(Message{Type: MsgVoteResp, To: m.From})
		return
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
}

func (n *Node) upToDate(m Message) bool {
	return m.LogTerm > n.log.lastTerm() || (m.LogTerm == n.log.lastTerm() && m.Index >= n.log.lastIndex())
}

func (n *Node) handleAppend(m Message) {
	if m.Index < n.commit {
		// Everything up to the commit index is already settled.
		n.send(Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Index: n.commit})
		return
	}
	if !n.log.matchTerm(m.Index, m.LogTerm) {
		hint := min(m.Index-1, n.log.lastIndex())
		n.send(Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Reject: true, Index: m.Index, Hint: hint})
		return
	}
	// Only an entry that conflicts cuts the log. An old message, overtaken
	// by a newer one, must not shorten what the newer one added.
	for i, e := range m.Entries {
		t, ok := n.log.term(e.Index)
		if ok && t == e.Term {
			continue
		}
		n.log.truncateAndAppend(m.Entries[i:])
		n.dirty(e.Index)
		break
	}
	lastNew := m.Index + uint64(len(m.Entries))
	if c := min(m.Commit, lastNew); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Index: lastNew})
}

func (n *Node) handleSnapshot(m Message) {
	s := m.Snapshot
	switch {
	case s.Index <= n.commit:
		n.send(Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Index: n.commit})
	case n.log.matchTerm(s.Index, s.Term):
		// The log already has it all: only the commit index moves.
		n.commit = s.Index
		n.send(Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Index: s.Index})
	default:
		n.log = raftLog{snapIndex: s.Index, snapTerm: s.Term}
		n.snap = &Snapshot{Index: s.Index, Term: s.Term, Data: slices.Clone(s.Data)}
		n.commit = s.Index
		n.restore = true
		n.dirty(s.Index + 1)
		n.send(Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Index: s.Index})
	}
}

func (n *Node) handleAppResp(m Message) {
	n.active[m.From] = true
	if m.Seq > n.acked[m.From] {
		n.acked[m.From] = m.Seq
		n.confirmReads()
	}
	pr := n.prs[m.From]
	if m.Reject {
		// Back up to where the follower's log may match, never below what
		// it is known to hold.
		if m.Index == pr.next-1 {
			pr.next = max(pr.match+1, min(pr.next-1, m.Hint+1))
			n.sendAppend(m.From)
		}
		return
	}
	if m.Index > pr.match {
		pr.match = m.Index
		pr.next = max(pr.next, m.Index+1)
		if n.maybeCommit() {
			n.bcastAppend()
			return
		}
	}
	if pr.next <= n.log.lastIndex() {
		n.sendAppend(m.From)
	}
}

// maybeCommit moves the commit index to the highest entry a quorum holds,
// if it is of this term, and reports whether it moved.
func (n *Node) maybeCommit() bool {
	matches := make([]uint64, 0, len(n.prs))
	for _, pr := range n.prs {
		matches = append(matches, pr.match)
	}
	slices.Sort(matches)
	idx := matches[len(matches)-n.quorum]
	if idx > n.commit && n.log.matchTerm(idx, n.term) {
		n.commit = idx
		return true
	}
	return false
}

func (n *Node) bcastAppend() {
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.sendAppend(p)
		}
	}
}

func (n *Node) sendAppend(to uint64) {
	pr := n.prs[to]
	prev := pr.next - 1
	prevTerm, ok := n.log.term(prev)
	if !ok {
		// Compacted away: the follower needs the snapshot.
		s := *n.snap
		n.send(Message{Type: MsgSnap, To: to, Snapshot: &s, Seq: n.readSeq})
		return
	}
	hi := min(n.log.lastIndex()+1, pr.next+uint64(n.cfg.MaxEntries))
	n.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: n.log.slice(pr.next, hi), Commit: n.commit, Seq: n.readSeq})
}
