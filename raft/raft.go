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
)

func (s State) String() string { return [...]string{"follower", "candidate", "leader"}[s] }

// MsgType is what a message is.
type MsgType int

const (
	MsgVote     MsgType = iota // a candidate asks for a vote
	MsgVoteResp                // a vote, or a refusal
	MsgApp                     // a leader's entries, or a heartbeat
	MsgAppResp                 // a follower's answer to MsgApp or MsgSnap
	MsgSnap                    // a leader's snapshot, for a follower too far behind
)

func (t MsgType) String() string {
	return [...]string{"vote", "vote-resp", "app", "app-resp", "snap"}[t]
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
}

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
	return rd
}

func (n *Node) dirty(from uint64) {
	if n.dirtyFrom == 0 || from < n.dirtyFrom {
		n.dirtyFrom = from
	}
}

func (n *Node) send(m Message) {
	m.From, m.Term = n.cfg.ID, n.term
	n.msgs = append(n.msgs, m)
}

func (n *Node) resetTimers() {
	n.electionElapsed, n.heartbeatElapsed = 0, 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

func (n *Node) becomeFollower(term, lead uint64) {
	if term != n.term {
		n.term, n.vote = term, None
	}
	n.state, n.lead = Follower, lead
	n.resetTimers()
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
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.heartbeatElapsed = 0
			n.bcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.timeout {
		n.campaign()
	}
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
		}
		return
	}
	switch m.Type {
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
	upToDate := m.LogTerm > n.log.lastTerm() || (m.LogTerm == n.log.lastTerm() && m.Index >= n.log.lastIndex())
	if (n.vote == None || n.vote == m.From) && upToDate && n.state != Leader {
		n.vote = m.From
		n.electionElapsed = 0
		n.send(Message{Type: MsgVoteResp, To: m.From})
		return
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
}

func (n *Node) handleAppend(m Message) {
	if m.Index < n.commit {
		// Everything up to the commit index is already settled.
		n.send(Message{Type: MsgAppResp, To: m.From, Index: n.commit})
		return
	}
	if !n.log.matchTerm(m.Index, m.LogTerm) {
		hint := min(m.Index-1, n.log.lastIndex())
		n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index, Hint: hint})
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
	n.send(Message{Type: MsgAppResp, To: m.From, Index: lastNew})
}

func (n *Node) handleSnapshot(m Message) {
	s := m.Snapshot
	switch {
	case s.Index <= n.commit:
		n.send(Message{Type: MsgAppResp, To: m.From, Index: n.commit})
	case n.log.matchTerm(s.Index, s.Term):
		// The log already has it all: only the commit index moves.
		n.commit = s.Index
		n.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
	default:
		n.log = raftLog{snapIndex: s.Index, snapTerm: s.Term}
		n.snap = &Snapshot{Index: s.Index, Term: s.Term, Data: slices.Clone(s.Data)}
		n.commit = s.Index
		n.restore = true
		n.dirty(s.Index + 1)
		n.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
	}
}

func (n *Node) handleAppResp(m Message) {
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
		n.send(Message{Type: MsgSnap, To: to, Snapshot: &s})
		return
	}
	hi := min(n.log.lastIndex()+1, pr.next+uint64(n.cfg.MaxEntries))
	n.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: n.log.slice(pr.next, hi), Commit: n.commit})
}
