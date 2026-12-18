package raft

import "slices"

// Entry is one record of the replicated log.
type Entry struct {
	Term  uint64 `json:"term"`
	Index uint64 `json:"index"`
	Data  []byte `json:"data,omitempty"` // nil for the no-op a new leader writes
}

// Snapshot stands for every entry up to Index: the state machine's state
// once they were applied.
type Snapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data"`
}

// raftLog is the entries after the snapshot, in memory. Entry i is at
// entries[i-snapIndex-1].
type raftLog struct {
	snapIndex, snapTerm uint64
	entries             []Entry
}

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term is the term of entry i, if the log still knows it: entries folded
// into the snapshot, other than its last, are forgotten.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, true
	case i < l.snapIndex || i > l.lastIndex():
		return 0, false
	}
	return l.entries[i-l.snapIndex-1].Term, true
}

func (l *raftLog) matchTerm(i, term uint64) bool {
	t, ok := l.term(i)
	return ok && t == term
}

// slice copies entries lo to hi-1. A message or a Ready never shares the
// log's backing array, which a later truncation would write over.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	return slices.Clone(l.entries[lo-l.snapIndex-1 : hi-l.snapIndex-1])
}

// truncateAndAppend cuts the log after the entry before es[0], then
// appends es.
func (l *raftLog) truncateAndAppend(es []Entry) {
	l.entries = append(l.entries[:es[0].Index-l.snapIndex-1], es...)
}

// compact folds the entries up to i into the snapshot.
func (l *raftLog) compact(i, term uint64) {
	if i >= l.lastIndex() {
		l.entries = nil
	} else {
		l.entries = slices.Clone(l.entries[i-l.snapIndex:])
	}
	l.snapIndex, l.snapTerm = i, term
}
