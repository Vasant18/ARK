package node

import "github.com/Vasant18/ark/chunk"

// The store keeps the last journalSize changes, each numbered by the gen it
// brought the store to, so a caller that listed the store at some gen can ask for
// what happened since instead of listing it all again. The journal is in memory,
// so it starts empty when the store opens, which is also when the epoch changes.
const (
	journalSize = 1 << 16
	// maxChanges is the most one answer carries. Past it, listing is cheaper.
	maxChanges = 20000
)

// Change is one chunk arriving or leaving the store.
type Change struct {
	Chunk chunk.Hash `json:"chunk"`
	Add   bool       `json:"add"` // false: dropped or quarantined
}

// Changes is what happened to a store since a gen. Full says it cannot be
// told: the gen is of another epoch, or too long ago, or too much has happened.
type Changes struct {
	Gen     Gen      `json:"gen"` // the store's gen after the last change here
	Full    bool     `json:"full,omitempty"`
	Changes []Change `json:"changes"`
}

// changed counts a change in the gen and journals it. Both happen under one lock,
// so the journal holds every gen's change, in order.
func (s *Store) changed(h chunk.Hash, add bool) {
	s.jmu.Lock()
	n := s.changes.Add(1)
	s.journal[n%journalSize] = Change{Chunk: h, Add: add}
	s.jmu.Unlock()
}

// Changes returns what happened after gen since, in order, applied to a listing taken
// at since to give the store as it is now. Applying a change twice is harmless.
func (s *Store) Changes(since Gen) Changes {
	s.jmu.Lock()
	defer s.jmu.Unlock()
	cur := s.changes.Load()
	out := Changes{Gen: Gen{s.epoch, cur}, Changes: []Change{}}
	if since.Epoch != s.epoch || since.N > cur || cur-since.N > min(journalSize-1, maxChanges) {
		out.Full = true
		out.Changes = nil
		return out
	}
	for n := since.N + 1; n <= cur; n++ {
		out.Changes = append(out.Changes, s.journal[n%journalSize])
	}
	return out
}
