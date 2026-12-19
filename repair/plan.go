// Package repair keeps every chunk on the R nodes placement picks for it.
// The metadata leader plans: from each node's inventory it works out which
// copies are missing and which are surplus, and hands each node its tasks.
// The nodes act: a node fetches a missing copy from one that holds it, and
// drops a surplus copy only after it has read and checked the chunk from
// every one of its placed holders. Make before break: no plan ever drops a
// copy before the chunk is whole where it belongs.
package repair

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/place"
)

// Kind is what a task asks.
type Kind string

const (
	Copy Kind = "copy" // fetch the chunk from one of Nodes, in order
	Drop Kind = "drop" // drop this copy, once every one of Nodes is read to hold it
	// Collect deletes a chunk swept in Round: the copy here, if it was
	// written before the task came.
	Collect Kind = "collect"
)

// Task is one thing for one node to do.
type Task struct {
	Kind  Kind           `json:"kind"`
	Chunk chunk.Hash     `json:"chunk"`
	Nodes []place.Member `json:"nodes,omitempty"`
	Round uint64         `json:"round,omitempty"`
	// Within is how long a collect may wait before the node drops it,
	// from the heartbeat whose answer carried it: less than the leader
	// waits before it finishes the sweep.
	Within time.Duration `json:"within,omitempty"`
}

// Member is the planner's view of one node in placement: every node not
// dead, the same nodes clients place chunks on.
type Member struct {
	place.Member
	// Writable is a node that is alive: it can take copies, and it is
	// heard often enough to be given tasks. A suspect node stays in
	// placement but is neither.
	Writable bool
	// Inv is what the node holds, or nil if the leader has not listed it
	// yet. Fresh means it was listed exactly and nothing changed since.
	Inv *Inventory
}

// Inventory is the chunks a node holds.
type Inventory struct {
	Chunks map[chunk.Hash]struct{}
	Fresh  bool
}

func (m *Member) holds(h chunk.Hash) bool {
	if m.Inv == nil {
		return false
	}
	_, ok := m.Inv.Chunks[h]
	return ok
}

// Report is the state of the cluster's copies, as the inventories have it.
type Report struct {
	Chunks int `json:"chunks"` // distinct chunks in the inventories
	// Under have fewer than R copies on the nodes in placement.
	Under int `json:"under"`
	// Misplaced have R copies or more, but not on all R of their nodes.
	Misplaced int `json:"misplaced"`
	// Surplus have copies beyond their R nodes.
	Surplus int `json:"surplus"`
	// Unlisted are nodes in placement whose inventory is not known yet,
	// and Stale those whose store changed since it was listed: until they
	// are listed afresh, the counts above may be off.
	Unlisted int `json:"unlisted"`
	Stale    int `json:"stale"`
	// Copies and Drops are the tasks the plan holds.
	Copies int `json:"copies"`
	Drops  int `json:"drops"`
	// Doomed are chunks being swept, which repair leaves alone.
	Doomed int `json:"doomed,omitempty"`
}

// Healthy is a cluster with every chunk on exactly its R nodes, as every
// node's inventory, listed afresh, says.
func (r Report) Healthy() bool {
	return r.Unlisted == 0 && r.Stale == 0 && r.Under == 0 && r.Misplaced == 0 && r.Surplus == 0
}

// Sources is how many holders a copy task names to fetch from.
const Sources = 3

// Plan is the tasks for each node, most urgent first, and the report.
type Plan struct {
	Tasks  map[string][]Task
	Report Report
}

// Make plans repairs for the members, keeping r copies of each chunk, or
// one on each member if there are fewer. Chunks doomed says are being
// swept: they get no copies and no drops, and count in no report but
// their own.
//
// A missing copy goes to the chunk's placed node that lacks it, if that
// node is writable and listed, from up to Sources holders, writable ones
// first. Chunks with the fewest copies come first. A surplus copy, on a
// holder outside the chunk's R nodes, is dropped only when all R are
// writable, freshly listed, and hold it.
func Make(members []Member, r int, doomed func(chunk.Hash) bool) Plan {
	ms := slices.Clone(members)
	slices.SortFunc(ms, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })
	r = min(r, len(ms))
	p := Plan{Tasks: map[string][]Task{}}
	byID := map[string]*Member{}
	var placed []place.Member
	universe := map[chunk.Hash]struct{}{}
	for i := range ms {
		m := &ms[i]
		byID[m.ID] = m
		placed = append(placed, m.Member)
		if m.Inv == nil {
			p.Report.Unlisted++
			continue
		}
		if !m.Inv.Fresh {
			p.Report.Stale++
		}
		maps.Copy(universe, m.Inv.Chunks)
	}
	if r == 0 {
		return p
	}
	type copyTask struct {
		to     string
		copies int
		t      Task
	}
	var copies []copyTask
	for _, h := range slices.SortedFunc(maps.Keys(universe), func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) }) {
		if doomed != nil && doomed(h) {
			p.Report.Doomed++
			continue
		}
		ranked := place.Rank(h, placed)
		wanted := ranked[:r]
		var holders []*Member
		for _, pm := range ranked {
			if m := byID[pm.ID]; m.holds(h) {
				holders = append(holders, m)
			}
		}
		// Writable holders first, then the rest, each in ranking order.
		slices.SortStableFunc(holders, func(a, b *Member) int {
			switch {
			case a.Writable == b.Writable:
				return 0
			case a.Writable:
				return -1
			}
			return 1
		})
		whole := true
		for _, pm := range wanted {
			w := byID[pm.ID]
			if w.holds(h) {
				if !w.Writable || !w.Inv.Fresh {
					whole = false
				}
				continue
			}
			whole = false
			if !w.Writable || w.Inv == nil {
				continue
			}
			var from []place.Member
			for _, src := range holders {
				if len(from) == Sources {
					break
				}
				from = append(from, src.Member)
			}
			copies = append(copies, copyTask{w.ID, len(holders), Task{Kind: Copy, Chunk: h, Nodes: from}})
		}
		p.Report.Chunks++
		surplus := false
		for _, m := range holders {
			if slices.ContainsFunc(wanted, func(pm place.Member) bool { return pm.ID == m.ID }) {
				continue
			}
			surplus = true
			if whole && m.Writable {
				p.Tasks[m.ID] = append(p.Tasks[m.ID], Task{Kind: Drop, Chunk: h, Nodes: slices.Clone(wanted)})
				p.Report.Drops++
			}
		}
		switch {
		case len(holders) < r:
			p.Report.Under++
		case !allHold(byID, wanted, h):
			p.Report.Misplaced++
		}
		if surplus {
			p.Report.Surplus++
		}
	}
	// Fewest copies first, then by chunk, so the order does not depend on
	// a map's.
	slices.SortStableFunc(copies, func(a, b copyTask) int { return cmp.Compare(a.copies, b.copies) })
	byNode := map[string][]Task{}
	for _, c := range copies {
		byNode[c.to] = append(byNode[c.to], c.t)
		p.Report.Copies++
	}
	for id, drops := range p.Tasks {
		byNode[id] = append(byNode[id], drops...)
	}
	p.Tasks = byNode
	return p
}

func allHold(byID map[string]*Member, wanted []place.Member, h chunk.Hash) bool {
	for _, pm := range wanted {
		if !byID[pm.ID].holds(h) {
			return false
		}
	}
	return true
}
