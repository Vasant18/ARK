package meta

import (
	"fmt"
	"testing"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/node"
)

// A node cannot make the leader hold more than happened by answering with more:
// its changes must fit the steps its gen took, in its own epoch, and in the size
// a node sends.
func TestAnAnswerOfChangesIsHeldToWhatTheGenAllows(t *testing.T) {
	since := node.Gen{Epoch: 7, N: 100}
	mk := func(n int, gen node.Gen) node.Changes {
		c := node.Changes{Gen: gen, Changes: make([]node.Change, n)}
		return c
	}
	good := []struct {
		name string
		c    node.Changes
	}{
		{"nothing happened", mk(0, since)},
		{"as many changes as steps", mk(5, node.Gen{Epoch: 7, N: 105})},
		{"fewer changes than steps", mk(2, node.Gen{Epoch: 7, N: 105})},
	}
	for _, tc := range good {
		if err := checkChanges(tc.c, since); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	bad := []struct {
		name string
		c    node.Changes
	}{
		{"more changes than steps", mk(6, node.Gen{Epoch: 7, N: 105})},
		{"changes with no steps", mk(1, since)},
		{"another epoch", mk(0, node.Gen{Epoch: 8, N: 105})},
		{"a gen before the one asked from", mk(0, node.Gen{Epoch: 7, N: 99})},
		{"more than a node sends", mk(node.MaxChanges+1, node.Gen{Epoch: 7, N: 100 + 2*node.MaxChanges})},
	}
	for _, tc := range bad {
		if err := checkChanges(tc.c, since); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

// Changes that keep adding chunks stop being applied once the listing is over what
// the leader lists.
func TestApplyingChangesStopsAtTheLeadersLimit(t *testing.T) {
	l := &listing{chunks: map[chunk.Hash]struct{}{}}
	n := 0
	over := false
	for !over && n < 2*maxListed {
		d := &node.Changes{Changes: make([]node.Change, 0, node.MaxChanges)}
		for range node.MaxChanges {
			d.Changes = append(d.Changes, node.Change{Chunk: chunk.Sum([]byte(fmt.Sprint(n))), Add: true})
			n++
		}
		over = !l.apply(d)
	}
	if !over || len(l.chunks) <= maxListed || len(l.chunks) > maxListed+node.MaxChanges {
		t.Errorf("%d chunks listed, over=%v", len(l.chunks), over)
	}
	// Removing brings it back under, and one add and one drop of a chunk cancel.
	l = &listing{chunks: map[chunk.Hash]struct{}{}}
	h := chunk.Sum([]byte("x"))
	if !l.apply(&node.Changes{Changes: []node.Change{{Chunk: h, Add: true}, {Chunk: h, Add: false}, {Chunk: h, Add: true}}}) || len(l.chunks) != 1 {
		t.Errorf("%v", l.chunks)
	}
}
