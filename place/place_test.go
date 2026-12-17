package place

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/Vasant18/vaultmesh/chunk"
)

func members(n int) []Member {
	var ms []Member
	for i := range n {
		ms = append(ms, Member{ID: fmt.Sprintf("node-%d", i), URL: fmt.Sprintf("http://n%d", i)})
	}
	return ms
}

func hashes(n int) []chunk.Hash {
	var hs []chunk.Hash
	for i := range n {
		hs = append(hs, chunk.Sum([]byte(fmt.Sprint("chunk ", i))))
	}
	return hs
}

func ids(ms []Member) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.ID)
	}
	return out
}

// Each node holds close to its share: R/N of the chunks.
func TestChunksSpreadEvenly(t *testing.T) {
	ms := members(5)
	held := map[string]int{}
	const n, r = 20000, 3
	for _, h := range hashes(n) {
		for _, m := range Pick(h, ms, r) {
			held[m.ID]++
		}
	}
	want := float64(n*r) / 5
	for id, got := range held {
		if math.Abs(float64(got)-want)/want > 0.05 {
			t.Errorf("%s holds %d, want about %.0f", id, got, want)
		}
	}
}

// A node leaving moves only the chunks it held, and each of them gains
// exactly one new holder: the rest of its holders stay.
func TestALeavingNodeMovesOnlyItsChunks(t *testing.T) {
	ms := members(6)
	gone := ms[2]
	rest := slices.Delete(slices.Clone(ms), 2, 3)
	for _, h := range hashes(5000) {
		before, after := ids(Pick(h, ms, 3)), ids(Pick(h, rest, 3))
		if !slices.Contains(before, gone.ID) {
			if !slices.Equal(before, after) {
				t.Fatalf("%s moved, though %s did not hold it: %v → %v", h, gone.ID, before, after)
			}
			continue
		}
		kept := 0
		for _, id := range before {
			if slices.Contains(after, id) {
				kept++
			}
		}
		if kept != 2 {
			t.Fatalf("%s kept %d of its other holders: %v → %v", h, kept, before, after)
		}
	}
}

// A joining node takes about its share, and only from others.
func TestAJoiningNodeTakesItsShare(t *testing.T) {
	ms := members(4)
	grown := append(slices.Clone(ms), Member{ID: "node-new", URL: "http://new"})
	const n = 10000
	moved := 0
	for _, h := range hashes(n) {
		after := ids(Pick(h, grown, 3))
		if slices.Contains(after, "node-new") {
			moved++
		} else if !slices.Equal(ids(Pick(h, ms, 3)), after) {
			t.Fatalf("%s changed holders without the new node", h)
		}
	}
	if share := float64(moved) / n; math.Abs(share-0.6) > 0.03 {
		t.Fatalf("the new node took %.3f of the chunks, want about 3/5", share)
	}
}

// Placement depends on ids only, not on order or addresses.
func TestEveryoneComputesTheSamePlacement(t *testing.T) {
	ms := members(7)
	shuffled := slices.Clone(ms)
	slices.Reverse(shuffled)
	for i := range shuffled {
		shuffled[i].URL += "/moved"
	}
	for _, h := range hashes(500) {
		if !slices.Equal(ids(Rank(h, ms)), ids(Rank(h, shuffled))) {
			t.Fatal("placement depends on order or address")
		}
	}
}

func TestMemberListsAreChecked(t *testing.T) {
	for what, ms := range map[string][]Member{
		"none":      nil,
		"twice":     {{"a", "http://a"}, {"a", "http://b"}},
		"uppercase": {{"Node", "http://a"}},
		"no url":    {{"a", ""}},
		"slash":     {{"a/b", "http://a"}},
	} {
		if Check(ms) == nil {
			t.Errorf("%s: accepted", what)
		}
	}
	if err := Check(members(3)); err != nil {
		t.Fatal(err)
	}
}
