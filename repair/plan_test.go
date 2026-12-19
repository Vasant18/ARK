package repair

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/place"
)

func hashes(n int) []chunk.Hash {
	var out []chunk.Hash
	for i := range n {
		out = append(out, chunk.Sum(fmt.Appendf(nil, "chunk %d", i)))
	}
	return out
}

// cluster is n writable, freshly listed members holding nothing.
func cluster(n int) []Member {
	var ms []Member
	for i := range n {
		id := fmt.Sprintf("n%d", i)
		ms = append(ms, Member{Member: place.Member{ID: id, URL: "http://" + id}, Writable: true,
			Inv: &Inventory{Chunks: map[chunk.Hash]struct{}{}, Fresh: true}})
	}
	return ms
}

func byID(ms []Member, id string) *Member {
	for i := range ms {
		if ms[i].ID == id {
			return &ms[i]
		}
	}
	panic(id)
}

func placed(ms []Member) []place.Member {
	var out []place.Member
	for _, m := range ms {
		out = append(out, m.Member)
	}
	return out
}

// spread puts each chunk on its r nodes.
func spread(ms []Member, hs []chunk.Hash, r int) {
	for _, h := range hs {
		for _, pm := range place.Pick(h, placed(ms), r) {
			byID(ms, pm.ID).Inv.Chunks[h] = struct{}{}
		}
	}
}

func ids(ms []place.Member) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.ID)
	}
	return out
}

func TestAWholeClusterNeedsNothing(t *testing.T) {
	ms := cluster(5)
	spread(ms, hashes(50), 3)
	p := Make(ms, 3, nil)
	if !p.Report.Healthy() || len(p.Tasks) != 0 || p.Report.Chunks != 50 {
		t.Fatalf("%+v %v", p.Report, p.Tasks)
	}
	// A listing out of date proves nothing either way.
	ms[2].Inv.Fresh = false
	if p := Make(ms, 3, nil); p.Report.Healthy() || p.Report.Stale != 1 {
		t.Fatalf("healthy on a stale listing: %+v", p.Report)
	}
}

// A missing copy goes to the node that should have it, from the holders,
// writable first.
func TestAMissingCopyIsFetchedFromAHolder(t *testing.T) {
	ms := cluster(5)
	h := hashes(1)[0]
	spread(ms, []chunk.Hash{h}, 3)
	want := place.Pick(h, placed(ms), 3)
	delete(byID(ms, want[0].ID).Inv.Chunks, h)
	byID(ms, want[1].ID).Writable = false // suspect: still a source, but last
	p := Make(ms, 3, nil)
	ts := p.Tasks[want[0].ID]
	if len(p.Tasks) != 1 || len(ts) != 1 || ts[0].Kind != Copy || ts[0].Chunk != h {
		t.Fatalf("%v", p.Tasks)
	}
	if got := ids(ts[0].Nodes); !slices.Equal(got, []string{want[2].ID, want[1].ID}) {
		t.Fatalf("sources %v", got)
	}
	if p.Report.Under != 1 || p.Report.Copies != 1 {
		t.Fatalf("%+v", p.Report)
	}
}

// The chunks with the fewest copies are fetched first.
func TestTheFewestCopiesGoFirst(t *testing.T) {
	ms := cluster(3)
	hs := hashes(40)
	spread(ms, hs, 3)
	// Every chunk loses its copy on n0; even ones lose n1's too.
	for i, h := range hs {
		delete(ms[0].Inv.Chunks, h)
		if i%2 == 0 {
			delete(ms[1].Inv.Chunks, h)
		}
	}
	ts := Make(ms, 3, nil).Tasks["n0"]
	if len(ts) != 40 {
		t.Fatalf("%d tasks", len(ts))
	}
	for i, task := range ts {
		single := slices.Index(hs, task.Chunk)%2 == 0
		if (i < 20) != single {
			t.Fatalf("task %d is for a chunk with %d copies", i, map[bool]int{true: 1, false: 2}[single])
		}
	}
}

// No copy goes to a node that cannot take one, or whose holdings are
// unknown.
func TestNoCopyGoesWhereItCannotLand(t *testing.T) {
	for what, set := range map[string]func(*Member){
		"suspect":  func(m *Member) { m.Writable = false },
		"unlisted": func(m *Member) { m.Inv = nil },
	} {
		ms := cluster(4)
		h := hashes(1)[0]
		spread(ms, []chunk.Hash{h}, 3)
		target := byID(ms, place.Pick(h, placed(ms), 3)[0].ID)
		delete(target.Inv.Chunks, h)
		set(target)
		if p := Make(ms, 3, nil); len(p.Tasks) != 0 || p.Report.Healthy() {
			t.Errorf("%s: %v %+v", what, p.Tasks, p.Report)
		}
	}
}

// A copy outside the chunk's R nodes goes only once all R hold it, are
// writable and are freshly listed; and the drop names exactly them.
func TestASurplusCopyGoesOnlyOnceTheChunkIsWhole(t *testing.T) {
	setup := func() ([]Member, chunk.Hash, []place.Member, *Member) {
		ms := cluster(5)
		h := hashes(1)[0]
		spread(ms, []chunk.Hash{h}, 3)
		ranked := place.Rank(h, placed(ms))
		extra := byID(ms, ranked[4].ID)
		extra.Inv.Chunks[h] = struct{}{}
		return ms, h, ranked[:3], extra
	}
	ms, _, want, extra := setup()
	p := Make(ms, 3, nil)
	ts := p.Tasks[extra.ID]
	if len(p.Tasks) != 1 || len(ts) != 1 || ts[0].Kind != Drop || !slices.Equal(ts[0].Nodes, want) {
		t.Fatalf("%v", p.Tasks)
	}
	if p.Report.Surplus != 1 || p.Report.Under != 0 || p.Report.Misplaced != 0 {
		t.Fatalf("%+v", p.Report)
	}
	for what, set := range map[string]func([]Member, []place.Member, chunk.Hash){
		"a placed node lacks it": func(ms []Member, w []place.Member, h chunk.Hash) { delete(byID(ms, w[0].ID).Inv.Chunks, h) },
		"a placed node is stale": func(ms []Member, w []place.Member, _ chunk.Hash) { byID(ms, w[1].ID).Inv.Fresh = false },
		"a placed node suspect":  func(ms []Member, w []place.Member, _ chunk.Hash) { byID(ms, w[2].ID).Writable = false },
		"a placed node unlisted": func(ms []Member, w []place.Member, _ chunk.Hash) { byID(ms, w[0].ID).Inv = nil },
		"the holder is suspect": func(ms []Member, _ []place.Member, h chunk.Hash) {
			byID(ms, place.Rank(h, placed(ms))[4].ID).Writable = false
		},
	} {
		ms, h, want, _ := setup()
		set(ms, want, h)
		for _, ts := range Make(ms, 3, nil).Tasks {
			for _, task := range ts {
				if task.Kind == Drop {
					t.Errorf("%s: a drop was planned", what)
				}
			}
		}
	}
}

// A chunk being swept gets neither copies nor drops: repair would only
// write copies collection then has to delete again.
func TestADoomedChunkIsLeftAlone(t *testing.T) {
	ms := cluster(5)
	h := hashes(1)[0]
	spread(ms, []chunk.Hash{h}, 3)
	ranked := place.Rank(h, placed(ms))
	delete(byID(ms, ranked[0].ID).Inv.Chunks, h)
	byID(ms, ranked[4].ID).Inv.Chunks[h] = struct{}{}
	if p := Make(ms, 3, nil); len(p.Tasks) == 0 {
		t.Fatal("nothing to do even when not doomed")
	}
	p := Make(ms, 3, func(c chunk.Hash) bool { return c == h })
	if len(p.Tasks) != 0 || p.Report.Doomed != 1 || p.Report.Chunks != 0 {
		t.Fatalf("%v %+v", p.Tasks, p.Report)
	}
}

// Fewer members than R: every member keeps a copy.
func TestFewerMembersThanReplicas(t *testing.T) {
	ms := cluster(2)
	h := hashes(1)[0]
	ms[0].Inv.Chunks[h] = struct{}{}
	p := Make(ms, 3, nil)
	if ts := p.Tasks["n1"]; len(ts) != 1 || ts[0].Kind != Copy {
		t.Fatalf("%v", p.Tasks)
	}
	if p := Make(nil, 3, nil); len(p.Tasks) != 0 {
		t.Fatal("tasks for no members")
	}
}

// apply carries out a plan as the workers would, each task taking effect
// only if it would succeed: a copy if a named source holds the chunk, a
// drop if every named node does. ok, if given, decides whether each task
// gets done at all.
func apply(ms []Member, p Plan, ok func() bool) {
	for _, id := range slicesSortedKeys(p.Tasks) {
		m := byID(ms, id)
		for _, task := range p.Tasks[id] {
			if ok != nil && !ok() {
				continue
			}
			switch task.Kind {
			case Copy:
				if slices.ContainsFunc(task.Nodes, func(pm place.Member) bool { return byID(ms, pm.ID).holds(task.Chunk) }) {
					m.Inv.Chunks[task.Chunk] = struct{}{}
				}
			case Drop:
				if !slices.ContainsFunc(task.Nodes, func(pm place.Member) bool { return !byID(ms, pm.ID).holds(task.Chunk) }) {
					delete(m.Inv.Chunks, task.Chunk)
				}
			}
		}
	}
}

func slicesSortedKeys(m map[string][]Task) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func copies(ms []Member, h chunk.Hash) int {
	n := 0
	for i := range ms {
		if ms[i].holds(h) {
			n++
		}
	}
	return n
}

func seeds(t *testing.T, def int) []uint64 {
	if s := os.Getenv("VAULTMESH_SEED"); s != "" {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return []uint64{n}
	}
	n := def
	if s := os.Getenv("VAULTMESH_SEEDS"); s != "" {
		n, _ = strconv.Atoi(s)
	}
	var out []uint64
	for i := range n {
		out = append(out, uint64(i+1))
	}
	return out
}

// Random clusters: copies missing, surplus, nodes suspect, listings stale
// or unknown, tasks lost. Round after round, no chunk ever has fewer
// copies than it had or than R, whichever is fewer; no copy on a chunk's
// R nodes is ever dropped; and once every node is writable and listed, the
// cluster is whole within three rounds.
func TestPlansNeverLoseACopyAndConverge(t *testing.T) {
	for _, seed := range seeds(t, 500) {
		rng := rand.New(rand.NewPCG(seed, 7))
		n := 2 + rng.IntN(7)
		r := 1 + rng.IntN(4)
		ms := cluster(n)
		hs := hashes(1 + rng.IntN(60))
		for _, h := range hs {
			// Each chunk somewhere, on one to n nodes.
			for _, i := range rng.Perm(n)[:1+rng.IntN(n)] {
				ms[i].Inv.Chunks[h] = struct{}{}
			}
		}
		floor := map[chunk.Hash]int{}
		for _, h := range hs {
			floor[h] = min(copies(ms, h), r)
		}
		fail := func(round int, format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d (VAULTMESH_SEED=%d), %d nodes, r %d, round %d: %s", seed, seed, n, r, round, fmt.Sprintf(format, args...))
		}
		for round := range 30 {
			// The first rounds are rough; the last are calm.
			calm := round >= 20
			for i := range ms {
				ms[i].Writable, ms[i].Inv.Fresh = calm || rng.IntN(4) > 0, calm || rng.IntN(3) > 0
			}
			view := slices.Clone(ms)
			if !calm {
				for i := range view {
					if rng.IntN(6) == 0 {
						view[i].Inv = nil
					}
				}
			}
			p := Make(view, r, nil)
			for id, ts := range p.Tasks {
				for _, task := range ts {
					if task.Kind == Drop && slices.ContainsFunc(place.Pick(task.Chunk, placed(ms), r), func(pm place.Member) bool { return pm.ID == id }) {
						fail(round, "a drop of %s from %s, one of its R nodes", task.Chunk, id)
					}
				}
			}
			apply(ms, p, func() bool { return calm || rng.IntN(5) > 0 })
			for _, h := range hs {
				if got := copies(ms, h); got < floor[h] {
					fail(round, "chunk %s has %d copies, down from %d", h, got, floor[h])
				} else {
					floor[h] = min(got, r)
				}
			}
			if calm && round >= 21 {
				if p := Make(ms, r, nil); !p.Report.Healthy() || len(p.Tasks) != 0 {
					fail(round, "not whole after two calm rounds: %+v", p.Report)
				}
				break
			}
		}
		for _, h := range hs {
			want := place.Pick(h, placed(ms), r)
			if got := copies(ms, h); got != len(want) {
				fail(30, "chunk %s on %d nodes, want %d", h, got, len(want))
			}
		}
	}
}
