package meta

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
)

// The collection protocol, run against uploads that deduplicate, from a
// seed, one small step at a time, so every interleaving the steps allow
// can happen. The state machine is the real one; the nodes, the leader's
// steps and the network are models of what the code does:
//
//   - a client begins a session; for each chunk, if a live node holds it,
//     it counts on that copy and sends nothing, else it writes it to one or
//     two live nodes; then it writes its manifest and commits. A commit
//     refused as swept starts over in a new session;
//   - the leader reads the state and the manifests, and later, other steps
//     between, condemns what its listings hold that nothing uses, or after
//     the grace sweeps what is still unused, as of what it read;
//   - while a sweep is pending, it hands each live node whose listing holds
//     a doomed chunk a delete, which arrives some steps later; a node
//     deletes a copy only if it was written before the delete arrived, and
//     drops deletes that waited past Expire; the sweep finishes once every
//     live node was listed since it began without a doomed chunk, and no
//     delete has been handed out for TaskTimeout;
//   - backups are forgotten at random; nodes go down and come back.
//
// After every step: every chunk of every backup in the catalog, its
// manifest included, is on some node.
func TestCollectionNeverLosesACommittedChunk(t *testing.T) {
	var collected, refusedSwept, committed int
	for _, seed := range simSeeds(t, 300) {
		r, err := runGCSim(seed, simConfig{})
		if err != nil {
			t.Fatal(err)
		}
		collected += r.collected
		refusedSwept += r.swept
		committed += r.committed
	}
	t.Logf("%d backups committed, %d commits refused as swept, %d copies collected", committed, refusedSwept, collected)
	if collected == 0 || refusedSwept == 0 {
		t.Fatal("the simulation collected nothing, or never raced a sweep: it tests nothing")
	}
}

func simSeeds(t *testing.T, def int) []uint64 {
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

// The rules guard one another, so the test takes them away. A node's
// deletes expire before the leader's wait ends, so a delete held up, by a
// node down or slow, cannot land after its sweep has finished and a new
// upload has counted on the copy: without the expiry, seeds 13, 49, 89
// and 132 of the first 300 lose a chunk. A delete takes only copies
// written before it came, which stops most such losses even so: with
// neither rule, far more seeds lose one.
func TestEachRuleOfCollectionIsNeeded(t *testing.T) {
	seeds := simSeeds(t, 300)
	lost := map[string]int{}
	for what, cfg := range map[string]simConfig{
		"no expiry": {noExpire: true},
		"neither":   {noReceiptRule: true, noExpire: true},
	} {
		for _, seed := range seeds {
			if _, err := runGCSim(seed, cfg); err != nil {
				lost[what]++
			}
		}
		t.Logf("%s: %d of %d seeds lost a chunk", what, lost[what], len(seeds))
		if lost[what] == 0 {
			t.Errorf("%s: no seed lost a chunk", what)
		}
	}
	if lost["neither"] <= lost["no expiry"] {
		t.Errorf("the receipt rule saved nothing: %v", lost)
	}
}

// simConfig turns parts of the protocol off, to show each is needed.
type simConfig struct {
	noReceiptRule bool // delete copies written after the delete arrived
	noExpire      bool // keep deletes however long they wait
}

const (
	simNodes   = 3
	simClients = 3
	simChunks  = 10 // so uploads share chunks often
	simGrace   = 15 // steps
	simTimeout = 30 // the leader's TaskTimeout, in steps
	simExpire  = 20 // a node's Expire
	simDelay   = 8  // the most steps a delete is in flight
	simSteps   = 3000
)

type simDelete struct {
	h       chunk.Hash
	arrived int
}

type simNode struct {
	up      bool
	copies  map[chunk.Hash]int // chunk → the step it was written
	inbox   []simDelete
	transit []struct {
		simDelete
		at int // when it arrives
	}
}

type simClient struct {
	begun   bool
	session string
	chunks  []chunk.Hash
	next    int // of chunks, then the manifest, then the commit
	id      chunk.Hash
}

type simListing struct {
	at     int
	chunks map[chunk.Hash]bool
}

type simResult struct{ committed, swept, collected int }

type simFailure struct{ err error }

func runGCSim(seed uint64, cfg simConfig) (res simResult, err error) {
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(simFailure)
			if !ok {
				panic(r)
			}
			err = f.err
		}
	}()
	rng := rand.New(rand.NewPCG(seed, 99))
	s := NewState()
	step := 0
	at := func() time.Time { return t0.Add(time.Duration(step) * time.Second) }
	var trace []string
	note := func(format string, args ...any) {
		trace = append(trace, fmt.Sprintf("%4d ", step)+fmt.Sprintf(format, args...))
	}
	fail := func(format string, args ...any) {
		if len(trace) > 40 {
			trace = trace[len(trace)-40:]
		}
		panic(simFailure{fmt.Errorf("seed %d (VAULTMESH_SEED=%d), step %d: %s\nlast steps:\n%s", seed, seed, step, fmt.Sprintf(format, args...), strings.Join(trace, "\n"))})
	}
	apply := func(c Command) error {
		c.At = at()
		b, _ := json.Marshal(c)
		err := s.Apply(b)
		if err != nil && !errors.Is(err, ErrRefused) {
			fail("%s: %v", c.Op, err)
		}
		return err
	}
	universe := make([]chunk.Hash, simChunks)
	for i := range universe {
		universe[i] = chunk.Sum(fmt.Appendf(nil, "chunk %d", i))
	}
	nodes := make([]*simNode, simNodes)
	for i := range nodes {
		nodes[i] = &simNode{up: true, copies: map[chunk.Hash]int{}}
	}
	manifests := map[chunk.Hash][]chunk.Hash{}
	holds := func(h chunk.Hash, upOnly bool) bool {
		for _, n := range nodes {
			if _, ok := n.copies[h]; ok && (n.up || !upOnly) {
				return true
			}
		}
		return false
	}
	write := func(h chunk.Hash) bool {
		var up []*simNode
		for _, n := range nodes {
			if n.up {
				up = append(up, n)
			}
		}
		if len(up) == 0 {
			return false
		}
		rng.Shuffle(len(up), func(i, j int) { up[i], up[j] = up[j], up[i] })
		for _, n := range up[:1+rng.IntN(min(2, len(up)))] {
			if _, ok := n.copies[h]; !ok {
				n.copies[h] = step
			}
		}
		return true
	}
	clients := make([]*simClient, simClients)
	backups := 0
	sessions := 0
	newClient := func() *simClient {
		sessions++
		return &simClient{session: fmt.Sprintf("%032x", sessions)}
	}
	start := func(c *simClient) {
		c.next = 0
		c.chunks = nil
		for _, i := range rng.Perm(simChunks)[:1+rng.IntN(4)] {
			c.chunks = append(c.chunks, universe[i])
		}
	}
	for i := range clients {
		clients[i] = newClient()
		start(clients[i])
	}

	// The leader.
	lists := map[int]simListing{}
	type reading struct {
		seq       uint64
		refs      map[chunk.Hash]bool
		condemned *Condemned
	}
	var read *reading
	var lastGiven int
	sweepSeen := map[uint64]int{}

	clientStep := func(c *simClient) {
		switch {
		case !c.begun:
			err := apply(Command{Op: OpBegin, Session: c.session, TTL: time.Hour})
			switch {
			case err == nil:
				c.begun = true
			case !errors.Is(err, ErrSweeping):
				fail("a session refused: %v", err)
			}
		case c.next < len(c.chunks):
			h := c.chunks[c.next]
			if holds(h, true) {
				note("client %s: counts on %s", c.session[28:], h.String()[:6])
				c.next++
			} else if write(h) {
				note("client %s: puts %s", c.session[28:], h.String()[:6])
				c.next++
			}
		case c.next == len(c.chunks):
			backups++
			c.id = chunk.Sum(fmt.Appendf(nil, "manifest %d", backups))
			manifests[c.id] = slices.Clone(c.chunks)
			if write(c.id) {
				c.next++
			}
		default:
			err := apply(Command{Op: OpBackup, Session: c.session, Backup: &Backup{Set: "s", ID: c.id}})
			switch {
			case errors.Is(err, ErrSwept):
				res.swept++
				note("client %s: commit refused as swept", c.session[28:])
			case err != nil:
				fail("a commit refused: %v", err)
			default:
				res.committed++
				note("client %s: committed %s", c.session[28:], c.id.String()[:6])
			}
			next := newClient()
			*c = *next
			start(c)
		}
	}

	leaderStep := func() {
		pending := s.Pending()
		if len(pending) > 0 {
			var round uint64
			for _, rd := range pending {
				round = rd
			}
			if _, ok := sweepSeen[round]; !ok {
				sweepSeen[round] = step
			}
			for i, n := range nodes {
				l, listed := lists[i]
				if !n.up || !listed {
					continue
				}
				for _, h := range slices.SortedFunc(maps.Keys(pending), func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) }) {
					if l.chunks[h] {
						n.transit = append(n.transit, struct {
							simDelete
							at int
						}{simDelete{h: h}, step + 1 + rng.IntN(simDelay)})
						lastGiven = step
					}
				}
			}
			last := max(sweepSeen[round], lastGiven)
			if step-last < simTimeout {
				return
			}
			for i, n := range nodes {
				if !n.up {
					continue
				}
				l, listed := lists[i]
				if !listed || l.at <= sweepSeen[round] {
					return
				}
				for h := range pending {
					if l.chunks[h] {
						return
					}
				}
			}
			apply(Command{Op: OpSwept, Round: round})
			note("leader: round %d swept", round)
			return
		}
		if read == nil {
			// Read the state, then the manifests.
			rd := &reading{seq: s.Seq, refs: map[chunk.Hash]bool{}}
			if s.Condemned != nil {
				c := *s.Condemned
				rd.condemned = &c
			}
			for _, b := range s.BackupList("") {
				if !holds(b.ID, true) {
					return // the manifest cannot be read now
				}
				rd.refs[b.ID] = true
				for _, h := range manifests[b.ID] {
					rd.refs[h] = true
				}
			}
			read = rd
			return
		}
		rd := read
		read = nil
		if rd.condemned == nil {
			unused := map[chunk.Hash]bool{}
			for _, l := range lists {
				for h := range l.chunks {
					if !rd.refs[h] {
						unused[h] = true
					}
				}
			}
			if len(unused) > 0 {
				hs := slices.SortedFunc(maps.Keys(unused), func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) })
				if apply(Command{Op: OpCondemn, Round: s.Round + 1, Chunks: hs}) == nil {
					note("leader: condemned %d", len(hs))
				}
			}
			return
		}
		if at().Before(rd.condemned.At.Add(simGrace * time.Second)) {
			return
		}
		var still []chunk.Hash
		for _, h := range rd.condemned.Chunks {
			if !rd.refs[h] {
				still = append(still, h)
			}
		}
		if apply(Command{Op: OpSweep, TTL: simGrace * time.Second, Round: rd.condemned.Round, AsOf: rd.seq, Chunks: still}) == nil {
			note("leader: swept %d as of %d", len(still), rd.seq)
		} else {
			note("leader: sweep refused")
		}
	}

	nodeStep := func(n *simNode) {
		// Deliver what has arrived, then act on the oldest delete. A delete
		// arrives when its answer does, whether or not the node gets to it
		// then: no answer takes longer than simDelay.
		var stay []struct {
			simDelete
			at int
		}
		for _, d := range n.transit {
			if d.at <= step {
				d.arrived = d.at
				n.inbox = append(n.inbox, d.simDelete)
			} else {
				stay = append(stay, d)
			}
		}
		n.transit = stay
		if len(n.inbox) == 0 {
			return
		}
		d := n.inbox[0]
		n.inbox = n.inbox[1:]
		if !cfg.noExpire && step-d.arrived > simExpire {
			return
		}
		if w, ok := n.copies[d.h]; ok && (cfg.noReceiptRule || w < d.arrived) {
			delete(n.copies, d.h)
			res.collected++
			note("node: deleted %s", d.h.String()[:6])
		}
	}

	check := func() {
		for _, b := range s.BackupList("") {
			if !holds(b.ID, false) {
				fail("backup %s lost its manifest", b.ID.String()[:6])
			}
			for _, h := range manifests[b.ID] {
				if !holds(h, false) {
					fail("backup %s lost chunk %s", b.ID.String()[:6], h.String()[:6])
				}
			}
		}
	}

	for step = 1; step <= simSteps; step++ {
		switch k := rng.IntN(100); {
		case k < 30:
			clientStep(clients[rng.IntN(len(clients))])
		case k < 45:
			leaderStep()
		case k < 60:
			i := rng.IntN(simNodes)
			if nodes[i].up {
				l := simListing{at: step, chunks: map[chunk.Hash]bool{}}
				for h := range nodes[i].copies {
					l.chunks[h] = true
				}
				lists[i] = l
			}
		case k < 90:
			n := nodes[rng.IntN(simNodes)]
			if n.up {
				nodeStep(n)
			}
		case k < 95:
			if bs := s.BackupList(""); len(bs) > 0 {
				b := bs[rng.IntN(len(bs))]
				apply(Command{Op: OpForget, Set: b.Set, Backup: &Backup{ID: b.ID}})
				note("forgot %s", b.ID.String()[:6])
			}
		default:
			n := nodes[rng.IntN(simNodes)]
			up := 0
			for _, o := range nodes {
				if o.up {
					up++
				}
			}
			if !n.up || up > 1 {
				n.up = !n.up
				note("a node goes %s", map[bool]string{true: "up", false: "down"}[n.up])
			}
		}
		check()
	}
	return res, nil
}
