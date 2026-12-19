package meta

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
)

// st is a state with a set locked for a week and one backup in it,
// committed at t0.
func st(t *testing.T) (*State, chunk.Hash) {
	t.Helper()
	s := NewState()
	id := chunk.Sum([]byte("manifest"))
	for _, c := range []Command{
		{Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: 7 * 24 * time.Hour}},
		begin(1, t0),
		{Op: OpBackup, At: t0, Session: sid(1), Backup: &Backup{Set: "s", ID: id}},
	} {
		must(t, s.Apply(cmd(t, c)))
	}
	return s, id
}

func forget(id chunk.Hash, at time.Time) Command {
	return Command{Op: OpForget, At: at, Set: "s", Backup: &Backup{ID: id}}
}

// What a stolen token can ask, against a locked backup, and what comes of
// it: the backup stays, and stays locked as long.
func TestALockedBackupOutlivesEveryCall(t *testing.T) {
	s, id := st(t)
	until := t0.Add(7 * 24 * time.Hour)
	if bs := s.BackupList("s"); len(bs) != 1 || !bs[0].LockUntil.Equal(until) {
		t.Fatalf("%+v", bs)
	}
	attacks := map[string]Command{
		"forget it":                    forget(id, t0.Add(time.Hour)),
		"forget it a second before":    forget(id, until.Add(-time.Second)),
		"a policy with a shorter lock": {Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: time.Hour}},
		"a policy with no lock":        {Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{}},
		"a lock out of reach":          {Op: OpLock, At: t0, Set: "s", Backup: &Backup{ID: id}, LockUntil: t0.Add(MaxLock + time.Hour)},
	}
	for what, c := range attacks {
		if err := s.Apply(cmd(t, c)); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: %v", what, err)
		}
	}
	// A shorter lock is taken and changes nothing.
	must(t, s.Apply(cmd(t, Command{Op: OpLock, At: t0, Set: "s", Backup: &Backup{ID: id}, LockUntil: t0.Add(time.Hour)})))
	// Rules that keep only a newer backup: retention still keeps this one
	// while it is locked.
	must(t, s.Apply(cmd(t, Command{Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: 7 * 24 * time.Hour, KeepLast: 1}})))
	must(t, s.Apply(cmd(t, begin(2, t0.Add(time.Hour)))))
	must(t, s.Apply(cmd(t, Command{Op: OpBackup, At: t0.Add(time.Hour), Session: sid(2), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("newer"))}})))
	if got := s.Expired(until.Add(-time.Second)); len(got) != 0 {
		t.Fatalf("retention would forget %+v", got)
	}
	if got := s.Expired(until); len(got) != 1 || got[0].ID != id {
		t.Fatalf("once unlocked, retention would forget %+v", got)
	}
	if _, b := s.find("s", id); b == nil || !b.LockUntil.Equal(until) {
		t.Fatalf("after the attacks: %+v", s.BackupList("s"))
	}
	// Once the lock ends, it can go.
	must(t, s.Apply(cmd(t, forget(id, until))))
	if _, b := s.find("s", id); b != nil {
		t.Fatal("not forgotten once unlocked")
	}
}

// The same tree backed up again is one backup, but it is locked afresh:
// a set backed up daily, unchanged, stays locked.
func TestABackupCommittedAgainIsLockedAfresh(t *testing.T) {
	s, id := st(t)
	later := t0.Add(20 * 24 * time.Hour)
	must(t, s.Apply(cmd(t, Command{Op: OpBackup, At: later, Session: sid(7), Backup: &Backup{Set: "s", ID: id}})))
	bs := s.BackupList("s")
	if len(bs) != 1 || !bs[0].LockUntil.Equal(later.Add(7*24*time.Hour)) {
		t.Fatalf("%+v", bs)
	}
	// Sent again from long before, it shortens nothing.
	must(t, s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Session: sid(7), Backup: &Backup{Set: "s", ID: id}})))
	if !s.BackupList("s")[0].LockUntil.Equal(later.Add(7 * 24 * time.Hour)) {
		t.Fatal("an old commit shortened the lock")
	}
	r, err := Restore(must2(s.Snapshot()))
	must(t, err)
	if r.bytes != s.bytes {
		t.Fatalf("Apply counts %d, Restore %d", s.bytes, r.bytes)
	}
}

func must2(b []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return b
}

// A lock can be lengthened, a policy's too, and a longer policy locks the
// backups after it longer.
func TestLocksOnlyGrow(t *testing.T) {
	s, id := st(t)
	later := t0.Add(30 * 24 * time.Hour)
	must(t, s.Apply(cmd(t, Command{Op: OpLock, At: t0, Set: "s", Backup: &Backup{ID: id}, LockUntil: later})))
	if err := s.Apply(cmd(t, forget(id, later.Add(-time.Second)))); !errors.Is(err, ErrLocked) {
		t.Fatalf("%v", err)
	}
	must(t, s.Apply(cmd(t, Command{Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: 30 * 24 * time.Hour}})))
	must(t, s.Apply(cmd(t, begin(2, t0))))
	id2 := chunk.Sum([]byte("second"))
	must(t, s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Session: sid(2), Backup: &Backup{Set: "s", ID: id2}})))
	if _, b := s.find("s", id2); !b.LockUntil.Equal(later) {
		t.Fatalf("%v", b.LockUntil)
	}
	// A set with no policy locks nothing.
	must(t, s.Apply(cmd(t, begin(3, t0))))
	must(t, s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Session: sid(3), Backup: &Backup{Set: "free", ID: id2}})))
	must(t, s.Apply(cmd(t, Command{Op: OpForget, At: t0, Set: "free", Backup: &Backup{ID: id2}})))
}

func TestRetentionKeepsWhatItsRulesSay(t *testing.T) {
	var bs []Backup
	day := 24 * time.Hour
	// Two backups a day for 60 days, at 01:00 and 13:00.
	for d := range 60 {
		for _, h := range []time.Duration{1, 13} {
			at := t0.Truncate(day).Add(time.Duration(d)*day + h*time.Hour)
			bs = append(bs, Backup{Set: "s", ID: chunk.Sum([]byte(at.String())), At: at})
		}
	}
	newest := func(i int) chunk.Hash { return bs[len(bs)-1-i].ID }
	for what, c := range map[string]struct {
		p    Policy
		want []chunk.Hash
	}{
		"last 3": {Policy{KeepLast: 3}, []chunk.Hash{newest(0), newest(1), newest(2)}},
		// The newest of each of the last three days: the 13:00s.
		"daily 3":            {Policy{KeepDaily: 3}, []chunk.Hash{newest(0), newest(2), newest(4)}},
		"last 2 and daily 2": {Policy{KeepLast: 2, KeepDaily: 2}, []chunk.Hash{newest(0), newest(1), newest(2)}},
	} {
		keep := Keeps(bs, c.p)
		var got []chunk.Hash
		for h := range keep {
			got = append(got, h)
		}
		sort := func(hs []chunk.Hash) {
			slices.SortFunc(hs, func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) })
		}
		sort(got)
		sort(c.want)
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: kept %d, want %d", what, len(got), len(c.want))
		}
	}
	if n := len(Keeps(bs, Policy{KeepWeekly: 4})); n != 4 {
		t.Errorf("weekly 4: %d", n)
	}
	if n := len(Keeps(bs, Policy{KeepMonthly: 12})); n != 2 && n != 3 {
		t.Errorf("monthly 12 over 60 days: %d", n)
	}
	if n := len(Keeps(bs, Policy{Lock: time.Hour})); n != len(bs) {
		t.Errorf("no rules keeps everything: %d of %d", n, len(bs))
	}
}

// A backup goes in only through an open session, once; a session used, or
// expired, takes no other.
func TestABackupNeedsItsOwnOpenSession(t *testing.T) {
	s := NewState()
	b := func(n int, name string, at time.Time) Command {
		return Command{Op: OpBackup, At: at, Session: sid(n), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte(name))}}
	}
	if err := s.Apply(cmd(t, b(1, "a", t0))); !errors.Is(err, ErrRefused) {
		t.Fatalf("no session: %v", err)
	}
	must(t, s.Apply(cmd(t, begin(1, t0))))
	must(t, s.Apply(cmd(t, b(1, "a", t0))))
	must(t, s.Apply(cmd(t, b(1, "a", t0)))) // the same commit again
	if err := s.Apply(cmd(t, b(1, "other", t0))); !errors.Is(err, ErrRefused) {
		t.Fatalf("a used session: %v", err)
	}
	must(t, s.Apply(cmd(t, begin(2, t0))))
	if err := s.Apply(cmd(t, b(2, "late", t0.Add(25*time.Hour)))); !errors.Is(err, ErrRefused) {
		t.Fatalf("an expired session: %v", err)
	}
	if _, ok := s.Sessions[sid(2)]; ok {
		t.Fatal("an expired session was kept")
	}
	for what, c := range map[string]Command{
		"a bad id":        {Op: OpBegin, At: t0, Session: "x", TTL: time.Hour},
		"no TTL":          {Op: OpBegin, At: t0, Session: sid(9)},
		"a TTL too long":  {Op: OpBegin, At: t0, Session: sid(9), TTL: MaxTTL + 1},
		"a negative lock": {Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: -1}},
		"a negative keep": {Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{KeepDaily: -1}},
	} {
		if err := s.Apply(cmd(t, c)); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: %v", what, err)
		}
	}
}

// A commit sent again late, after its backup was forgotten, does not bring
// the backup back: its chunks may be swept by then.
func TestAForgottenBackupStaysForgotten(t *testing.T) {
	s := NewState()
	must(t, s.Apply(cmd(t, begin(1, t0))))
	commit := Command{Op: OpBackup, At: t0, Session: sid(1), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("m"))}}
	must(t, s.Apply(cmd(t, commit)))
	must(t, s.Apply(cmd(t, Command{Op: OpForget, At: t0, Set: "s", Backup: &Backup{ID: commit.Backup.ID}})))
	must(t, s.Apply(cmd(t, begin(1, t0))))
	if err := s.Apply(cmd(t, commit)); !errors.Is(err, ErrRefused) || len(s.BackupList("")) != 0 {
		t.Fatalf("%v: %+v", err, s.BackupList(""))
	}
}

func hs(names ...string) []chunk.Hash {
	var out []chunk.Hash
	for _, n := range names {
		out = append(out, chunk.Sum([]byte(n)))
	}
	slices.SortFunc(out, func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) })
	return out
}

// A round condemns, then, after its grace, sweeps what is still unused, if
// no backup came in since its references were read; the sweep is pending
// until the nodes are rid of it.
func TestARoundCondemnsThenSweeps(t *testing.T) {
	s := NewState()
	grace := time.Hour
	must(t, s.Apply(cmd(t, Command{Op: OpCondemn, At: t0, Round: 1, Chunks: hs("a", "b", "c")})))
	asOf := s.Seq
	for what, c := range map[string]Command{
		"a second round at once": {Op: OpCondemn, At: t0, Round: 2, Chunks: hs("d")},
		"a round out of turn":    {Op: OpCondemn, At: t0, Round: 5, Chunks: hs("d")},
		"before the grace":       {Op: OpSweep, At: t0.Add(grace - 1), TTL: grace, Round: 1, AsOf: asOf, Chunks: hs("a")},
		"a chunk not condemned":  {Op: OpSweep, At: t0.Add(grace), TTL: grace, Round: 1, AsOf: asOf, Chunks: hs("a", "z")},
		"out of order":           {Op: OpSweep, At: t0.Add(grace), TTL: grace, Round: 1, AsOf: asOf, Chunks: []chunk.Hash{hs("a", "b")[1], hs("a", "b")[0]}},
		"as of the future":       {Op: OpSweep, At: t0.Add(grace), TTL: grace, Round: 1, AsOf: asOf + 100, Chunks: hs("a")},
	} {
		if err := s.Apply(cmd(t, c)); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: %v", what, err)
		}
	}
	// A backup commits after the references were read: the sweep is
	// refused, and worked out again.
	must(t, s.Apply(cmd(t, begin(1, t0))))
	must(t, s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Session: sid(1), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("m"))}})))
	if err := s.Apply(cmd(t, Command{Op: OpSweep, At: t0.Add(grace), TTL: grace, Round: 1, AsOf: asOf, Chunks: hs("a")})); !errors.Is(err, ErrRefused) {
		t.Fatalf("a sweep worked out before a backup: %v", err)
	}
	must(t, s.Apply(cmd(t, Command{Op: OpSweep, At: t0.Add(grace), TTL: grace, Round: 1, AsOf: s.Seq, Chunks: hs("a", "c")})))
	if p := s.Pending(); len(p) != 2 || s.Condemned != nil {
		t.Fatalf("%v %v", p, s.Condemned)
	}
	if err := s.Apply(cmd(t, Command{Op: OpCondemn, At: t0, Round: 2, Chunks: hs("d")})); !errors.Is(err, ErrRefused) {
		t.Fatalf("a round begun while a sweep is pending: %v", err)
	}
	must(t, s.Apply(cmd(t, Command{Op: OpSwept, At: t0, Round: 1})))
	if p := s.Pending(); len(p) != 0 {
		t.Fatalf("%v", p)
	}
	must(t, s.Apply(cmd(t, Command{Op: OpCondemn, At: t0, Round: 2, Chunks: hs("d")})))
}

// An upload overlapping a sweep in any way may have counted on a chunk the
// sweep deletes: its commit is refused. One that began after the sweep
// finished commits.
func TestACommitAcrossASweepIsRefused(t *testing.T) {
	s := NewState()
	commit := func(n int, name string) error {
		return s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Session: sid(n), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte(name))}}))
	}
	must(t, s.Apply(cmd(t, begin(1, t0)))) // before the sweep
	must(t, s.Apply(cmd(t, Command{Op: OpCondemn, At: t0, Round: 1, Chunks: hs("a")})))
	must(t, s.Apply(cmd(t, Command{Op: OpSweep, At: t0, Round: 1, AsOf: s.Seq, Chunks: hs("a")})))
	if err := s.Apply(cmd(t, begin(2, t0))); !errors.Is(err, ErrSweeping) {
		t.Fatalf("a session begun while it is pending: %v", err)
	}
	if err := commit(1, "one"); !errors.Is(err, ErrSwept) {
		t.Fatalf("begun before, committed during: %v", err)
	}
	must(t, s.Apply(cmd(t, Command{Op: OpSwept, At: t0, Round: 1})))
	must(t, s.Apply(cmd(t, begin(3, t0)))) // after it finished
	if err := commit(1, "one"); !errors.Is(err, ErrSwept) {
		t.Fatalf("begun before, committed after: %v", err)
	}
	must(t, commit(3, "three"))
	// With the overlapping uploads gone, the finished sweep is forgotten.
	must(t, s.Apply(cmd(t, Command{Op: OpBegin, At: t0.Add(25 * time.Hour), Session: sid(4), TTL: time.Hour})))
	if len(s.Sweeps) != 0 {
		t.Fatalf("%d sweeps remembered", len(s.Sweeps))
	}
}
