package meta

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/raft"
)

var t0 = time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)

// sid is a session id made from n.
func sid(n int) string { return fmt.Sprintf("%032x", n) }

// begin opens session n at time at, for a day.
func begin(n int, at time.Time) Command {
	return Command{Op: OpBegin, At: at, Session: sid(n), TTL: 24 * time.Hour}
}

func cmd(t *testing.T, c Command) []byte {
	t.Helper()
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCommandsBuildTheState(t *testing.T) {
	s := NewState()
	steps := []Command{
		{Op: OpAddMember, At: t0, Member: &Member{ID: "n1", URL: "http://a"}},
		{Op: OpAddMember, At: t0, Member: &Member{ID: "n2", URL: "http://b"}},
		{Op: OpSetHealth, At: t0.Add(time.Minute), Member: &Member{ID: "n2", Health: Suspect}},
		begin(1, t0.Add(time.Minute)),
		{Op: OpBackup, At: t0.Add(2 * time.Minute), Session: sid(1), Backup: &Backup{Set: "laptop", ID: chunk.Sum([]byte("m1")), Files: 3, Bytes: 10}},
	}
	for _, c := range steps {
		if err := s.Apply(cmd(t, c)); err != nil {
			t.Fatal(err)
		}
	}
	ms := s.MemberList()
	if len(ms) != 2 || ms[1].Health != Suspect || !ms[1].Since.Equal(t0.Add(time.Minute)) || ms[0].Health != Alive {
		t.Fatalf("%+v", ms)
	}
	bs := s.BackupList("laptop")
	if len(bs) != 1 || bs[0].Files != 3 || !bs[0].At.Equal(t0.Add(2*time.Minute)) {
		t.Fatalf("%+v", bs)
	}
}

// Every command can be sent twice; the second changes nothing. (The first
// pass of repeats lets the finished sweep be forgotten, which is time, not
// a repeat: the second and third passes must match.)
func TestCommandsAreIdempotent(t *testing.T) {
	s := NewState()
	cs := [][]byte{
		cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: "n1", URL: "http://a"}}),
		cmd(t, Command{Op: OpSetHealth, At: t0.Add(time.Second), Member: &Member{ID: "n1", Health: Dead}}),
		cmd(t, Command{Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: time.Hour, KeepLast: 2}}),
		cmd(t, begin(1, t0)),
		cmd(t, Command{Op: OpBackup, At: t0.Add(2 * time.Second), Session: sid(1), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("m"))}}),
		cmd(t, Command{Op: OpLock, At: t0.Add(3 * time.Second), Set: "s", Backup: &Backup{ID: chunk.Sum([]byte("m"))}, LockUntil: t0.Add(48 * time.Hour)}),
		cmd(t, Command{Op: OpCondemn, At: t0, Round: 1, Chunks: []chunk.Hash{chunk.Sum([]byte("x"))}}),
		cmd(t, Command{Op: OpSweep, At: t0, Round: 1, AsOf: 7, Chunks: []chunk.Hash{chunk.Sum([]byte("x"))}}),
		cmd(t, Command{Op: OpSwept, At: t0, Round: 1}),
	}
	snap := func() string {
		c := *s
		c.Seq = 0
		b, _ := c.Snapshot()
		return string(b)
	}
	var passes []string
	for range 3 {
		for _, c := range cs {
			if err := s.Apply(c); err != nil {
				t.Fatal(err)
			}
		}
		passes = append(passes, snap())
	}
	if passes[1] != passes[2] {
		t.Fatalf("applying again changed the state:\n%s\n%s", passes[1], passes[2])
	}
}

func TestBadCommandsAreRefusedAlike(t *testing.T) {
	s := NewState()
	s.Apply(cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: "n1", URL: "http://a"}}))
	for what, c := range map[string][]byte{
		"not json":           []byte("{"),
		"unknown op":         cmd(t, Command{Op: "drop-everything"}),
		"a member moved":     cmd(t, Command{Op: OpAddMember, Member: &Member{ID: "n1", URL: "http://elsewhere"}}),
		"a bad id":           cmd(t, Command{Op: OpAddMember, Member: &Member{ID: "N 1", URL: "http://a"}}),
		"a member's address": cmd(t, Command{Op: OpAddMember, Member: &Member{ID: "n2", URL: "HTTP://A:80/"}}),
		"no such member":     cmd(t, Command{Op: OpSetHealth, Member: &Member{ID: "n9", Health: Dead}}),
		"a made-up health":   cmd(t, Command{Op: OpSetHealth, Member: &Member{ID: "n1", Health: "fine"}}),
		"a backup, no set":   cmd(t, Command{Op: OpBackup, Backup: &Backup{ID: chunk.Sum(nil)}}),
		"a backup, no id":    cmd(t, Command{Op: OpBackup, Backup: &Backup{Set: "s"}}),
		"a set with a break": cmd(t, Command{Op: OpBackup, Backup: &Backup{Set: "a\nb", ID: chunk.Sum(nil)}}),
	} {
		if err := s.Apply(c); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: %v", what, err)
		}
	}
}

func TestASnapshotRestoresTheState(t *testing.T) {
	s := NewState()
	s.Apply(cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: "n1", URL: "http://a"}}))
	s.Apply(cmd(t, Command{Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: time.Hour}}))
	s.Apply(cmd(t, begin(1, t0)))
	s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Session: sid(1), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("m"))}}))
	s.Apply(cmd(t, begin(2, t0)))
	s.Apply(cmd(t, Command{Op: OpCondemn, At: t0, Round: 1, Chunks: []chunk.Hash{chunk.Sum([]byte("x"))}}))
	b, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Restore(b)
	if err != nil || !reflect.DeepEqual(r, s) {
		t.Fatalf("%v\n%+v\n%+v", err, r, s)
	}
	if _, err := Restore([]byte("not json")); err == nil {
		t.Fatal("restored garbage")
	}
}

// A snapshot is held to what Apply lets in.
func TestASnapshotWithWhatApplyRefusesIsRefused(t *testing.T) {
	for what, raw := range map[string]string{
		"a member at no address": `{"members":{"n1":{"id":"n1","url":"","health":"alive"}}}`,
		"a member misfiled":      `{"members":{"n1":{"id":"n2","url":"http://a","health":"alive"}}}`,
		"a made-up health":       `{"members":{"n1":{"id":"n1","url":"http://a","health":"great"}}}`,
		"a backup misfiled":      `{"backups":{"a":[{"set":"b","id":"` + chunk.Sum(nil).String() + `"}]}}`,
		"a backup with no id":    `{"backups":{"a":[{"set":"a","id":"` + chunk.Hash{}.String() + `"}]}}`,
	} {
		if _, err := Restore([]byte(raw)); err == nil {
			t.Errorf("%s: restored", what)
		}
	}
}

// However the names are chosen, even to escape six bytes for one, a full
// state still makes a snapshot a peer takes as a Raft message: every member,
// backup, policy and session the budget lets in, a round condemning all it
// may, and every finished sweep the state remembers.
func TestAFullStateStillFitsInAMessage(t *testing.T) {
	s := NewState()
	at := t0
	apply := func(c Command) error {
		t.Helper()
		at = at.Add(time.Microsecond)
		c.At = at
		err := s.Apply(cmd(t, c))
		if err != nil && !errors.Is(err, ErrRefused) {
			t.Fatal(err)
		}
		return err
	}
	// An open session, begun first, keeps every sweep after it remembered.
	must(t, apply(Command{Op: OpBegin, Session: sid(0), TTL: MaxTTL}))
	for i := 0; ; i++ {
		var chunks []chunk.Hash
		for j := range 2 {
			chunks = append(chunks, chunk.Sum(fmt.Append(nil, i, j)))
		}
		slices.SortFunc(chunks, func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) })
		if apply(Command{Op: OpCondemn, Round: uint64(i + 1), Chunks: chunks}) != nil {
			break
		}
		must(t, apply(Command{Op: OpSweep, Round: uint64(i + 1), AsOf: s.Seq, Chunks: chunks}))
		must(t, apply(Command{Op: OpSwept, Round: uint64(i + 1)}))
	}
	if len(s.Sweeps) != MaxSweeps {
		t.Fatalf("%d sweeps remembered", len(s.Sweeps))
	}
	host := strings.Repeat("<", MaxURL-len("http://")-8)
	for i := range MaxMembers {
		if apply(Command{Op: OpAddMember, Member: &Member{ID: fmt.Sprintf("%063d", i), URL: fmt.Sprintf("http://%s%08d", host, i)}}) != nil {
			break
		}
	}
	set := strings.Repeat("<", 120)
	for i := range MaxPolicies {
		if apply(Command{Op: OpPolicy, Set: fmt.Sprintf("%s%08d", set, i), Policy: &Policy{Lock: MaxLock, KeepLast: MaxKeep, KeepDaily: MaxKeep, KeepWeekly: MaxKeep, KeepMonthly: MaxKeep}}) != nil {
			break
		}
	}
	refused := false
	for i := range MaxBackups + 1 {
		// Each upload's session ends the moment after it commits.
		if apply(Command{Op: OpBegin, Session: sid(i + 1), TTL: time.Nanosecond}) != nil {
			refused = true
			break
		}
		at = at.Add(-time.Microsecond)
		if apply(Command{Op: OpBackup, Session: sid(i + 1), Backup: &Backup{Set: fmt.Sprintf("%s%08d", set, i%500), ID: chunk.Sum(fmt.Append(nil, i)), Files: 1 << 30, Bytes: 1 << 62}}) != nil {
			refused = true
			break
		}
	}
	if !refused {
		t.Fatal("the catalog took more than it may hold")
	}
	for i := 1; ; i++ {
		if apply(Command{Op: OpBegin, Session: sid(1<<40 + i), TTL: MaxTTL}) != nil {
			break
		}
	}
	var chunks []chunk.Hash
	for i := range MaxCondemn {
		chunks = append(chunks, chunk.Sum(fmt.Append(nil, "c", i)))
	}
	slices.SortFunc(chunks, func(a, b chunk.Hash) int { return bytes.Compare(a[:], b[:]) })
	s.Sweeps = s.Sweeps[:MaxSweeps-1] // room for one more round
	must(t, apply(Command{Op: OpCondemn, Round: s.Round + 1, Chunks: chunks}))
	data, err := s.Snapshot()
	must(t, err)
	msg, _ := json.Marshal([]raft.Message{{Type: raft.MsgSnap, From: 1 << 60, To: 1 << 60, Term: 1 << 60, Snapshot: &raft.Snapshot{Index: 1 << 60, Term: 1 << 60, Data: data}}})
	if len(msg) > maxRaftBody {
		t.Fatalf("a full state's snapshot is %d bytes as a message, over %d", len(msg), maxRaftBody)
	}
	r, err := Restore(data)
	must(t, err)
	if r.bytes != s.bytes {
		t.Fatalf("restored, the state counts %d bytes, not %d", r.bytes, s.bytes)
	}
	t.Logf("%d members, %d policies, %d sessions, %d backups, %d sweeps, %d condemned: a %d-byte snapshot, %d as a message",
		len(s.Members), len(s.Policies), len(s.Sessions), len(s.BackupList("")), len(s.Sweeps), len(s.Condemned.Chunks), len(data), len(msg))
}

func TestMemberURLsAreChecked(t *testing.T) {
	s := NewState()
	for _, u := range []string{"ftp://a", "a", "http://", "http://" + strings.Repeat("a", MaxURL)} {
		if err := s.Apply(cmd(t, Command{Op: OpAddMember, Member: &Member{ID: "n1", URL: u}})); !errors.Is(err, ErrRefused) {
			t.Errorf("%q: %v", u, err)
		}
	}
}

// What a member is counted as is never less than it takes, at any health
// or time, and does not move when its health does.
func TestAMemberIsCountedAtItsLargest(t *testing.T) {
	m := &Member{ID: "n1", URL: "http://a", Health: Alive, Since: t0}
	n := memberBytes(m)
	for _, h := range []Health{Alive, Suspect, Dead} {
		for _, at := range []time.Time{{}, t0, t0.Add(123456789), longestTime} {
			c := *m
			c.Health, c.Since = h, at
			b, _ := json.Marshal(&c)
			k, _ := json.Marshal(c.ID)
			if got := int64(len(b) + len(k) + 2); got > n {
				t.Errorf("%s at %v: takes %d, counted %d", h, at, got, n)
			}
			if memberBytes(&c) != n {
				t.Errorf("%s at %v: counted differently", h, at)
			}
		}
	}
}

// Health that changes, and changes the length of its time with it, leaves
// the count where Restore puts it: a full state's snapshot still restores.
func TestHealthChangesKeepTheCountRestoreMakes(t *testing.T) {
	s := NewState()
	for i := range 50 {
		must(t, s.Apply(cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: fmt.Sprintf("n%d", i), URL: fmt.Sprintf("http://a%d", i)}})))
	}
	for k := range 200 {
		h := []Health{Suspect, Dead, Alive}[k%3]
		at := t0.Add(time.Duration(k) * 123456789 * time.Nanosecond)
		must(t, s.Apply(cmd(t, Command{Op: OpSetHealth, At: at, Member: &Member{ID: fmt.Sprintf("n%d", k%50), Health: h}})))
	}
	data, err := s.Snapshot()
	must(t, err)
	r, err := Restore(data)
	must(t, err)
	if r.bytes != s.bytes {
		t.Fatalf("Apply counts %d, Restore %d", s.bytes, r.bytes)
	}
}

// A time JSON cannot write would make every later snapshot fail; a command
// with one is refused, and the state still snapshots.
func TestATimeOutOfRangeIsRefused(t *testing.T) {
	s := NewState()
	// The last is in range as written, and in the year 10000 in UTC.
	for _, at := range []string{"10000-01-01T00:00:00Z", "-0005-01-01T00:00:00Z", "+12345-01-01T00:00:00Z", "9999-12-31T23:59:59-23:59"} {
		raw := fmt.Appendf(nil, `{"op":"add-member","at":%q,"member":{"id":"n1","url":"http://a"}}`, at)
		if err := s.Apply(raw); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: %v", at, err)
		}
	}
	if _, err := s.Snapshot(); err != nil {
		t.Fatal(err)
	}
}

// A snapshot is held to Apply's rules: two members at one address are
// refused.
func TestASnapshotWithOneAddressTwiceIsRefused(t *testing.T) {
	data := []byte(`{"members":{"n1":{"id":"n1","url":"http://a","health":"alive"},"n2":{"id":"n2","url":"http://A:80","health":"alive"}},"backups":{}}`)
	if _, err := Restore(data); err == nil {
		t.Fatal("restored")
	}
}
