package meta

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/raft"
)

var t0 = time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)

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
		{Op: OpBackup, At: t0.Add(2 * time.Minute), Backup: &Backup{Set: "laptop", ID: chunk.Sum([]byte("m1")), Files: 3, Bytes: 10}},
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

// Every command can be sent twice; the second changes nothing.
func TestCommandsAreIdempotent(t *testing.T) {
	s := NewState()
	cs := [][]byte{
		cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: "n1", URL: "http://a"}}),
		cmd(t, Command{Op: OpSetHealth, At: t0.Add(time.Second), Member: &Member{ID: "n1", Health: Dead}}),
		cmd(t, Command{Op: OpBackup, At: t0.Add(2 * time.Second), Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("m"))}}),
	}
	for _, c := range cs {
		if err := s.Apply(c); err != nil {
			t.Fatal(err)
		}
	}
	once, _ := s.Snapshot()
	for _, c := range cs {
		if err := s.Apply(c); err != nil {
			t.Fatal(err)
		}
	}
	twice, _ := s.Snapshot()
	if string(once) != string(twice) {
		t.Fatalf("applying again changed the state:\n%s\n%s", once, twice)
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
	s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Backup: &Backup{Set: "s", ID: chunk.Sum([]byte("m"))}}))
	b, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Restore(b)
	if err != nil || !reflect.DeepEqual(r.MemberList(), s.MemberList()) || !reflect.DeepEqual(r.BackupList(""), s.BackupList("")) {
		t.Fatalf("%v", err)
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
// state still makes a snapshot a peer takes as a Raft message: what runs
// out first is the byte budget.
func TestAFullStateStillFitsInAMessage(t *testing.T) {
	s := NewState()
	host := strings.Repeat("<", MaxURL-len("http://")-8)
	for i := range MaxMembers {
		err := s.Apply(cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: fmt.Sprintf("%063d", i), URL: fmt.Sprintf("http://%s%08d", host, i)}}))
		if errors.Is(err, ErrRefused) {
			break
		}
		must(t, err)
	}
	set := strings.Repeat("<", 120)
	refused := false
	for i := range MaxBackups + 1 {
		err := s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Backup: &Backup{Set: fmt.Sprintf("%s%08d", set, i%500), ID: chunk.Sum(fmt.Append(nil, i)), Files: 1 << 30, Bytes: 1 << 62}}))
		if errors.Is(err, ErrRefused) {
			refused = true
			break
		}
		must(t, err)
	}
	if !refused {
		t.Fatal("the catalog took more than it may hold")
	}
	data, err := s.Snapshot()
	must(t, err)
	if int64(len(data)) > s.bytes {
		t.Fatalf("the snapshot is %d bytes, past the %d counted", len(data), s.bytes)
	}
	msg, _ := json.Marshal([]raft.Message{{Type: raft.MsgSnap, From: 1 << 60, To: 1 << 60, Term: 1 << 60, Snapshot: &raft.Snapshot{Index: 1 << 60, Term: 1 << 60, Data: data}}})
	if len(msg) > maxRaftBody {
		t.Fatalf("a full state's snapshot is %d bytes as a message, over %d", len(msg), maxRaftBody)
	}
	r, err := Restore(data)
	must(t, err)
	if r.bytes != s.bytes {
		t.Fatalf("restored, the state counts %d bytes, not %d", r.bytes, s.bytes)
	}
	t.Logf("%d members, %d backups: a %d-byte snapshot, %d as a message", len(s.Members), len(s.BackupList("")), len(data), len(msg))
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
