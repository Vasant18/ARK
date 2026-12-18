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

// At its caps, with the longest names allowed, the state still makes a
// snapshot a peer takes, sent as a Raft message.
func TestAFullStateStillFitsInAMessage(t *testing.T) {
	s := NewState()
	for i := range MaxMembers {
		if err := s.Apply(cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: fmt.Sprintf("%063d", i), URL: "http://" + strings.Repeat("h", 200) + fmt.Sprint(i)}})); err != nil {
			t.Fatal(err)
		}
	}
	for i := range MaxBackups {
		set := fmt.Sprintf("%0128d", i%50)
		if err := s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Backup: &Backup{Set: set, ID: chunk.Sum(fmt.Append(nil, i)), Files: 1 << 30, Bytes: 1 << 62}})); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Apply(cmd(t, Command{Op: OpBackup, At: t0, Backup: &Backup{Set: "one more", ID: chunk.Sum([]byte("x"))}})); !errors.Is(err, ErrRefused) {
		t.Fatalf("a backup past the cap: %v", err)
	}
	if err := s.Apply(cmd(t, Command{Op: OpAddMember, At: t0, Member: &Member{ID: "extra", URL: "http://x"}})); !errors.Is(err, ErrRefused) {
		t.Fatalf("a member past the cap: %v", err)
	}
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	msg, _ := json.Marshal([]raft.Message{{Type: raft.MsgSnap, Snapshot: &raft.Snapshot{Index: 1 << 40, Term: 1 << 40, Data: data}}})
	if len(msg) > 16<<20 {
		t.Fatalf("a full state's snapshot is %d bytes as a message", len(msg))
	}
	t.Logf("a full state: %d bytes, %d as a message", len(data), len(msg))
}
