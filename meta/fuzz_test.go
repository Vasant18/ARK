package meta

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/ark/chunk"
)

// commandsFrom reads a fuzzer's bytes as a run of commands drawn from small
// pools of names, sessions, times and chunks, so that they collide: a command
// that refers to what an earlier one made is likelier than from raw JSON.
func commandsFrom(data []byte) []Command {
	next := func() int {
		if len(data) == 0 {
			return 0
		}
		b := data[0]
		data = data[1:]
		return int(b)
	}
	hashes := func(n int) []chunk.Hash {
		var hs []chunk.Hash
		for i := 0; i < n; i++ {
			hs = append(hs, chunk.Sum([]byte{byte(next() % 6)}))
		}
		return hs
	}
	var cmds []Command
	at := t0
	for len(data) > 0 && len(cmds) < 200 {
		at = at.Add(time.Duration(next()%4) * 90 * time.Minute)
		c := Command{At: at}
		switch next() % 11 {
		case 0:
			c.Op, c.Member = OpAddMember, &Member{ID: "n" + string(rune('a'+next()%4)), URL: []string{"http://a:1", "http://b:2", "http://a:1/", "ftp://c"}[next()%4]}
		case 1:
			c.Op, c.Member = OpSetHealth, &Member{ID: "n" + string(rune('a'+next()%4)), Health: []Health{Alive, Suspect, Dead, "x"}[next()%4]}
		case 2:
			c.Op, c.Session, c.TTL = OpBegin, sid(next()%4), time.Duration(next()%30)*time.Hour
		case 3:
			c.Op, c.Session = OpBackup, sid(next()%4)
			c.Backup = &Backup{Set: []string{"s", "t"}[next()%2], ID: chunk.Sum([]byte{byte(next() % 4)}), At: at, Files: next() % 5, Bytes: int64(next())}
		case 4:
			c.Op, c.Set = OpLock, []string{"s", "t"}[next()%2]
			c.Backup = &Backup{ID: chunk.Sum([]byte{byte(next() % 4)})}
			c.LockUntil = at.Add(time.Duration(next()%200) * time.Hour)
		case 5:
			c.Op, c.Set = OpForget, []string{"s", "t"}[next()%2]
			c.Backup = &Backup{ID: chunk.Sum([]byte{byte(next() % 4)})}
		case 6:
			c.Op, c.Set = OpPolicy, []string{"s", "t"}[next()%2]
			c.Policy = &Policy{Lock: time.Duration(next()%100) * time.Hour, KeepLast: next() % 4, KeepDaily: next() % 3}
		case 7:
			c.Op, c.Round, c.Chunks = OpCondemn, uint64(next()%4), hashes(next()%4)
		case 8:
			c.Op, c.Round, c.AsOf, c.Chunks, c.TTL = OpSweep, uint64(next()%4), uint64(next()%40), hashes(next()%4), time.Duration(next()%3)*time.Hour
		case 9:
			c.Op, c.Round = OpSwept, uint64(next()%4)
		default:
			c.Op = "nonsense"
		}
		cmds = append(cmds, c)
	}
	return cmds
}

// Any run of commands leaves the state something every replica agrees on and
// a snapshot can carry: refused commands are *refused*, never another kind of
// error; two replicas that apply the same commands end identical; the state
// restores from its own snapshot to the same state; it stays inside its budget;
// and it counts every command.
func FuzzStateCommands(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 0, 2, 1, 2, 5, 3, 2, 1, 1, 1, 3, 0, 7, 3, 1, 2, 3, 4, 8, 3, 1, 2, 1, 1, 9, 3})
	f.Add([]byte{1, 6, 1, 2, 3, 3, 6, 2, 2, 3, 2, 0, 1, 1, 4, 5, 1, 1, 1, 3, 5, 0, 0, 5, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		a, b := NewState(), NewState()
		cmds := commandsFrom(data)
		applied := 0
		for i, c := range cmds {
			raw, err := json.Marshal(c)
			if err != nil {
				continue
			}
			applied++
			ea, eb := a.Apply(raw), b.Apply(raw)
			if (ea == nil) != (eb == nil) {
				t.Fatalf("command %d: replicas disagree: %v / %v", i, ea, eb)
			}
			if ea != nil && !errors.Is(ea, ErrRefused) {
				t.Fatalf("command %d refused with an error that is not ErrRefused: %v", i, ea)
			}
		}
		sa, err := a.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		sb, _ := b.Snapshot()
		if string(sa) != string(sb) {
			t.Fatal("two replicas that applied the same commands differ")
		}
		if a.bytes > maxStateBytes {
			t.Fatalf("the state counts %d bytes, over the budget %d", a.bytes, maxStateBytes)
		}
		r, err := Restore(sa)
		if err != nil {
			t.Fatalf("a state's own snapshot does not restore: %v", err)
		}
		if again, _ := r.Snapshot(); string(again) != string(sa) {
			t.Fatal("restoring a snapshot changes it")
		}
		if r.bytes != a.bytes {
			t.Fatalf("a restored state counts %d bytes, the original %d", r.bytes, a.bytes)
		}
		if a.Seq != uint64(applied) {
			t.Fatalf("seq %d after %d commands", a.Seq, applied)
		}
	})
}

// A snapshot that restores is one the state would have made: it restores to a
// state that snapshots back to the same bytes and can go on taking commands.
func FuzzRestore(f *testing.F) {
	s := NewState()
	s.Apply(mustJSON(Command{Op: OpAddMember, At: t0, Member: &Member{ID: "n1", URL: "http://a"}}))
	s.Apply(mustJSON(Command{Op: OpPolicy, At: t0, Set: "s", Policy: &Policy{Lock: time.Hour}}))
	seed, _ := s.Snapshot()
	f.Add(seed)
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"members":null,"seq":18446744073709551615}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := Restore(data)
		if err != nil {
			return
		}
		snap, err := r.Snapshot()
		if err != nil {
			t.Fatalf("restored a state that cannot snapshot: %v", err)
		}
		r2, err := Restore(snap)
		if err != nil {
			t.Fatalf("a restored state's snapshot does not restore: %v", err)
		}
		if !reflect.DeepEqual(r, r2) {
			t.Fatal("restore is not stable")
		}
		r.Apply(mustJSON(Command{Op: OpBegin, At: t0.Add(1000 * time.Hour), Session: sid(77), TTL: time.Hour}))
	})
}

func mustJSON(c Command) []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return b
}

// A header that parseClaim accepts was signed by the replica it names, for this
// replica, near now, for exactly the body that matches: and a header changed in
// any one field is not accepted.
func FuzzParseClaim(f *testing.F) {
	_, priv1, _ := ed25519.GenerateKey(nil)
	pub := map[uint64]ed25519.PublicKey{1: priv1.Public().(ed25519.PublicKey)}
	now := time.Unix(1_800_000_000, 0)
	body := []byte("a raft batch")
	good := sign(priv1, 1, 2, now, body)
	f.Add(good, int64(len(body)))
	f.Add("1 2 3 abc def", int64(10))
	f.Add("", int64(0))
	f.Fuzz(func(t *testing.T, header string, limit int64) {
		c, err := parseClaim(header, pub, 2, now, limit)
		if err != nil {
			return
		}
		if c.from != 1 || c.length < 0 || c.length > limit {
			t.Fatalf("accepted %+v for %q", c, header)
		}
		// Only what the key signed gets here: the one header it made, or the same
		// fields with other white space, and so the same claim.
		want, _ := parseClaim(good, pub, 2, now, limit)
		if header != good && (c != want || len(strings.Fields(header)) != 5) {
			t.Fatalf("accepted a header nobody signed: %q", header)
		}
	})
}
