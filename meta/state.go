// Package meta is the cluster's metadata, kept by Raft: which storage nodes
// there are and how they are, and which backups exist. Every change is a
// command in the Raft log, applied by every replica in the same order, so
// all replicas hold the same state.
package meta

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/place"
)

// Health is how a storage node is, as the leader judges from heartbeats.
type Health string

const (
	Alive   Health = "alive"
	Suspect Health = "suspect" // silent a while: still placed, not written to
	Dead    Health = "dead"    // silent too long: no longer placed
)

// Member is a storage node.
type Member struct {
	ID     string    `json:"id"`
	URL    string    `json:"url"`
	Health Health    `json:"health"`
	Since  time.Time `json:"since"` // when it last changed health
}

// Backup is one backup in the catalog: its manifest, in a named set.
type Backup struct {
	Set   string     `json:"set"`
	ID    chunk.Hash `json:"id"`
	At    time.Time  `json:"at"`
	Files int        `json:"files"`
	Bytes int64      `json:"bytes"`
}

// Command is one change. Each is idempotent: one applied twice changes
// nothing the second time, so a client that cannot tell whether its
// proposal took effect can simply send it again.
type Command struct {
	Op     string    `json:"op"`
	At     time.Time `json:"at"` // stamped by the proposer: apply reads no clock
	Member *Member   `json:"member,omitempty"`
	Backup *Backup   `json:"backup,omitempty"`
}

const (
	OpAddMember = "add-member"
	OpSetHealth = "set-health"
	OpBackup    = "backup"
)

// State is what the commands build.
type State struct {
	Members map[string]*Member   `json:"members"`
	Backups map[string][]*Backup `json:"backups"` // by set, oldest first
	bytes   int64                // what the snapshot takes, at most
}

// NewState is an empty cluster.
func NewState() *State {
	return &State{Members: map[string]*Member{}, Backups: map[string][]*Backup{}}
}

// The state is capped, so a snapshot of it always fits in what one replica
// sends another. Counts alone do not do it, since JSON can make one byte of
// a name six, so the state also keeps a budget of the bytes its snapshot
// takes: base64 makes them four thirds as many, and the message around them
// gets 64 KiB. Retention, in M5, keeps the catalog under its caps by
// letting old backups go.
const (
	MaxMembers    = 1000
	MaxBackups    = 30000
	MaxURL        = 512
	maxStateBytes = (maxRaftBody - 64<<10) * 3 / 4
)

// ErrRefused is a command the state machine turned down; every replica
// turns it down alike.
var ErrRefused = errors.New("refused")

// Apply carries out one command and says what came of it.
func (s *State) Apply(data []byte) error {
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("%w: not a command: %v", ErrRefused, err)
	}
	// A time JSON cannot write, as stored, in UTC, would make every
	// snapshot fail.
	c.At = c.At.UTC()
	if _, err := c.At.MarshalJSON(); err != nil || c.At.Year() < 1 {
		return fmt.Errorf("%w: a time JSON cannot write: %v", ErrRefused, c.At)
	}
	switch c.Op {
	case OpAddMember:
		m := c.Member
		if m == nil || place.Check([]place.Member{{ID: m.ID, URL: m.URL}}) != nil || !validURL(m.URL) {
			return fmt.Errorf("%w: a member needs an id of lowercase letters, digits and dashes, and an http URL of up to %d bytes", ErrRefused, MaxURL)
		}
		if old, ok := s.Members[m.ID]; ok {
			if old.URL != m.URL {
				return fmt.Errorf("%w: member %s is at %s already", ErrRefused, m.ID, old.URL)
			}
			return nil
		}
		for _, other := range s.Members {
			if sameAddress(other.URL, m.URL) {
				return fmt.Errorf("%w: member %s is at that address already", ErrRefused, other.ID)
			}
		}
		nm := &Member{ID: m.ID, URL: m.URL, Health: Alive, Since: c.At}
		n := memberBytes(nm)
		if len(s.Members) >= MaxMembers || s.bytes+n > maxStateBytes {
			return fmt.Errorf("%w: the cluster has as many members as it can hold", ErrRefused)
		}
		s.Members[m.ID] = nm
		s.bytes += n
	case OpSetHealth:
		m := c.Member
		if m == nil {
			return fmt.Errorf("%w: no member", ErrRefused)
		}
		old, ok := s.Members[m.ID]
		switch {
		case !ok:
			return fmt.Errorf("%w: no member %s", ErrRefused, m.ID)
		case m.Health != Alive && m.Health != Suspect && m.Health != Dead:
			return fmt.Errorf("%w: health %q", ErrRefused, m.Health)
		case old.Health != m.Health:
			old.Health, old.Since = m.Health, c.At
		}
	case OpBackup:
		b := c.Backup
		if b == nil || !validSet(b.Set) || b.ID.IsZero() {
			return fmt.Errorf("%w: a backup needs a set name and a manifest", ErrRefused)
		}
		for _, have := range s.Backups[b.Set] {
			if have.ID == b.ID {
				return nil
			}
		}
		total := 0
		for _, bs := range s.Backups {
			total += len(bs)
		}
		nb := *b
		nb.At = c.At
		n := backupBytes(&nb, len(s.Backups[b.Set]) == 0)
		if total >= MaxBackups || s.bytes+n > maxStateBytes {
			return fmt.Errorf("%w: the catalog holds as many backups as it can", ErrRefused)
		}
		s.Backups[b.Set] = append(s.Backups[b.Set], &nb)
		s.bytes += n
	default:
		return fmt.Errorf("%w: op %q", ErrRefused, c.Op)
	}
	return nil
}

// longestTime is the longest a UTC time encodes, as Apply stores them.
var longestTime = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)

// memberBytes is the most a member takes in a snapshot, with its key in the
// map: at the longest health and the longest time, so a change of health,
// which changes both, never changes what the member is counted as. It
// depends only on the id and URL, which never change: Apply and Restore
// count alike.
func memberBytes(m *Member) int64 {
	c := Member{ID: m.ID, URL: m.URL, Health: Suspect, Since: longestTime}
	b, _ := json.Marshal(&c)
	k, _ := json.Marshal(m.ID)
	return int64(len(b) + len(k) + 2)
}

// backupBytes is what a backup takes in a snapshot, and its set's key too
// if it is the set's first.
func backupBytes(b *Backup, first bool) int64 {
	v, _ := json.Marshal(b)
	n := int64(len(v) + 1)
	if first {
		k, _ := json.Marshal(b.Set)
		n += int64(len(k) + 4)
	}
	return n
}

func validURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && len(s) <= MaxURL && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

// sameAddress says whether two member URLs name one address, spelled
// apart only by case, a default port or a trailing slash. Other aliases, a
// second name or address for one host, are caught by the nodes' own ids.
func sameAddress(a, b string) bool {
	return address(a) == address(b)
}

func address(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return s
	}
	scheme, host, port := strings.ToLower(u.Scheme), strings.ToLower(u.Hostname()), u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[scheme]
	}
	return scheme + "://" + host + ":" + port + strings.TrimRight(u.EscapedPath(), "/")
}

func validSet(name string) bool {
	return name != "" && len(name) <= 128 && !strings.ContainsFunc(name, func(r rune) bool { return r < ' ' || r == 0x7f })
}

// MemberList is the members, by id.
func (s *State) MemberList() []Member {
	var out []Member
	for _, id := range slices.Sorted(maps.Keys(s.Members)) {
		out = append(out, *s.Members[id])
	}
	return out
}

// BackupList is a set's backups, oldest first, or every set's if set is
// empty.
func (s *State) BackupList(set string) []Backup {
	var out []Backup
	for _, name := range slices.Sorted(maps.Keys(s.Backups)) {
		if set != "" && name != set {
			continue
		}
		for _, b := range s.Backups[name] {
			out = append(out, *b)
		}
	}
	return out
}

// Snapshot encodes the state.
func (s *State) Snapshot() ([]byte, error) { return json.Marshal(s) }

// Restore decodes a snapshot.
func Restore(data []byte) (*State, error) {
	s := NewState()
	if err := json.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("meta: a snapshot that does not decode: %w", err)
	}
	if s.Members == nil {
		s.Members = map[string]*Member{}
	}
	if s.Backups == nil {
		s.Backups = map[string][]*Backup{}
	}
	// A snapshot is held to what Apply would have let in.
	backups := 0
	addresses := map[string]bool{}
	for id, m := range s.Members {
		if m == nil || m.ID != id || place.Check([]place.Member{{ID: m.ID, URL: m.URL}}) != nil || !validURL(m.URL) ||
			(m.Health != Alive && m.Health != Suspect && m.Health != Dead) || addresses[address(m.URL)] {
			return nil, fmt.Errorf("meta: a snapshot with a bad member %q", id)
		}
		addresses[address(m.URL)] = true
		s.bytes += memberBytes(m)
	}
	for set, bs := range s.Backups {
		for i, b := range bs {
			if b == nil || b.Set != set || !validSet(set) || b.ID.IsZero() {
				return nil, fmt.Errorf("meta: a snapshot with a bad backup in %q", set)
			}
			s.bytes += backupBytes(b, i == 0)
			backups++
		}
	}
	if len(s.Members) > MaxMembers || backups > MaxBackups || s.bytes > maxStateBytes {
		return nil, errors.New("meta: a snapshot larger than the state may grow")
	}
	return s, nil
}
