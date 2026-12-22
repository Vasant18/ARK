// Package meta is the cluster's metadata, kept by Raft: which storage nodes
// there are and how they are, which backups exist and how long each is
// locked, and how far garbage collection has got. Every change is a
// command in the Raft log, applied by every replica in the same order, so
// all replicas hold the same state.
package meta

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/place"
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
	// Key is the node's public key, in hex. A member with one is believed only
	// when its heartbeats are signed; it is set once and never changes.
	Key string `json:"key,omitempty"`
}

// Backup is one backup in the catalog: its manifest, in a named set, and
// the time before which no call can forget it.
type Backup struct {
	Set       string     `json:"set"`
	ID        chunk.Hash `json:"id"`
	At        time.Time  `json:"at"`
	Files     int        `json:"files"`
	Bytes     int64      `json:"bytes"`
	LockUntil time.Time  `json:"lock_until,omitzero"`
}

// Policy is a set's retention. Every backup committed to the set is locked
// for Lock; the keep rules choose which backups retention forgets once
// their locks end. With no rule set, retention keeps everything.
type Policy struct {
	Lock        time.Duration `json:"lock"`
	KeepLast    int           `json:"keep_last,omitempty"`
	KeepDaily   int           `json:"keep_daily,omitempty"`
	KeepWeekly  int           `json:"keep_weekly,omitempty"`
	KeepMonthly int           `json:"keep_monthly,omitempty"`
}

// Session is an upload in progress. A backup is committed in the session
// it was uploaded in, and only if no sweep could have deleted a chunk
// while it ran.
type Session struct {
	ID      string    `json:"id"`
	Began   uint64    `json:"began"` // the command count when it began
	Expires time.Time `json:"expires"`
	// Used is a session whose backup was committed. It is kept until it
	// expires, so a commit sent again late cannot bring back a backup
	// forgotten since.
	Used bool `json:"used,omitempty"`
}

// Condemned are chunks no backup used when a round of collection began.
// After the grace, those still unused are swept.
type Condemned struct {
	Round  uint64       `json:"round"`
	At     time.Time    `json:"at"`
	Chunks []chunk.Hash `json:"chunks"`
}

// Sweep is a round's chunks being deleted from the nodes. It is pending
// until no live node holds any of them; then they are dropped from the
// state, and Done records when.
type Sweep struct {
	Round  uint64       `json:"round"`
	Seq    uint64       `json:"seq"`
	Chunks []chunk.Hash `json:"chunks,omitempty"`
	Done   uint64       `json:"done,omitempty"` // the command count when it finished
}

// Command is one change. Each is idempotent: one applied twice changes
// nothing the second time, so a client that cannot tell whether its
// proposal took effect can simply send it again.
type Command struct {
	Op      string    `json:"op"`
	At      time.Time `json:"at"` // stamped by the proposer: apply reads no clock
	Member  *Member   `json:"member,omitempty"`
	Backup  *Backup   `json:"backup,omitempty"`
	Session string    `json:"session,omitempty"`
	// TTL is how long a session lasts, or the grace a sweep keeps to.
	TTL       time.Duration `json:"ttl,omitempty"`
	Set       string        `json:"set,omitempty"`
	Policy    *Policy       `json:"policy,omitempty"`
	Round     uint64        `json:"round,omitempty"`
	AsOf      uint64        `json:"as_of,omitempty"` // the command count the sweep's references were read at
	Chunks    []chunk.Hash  `json:"chunks,omitempty"`
	LockUntil time.Time     `json:"lock_until,omitzero"`
}

const (
	OpAddMember = "add-member"
	OpSetHealth = "set-health"
	OpBegin     = "begin"   // a session: Session, TTL
	OpBackup    = "backup"  // Backup, in Session
	OpLock      = "lock"    // Set, Backup.ID, LockUntil: never shorter
	OpForget    = "forget"  // Set, Backup.ID: only once its lock has ended
	OpPolicy    = "policy"  // Set, Policy: its lock never shorter
	OpCondemn   = "condemn" // Round, Chunks
	OpSweep     = "sweep"   // Round, AsOf, Chunks, TTL (the grace)
	OpSwept     = "swept"   // Round
)

// State is what the commands build.
type State struct {
	Members   map[string]*Member   `json:"members"`
	Backups   map[string][]*Backup `json:"backups"` // by set, oldest first
	Policies  map[string]*Policy   `json:"policies,omitempty"`
	Sessions  map[string]*Session  `json:"sessions,omitempty"`
	Condemned *Condemned           `json:"condemned,omitempty"`
	Sweeps    []*Sweep             `json:"sweeps,omitempty"`
	// Seq counts the commands applied, refused ones too: every replica
	// counts alike, so it orders sessions, sweeps and backups.
	Seq uint64 `json:"seq"`
	// Round is the last round of collection begun; LastBackup is Seq when
	// a backup was last added.
	Round      uint64 `json:"round,omitempty"`
	LastBackup uint64 `json:"last_backup,omitempty"`
	bytes      int64  // what the members, backups, policies and sessions take, at most
}

// NewState is an empty cluster.
func NewState() *State {
	return &State{Members: map[string]*Member{}, Backups: map[string][]*Backup{},
		Policies: map[string]*Policy{}, Sessions: map[string]*Session{}}
}

// The state is capped, so a snapshot of it always fits in what one replica
// sends another. Counts alone do not do it, since JSON can make one byte of
// a name six, so the state also keeps a budget of the bytes its snapshot
// takes: base64 makes them four thirds as many, and the message around them
// gets 64 KiB. Collection has room set aside: a full catalog must still
// leave room to condemn and sweep what frees it.
const (
	MaxMembers  = 1000
	MaxBackups  = 30000
	MaxURL      = 512
	MaxSessions = 1000
	MaxPolicies = 1000
	MaxCondemn  = 20000 // chunks in a round
	MaxSweeps   = 64    // sweeps kept, done ones included
	MaxLock     = 100 * 365 * 24 * time.Hour
	MaxTTL      = 7 * 24 * time.Hour
	MaxKeep     = 10000

	// A round's chunks are condemned, or being swept, never both at once:
	// 67 bytes a chunk in JSON, and the sweeps finished for their records.
	gcReserve     = MaxCondemn*67 + MaxSweeps*128 + 4<<10
	maxStateBytes = (maxRaftBody-64<<10)*3/4 - gcReserve
)

var (
	// ErrRefused is a command the state machine turned down; every replica
	// turns it down alike.
	ErrRefused = errors.New("refused")
	// ErrLocked is a backup that cannot be forgotten yet.
	ErrLocked = fmt.Errorf("%w: locked", ErrRefused)
	// ErrSwept is a backup whose session overlapped a sweep: a chunk it
	// relied on may be gone. Uploading it again, in a new session, puts
	// back whatever is missing.
	ErrSwept = fmt.Errorf("%w: a sweep ran during the upload; upload it again", ErrRefused)
	// ErrSweeping is a session asked for while a sweep is under way: its
	// commit could only be refused. Ask again once the sweep is done.
	ErrSweeping = fmt.Errorf("%w: a sweep is under way; begin the upload once it is done", ErrRefused)
)

var sessionID = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Apply carries out one command and says what came of it. A refused
// command changes nothing but the count, and what has expired by its
// time.
func (s *State) Apply(data []byte) error {
	s.Seq++
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("%w: not a command: %v", ErrRefused, err)
	}
	// A time JSON cannot write, as stored, in UTC, would make every
	// snapshot fail.
	c.At = c.At.UTC()
	if !writable(c.At) {
		return fmt.Errorf("%w: a time JSON cannot write: %v", ErrRefused, c.At)
	}
	s.prune(c.At)
	switch c.Op {
	case OpAddMember:
		return s.addMember(c)
	case OpSetHealth:
		return s.setHealth(c)
	case OpBegin:
		return s.begin(c)
	case OpBackup:
		return s.backup(c)
	case OpLock:
		return s.lock(c)
	case OpForget:
		return s.forget(c)
	case OpPolicy:
		return s.policy(c)
	case OpCondemn:
		return s.condemn(c)
	case OpSweep:
		return s.sweep(c)
	case OpSwept:
		return s.swept(c)
	}
	return fmt.Errorf("%w: op %q", ErrRefused, c.Op)
}

func writable(t time.Time) bool {
	_, err := t.MarshalJSON()
	return err == nil && t.Year() >= 1
}

// prune lets sessions expire, and forgets finished sweeps no open session
// began before.
func (s *State) prune(now time.Time) {
	for id, se := range s.Sessions {
		if !now.Before(se.Expires) {
			delete(s.Sessions, id)
			s.bytes -= sessionBytes(se)
		}
	}
	oldest := s.Seq
	for _, se := range s.Sessions {
		if !se.Used {
			oldest = min(oldest, se.Began)
		}
	}
	s.Sweeps = slices.DeleteFunc(s.Sweeps, func(sw *Sweep) bool { return sw.Done != 0 && sw.Done <= oldest })
}

func (s *State) addMember(c Command) error {
	m := c.Member
	if m == nil || place.Check([]place.Member{{ID: m.ID, URL: m.URL}}) != nil || !validURL(m.URL) {
		return fmt.Errorf("%w: a member needs an id of lowercase letters, digits and dashes, and an http URL of up to %d bytes", ErrRefused, MaxURL)
	}
	if m.Key != "" && !validKey(m.Key) {
		return fmt.Errorf("%w: a member's key is a public key in hex", ErrRefused)
	}
	if old, ok := s.Members[m.ID]; ok {
		switch {
		case old.URL != m.URL:
			return fmt.Errorf("%w: member %s is at %s already", ErrRefused, m.ID, old.URL)
		case m.Key != "" && old.Key != m.Key:
			// A key is given when a member is added and never after: letting the
			// token set one on a member that has none would let a token holder
			// take over its identity, and shut out the node itself, for good.
			return fmt.Errorf("%w: member %s is added already, %s", ErrRefused, m.ID, map[bool]string{true: "with another key", false: "without a key, and it cannot be given one"}[old.Key != ""])
		}
		return nil
	}
	for _, other := range s.Members {
		if sameAddress(other.URL, m.URL) {
			return fmt.Errorf("%w: member %s is at that address already", ErrRefused, other.ID)
		}
	}
	nm := &Member{ID: m.ID, URL: m.URL, Health: Alive, Since: c.At, Key: m.Key}
	n := memberBytes(nm)
	if len(s.Members) >= MaxMembers || s.bytes+n > maxStateBytes {
		return fmt.Errorf("%w: the cluster has as many members as it can hold", ErrRefused)
	}
	s.Members[m.ID] = nm
	s.bytes += n
	return nil
}

func (s *State) setHealth(c Command) error {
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
	return nil
}

func (s *State) begin(c Command) error {
	if !sessionID.MatchString(c.Session) || c.TTL <= 0 || c.TTL > MaxTTL {
		return fmt.Errorf("%w: a session needs an id of 32 hex digits and a TTL up to %v", ErrRefused, MaxTTL)
	}
	if _, ok := s.Sessions[c.Session]; ok {
		return nil
	}
	if slices.ContainsFunc(s.Sweeps, func(sw *Sweep) bool { return sw.Done == 0 }) {
		return ErrSweeping
	}
	se := &Session{ID: c.Session, Began: s.Seq, Expires: c.At.Add(c.TTL)}
	if !writable(se.Expires) {
		return fmt.Errorf("%w: a session that ends past what JSON writes", ErrRefused)
	}
	n := sessionBytes(se)
	if len(s.Sessions) >= MaxSessions || s.bytes+n > maxStateBytes {
		return fmt.Errorf("%w: as many uploads are open as the cluster holds; wait for some to finish", ErrRefused)
	}
	s.Sessions[c.Session] = se
	s.bytes += n
	return nil
}

func (s *State) find(set string, id chunk.Hash) (int, *Backup) {
	for i, b := range s.Backups[set] {
		if b.ID == id {
			return i, b
		}
	}
	return -1, nil
}

func (s *State) backup(c Command) error {
	b := c.Backup
	if b == nil || !validSet(b.Set) || b.ID.IsZero() {
		return fmt.Errorf("%w: a backup needs a set name and a manifest", ErrRefused)
	}
	// The same tree backed up again is the same backup: it is locked
	// afresh from now, as if it were new. Its chunks were in use all
	// along, so no session is needed.
	if _, have := s.find(b.Set, b.ID); have != nil {
		if p := s.Policies[b.Set]; p != nil && p.Lock > 0 {
			if until := c.At.Add(p.Lock); until.After(have.LockUntil) && writable(until) {
				have.LockUntil = until
			}
		}
		return nil
	}
	se, ok := s.Sessions[c.Session]
	if !ok || se.Used {
		return fmt.Errorf("%w: no open session %q: begin one, upload, then commit", ErrRefused, c.Session)
	}
	// A sweep pending when the session began, or begun or finished since,
	// may have deleted a chunk the upload found already stored.
	for _, sw := range s.Sweeps {
		if sw.Done == 0 || sw.Done > se.Began {
			return ErrSwept
		}
	}
	total := 0
	for _, bs := range s.Backups {
		total += len(bs)
	}
	nb := Backup{Set: b.Set, ID: b.ID, At: c.At, Files: b.Files, Bytes: b.Bytes}
	if p := s.Policies[b.Set]; p != nil && p.Lock > 0 {
		nb.LockUntil = c.At.Add(p.Lock)
	}
	if !writable(nb.LockUntil) {
		return fmt.Errorf("%w: a lock past what JSON writes", ErrRefused)
	}
	n := backupBytes(&nb, len(s.Backups[b.Set]) == 0)
	if total >= MaxBackups || s.bytes+n > maxStateBytes {
		return fmt.Errorf("%w: the catalog holds as many backups as it can", ErrRefused)
	}
	s.Backups[b.Set] = append(s.Backups[b.Set], &nb)
	s.bytes += n
	se.Used = true
	s.LastBackup = s.Seq
	return nil
}

func (s *State) lock(c Command) error {
	if c.Backup == nil {
		return fmt.Errorf("%w: no backup", ErrRefused)
	}
	_, b := s.find(c.Set, c.Backup.ID)
	switch {
	case b == nil:
		return fmt.Errorf("%w: no backup %s in set %q", ErrRefused, c.Backup.ID, c.Set)
	case c.LockUntil.After(c.At.Add(MaxLock)) || !writable(c.LockUntil.UTC()):
		return fmt.Errorf("%w: a lock of more than %v", ErrRefused, MaxLock)
	case c.LockUntil.After(b.LockUntil):
		// A longer lock takes the most a backup can count as, so its
		// bytes stay as counted.
		old := backupBytes(b, false)
		b.LockUntil = c.LockUntil.UTC()
		s.bytes += backupBytes(b, false) - old
	}
	return nil
}

func (s *State) forget(c Command) error {
	if c.Backup == nil {
		return fmt.Errorf("%w: no backup", ErrRefused)
	}
	i, b := s.find(c.Set, c.Backup.ID)
	if b == nil {
		return nil
	}
	if c.At.Before(b.LockUntil) {
		return fmt.Errorf("%w until %s", ErrLocked, b.LockUntil.Format(time.RFC3339))
	}
	s.bytes -= backupBytes(b, len(s.Backups[c.Set]) == 1)
	s.Backups[c.Set] = slices.Delete(s.Backups[c.Set], i, i+1)
	if len(s.Backups[c.Set]) == 0 {
		delete(s.Backups, c.Set)
	}
	return nil
}

func (s *State) policy(c Command) error {
	p := c.Policy
	if p == nil || !validSet(c.Set) || p.Lock < 0 || p.Lock > MaxLock ||
		slices.ContainsFunc([]int{p.KeepLast, p.KeepDaily, p.KeepWeekly, p.KeepMonthly}, func(n int) bool { return n < 0 || n > MaxKeep }) {
		return fmt.Errorf("%w: a policy needs a set, a lock up to %v and keep counts up to %d", ErrRefused, MaxLock, MaxKeep)
	}
	old, had := s.Policies[c.Set]
	if had && p.Lock < old.Lock {
		return fmt.Errorf("%w: set %q locks its backups for %v; a policy may lengthen that, never shorten it", ErrRefused, c.Set, old.Lock)
	}
	np := *p
	n := policyBytes(c.Set, &np)
	if had {
		n -= policyBytes(c.Set, old)
	} else if len(s.Policies) >= MaxPolicies {
		return fmt.Errorf("%w: as many policies as the cluster holds", ErrRefused)
	}
	if s.bytes+n > maxStateBytes {
		return fmt.Errorf("%w: no room for the policy", ErrRefused)
	}
	s.Policies[c.Set] = &np
	s.bytes += n
	return nil
}

func (s *State) condemn(c Command) error {
	switch {
	case c.Round <= s.Round:
		return nil
	case c.Round != s.Round+1:
		return fmt.Errorf("%w: round %d follows round %d", ErrRefused, c.Round, s.Round)
	case s.Condemned != nil || slices.ContainsFunc(s.Sweeps, func(sw *Sweep) bool { return sw.Done == 0 }):
		return fmt.Errorf("%w: a round is still under way", ErrRefused)
	case len(s.Sweeps) >= MaxSweeps:
		return fmt.Errorf("%w: %d sweeps are still remembered for open uploads; wait for them to finish", ErrRefused, len(s.Sweeps))
	case len(c.Chunks) == 0 || len(c.Chunks) > MaxCondemn || !sortedUnique(c.Chunks):
		return fmt.Errorf("%w: a round condemns 1 to %d chunks, in order, each once", ErrRefused, MaxCondemn)
	}
	s.Condemned = &Condemned{Round: c.Round, At: c.At, Chunks: c.Chunks}
	s.Round = c.Round
	return nil
}

func (s *State) sweep(c Command) error {
	cd := s.Condemned
	switch {
	case cd == nil || c.Round != cd.Round:
		if c.Round <= s.Round {
			return nil // swept already, or a round given up
		}
		return fmt.Errorf("%w: round %d has nothing condemned", ErrRefused, c.Round)
	case c.At.Before(cd.At.Add(c.TTL)) || c.TTL < 0:
		return fmt.Errorf("%w: round %d's grace has not passed", ErrRefused, c.Round)
	case s.LastBackup > c.AsOf || c.AsOf > s.Seq:
		// A backup committed since the references were read may use what
		// would be swept.
		return fmt.Errorf("%w: the catalog changed since the sweep was worked out", ErrRefused)
	case !sortedUnique(c.Chunks) || !subset(c.Chunks, cd.Chunks):
		return fmt.Errorf("%w: a sweep takes only chunks its round condemned, in order, each once", ErrRefused)
	}
	s.Condemned = nil
	if len(c.Chunks) > 0 {
		s.Sweeps = append(s.Sweeps, &Sweep{Round: c.Round, Seq: s.Seq, Chunks: c.Chunks})
	}
	return nil
}

func (s *State) swept(c Command) error {
	for _, sw := range s.Sweeps {
		if sw.Round == c.Round && sw.Done == 0 {
			sw.Done, sw.Chunks = s.Seq, nil
		}
	}
	return nil
}

func sortedUnique(hs []chunk.Hash) bool {
	for i := 1; i < len(hs); i++ {
		if bytes.Compare(hs[i-1][:], hs[i][:]) >= 0 {
			return false
		}
	}
	return true
}

// subset says whether every one of a, in order, is in b, in order.
func subset(a, b []chunk.Hash) bool {
	j := 0
	for _, h := range a {
		for j < len(b) && b[j] != h {
			j++
		}
		if j == len(b) {
			return false
		}
		j++
	}
	return true
}

// Pending is the chunks of sweeps not finished: being deleted.
func (s *State) Pending() map[chunk.Hash]uint64 {
	out := map[chunk.Hash]uint64{}
	for _, sw := range s.Sweeps {
		for _, h := range sw.Chunks {
			out[h] = sw.Round
		}
	}
	return out
}

// longestTime is the longest a UTC time encodes, as Apply stores them.
var longestTime = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)

// memberBytes is the most a member takes in a snapshot, with its key in the
// map: at the longest health and the longest time, so a change of health,
// which changes both, never changes what the member is counted as. It
// depends only on the id and URL, which never change: Apply and Restore
// count alike.
func memberBytes(m *Member) int64 {
	// With a key, at its length: giving a member its key later changes nothing.
	c := Member{ID: m.ID, URL: m.URL, Health: Suspect, Since: longestTime, Key: strings.Repeat("0", keyHexLength)}
	b, _ := json.Marshal(&c)
	k, _ := json.Marshal(m.ID)
	return int64(len(b) + len(k) + 2)
}

// backupBytes is the most a backup takes in a snapshot, at the longest
// lock, so lengthening its lock never changes what it counts as; and its
// set's key too if it is the set's first.
func backupBytes(b *Backup, first bool) int64 {
	c := *b
	c.LockUntil = longestTime
	v, _ := json.Marshal(&c)
	n := int64(len(v) + 1)
	if first {
		k, _ := json.Marshal(b.Set)
		n += int64(len(k) + 4)
	}
	return n
}

// sessionBytes is the most a session takes, used or not.
func sessionBytes(se *Session) int64 {
	c := *se
	c.Used = true
	v, _ := json.Marshal(&c)
	return int64(len(v) + len(c.ID) + 4) // its key repeats the id
}

func policyBytes(set string, p *Policy) int64 {
	v, _ := json.Marshal(p)
	k, _ := json.Marshal(set)
	return int64(len(v) + len(k) + 2)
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

// Restore decodes a snapshot, held to what Apply would have let in.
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
	if s.Policies == nil {
		s.Policies = map[string]*Policy{}
	}
	if s.Sessions == nil {
		s.Sessions = map[string]*Session{}
	}
	bad := func(what string, args ...any) error {
		return fmt.Errorf("meta: a snapshot with %s", fmt.Sprintf(what, args...))
	}
	backups := 0
	addresses := map[string]bool{}
	for id, m := range s.Members {
		if m == nil || m.ID != id || place.Check([]place.Member{{ID: m.ID, URL: m.URL}}) != nil || !validURL(m.URL) ||
			(m.Health != Alive && m.Health != Suspect && m.Health != Dead) || addresses[address(m.URL)] || (m.Key != "" && !validKey(m.Key)) {
			return nil, bad("a bad member %q", id)
		}
		addresses[address(m.URL)] = true
		s.bytes += memberBytes(m)
	}
	for set, bs := range s.Backups {
		for i, b := range bs {
			if b == nil || b.Set != set || !validSet(set) || b.ID.IsZero() {
				return nil, bad("a bad backup in %q", set)
			}
			s.bytes += backupBytes(b, i == 0)
			backups++
		}
	}
	for set, p := range s.Policies {
		if p == nil || !validSet(set) || p.Lock < 0 || p.Lock > MaxLock ||
			slices.ContainsFunc([]int{p.KeepLast, p.KeepDaily, p.KeepWeekly, p.KeepMonthly}, func(n int) bool { return n < 0 || n > MaxKeep }) {
			return nil, bad("a bad policy for %q", set)
		}
		s.bytes += policyBytes(set, p)
	}
	for id, se := range s.Sessions {
		if se == nil || se.ID != id || !sessionID.MatchString(id) || se.Began > s.Seq {
			return nil, bad("a bad session %q", id)
		}
		s.bytes += sessionBytes(se)
	}
	if cd := s.Condemned; cd != nil && (cd.Round != s.Round || len(cd.Chunks) == 0 || len(cd.Chunks) > MaxCondemn || !sortedUnique(cd.Chunks)) {
		return nil, bad("a bad round condemned")
	}
	pending := 0
	for _, sw := range s.Sweeps {
		switch {
		case sw == nil || sw.Round > s.Round || sw.Seq > s.Seq || sw.Done > s.Seq || len(sw.Chunks) > MaxCondemn || !sortedUnique(sw.Chunks):
			return nil, bad("a bad sweep")
		case sw.Done == 0:
			pending++
		}
	}
	if len(s.Members) > MaxMembers || backups > MaxBackups || len(s.Policies) > MaxPolicies || len(s.Sessions) > MaxSessions ||
		len(s.Sweeps) > MaxSweeps || pending > 1 || (pending > 0 && s.Condemned != nil) || s.LastBackup > s.Seq || s.bytes > maxStateBytes {
		return nil, errors.New("meta: a snapshot larger than the state may grow")
	}
	return s, nil
}
