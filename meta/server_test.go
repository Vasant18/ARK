package meta

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/raft"
)

const token = "a-cluster-token-for-tests"

// replica is one metadata replica on a fixed address, which a test can
// crash and start again from its log.
type replica struct {
	id  uint64
	dir string
	key ed25519.PrivateKey
	cfg Config
	srv atomic.Pointer[Server]
	ts  *httptest.Server
}

type metaCluster struct {
	t  *testing.T
	rs []*replica
}

func newMetaCluster(t *testing.T, n int, compact uint64) *metaCluster {
	t.Helper()
	return newMetaClusterWith(t, n, func(c *Config) { c.CompactEvery = compact })
}

func newMetaClusterWith(t *testing.T, n int, opts func(*Config)) *metaCluster {
	t.Helper()
	c := &metaCluster{t: t}
	peers := map[uint64]string{}
	keys := map[uint64]ed25519.PublicKey{}
	for i := range n {
		priv, pub, err := NewRaftKey()
		must(t, err)
		r := &replica{id: uint64(i + 1), dir: t.TempDir(), key: priv}
		keys[r.id] = pub
		r.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			s := r.srv.Load()
			if s == nil {
				conn, _, _ := w.(http.Hijacker).Hijack()
				conn.Close()
				return
			}
			s.Handler().ServeHTTP(w, req)
		}))
		t.Cleanup(r.ts.Close)
		peers[r.id] = r.ts.URL
		c.rs = append(c.rs, r)
	}
	for _, r := range c.rs {
		r.cfg = Config{ID: r.id, Peers: peers, Dir: r.dir, Token: token, Tick: 20 * time.Millisecond, Key: r.key, PeerKeys: keys}
		opts(&r.cfg)
		c.start(r)
	}
	t.Cleanup(func() {
		for _, r := range c.rs {
			c.crash(r)
		}
	})
	return c
}

func (c *metaCluster) start(r *replica) {
	c.t.Helper()
	s, err := Open(r.cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	r.srv.Store(s)
}

func (c *metaCluster) crash(r *replica) {
	if s := r.srv.Swap(nil); s != nil {
		s.Close()
	}
}

func (c *metaCluster) client() *Client {
	var urls []string
	for _, r := range c.rs {
		urls = append(urls, r.ts.URL)
	}
	return NewClient(urls, token)
}

// leader waits for a replica to lead.
func (c *metaCluster) leader() *replica {
	c.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for _, r := range c.rs {
			if s := r.srv.Load(); s != nil && s.Status().State == raft.Leader {
				return r
			}
		}
	}
	c.t.Fatal("no leader within 10 s")
	return nil
}

func ctx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// record commits b in a session of its own.
func record(t *testing.T, cl *Client, b Backup) error {
	t.Helper()
	se, err := cl.Begin(ctx(t))
	if err != nil {
		return err
	}
	return cl.RecordBackup(ctx(t), b, se.Session)
}

func backup(set string, i int) Backup {
	return Backup{Set: set, ID: chunk.Sum(fmt.Appendf(nil, "manifest %d", i)), Files: i}
}

func TestAClusterElectsAndKeepsTheCatalog(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	cl := c.client()
	for i := range 3 {
		must(t, cl.AddMember(ctx(t), fmt.Sprintf("n%d", i), fmt.Sprintf("http://10.0.0.%d:7600", i)))
	}
	must(t, record(t, cl, backup("laptop", 1)))
	ms, err := cl.Members(ctx(t))
	must(t, err)
	if len(ms) != 3 || ms[2].ID != "n2" || ms[2].Health != Alive {
		t.Fatalf("%+v", ms)
	}
	bs, err := cl.Backups(ctx(t), "laptop")
	must(t, err)
	if len(bs) != 1 || bs[0].Files != 1 || bs[0].At.IsZero() {
		t.Fatalf("%+v", bs)
	}
	// Asked first, a follower points to the leader, and the client follows.
	lead := c.leader()
	var follower *replica
	for _, r := range c.rs {
		if r != lead {
			follower = r
		}
	}
	direct := NewClient([]string{follower.ts.URL, lead.ts.URL}, token)
	must(t, record(t, direct, backup("laptop", 2)))
}

// Members and backups survive the leader crashing; a new leader takes
// writes, and the old one, started again from its log, catches up.
func TestTheMetadataSurvivesALeaderCrash(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	cl := c.client()
	must(t, cl.AddMember(ctx(t), "n1", "http://a"))
	for i := range 10 {
		must(t, record(t, cl, backup("s", i)))
	}
	old := c.leader()
	c.crash(old)
	must(t, record(t, cl, backup("s", 10)))
	if c.leader() == old {
		t.Fatal("the crashed replica still leads")
	}
	bs, err := cl.Backups(ctx(t), "s")
	must(t, err)
	if len(bs) != 11 {
		t.Fatalf("%d backups after the leader crashed", len(bs))
	}
	c.start(old)
	want := c.leader().srv.Load().Status().Commit
	for deadline := time.Now().Add(10 * time.Second); old.srv.Load().Status().Applied < want; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the restarted replica applied %d of %d", old.srv.Load().Status().Applied, want)
		}
	}
	got := make(chan int, 1)
	s := old.srv.Load()
	must(t, s.do(ctx(t), func() { got <- len(s.state.BackupList("s")) }))
	if n := <-got; n != 11 {
		t.Fatalf("the restarted replica has %d backups", n)
	}
}

// A replica down while the others compacted their logs catches up from a
// snapshot.
func TestALaggingReplicaCatchesUpFromASnapshot(t *testing.T) {
	c := newMetaCluster(t, 3, 20)
	cl := c.client()
	lead := c.leader()
	var down *replica
	for _, r := range c.rs {
		if r != lead {
			down = r
			break
		}
	}
	c.crash(down)
	for i := range 80 {
		must(t, record(t, cl, backup("s", i)))
	}
	if c.leader().srv.Load().Status().SnapshotIndex == 0 {
		t.Fatal("the leader never compacted")
	}
	c.start(down)
	want := c.leader().srv.Load().Status().Commit
	for deadline := time.Now().Add(10 * time.Second); down.srv.Load().Status().Applied < want; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("applied %d of %d", down.srv.Load().Status().Applied, want)
		}
	}
	got := make(chan int, 1)
	s := down.srv.Load()
	must(t, s.do(ctx(t), func() { got <- len(s.state.BackupList("s")) }))
	if n := <-got; n != 80 {
		t.Fatalf("%d backups after catching up", n)
	}
}

// A read sees every write acknowledged before it.
func TestAReadSeesEveryWriteBeforeIt(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	cl := c.client()
	for i := range 30 {
		must(t, record(t, cl, backup("s", i)))
		bs, err := cl.Backups(ctx(t), "s")
		must(t, err)
		if len(bs) != i+1 {
			t.Fatalf("after write %d a read saw %d", i, len(bs))
		}
	}
}

func TestARefusedCommandIsAConflict(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	cl := c.client()
	must(t, cl.AddMember(ctx(t), "n1", "http://a"))
	must(t, cl.AddMember(ctx(t), "n1", "http://a")) // the same again is fine
	if err := cl.AddMember(ctx(t), "n1", "http://b"); !errors.Is(err, ErrConflict) {
		t.Fatalf("%v", err)
	}
	// One address under two names would count one disk twice.
	for _, u := range []string{"http://a", "HTTP://A", "http://a:80", "http://a/"} {
		if err := cl.AddMember(ctx(t), "n2", u); !errors.Is(err, ErrConflict) {
			t.Errorf("%s: %v", u, err)
		}
	}
	must(t, cl.AddMember(ctx(t), "n2", "http://a:8080"))
}

// Without the token, nothing of the API answers.
func TestTheTokenIsNeeded(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	for _, path := range []string{"/v1/meta/members", "/v1/meta/status", "/v1/meta/health"} {
		resp, err := http.Get(c.rs[0].ts.URL + path)
		must(t, err)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: %d", path, resp.StatusCode)
		}
	}
}

// postRaft sends a batch to replica to, with the header given.
func postRaft(t *testing.T, r *replica, header string, body []byte, bearer string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, r.ts.URL+"/v1/raft", bytes.NewReader(body))
	if header != "" {
		req.Header.Set(raftHeader, header)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	resp.Body.Close()
	return resp.StatusCode
}

// Raft's traffic needs a replica's signature, not the cluster token, which
// every client holds; and a replica can speak only as itself.
func TestOnlyAReplicaSpeaksRaftAndOnlyForItself(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	lead := c.leader()
	var victim, other *replica
	for _, r := range c.rs {
		if r != lead && victim == nil {
			victim = r
		} else if r != lead {
			other = r
		}
	}
	term := victim.srv.Load().Status().Term
	// An append in a later term would make the victim follow whoever sent
	// it into that term: lease or no lease.
	forged := func(from uint64) []byte {
		b, _ := json.Marshal([]raft.Message{{Type: raft.MsgApp, From: from, To: victim.id, Term: term + 50}})
		return b
	}
	stranger, _, _ := NewRaftKey()
	for what, c := range map[string]struct {
		header, bearer string
		body           []byte
		want           int
	}{
		"the cluster token":  {"", token, forged(other.id), http.StatusUnauthorized},
		"no signature":       {"", token, forged(other.id), http.StatusUnauthorized},
		"a stranger's key":   {sign(stranger, other.id, victim.id, time.Now(), forged(other.id)), token, forged(other.id), http.StatusUnauthorized},
		"signed long ago":    {sign(other.key, other.id, victim.id, time.Now().Add(-time.Hour), forged(other.id)), token, forged(other.id), http.StatusUnauthorized},
		"a changed body":     {sign(other.key, other.id, victim.id, time.Now(), forged(other.id)), token, forged(lead.id), http.StatusUnauthorized},
		"for another target": {sign(other.key, other.id, lead.id, time.Now(), forged(other.id)), token, forged(other.id), http.StatusUnauthorized},
		"signed, no token":   {sign(other.key, other.id, victim.id, time.Now(), forged(other.id)), "", forged(other.id), http.StatusUnauthorized},
		// Signed by a replica, but in another's name: taken, then dropped.
		"in another's name": {sign(other.key, other.id, victim.id, time.Now(), forged(lead.id)), token, forged(lead.id), http.StatusNoContent},
	} {
		if got := postRaft(t, victim, c.header, c.body, c.bearer); got != c.want {
			t.Errorf("%s: %d, want %d", what, got, c.want)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if got := victim.srv.Load().Status().Term; got >= term+50 {
		t.Fatalf("a forged append moved replica %d to term %d", victim.id, got)
	}
}

// A replica's word on where the leader is does not send the token to an
// address the client was not given.
func TestALeaderHintElsewhereIsNotFollowed(t *testing.T) {
	var got atomic.Int32
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got.Add(1) }))
	defer evil.Close()
	liar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply(w, http.StatusMisdirectedRequest, NotLeader{Error: "not me", Leader: evil.URL})
	}))
	defer liar.Close()
	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := NewClient([]string{liar.URL}, token).Members(short); err == nil {
		t.Fatal("a liar's hint answered")
	}
	if got.Load() != 0 {
		t.Fatalf("the token went to the address a replica named: %d requests", got.Load())
	}
}

// refusedUnread sends, over a bare connection, headers announcing a large
// body, and two bytes of it, then waits for an answer. A server that reads
// the body before answering never answers; one that checks the claim
// first answers at once.
func refusedUnread(t *testing.T, addr, header string) int {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	must(t, err)
	defer conn.Close()
	fmt.Fprintf(conn, "POST /v1/raft HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Length: 100000000\r\n", token)
	if header != "" {
		fmt.Fprintf(conn, "%s: %s\r\n", raftHeader, header)
	}
	fmt.Fprintf(conn, "\r\n[{")
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no answer while the body was still coming: %v", err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// A batch without a good claim is refused before its body is read.
func TestAnUnsignedBatchIsRefusedUnread(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	addr := c.rs[0].ts.Listener.Addr().String()
	now := fmt.Sprint(time.Now().Unix())
	fake := " 1048576 " + strings.Repeat("0", 64) + " " + strings.Repeat("A", 86) + "=="
	stranger, _, _ := NewRaftKey()
	for what, header := range map[string]string{
		"none":             "",
		"the old form":     "2 " + now + " " + strings.Repeat("A", 86) + "==",
		"a stranger":       "99 " + now + fake,
		"from itself":      "1 " + now + fake,
		"long ago":         "2 1" + fake,
		"a forged peer":    "2 " + now + fake,
		"a stranger's key": sign(stranger, 2, 1, time.Now(), make([]byte, 100000000)),
	} {
		if got := refusedUnread(t, addr, header); got != http.StatusUnauthorized {
			t.Errorf("%s: %d", what, got)
		}
	}
}

// replay sends a header replica from really signed, as someone who caught
// it on the wire could, with two bytes of the body it vouches for: it may
// hold one of that peer's slots, but only until the read deadline.
func replay(t *testing.T, addr string, key ed25519.PrivateKey, from, to uint64) net.Conn {
	t.Helper()
	body := make([]byte, 400<<10)
	conn, err := net.Dial("tcp", addr)
	must(t, err)
	fmt.Fprintf(conn, "POST /v1/raft HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\n%s: %s\r\nContent-Length: %d\r\n\r\n[{",
		token, raftHeader, sign(key, from, to, time.Now(), body), len(body))
	return conn
}

// A claim must be signed to hold a slot. A replayed one holds only its own
// peer's, and only until the read deadline: other peers get through.
func TestOnlyASignedClaimHoldsASlotAndBriefly(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	victim := c.rs[0]
	addr := victim.ts.Listener.Addr().String()
	start := time.Now()
	var held []net.Conn
	for range 2 {
		held = append(held, replay(t, addr, c.rs[1].key, 2, victim.id))
	}
	defer func() {
		for _, c := range held {
			c.Close()
		}
	}()
	time.Sleep(200 * time.Millisecond)
	// Replica 3 is not held up by what holds replica 2's slots.
	body, _ := json.Marshal([]raft.Message{{Type: raft.MsgAppResp, From: 3, To: victim.id, Term: 1}})
	t3 := time.Now()
	if got := postRaft(t, victim, sign(c.rs[2].key, 3, victim.id, time.Now(), body), body, token); got != http.StatusNoContent || time.Since(t3) > 900*time.Millisecond {
		t.Fatalf("replica 3's batch, with replica 2's slots held: %d after %v", got, time.Since(t3))
	}
	// The replays lose their slots by the deadline, refused.
	for _, conn := range held {
		conn.SetReadDeadline(time.Now().Add(readWithin + 3*time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err == nil {
			resp.Body.Close()
		}
		if err == nil && resp.StatusCode == http.StatusNoContent {
			t.Fatal("a replay that never finished was taken")
		}
	}
	if took := time.Since(start); took > readWithin+2*time.Second {
		t.Fatalf("replays held their slots %v", took)
	}
	// And then replica 2 gets through again.
	body2, _ := json.Marshal([]raft.Message{{Type: raft.MsgAppResp, From: 2, To: victim.id, Term: 1}})
	if got := postRaft(t, victim, sign(c.rs[1].key, 2, victim.id, time.Now(), body2), body2, token); got != http.StatusNoContent {
		t.Fatalf("replica 2 after the replays: %d", got)
	}
}

// Batches are split to fit what a peer takes, in order, none lost.
func TestBatchesFitWhatAPeerTakes(t *testing.T) {
	var ms []raft.Message
	for i := range 2000 {
		ms = append(ms, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: uint64(i), Entries: []raft.Entry{{Index: uint64(i), Data: make([]byte, 300)}}})
	}
	bodies := pack(ms, 64<<10)
	var got []raft.Message
	for _, b := range bodies {
		if len(b) > 64<<10 {
			t.Fatalf("a body of %d bytes", len(b))
		}
		var part []raft.Message
		must(t, json.Unmarshal(b, &part))
		got = append(got, part...)
	}
	if len(bodies) < 2 || len(got) != len(ms) || got[1999].Term != 1999 {
		t.Fatalf("%d bodies, %d messages", len(bodies), len(got))
	}
	huge := raft.Message{Type: raft.MsgSnap, Snapshot: &raft.Snapshot{Data: make([]byte, 100<<10)}}
	if bs := pack([]raft.Message{ms[0], huge, ms[1]}, 64<<10); len(bs) != 1 {
		t.Fatalf("a message over the limit: %d bodies", len(bs))
	}
}

// Proposals that arrive together share a write of the log: sixty-four at once
// cost far fewer than sixty-four writes on the leader, and every one still
// commits.
func TestConcurrentProposalsShareLogWrites(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	l := c.leader()
	cl := c.client()
	before := l.srv.Load().saves.Load()
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 64 {
		wg.Go(func() { errs <- record(t, cl, backup("s", i)) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		must(t, err)
	}
	saves := l.srv.Load().saves.Load() - before
	if saves >= 64 {
		t.Errorf("128 proposals took %d writes of the leader's log", saves)
	}
	t.Logf("128 proposals, %d writes of the leader's log", saves)
}
