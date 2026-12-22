package meta

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/ark/node"
)

func nodeKey(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	priv, pub, err := NewRaftKey()
	must(t, err)
	return priv, hex.EncodeToString(pub)
}

func TestACheckedBeatNamesTheNodeTheTimeAndTheBody(t *testing.T) {
	priv, pubHex := nodeKey(t)
	pub, _ := ParsePublicKey(pubHex)
	other, _ := nodeKey(t)
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"id":"n1"}`)
	good := signBeat(priv, "n1", now, body)

	if _, err := checkBeat(good, pub, "n1", now, body); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		header string
		id     string
		at     time.Time
		body   []byte
	}{
		"another node's id":     {good, "n2", now, body},
		"another body":          {good, "n1", now, []byte(`{"id":"n1","x":1}`)},
		"another key":           {signBeat(other, "n1", now, body), "n1", now, body},
		"signed too long ago":   {good, "n1", now.Add(maxBeatSkew + time.Second), body},
		"signed in the future":  {good, "n1", now.Add(-maxBeatSkew - time.Second), body},
		"nothing":               {"", "n1", now, body},
		"a header of two parts": {"1 2", "n1", now, body},
		"not a number":          {"x " + strings.Fields(good)[1] + " " + strings.Fields(good)[2], "n1", now, body},
		"a short hash":          {strings.Fields(good)[0] + " abcd " + strings.Fields(good)[2], "n1", now, body},
		"a short signature":     {strings.Fields(good)[0] + " " + strings.Fields(good)[1] + " AAAA", "n1", now, body},
	} {
		if _, err := checkBeat(tc.header, pub, tc.id, tc.at, tc.body); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// postBeat sends a heartbeat the way a node would, with the header given.
func postBeat(t *testing.T, url string, hb Heartbeat, header string) (int, []byte) {
	t.Helper()
	body, _ := json.Marshal(hb)
	req, _ := http.NewRequest("POST", url+"/v1/meta/heartbeat", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	if header != "" {
		req.Header.Set(nodeHeader, header)
	}
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

// A member added with a key is believed only when signed by it. The token alone
// says nothing about which node is calling, so it cannot beat for another.
func TestAKeyedNodeIsBelievedOnlyWhenItSigns(t *testing.T) {
	c := newMetaClusterWith(t, 3, quickDetection)
	l := c.leader()
	cl := c.client()
	k1, pub1 := nodeKey(t)
	k2, pub2 := nodeKey(t)
	must(t, cl.AddMemberWithKey(ctx(t), "n1", "http://127.0.0.1:1", pub1))
	must(t, cl.AddMemberWithKey(ctx(t), "n2", "http://127.0.0.1:2", pub2))
	must(t, cl.AddMember(ctx(t), "n3", "http://127.0.0.1:3"))

	hb := func(id string) Heartbeat { return Heartbeat{ID: id, Stats: node.Stats{Chunks: 3}} }
	url := l.ts.URL

	// Signed by its own key: accepted.
	body, _ := json.Marshal(hb("n1"))
	good := signBeat(k1, "n1", time.Now(), body)
	if status, out := postBeat(t, url, hb("n1"), good); status != 200 {
		t.Fatalf("a signed heartbeat: %d %s", status, out)
	}
	// The token alone, for a node that has a key.
	if status, _ := postBeat(t, url, hb("n1"), ""); status != 401 {
		t.Errorf("an unsigned heartbeat for a keyed node: %d, want 401", status)
	}
	// Another node's key, claiming to be n1.
	if status, _ := postBeat(t, url, hb("n1"), signBeat(k2, "n1", time.Now(), body)); status != 401 {
		t.Errorf("signed by another node's key: %d, want 401", status)
	}
	// n2's own signature moved to a report for n1.
	b2, _ := json.Marshal(hb("n2"))
	if status, _ := postBeat(t, url, hb("n1"), signBeat(k2, "n2", time.Now(), b2)); status != 401 {
		t.Errorf("n2's signature on n1's report: %d, want 401", status)
	}
	// The same heartbeat again: replayed.
	if status, _ := postBeat(t, url, hb("n1"), good); status != 401 {
		t.Errorf("a captured heartbeat played again: %d, want 401", status)
	}
	// A later one is fine.
	if status, out := postBeat(t, url, hb("n1"), signBeat(k1, "n1", time.Now(), body)); status != 200 {
		t.Fatalf("the next signed heartbeat: %d %s", status, out)
	}
	// A node with no key still beats on the token, and says so.
	if status, _ := postBeat(t, url, hb("n3"), ""); status != 200 {
		t.Errorf("an unkeyed node's heartbeat: %d", status)
	}
	seen, err := cl.Health(ctx(t))
	must(t, err)
	signed := map[string]bool{}
	for _, s := range seen {
		signed[s.ID] = s.Signed
	}
	if !signed["n1"] || !signed["n2"] || signed["n3"] {
		t.Errorf("signed: %v", signed)
	}
}

// A keyed node that someone beats for stops looking alive when its own
// heartbeats stop: a forged one does not keep it up.
func TestForgedBeatsDoNotKeepAKeyedNodeAlive(t *testing.T) {
	c := newMetaClusterWith(t, 3, quickDetection)
	c.leader()
	cl := c.client()
	_, pub := nodeKey(t)
	must(t, cl.AddMemberWithKey(ctx(t), "n1", "http://127.0.0.1:1", pub))
	stop := make(chan struct{})
	defer close(stop)
	go beat(cl, "n1", stop) // the token alone, as a thief would
	waitFor(t, cl, "n1", Dead, 5*time.Second)
}

// A key is given when a member is added, and never after: not to one that has
// none (the token would take over its identity and shut the node out) and never
// changed.
func TestAMembersKeyIsGivenWhenItIsAddedAndNeverAfter(t *testing.T) {
	c := newMetaCluster(t, 3, 0)
	c.leader()
	cl := c.client()
	_, a := nodeKey(t)
	_, b := nodeKey(t)
	must(t, cl.AddMemberWithKey(ctx(t), "n1", "http://127.0.0.1:1", a))
	must(t, cl.AddMemberWithKey(ctx(t), "n1", "http://127.0.0.1:1", a))
	must(t, cl.AddMember(ctx(t), "n1", "http://127.0.0.1:1"))
	if err := cl.AddMemberWithKey(ctx(t), "n1", "http://127.0.0.1:1", b); err == nil {
		t.Error("a member's key was changed")
	}
	must(t, cl.AddMember(ctx(t), "n2", "http://127.0.0.1:2"))
	if err := cl.AddMemberWithKey(ctx(t), "n2", "http://127.0.0.1:2", b); err == nil {
		t.Error("a member that was added without a key was given one")
	}
	if err := cl.AddMemberWithKey(ctx(t), "n3", "http://127.0.0.1:3", "not-a-key"); err == nil {
		t.Error("a member was added with a key that is not one")
	}
	ms, err := cl.Members(ctx(t))
	must(t, err)
	keys := map[string]string{}
	for _, m := range ms {
		keys[m.ID] = m.Key
	}
	if len(ms) != 2 || keys["n1"] != a || keys["n2"] != "" {
		t.Errorf("members: %+v", ms)
	}
}

// A heartbeat signed before the leader's term began is refused: it may have been
// heard by the leader before, and a captured one must not be played to the next.
func TestABeatSignedBeforeThisLeadersTermIsRefused(t *testing.T) {
	c := newMetaClusterWith(t, 3, quickDetection)
	l := c.leader()
	cl := c.client()
	k, pub := nodeKey(t)
	must(t, cl.AddMemberWithKey(ctx(t), "n1", "http://127.0.0.1:1", pub))
	since := l.srv.Load().leaderSince()
	hb := Heartbeat{ID: "n1", Stats: node.Stats{Chunks: 1}}
	body, _ := json.Marshal(hb)
	if status, _ := postBeat(t, l.ts.URL, hb, signBeat(k, "n1", since.Add(-time.Second), body)); status != 401 {
		t.Errorf("signed a second before the term began: %d, want 401", status)
	}
	if status, out := postBeat(t, l.ts.URL, hb, signBeat(k, "n1", time.Now(), body)); status != 200 {
		t.Errorf("signed now: %d %s", status, out)
	}
}

// A snapshot's members are held to the same rule: a key that is not a key is refused.
func TestASnapshotWithABadMemberKeyIsRefused(t *testing.T) {
	if _, err := Restore([]byte(`{"members":{"n1":{"id":"n1","url":"http://a","health":"alive","key":"zz"}}}`)); err == nil {
		t.Error("restored a member with a bad key")
	}
	_, k := nodeKey(t)
	if _, err := Restore([]byte(`{"members":{"n1":{"id":"n1","url":"http://a","health":"alive","key":"` + k + `"}}}`)); err != nil {
		t.Errorf("a member with a good key: %v", err)
	}
}
