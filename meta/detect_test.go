package meta

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/vaultmesh/node"
)

func quickDetection(c *Config) {
	c.SuspectAfter, c.DeadAfter, c.DetectEvery = 300*time.Millisecond, 900*time.Millisecond, 50*time.Millisecond
}

// healthOf asks the cluster how a member is.
func healthOf(t *testing.T, cl *Client, id string) Health {
	t.Helper()
	ms, err := cl.Members(ctx(t))
	must(t, err)
	for _, m := range ms {
		if m.ID == id {
			return m.Health
		}
	}
	t.Fatalf("no member %s", id)
	return ""
}

// waitFor polls until the member has health h, failing after d.
func waitFor(t *testing.T, cl *Client, id string, h Health, d time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	for time.Since(start) < d {
		if healthOf(t, cl, id) == h {
			return time.Since(start)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s did not turn %s within %v; it is %s", id, h, d, healthOf(t, cl, id))
	return 0
}

// beat sends heartbeats for id until stop is closed.
func beat(cl *Client, id string, stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(50 * time.Millisecond):
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		cl.Heartbeat(ctx, Heartbeat{ID: id, Stats: node.Stats{Chunks: 7}})
		cancel()
	}
}

// A node that keeps beating stays alive; one gone silent turns suspect,
// then dead; heard again, it is alive.
func TestASilentNodeTurnsSuspectThenDead(t *testing.T) {
	c := newMetaClusterWith(t, 3, quickDetection)
	cl := c.client()
	must(t, cl.AddMember(ctx(t), "n1", "http://a"))
	stop := make(chan struct{})
	go beat(cl, "n1", stop)
	time.Sleep(1500 * time.Millisecond)
	if h := healthOf(t, cl, "n1"); h != Alive {
		t.Fatalf("a node beating every 50 ms is %s", h)
	}
	seen, err := cl.Health(ctx(t))
	must(t, err)
	if len(seen) != 1 || seen[0].Stats == nil || seen[0].Stats.Chunks != 7 {
		t.Fatalf("the leader's view: %+v", seen)
	}
	close(stop)
	toSuspect := waitFor(t, cl, "n1", Suspect, 2*time.Second)
	toDead := waitFor(t, cl, "n1", Dead, 3*time.Second)
	t.Logf("silent: suspect after about %v more, dead after %v more", toSuspect, toDead)
	stop = make(chan struct{})
	defer close(stop)
	go beat(cl, "n1", stop)
	waitFor(t, cl, "n1", Alive, 2*time.Second)
}

// A new leader has heard nobody yet: it waits a full window before it
// judges, so a node beating throughout never turns dead on a failover.
func TestAFailoverDoesNotKillALiveNode(t *testing.T) {
	c := newMetaClusterWith(t, 3, quickDetection)
	cl := c.client()
	must(t, cl.AddMember(ctx(t), "n1", "http://a"))
	stop := make(chan struct{})
	defer close(stop)
	go beat(cl, "n1", stop)
	time.Sleep(500 * time.Millisecond)
	c.crash(c.leader())
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if h := healthOf(t, cl, "n1"); h == Dead {
			t.Fatal("a node beating throughout was declared dead across a failover")
		}
	}
}

// A heartbeat counts only from a node an operator added.
func TestAHeartbeatFromAStrangerIsRefused(t *testing.T) {
	c := newMetaClusterWith(t, 3, quickDetection)
	_, err := c.client().Heartbeat(ctx(t), Heartbeat{ID: "intruder"})
	if err == nil || !strings.Contains(err.Error(), "not a member") {
		t.Fatalf("%v", err)
	}
}
