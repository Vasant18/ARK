package meta

import (
	"context"
	"log"
	"time"

	"github.com/Vasant18/vaultmesh/node"
	"github.com/Vasant18/vaultmesh/repair"
)

// Beat tells the leader every interval that storage node id is up, and how
// its store is, until ctx ends. The tasks in each answer go to w. Failures
// are logged when they start and when they end.
func (c *Client) Beat(ctx context.Context, id string, st *node.Store, w *repair.Worker, every time.Duration) {
	failing := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		hctx, cancel := context.WithTimeout(ctx, max(2*every, time.Second))
		sent := time.Now()
		tasks, err := c.Heartbeat(hctx, Heartbeat{ID: id, Stats: st.Stats(), Repair: w.Counts()})
		cancel()
		switch {
		case err != nil && !failing && ctx.Err() == nil:
			log.Printf("vmnode: heartbeats are failing: %v", err)
			failing = true
		case err == nil && failing:
			log.Printf("vmnode: heartbeats are getting through again")
			failing = false
		}
		if err == nil {
			w.GiveAt(tasks, sent)
		}
	}
}
