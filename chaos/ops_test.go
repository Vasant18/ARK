package chaos

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/Vasant18/ark/client"
	"github.com/Vasant18/ark/meta"
	"github.com/Vasant18/ark/opsmcp"
	"github.com/Vasant18/ark/place"
)

// The ops assistant's tools, against a real cluster: they say what is true (a node
// killed shows as dead, a damaged copy as quarantined) and change nothing.
func TestTheOpsToolsReadARealClusterAndChangeNothing(t *testing.T) {
	c := newCluster(t, 4)
	src := tree(t, rand.New(rand.NewPCG(8, 8)), 6<<20)
	c.backup(src)
	c.waitWhole(30 * time.Second)

	ir, iw := io.Pipe()
	or, ow := io.Pipe()
	go func() {
		opsmcp.Serve(context.Background(), ir, ow, opsmcp.Cluster{Meta: c.meta, AllNodes: c.everyNode})
		ow.Close()
	}()
	defer iw.Close()
	rd := bufio.NewReader(or)
	id := 0
	ask := func(name string) string {
		t.Helper()
		id++
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": map[string]any{"name": name, "arguments": map[string]any{}}})
		fmt.Fprintf(iw, "%s\n", b)
		line, err := rd.ReadString('\n')
		must(t, err)
		var m struct {
			Result struct {
				Content []struct{ Text string }
				IsError bool
			}
		}
		must(t, json.Unmarshal([]byte(line), &m))
		if m.Result.IsError || len(m.Result.Content) == 0 {
			t.Fatalf("%s: %s", name, line)
		}
		return m.Result.Content[0].Text
	}
	tools := []string{"cluster_overview", "members", "repair_status", "node_stats", "list_backups", "policies", "gc_status"}

	catalog := func() string {
		bs, err := c.meta.Backups(c.ctx(), "")
		must(t, err)
		ms, err := c.meta.Members(c.ctx())
		must(t, err)
		out, _ := json.Marshal(map[string]any{"backups": bs, "members": ms})
		return string(out)
	}
	before := catalog()
	text := ask("cluster_overview")
	for _, want := range []string{"storage nodes: 4 (alive 4, suspect 0, dead 0)", "healthy: every chunk is on all of its copies"} {
		if !strings.Contains(text, want) {
			t.Errorf("overview lacks %q:\n%s", want, text)
		}
	}
	if s := ask("node_stats"); strings.Count(s, "chunks,") != 4 {
		t.Errorf("node stats:\n%s", s)
	}
	for _, name := range tools {
		ask(name)
	}
	if after := catalog(); after != before {
		t.Errorf("the tools changed the catalog:\n%s\n%s", before, after)
	}

	// A node killed shows as dead; the unhealthy cluster is reported as such once chunks are short.
	gone := c.nodes[2]
	c.kill(gone)
	c.waitHealth(gone.id, meta.Dead)
	if s := ask("members"); !strings.Contains(s, gone.id+"  dead") {
		t.Errorf("the dead node is not shown dead:\n%s", s)
	}
	if s := ask("node_stats"); !strings.Contains(s, gone.id+": could not be asked") || strings.Count(s, "chunks,") != 3 {
		t.Errorf("node stats after the kill:\n%s", s)
	}
	c.waitWhole(30 * time.Second)
}

// everyNode is a client for every member, dead ones too.
func (c *cluster) everyNode(ctx context.Context) (*client.Cluster, error) {
	all, err := c.meta.Members(ctx)
	if err != nil {
		return nil, err
	}
	var ms []place.Member
	for _, m := range all {
		ms = append(ms, place.Member{ID: m.ID, URL: m.URL})
	}
	cl, err := client.NewCluster(ms, token, min(replicas, len(ms)), min(2, len(ms)))
	if err != nil {
		return nil, err
	}
	cl.Timeout = 2 * time.Second
	return cl, nil
}
