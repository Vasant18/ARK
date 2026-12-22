// ark backs up files to ARK and restores them.
//
//	export ARK_META=http://10.0.0.1:7600,http://10.0.0.2:7600,http://10.0.0.3:7600
//	export ARK_TOKEN=...
//	ark member add n1 http://10.0.0.1:7600
//	ark put -set laptop ~/project   # prints the backup's id, and records it
//	ark backups laptop
//	ark get ID /tmp/restored         # restores into a new directory
//	ark members                      # the nodes, and how the leader sees them
//	ark repair                       # whether every chunk is on its R nodes
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/client"
	"github.com/Vasant18/ark/manifest"
	"github.com/Vasant18/ark/meta"
	"github.com/Vasant18/ark/opsmcp"
	"github.com/Vasant18/ark/place"
)

const usage = `usage: ark [-meta URL,... | -nodes ID=URL,...] [-replicas R] [-writes W] <command>

  put [-set NAME] PATH   back up a file or directory; prints the backup's id,
                         and records it in the catalog if there is metadata
  ls ID                  list a backup's files
  get [-prefetch N] ID DEST
                         restore a backup into DEST, which must not exist;
                         N chunks are read ahead (8)
  backups [SET]          the catalog, or one set of it
  members                the storage nodes, and how the leader sees them
  member add ID URL [KEY]
                         add a storage node; with its public key (hex), only
                         heartbeats signed by it count
  repair                 every chunk's copies, as the leader sees them
  forget SET ID          forget a backup once its lock has ended
  lock SET ID UNTIL      lock a backup longer: a time, or a duration (90d)
  policy SET [-lock 30d] [-keep-last N] [-keep-daily N] [-keep-weekly N] [-keep-monthly N]
                         a set's retention: each backup's lock, which may
                         only grow, and which backups retention keeps
  policies               every set's policy
  gc                     how far collection has got
  status                 every node's counts and last scrub
  mcp                    a read-only MCP server about the cluster on stdin and stdout,
                         for an assistant (wayne -mcp); it changes nothing

With metadata (-meta or ARK_META: the metadata replicas), the storage
nodes come from it: dead ones are left out, and suspect ones are read from
but not written to. Without it, they come from -nodes or ARK_NODES.
The token comes from ARK_TOKEN. Each chunk is kept on R nodes (3, or
all if fewer), and a write needs W of them (2, or R if less).
`

type env struct {
	token   string
	nodes   string
	meta    *meta.Client
	r, w    int
	cluster *client.Cluster
}

func main() {
	metaURLs := flag.String("meta", os.Getenv("ARK_META"), "the metadata replicas, as url,...")
	nodes := flag.String("nodes", os.Getenv("ARK_NODES"), "the storage nodes, as id=url,..., when there is no metadata")
	r := flag.Int("replicas", 3, "copies of each chunk")
	w := flag.Int("writes", 2, "copies a write needs")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	if (*nodes == "" && *metaURLs == "") || flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	e := &env{token: os.Getenv("ARK_TOKEN"), nodes: *nodes, r: *r, w: *w}
	if *metaURLs != "" {
		e.meta = meta.NewClient(strings.Split(*metaURLs, ","), e.token)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
	defer cancel()
	if err := e.run(ctx, flag.Arg(0), flag.Args()[1:]); err != nil {
		fmt.Fprintln(os.Stderr, clean("ark: "+err.Error()))
		os.Exit(1)
	}
}

// members reads id=url,id=url.
func members(s string) ([]place.Member, error) {
	var ms []place.Member
	for item := range strings.SplitSeq(s, ",") {
		id, url, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok {
			return nil, fmt.Errorf("node %q: want id=url", item)
		}
		ms = append(ms, place.Member{ID: id, URL: url})
	}
	return ms, place.Check(ms)
}

// chunks is the cluster to store and read chunks in: from the metadata if
// there is any, else from the node list.
func (e *env) chunks(ctx context.Context) (*client.Cluster, error) {
	if e.cluster != nil {
		return e.cluster, nil
	}
	var ms []place.Member
	var avoid []string
	if e.meta != nil {
		all, err := e.meta.Members(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range all {
			switch m.Health {
			case meta.Dead:
				continue
			case meta.Suspect:
				avoid = append(avoid, m.ID)
			}
			ms = append(ms, place.Member{ID: m.ID, URL: m.URL})
		}
		if len(ms) == 0 {
			return nil, fmt.Errorf("the metadata lists no live storage node: add some with ark member add")
		}
	} else {
		var err error
		if ms, err = members(e.nodes); err != nil {
			return nil, err
		}
	}
	c, err := client.NewCluster(ms, e.token, min(e.r, len(ms)), min(e.w, e.r, len(ms)))
	if err != nil {
		return nil, err
	}
	c.Avoid(avoid...)
	e.cluster = c
	return c, nil
}

func (e *env) needMeta(cmd string) error {
	if e.meta == nil {
		return fmt.Errorf("%s needs the metadata: set -meta or ARK_META", cmd)
	}
	return nil
}

func (e *env) run(ctx context.Context, cmd string, args []string) error {
	switch {
	case cmd == "put":
		fs := flag.NewFlagSet("put", flag.ExitOnError)
		set := fs.String("set", "", "the set to record the backup in; the path's name if unset")
		fs.Parse(args)
		if fs.NArg() != 1 {
			return fmt.Errorf("put takes one path")
		}
		c, err := e.chunks(ctx)
		if err != nil {
			return err
		}
		src := fs.Arg(0)
		name := *set
		if name == "" {
			abs, _ := filepath.Abs(src)
			name = filepath.Base(abs)
		}
		var b client.Backup
		if e.meta != nil {
			// In a session, committed to the catalog, and uploaded again if
			// a sweep ran meanwhile.
			b, err = e.meta.Backup(ctx, c, name, src)
		} else {
			b, err = client.Put(ctx, c, src)
		}
		if err != nil {
			return err
		}
		for _, s := range b.Skipped {
			fmt.Fprintln(os.Stderr, clean("skipped (not a file or directory): "+s))
		}
		fmt.Printf("%d files, %d bytes in %d chunks (%d distinct); sent %d chunks, %d bytes, each to %d nodes (%d needed)\n",
			b.Files, b.Bytes, b.Chunks, b.Unique, b.Sent, b.SentSize, c.Replicas(), c.Writes())
		if e.meta != nil {
			fmt.Println(clean("recorded in set " + name))
		}
		fmt.Println(b.ID)
		return nil
	case cmd == "forget" && len(args) == 2:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		id, err := chunk.ParseHash(args[1])
		if err != nil {
			return err
		}
		if err := e.meta.Forget(ctx, args[0], id); err != nil {
			return err
		}
		fmt.Println("forgotten; collection deletes what no other backup uses")
		return nil
	case cmd == "lock" && len(args) == 3:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		id, err := chunk.ParseHash(args[1])
		if err != nil {
			return err
		}
		until, err := when(args[2])
		if err != nil {
			return err
		}
		if err := e.meta.Lock(ctx, args[0], id, until); err != nil {
			return err
		}
		fmt.Println("locked until at least", until.Local().Format(time.DateTime))
		return nil
	case cmd == "policy" && len(args) >= 1:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		fs := flag.NewFlagSet("policy", flag.ExitOnError)
		lock := fs.String("lock", "0", "how long each backup is locked: 30d, 12h; may only grow")
		var p meta.Policy
		fs.IntVar(&p.KeepLast, "keep-last", 0, "keep the newest N")
		fs.IntVar(&p.KeepDaily, "keep-daily", 0, "keep the newest of each of the last N days")
		fs.IntVar(&p.KeepWeekly, "keep-weekly", 0, "keep the newest of each of the last N weeks")
		fs.IntVar(&p.KeepMonthly, "keep-monthly", 0, "keep the newest of each of the last N months")
		fs.Parse(args[1:])
		var err error
		if p.Lock, err = duration(*lock); err != nil {
			return err
		}
		if err := e.meta.SetPolicy(ctx, args[0], p); err != nil {
			return err
		}
		fmt.Println(clean(fmt.Sprintf("set %s: %s", args[0], describe(p))))
		return nil
	case cmd == "policies" && len(args) == 0:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		ps, err := e.meta.Policies(ctx)
		if err != nil {
			return err
		}
		for _, set := range slices.Sorted(maps.Keys(ps)) {
			fmt.Println(clean(fmt.Sprintf("%-20s %s", set, describe(ps[set]))))
		}
		return nil
	case cmd == "mcp" && len(args) == 0:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		// Read-only, on stdin and stdout. Every node the metadata lists is asked for its
		// own account, dead ones too, and the list is made afresh for each question since a
		// session outlives a node's health.
		src := opsmcp.Cluster{Meta: e.meta, AllNodes: func(ctx context.Context) (*client.Cluster, error) {
			all, err := e.meta.Members(ctx)
			if err != nil {
				return nil, err
			}
			var ms []place.Member
			for _, m := range all {
				ms = append(ms, place.Member{ID: m.ID, URL: m.URL})
			}
			if len(ms) == 0 {
				return nil, fmt.Errorf("the metadata lists no storage node")
			}
			return client.NewCluster(ms, e.token, min(e.r, len(ms)), min(e.w, e.r, len(ms)))
		}}
		return opsmcp.Serve(ctx, os.Stdin, os.Stdout, src)
	case cmd == "gc" && len(args) == 0:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		g, err := e.meta.GC(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("round %d: %d chunks condemned, %d being swept; %d uploads open; %d backups forgotten by retention\n",
			g.Round, g.Condemned, g.Sweeping, g.Sessions, g.Forgotten)
		if g.Error != "" {
			fmt.Println(clean("last round stopped: " + g.Error))
		}
		return nil
	case cmd == "backups" && len(args) <= 1:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		set := ""
		if len(args) == 1 {
			set = args[0]
		}
		bs, err := e.meta.Backups(ctx, set)
		if err != nil {
			return err
		}
		for _, b := range bs {
			lock := ""
			if !b.LockUntil.IsZero() {
				lock = "  locked until " + b.LockUntil.Local().Format(time.DateTime)
			}
			fmt.Println(clean(fmt.Sprintf("%-20s %s  %s  %d files, %d bytes%s", b.Set, b.At.Local().Format(time.DateTime), b.ID, b.Files, b.Bytes, lock)))
		}
		return nil
	case cmd == "members" && len(args) == 0:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		seen, err := e.meta.Health(ctx)
		if err != nil {
			return err
		}
		for _, m := range seen {
			line := fmt.Sprintf("%-12s %-8s since %s  silent %-8s %s", m.ID, m.Health, m.Since.Local().Format(time.DateTime), m.SilentFor, m.URL)
			if !m.Signed {
				line += "  (unsigned heartbeats)"
			}
			if m.Stats != nil {
				line += fmt.Sprintf("  %d chunks, %d bytes, %d quarantined", m.Stats.Chunks, m.Stats.Bytes, m.Stats.Quarantined)
			}
			fmt.Println(clean(line))
		}
		return nil
	case cmd == "repair" && len(args) == 0:
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		st, err := e.meta.Repair(ctx)
		if err != nil {
			return err
		}
		r := st.Report
		state := "repairing"
		if st.Healthy {
			state = "healthy"
		}
		fmt.Printf("%s: %d chunks, %d copies each; %d under, %d misplaced, %d with surplus; %d copies and %d drops planned\n",
			state, r.Chunks, st.Replicas, r.Under, r.Misplaced, r.Surplus, r.Copies, r.Drops)
		if r.Unlisted > 0 || r.Stale > 0 {
			fmt.Printf("%d nodes not listed yet, %d changed since they were listed\n", r.Unlisted, r.Stale)
		}
		for _, n := range st.Nodes {
			fresh := "stale"
			if n.Fresh {
				fresh = "fresh"
			}
			fmt.Println(clean(fmt.Sprintf("%-12s %-8s %8d chunks (%s)  %4d tasks  copied %d, dropped %d, failed %d",
				n.ID, n.Health, n.Listed, fresh, n.Tasks, n.Done.Copied, n.Done.Dropped, n.Done.Failed)))
		}
		return nil
	case cmd == "member" && (len(args) == 3 || len(args) == 4) && args[0] == "add":
		if err := e.needMeta(cmd); err != nil {
			return err
		}
		key := ""
		if len(args) == 4 {
			key = args[3]
		}
		if err := e.meta.AddMemberWithKey(ctx, args[1], args[2], key); err != nil {
			return err
		}
		fmt.Println(clean("added " + args[1]))
		return nil
	}
	n, err := e.chunks(ctx)
	if err != nil {
		return err
	}
	return run(ctx, n, cmd, args)
}

func run(ctx context.Context, n *client.Cluster, cmd string, args []string) error {
	switch {
	case cmd == "ls" && len(args) == 1:
		id, err := chunk.ParseHash(args[0])
		if err != nil {
			return err
		}
		m, err := client.Open(ctx, n, id)
		if err != nil {
			return err
		}
		for _, e := range m.Entries {
			size := ""
			if e.Kind == manifest.File {
				size = fmt.Sprint(e.Size)
			}
			fmt.Println(clean(fmt.Sprintf("%-4s %04o %12s  %s", e.Kind, e.Mode, size, e.Path)))
		}
	case cmd == "get":
		fs := flag.NewFlagSet("get", flag.ExitOnError)
		prefetch := fs.Int("prefetch", client.DefaultPrefetch, "chunks read ahead of the one being written (1: one at a time)")
		fs.Parse(args)
		if fs.NArg() != 2 || *prefetch < 1 || *prefetch > 256 {
			return fmt.Errorf("usage: ark get [-prefetch 1..256] ID DEST")
		}
		id, err := chunk.ParseHash(fs.Arg(0))
		if err != nil {
			return err
		}
		if err := client.GetWith(ctx, n, id, fs.Arg(1), *prefetch); err != nil {
			return err
		}
		fmt.Println("restored into", fs.Arg(1))
	case cmd == "status" && len(args) == 0:
		out, _ := json.MarshalIndent(n.Status(ctx), "", "  ")
		fmt.Println(string(out)) // JSON escapes control characters
	default:
		return fmt.Errorf("unknown command or arguments: %s", strings.Join(append([]string{cmd}, args...), " "))
	}
	return nil
}

// duration reads 30d, 12h, 90m and the like.
func duration(s string) (time.Duration, error) {
	if n, ok := strings.CutSuffix(s, "d"); ok {
		days, err := strconv.Atoi(n)
		if err != nil || days < 0 {
			return 0, fmt.Errorf("%q: want a number of days, such as 30d", s)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	return time.ParseDuration(s)
}

// when reads a time, as RFC 3339 or as a duration from now.
func when(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	d, err := duration(s)
	if err != nil {
		return time.Time{}, fmt.Errorf("%q: want a time (2027-01-31T00:00:00Z) or a duration from now (90d)", s)
	}
	return time.Now().Add(d), nil
}

func describe(p meta.Policy) string {
	out := fmt.Sprintf("each backup locked for %v", p.Lock)
	if p.KeepLast+p.KeepDaily+p.KeepWeekly+p.KeepMonthly == 0 {
		return out + "; retention keeps everything"
	}
	return out + fmt.Sprintf("; keep last %d, daily %d, weekly %d, monthly %d", p.KeepLast, p.KeepDaily, p.KeepWeekly, p.KeepMonthly)
}

// clean keeps a stored path from moving the cursor or faking a line.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return '?'
		}
		return r
	}, s)
}
