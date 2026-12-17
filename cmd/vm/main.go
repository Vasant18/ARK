// vm backs up files to VaultMesh and restores them.
//
//	export VAULTMESH_NODES=a=http://10.0.0.1:7600,b=http://10.0.0.2:7600,c=http://10.0.0.3:7600
//	export VAULTMESH_TOKEN=...
//	vm put ~/project          # prints the backup's id
//	vm ls ID                  # its files
//	vm get ID /tmp/restored   # restores into a new directory
//	vm status
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"unicode"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/client"
	"github.com/Vasant18/vaultmesh/manifest"
	"github.com/Vasant18/vaultmesh/place"
)

const usage = `usage: vm [-nodes ID=URL,...] [-replicas R] [-writes W] <command>

  put PATH       back up a file or directory; prints the backup's id
  ls ID          list a backup's files
  get ID DEST    restore a backup into DEST, which must not exist
  status         every node's counts and last scrub

The nodes come from -nodes or VAULTMESH_NODES, the token from
VAULTMESH_TOKEN. Each chunk is kept on R nodes (3, or all if fewer), and a
write needs W of them (2, or R if less).
`

func main() {
	nodes := flag.String("nodes", os.Getenv("VAULTMESH_NODES"), "the storage nodes, as id=url,...")
	r := flag.Int("replicas", 3, "copies of each chunk")
	w := flag.Int("writes", 2, "copies a write needs")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	if *nodes == "" || flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	err := func() error {
		ms, err := members(*nodes)
		if err != nil {
			return err
		}
		c, err := client.NewCluster(ms, os.Getenv("VAULTMESH_TOKEN"), min(*r, len(ms)), min(*w, *r, len(ms)))
		if err != nil {
			return err
		}
		return run(context.Background(), c, flag.Arg(0), flag.Args()[1:])
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, clean("vm: "+err.Error()))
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

func run(ctx context.Context, n *client.Cluster, cmd string, args []string) error {
	switch {
	case cmd == "put" && len(args) == 1:
		b, err := client.Put(ctx, n, args[0])
		if err != nil {
			return err
		}
		for _, s := range b.Skipped {
			fmt.Fprintln(os.Stderr, clean("skipped (not a file or directory): "+s))
		}
		fmt.Printf("%d files, %d bytes in %d chunks (%d distinct); sent %d chunks, %d bytes, each to %d nodes (%d needed)\n",
			b.Files, b.Bytes, b.Chunks, b.Unique, b.Sent, b.SentSize, n.Replicas(), n.Writes())
		fmt.Println(b.ID)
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
	case cmd == "get" && len(args) == 2:
		id, err := chunk.ParseHash(args[0])
		if err != nil {
			return err
		}
		if err := client.Get(ctx, n, id, args[1]); err != nil {
			return err
		}
		fmt.Println("restored into", args[1])
	case cmd == "status" && len(args) == 0:
		out, _ := json.MarshalIndent(n.Status(ctx), "", "  ")
		fmt.Println(string(out)) // JSON escapes control characters
	default:
		return fmt.Errorf("unknown command or arguments: %s", strings.Join(append([]string{cmd}, args...), " "))
	}
	return nil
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
