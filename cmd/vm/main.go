// vm backs up files to VaultMesh and restores them.
//
//	export VAULTMESH_NODE=http://127.0.0.1:7600 VAULTMESH_TOKEN=...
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
)

const usage = `usage: vm [-node URL] <command>

  put PATH       back up a file or directory; prints the backup's id
  ls ID          list a backup's files
  get ID DEST    restore a backup into DEST, which must not exist
  status         the node's counts and last scrub

The node comes from -node or VAULTMESH_NODE, the token from VAULTMESH_TOKEN.
`

func main() {
	url := flag.String("node", os.Getenv("VAULTMESH_NODE"), "the storage node")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	if *url == "" || flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	n := client.NewNode(*url, os.Getenv("VAULTMESH_TOKEN"))
	if err := run(context.Background(), n, flag.Arg(0), flag.Args()[1:]); err != nil {
		fmt.Fprintln(os.Stderr, clean("vm: "+err.Error()))
		os.Exit(1)
	}
}

func run(ctx context.Context, n *client.Node, cmd string, args []string) error {
	switch {
	case cmd == "put" && len(args) == 1:
		b, err := client.Put(ctx, n, args[0])
		if err != nil {
			return err
		}
		for _, s := range b.Skipped {
			fmt.Fprintln(os.Stderr, clean("skipped (not a file or directory): "+s))
		}
		fmt.Printf("%d files, %d bytes in %d chunks (%d distinct); sent %d chunks, %d bytes\n",
			b.Files, b.Bytes, b.Chunks, b.Unique, b.Sent, b.SentSize)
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
		s, err := n.Status(ctx)
		if err != nil {
			return err
		}
		out, _ := json.MarshalIndent(s, "", "  ")
		fmt.Println(string(out))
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
