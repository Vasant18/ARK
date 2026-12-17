// vmnode runs a VaultMesh storage node.
//
//	VAULTMESH_TOKEN=... vmnode -dir /var/lib/vaultmesh -listen 127.0.0.1:7600
//
// The cluster token comes from the environment, not a flag, so it does not
// show in the process list.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Vasant18/vaultmesh/node"
)

func main() {
	dir := flag.String("dir", "", "where the node keeps its chunks")
	listen := flag.String("listen", "127.0.0.1:7600", "the address to serve on")
	every := flag.Duration("scrub-every", time.Hour, "how often to rehash every chunk")
	rate := flag.Int64("scrub-rate", 50, "how fast to scrub, in MB a second (0 for no limit)")
	flag.Parse()
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "usage: VAULTMESH_TOKEN=... vmnode -dir DIR [-listen ADDR]")
		os.Exit(2)
	}
	if err := run(*dir, *listen, *every, *rate<<20); err != nil {
		log.Fatalf("vmnode: %v", err)
	}
}

func run(dir, listen string, every time.Duration, rate int64) error {
	st, err := node.Open(dir)
	if err != nil {
		return err
	}
	srv, err := node.NewServer(st, os.Getenv("VAULTMESH_TOKEN"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go srv.Scrub(ctx, every, rate)
	hs := &http.Server{
		Addr:              listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
	}
	errc := make(chan error, 1)
	go func() { errc <- hs.ListenAndServe() }()
	s := st.Stats()
	log.Printf("vmnode: serving %s on %s: %d chunks, %d bytes", dir, listen, s.Chunks, s.Bytes)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shut, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := hs.Shutdown(shut); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
