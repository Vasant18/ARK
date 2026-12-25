// arknode runs an ARK storage node, and optionally one of the
// metadata replicas, on one listener.
//
//	ARK_TOKEN=... arknode -dir /var/lib/ark -listen 127.0.0.1:7600
//
// In a cluster with metadata, a node has an id and sends the metadata
// leader a heartbeat every second, and carries out the repair tasks in the
// answers; three or five nodes also run a replica:
//
//	arknode -gen-raft-key /var/lib/ark/raft.key   # prints the public key
//	arknode -dir D -listen ADDR -id n1 -meta URL1,URL2,URL3 \
//	  -raft-id 1 -raft-key /var/lib/ark/raft.key -raft-dir D/raft \
//	  -raft-peers 1=URL1,2=URL2,3=URL3 -raft-keys 1=HEX1,2=HEX2,3=HEX3
//
// The cluster token comes from the environment, not a flag, so it does not
// show in the process list. So do put-only tokens (ARK_PUT_TOKENS, as a,b,...):
// a writer holding one can store chunks and ask whether they are held, and
// nothing else.
package main

import (
	"context"
	"crypto/ed25519"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Vasant18/ark/internal/buildinfo"
	"github.com/Vasant18/ark/meta"
	"github.com/Vasant18/ark/node"
	"github.com/Vasant18/ark/repair"
)

func main() {
	dir := flag.String("dir", "", "where the node keeps its chunks")
	listen := flag.String("listen", "127.0.0.1:7600", "the address to serve on")
	every := flag.Duration("scrub-every", time.Hour, "how often to rehash every chunk")
	rate := flag.Int64("scrub-rate", 50, "how fast to scrub, in MB a second (0 for no limit)")
	id := flag.String("id", "", "this node's id among the storage nodes, for heartbeats")
	metaURLs := flag.String("meta", "", "the metadata replicas to send heartbeats to, as url,...")
	raftID := flag.Uint64("raft-id", 0, "run a metadata replica here, as replica N")
	raftDir := flag.String("raft-dir", "", "the replica's log")
	raftKey := flag.String("raft-key", "", "the replica's private key")
	raftPeers := flag.String("raft-peers", "", "every replica's address, as N=url,...")
	raftKeys := flag.String("raft-keys", "", "every replica's public key, as N=hex,...")
	suspect := flag.Duration("suspect-after", 5*time.Second, "silence after which the leader suspects a node")
	dead := flag.Duration("dead-after", 30*time.Second, "silence after which the leader takes a node for dead")
	fullList := flag.Duration("full-list-every", 10*time.Minute, "how often the metadata leader reads a node's whole inventory again; between, it follows what changed")
	gcEvery := flag.Duration("gc-every", time.Hour, "how often the metadata leader collects")
	grace := flag.Duration("gc-grace", 24*time.Hour, "how long a chunk stays condemned before it is swept")
	ttl := flag.Duration("session-ttl", 24*time.Hour, "how long an upload may take")
	replicas := flag.Int("replicas", 3, "copies of each chunk the metadata leader keeps, as clients write them")
	nodeKey := flag.String("node-key", "", "this node's private key: its heartbeats are signed with it (make one with -gen-raft-key, give the public key to ark member add)")
	gen := flag.String("gen-raft-key", "", "write a new key (a replica's or a node's) to this file, print its public key, and exit")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println(buildinfo.String("arknode"))
		return
	}
	if *gen != "" {
		priv, _, err := meta.NewRaftKey()
		if err == nil {
			var pub string
			if pub, err = meta.WriteRaftKey(*gen, priv); err == nil {
				fmt.Println(pub)
				return
			}
		}
		log.Fatalf("arknode: %v", err)
	}
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "usage: ARK_TOKEN=... arknode -dir DIR [-listen ADDR] [-id ID -meta URL,...] [-raft-id N ...]")
		os.Exit(2)
	}
	o := opts{dir: *dir, listen: *listen, every: *every, rate: *rate << 20, id: *id, suspect: *suspect, dead: *dead, replicas: *replicas, gcEvery: *gcEvery, fullList: *fullList, grace: *grace, ttl: *ttl}
	if *metaURLs != "" {
		o.meta = strings.Split(*metaURLs, ",")
	}
	if *nodeKey != "" {
		k, err := meta.ReadRaftKey(*nodeKey)
		if err != nil {
			log.Fatalf("arknode: -node-key: %v", err)
		}
		o.key = k
	}
	if *raftID != 0 {
		cfg, err := replica(*raftID, *raftDir, *raftKey, *raftPeers, *raftKeys)
		if err != nil {
			log.Fatalf("arknode: %v", err)
		}
		o.raft = &cfg
	}
	if err := run(o); err != nil {
		log.Fatalf("arknode: %v", err)
	}
}

type opts struct {
	dir, listen   string
	every         time.Duration
	rate          int64
	id            string
	meta          []string
	key           ed25519.PrivateKey // signs heartbeats, when there is one
	raft          *meta.Config
	suspect, dead time.Duration
	replicas      int
	gcEvery       time.Duration
	fullList      time.Duration
	grace, ttl    time.Duration
}

// pairs reads N=value,N=value.
func pairs(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for item := range strings.SplitSeq(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(item), "=")
		n, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || n == 0 || v == "" {
			return nil, fmt.Errorf("%q: want N=value, N from 1", item)
		}
		out[n] = v
	}
	return out, nil
}

func replica(id uint64, dir, keyFile, peers, keys string) (meta.Config, error) {
	cfg := meta.Config{ID: id, Dir: dir}
	var err error
	if dir == "" || keyFile == "" {
		return cfg, errors.New("a replica needs -raft-dir and -raft-key")
	}
	if cfg.Peers, err = pairs(peers); err != nil {
		return cfg, fmt.Errorf("-raft-peers: %w", err)
	}
	hexes, err := pairs(keys)
	if err != nil {
		return cfg, fmt.Errorf("-raft-keys: %w", err)
	}
	cfg.PeerKeys = map[uint64]ed25519.PublicKey{}
	for n, h := range hexes {
		if cfg.PeerKeys[n], err = meta.ParsePublicKey(h); err != nil {
			return cfg, fmt.Errorf("-raft-keys: replica %d: %w", n, err)
		}
	}
	cfg.Key, err = meta.ReadRaftKey(keyFile)
	return cfg, err
}

func run(o opts) error {
	token := os.Getenv("ARK_TOKEN")
	st, err := node.Open(o.dir)
	if err != nil {
		return err
	}
	srv, err := node.NewServer(st, token)
	if err != nil {
		return err
	}
	if puts := os.Getenv("ARK_PUT_TOKENS"); puts != "" {
		if err := srv.AllowPuts(strings.Split(puts, ",")...); err != nil {
			return err
		}
	}
	srv.ID = o.id
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go srv.Scrub(ctx, o.every, o.rate)
	handler := srv.Handler()
	if o.raft != nil {
		o.raft.Token, o.raft.SuspectAfter, o.raft.DeadAfter, o.raft.Replicas = token, o.suspect, o.dead, o.replicas
		o.raft.GCEvery, o.raft.Grace, o.raft.SessionTTL = o.gcEvery, o.grace, o.ttl
		o.raft.FullListEvery = o.fullList
		rep, err := meta.Open(*o.raft)
		if err != nil {
			return fmt.Errorf("the metadata replica: %w", err)
		}
		defer rep.Close()
		chunks, metaH := handler, rep.Handler()
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/raft" || strings.HasPrefix(r.URL.Path, "/v1/meta/") {
				metaH.ServeHTTP(w, r)
				return
			}
			chunks.ServeHTTP(w, r)
		})
	}
	if len(o.meta) > 0 {
		if o.id == "" {
			return errors.New("-meta needs -id: heartbeats name the node they are from")
		}
		w := repair.NewWorker(o.id, st, token)
		go w.Run(ctx, 4)
		mc := meta.NewClient(o.meta, token)
		if o.key != nil {
			mc.SignWith(o.key)
		}
		go mc.Beat(ctx, o.id, st, w, time.Second)
	}
	hs := &http.Server{
		Addr:              o.listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
	}
	errc := make(chan error, 1)
	go func() { errc <- hs.ListenAndServe() }()
	s := st.Stats()
	log.Printf("arknode: serving %s on %s: %d chunks, %d bytes", o.dir, o.listen, s.Chunks, s.Bytes)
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
