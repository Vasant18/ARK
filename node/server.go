package node

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Vasant18/ark/chunk"
)

// MinToken is the shortest cluster token a node takes.
const MinToken = 16

// IDHeader carries the node's id on every answer, so a client can tell
// which node gave it this answer, not only an earlier one at the address.
const IDHeader = "Ark-Node"

// Server serves a store over HTTP:
//
//	PUT  /v1/chunks/{hash}   store a chunk; 201 if new, 200 if held
//	GET  /v1/chunks/{hash}   a checked copy, or 404
//	HEAD /v1/chunks/{hash}   200 if held, 404 if not
//	GET  /v1/chunks          the inventory, in order: ?after=&limit=
//	GET  /v1/status          counts, the store's gen, and the last scrub
//
// Every call needs the cluster token, but for PUT and HEAD of a chunk, which a
// put-only token (AllowPuts) may make too: a writer that can add chunks and ask
// whether they are there, and read, list and learn nothing else. No call deletes
// a chunk.
type Server struct {
	// ID is the node's id among the storage nodes, if it has one. Its
	// status says it, so whoever reaches the node by an address can tell
	// which node answers there.
	ID    string
	st    *Store
	token []byte
	puts  [][]byte
	// reads holds a slot for each chunk being read into memory.
	reads chan struct{}

	mu        sync.Mutex
	lastScrub Scrubbed
}

// Scrubbed is what the last scrub found.
type Scrubbed struct {
	At      time.Time    `json:"at,omitzero"`
	Took    string       `json:"took,omitempty"`
	Corrupt []chunk.Hash `json:"corrupt,omitempty"`
	Error   string       `json:"error,omitempty"`
}

// NewServer serves st to holders of token.
func NewServer(st *Store, token string) (*Server, error) {
	if len(token) < MinToken {
		return nil, errors.New("the cluster token must be at least 16 characters")
	}
	return &Server{st: st, token: []byte(token), reads: make(chan struct{}, 64)}, nil
}

// AllowPuts lets holders of each token store chunks and ask whether a chunk is
// held, and nothing else. Each must be as long as a cluster token, and not the
// cluster token itself.
func (s *Server) AllowPuts(tokens ...string) error {
	for _, t := range tokens {
		if len(t) < MinToken {
			return errors.New("a put-only token must be at least 16 characters")
		}
		if subtle.ConstantTimeCompare([]byte(t), s.token) == 1 {
			return errors.New("a put-only token may not be the cluster token")
		}
		s.puts = append(s.puts, []byte(t))
	}
	return nil
}

// Handler is the node's HTTP API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/chunks/{hash}", s.put)
	mux.HandleFunc("GET /v1/chunks/{hash}", s.get)
	mux.HandleFunc("HEAD /v1/chunks/{hash}", s.head)
	mux.HandleFunc("GET /v1/chunks", s.list)
	mux.HandleFunc("GET /v1/changes", s.changes)
	mux.HandleFunc("GET /v1/status", s.status)
	return s.auth(mux)
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.ID != "" {
			w.Header().Set(IDHeader, s.ID)
		}
		const prefix = "Bearer "
		got := r.Header.Get("Authorization")
		if len(got) < len(prefix) || got[:len(prefix)] != prefix {
			w.Header().Set("WWW-Authenticate", `Bearer realm="ark"`)
			fail(w, http.StatusUnauthorized, "a cluster token is needed")
			return
		}
		token := []byte(got[len(prefix):])
		if subtle.ConstantTimeCompare(token, s.token) == 1 {
			next.ServeHTTP(w, r)
			return
		}
		putOnly := false
		for _, t := range s.puts {
			if subtle.ConstantTimeCompare(token, t) == 1 {
				putOnly = true
			}
		}
		if !putOnly {
			w.Header().Set("WWW-Authenticate", `Bearer realm="ark"`)
			fail(w, http.StatusUnauthorized, "a cluster token is needed")
			return
		}
		if (r.Method != http.MethodPut && r.Method != http.MethodHead) || !chunkPath(r.URL.Path) {
			fail(w, http.StatusForbidden, "a put-only token may store chunks and ask whether they are held, nothing else")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// chunkPath reports whether p is /v1/chunks/{hash}, the one path a put-only token
// may use.
func chunkPath(p string) bool {
	rest, ok := strings.CutPrefix(p, "/v1/chunks/")
	return ok && rest != "" && !strings.Contains(rest, "/")
}

func fail(w http.ResponseWriter, status int, msg string) {
	reply(w, status, map[string]string{"error": msg})
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func hashOf(w http.ResponseWriter, r *http.Request) (chunk.Hash, bool) {
	h, err := chunk.ParseHash(r.PathValue("hash"))
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return h, false
	}
	return h, true
}

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	h, ok := hashOf(w, r)
	if !ok {
		return
	}
	if r.ContentLength > chunk.Max {
		fail(w, http.StatusRequestEntityTooLarge, ErrTooBig.Error())
		return
	}
	created, err := s.st.Put(h, r.Body)
	switch {
	case errors.Is(err, ErrMismatch):
		fail(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrTooBig):
		fail(w, http.StatusRequestEntityTooLarge, err.Error())
	case err != nil:
		failed(w, "storing "+h.String(), err)
	case created:
		w.WriteHeader(http.StatusCreated)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	h, ok := hashOf(w, r)
	if !ok {
		return
	}
	select {
	case s.reads <- struct{}{}:
		defer func() { <-s.reads }()
	case <-r.Context().Done():
		return
	}
	b, err := s.st.Get(h)
	switch {
	case errors.Is(err, ErrNotFound):
		fail(w, http.StatusNotFound, err.Error())
	case err != nil:
		failed(w, "reading "+h.String(), err)
	default:
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		w.Write(b)
	}
}

func (s *Server) head(w http.ResponseWriter, r *http.Request) {
	h, ok := hashOf(w, r)
	if !ok {
		return
	}
	if !s.st.Has(h) {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// Inventory is one page of a node's chunks.
type Inventory struct {
	// Gen is the store's gen before this page was listed.
	Gen    Gen          `json:"gen"`
	Chunks []chunk.Hash `json:"chunks"`
	// Next is where the next page starts; empty on the last.
	Next string `json:"next,omitempty"`
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 1000
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 10000 {
			fail(w, http.StatusBadRequest, "limit must be 1 to 10000")
			return
		}
		limit = n
	}
	after := q.Get("after")
	if after != "" {
		if _, err := chunk.ParseHash(after); err != nil {
			fail(w, http.StatusBadRequest, "after: "+err.Error())
			return
		}
	}
	gen := s.st.Gen()
	hs, err := s.st.List(after, limit)
	if err != nil {
		failed(w, "listing", err)
		return
	}
	inv := Inventory{Gen: gen, Chunks: hs}
	if hs == nil {
		inv.Chunks = []chunk.Hash{}
	}
	if len(hs) == limit {
		inv.Next = hs[len(hs)-1].String()
	}
	reply(w, http.StatusOK, inv)
}

// changes answers GET /v1/changes?epoch=E&since=N: what happened to the
// store after gen {E, N}, or that it cannot be told and the caller must list.
func (s *Server) changes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	epoch, err1 := strconv.ParseUint(q.Get("epoch"), 10, 64)
	since, err2 := strconv.ParseUint(q.Get("since"), 10, 64)
	if err1 != nil || err2 != nil {
		fail(w, http.StatusBadRequest, "epoch and since are the numbers of a gen")
		return
	}
	reply(w, http.StatusOK, s.st.Changes(Gen{Epoch: epoch, N: since}))
}

// Status is what GET /v1/status says.
type Status struct {
	ID string `json:"id,omitempty"`
	Stats
	LastScrub Scrubbed `json:"last_scrub"`
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	last := s.lastScrub
	s.mu.Unlock()
	reply(w, http.StatusOK, Status{ID: s.ID, Stats: s.st.Stats(), LastScrub: last})
}

// failed logs an error the client cannot act on and says only that it
// happened: paths on the node are the node's business.
func failed(w http.ResponseWriter, what string, err error) {
	log.Printf("ark: %s: %v", what, err)
	fail(w, http.StatusInternalServerError, what+" failed; see the node's log")
}

// Scrub rehashes the store every interval, at rate bytes a second, until
// ctx ends, and keeps what each run found for /v1/status.
func (s *Server) Scrub(ctx context.Context, every time.Duration, rate int64) {
	for {
		start := time.Now()
		bad, err := s.st.Scrub(ctx, rate)
		if ctx.Err() != nil {
			return
		}
		res := Scrubbed{At: start.UTC(), Took: time.Since(start).Round(time.Millisecond).String(), Corrupt: bad}
		if err != nil {
			res.Error = err.Error()
		}
		s.mu.Lock()
		s.lastScrub = res
		s.mu.Unlock()
		select {
		case <-time.After(every):
		case <-ctx.Done():
			return
		}
	}
}
