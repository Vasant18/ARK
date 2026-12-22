package node

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Vasant18/ark/chunk"
)

// Whatever a client sends the node, what it stores is what its name says: a
// body that does not hash to its name never lands, a read gives back exactly the
// bytes the name stands for, a listing comes in order, and no request makes the
// node answer with a failure of its own (5xx), crash, or hold a file a scrub
// would call damaged.
func FuzzNodeAPI(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
	f.Add([]byte{3, 3, 3, 0, 0, 0, 5, 5, 9, 9, 9, 9, 2, 2})
	f.Fuzz(func(t *testing.T, data []byte) {
		dir, err := os.MkdirTemp("", "arkfuzz")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		st, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		srv, err := NewServer(st, "a-long-enough-token")
		if err != nil {
			t.Fatal(err)
		}
		h := srv.Handler()
		bodies := [][]byte{[]byte("alpha"), []byte("beta"), {}, bytes.Repeat([]byte("g"), 5000), []byte("delta")}
		do := func(method, target string, body []byte, token bool) *httptest.ResponseRecorder {
			var rd io.Reader
			if body != nil {
				rd = bytes.NewReader(body)
			}
			req := httptest.NewRequest(method, target, rd)
			if token {
				req.Header.Set("Authorization", "Bearer a-long-enough-token")
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			return rec
		}
		for len(data) >= 3 {
			op, a, b := int(data[0]%7), int(data[1]), int(data[2])
			data = data[3:]
			body := bodies[a%len(bodies)]
			name := chunk.Sum(body).String()
			var rec *httptest.ResponseRecorder
			switch op {
			case 0: // a right put
				rec = do("PUT", "/v1/chunks/"+name, body, true)
				if rec.Code != 200 && rec.Code != 201 {
					t.Fatalf("a right put: %d %s", rec.Code, rec.Body)
				}
			case 1: // a wrong body under a name
				wrong := bodies[(a+1+b)%len(bodies)]
				rec = do("PUT", "/v1/chunks/"+name, wrong, true)
				if !bytes.Equal(wrong, body) && rec.Code < 400 {
					t.Fatalf("a body that does not match its name was accepted: %d", rec.Code)
				}
			case 2: // a read
				rec = do("GET", "/v1/chunks/"+name, nil, true)
				if rec.Code == 200 && !bytes.Equal(rec.Body.Bytes(), body) {
					t.Fatal("a read gave other bytes than the name stands for")
				}
			case 3: // a request with no token
				rec = do([]string{"GET", "PUT", "HEAD"}[b%3], "/v1/chunks/"+name, body, false)
				if rec.Code != 401 {
					t.Fatalf("no token: %d", rec.Code)
				}
			case 4: // names that are not hashes
				bad := []string{"zz", strings.ToUpper(name), name[:63], name + "0", "../" + name, "%2e%2e"}[b%6]
				rec = do([]string{"GET", "PUT", "HEAD"}[a%3], "/v1/chunks/"+bad, body, true)
				// The mux redirects an unclean path (../) to its clean form; no name that
				// is not a hash is ever served.
				if rec.Code >= 200 && rec.Code < 300 || rec.Code >= 500 {
					t.Fatalf("a name that is not a hash: %d", rec.Code)
				}
			case 5: // a listing
				q := []string{"", "?limit=1", "?limit=0", "?limit=10001", "?after=" + name, "?after=x", "?limit=2&after=" + name}[b%7]
				rec = do("GET", "/v1/chunks"+q, nil, true)
				if rec.Code == 200 {
					var inv Inventory
					if err := json.Unmarshal(rec.Body.Bytes(), &inv); err != nil {
						t.Fatal(err)
					}
					if !slices.IsSortedFunc(inv.Chunks, func(x, y chunk.Hash) int { return strings.Compare(x.String(), y.String()) }) {
						t.Fatal("a listing out of order")
					}
				}
			default: // status, and a delete the API does not have
				rec = do([]string{"GET", "DELETE", "POST"}[b%3], []string{"/v1/status", "/v1/chunks/" + name, "/v1/chunks"}[a%3], nil, true)
				if b%3 != 0 && rec.Code < 400 {
					t.Fatalf("a method the node has no route for was accepted: %d", rec.Code)
				}
			}
			if rec.Code >= 500 {
				t.Fatalf("the node failed on its own: %d %s", rec.Code, rec.Body)
			}
		}
		if bad, err := st.Scrub(context.Background(), 0); err != nil || len(bad) != 0 {
			t.Fatalf("the store holds damaged chunks after the requests: %v %v", bad, err)
		}
	})
}

// A store opened on a directory that holds anything at all, in the places the
// store looks, opens (or says why not) and does not list what is not a chunk.
func FuzzStoreOpen(f *testing.F) {
	f.Add("chunks/ab/"+strings.Repeat("ab", 32), []byte("x"), uint8(0))
	f.Add("chunks/zz/file", []byte{}, uint8(1))
	f.Add("tmp/leftover", []byte("half"), uint8(2))
	f.Add("quarantine/x", []byte("q"), uint8(3))
	f.Fuzz(func(t *testing.T, rel string, content []byte, mode uint8) {
		if rel == "" || strings.ContainsRune(rel, 0) || strings.HasPrefix(rel, "/") || strings.Contains(rel, "..") {
			return
		}
		dir, err := os.MkdirTemp("", "arkfuzz")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		if _, err := Open(dir); err != nil {
			t.Fatal(err)
		}
		path := dir + "/" + rel
		if err := os.MkdirAll(path[:strings.LastIndexByte(path, '/')], 0o755); err != nil {
			return
		}
		if err := os.WriteFile(path, content, os.FileMode(mode%2)*0o444|0o200); err != nil {
			return
		}
		st, err := Open(dir)
		if err != nil {
			return
		}
		hs, err := st.List("", 1000)
		if err != nil {
			return
		}
		for _, h := range hs {
			// Anything listed is a regular file named by a real hash.
			if _, err := chunk.ParseHash(h.String()); err != nil {
				t.Fatalf("listed %q", h)
			}
		}
		st.Stats()
	})
}
