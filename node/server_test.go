package node

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Vasant18/vaultmesh/chunk"
)

const token = "a-cluster-token-for-tests"

func serve(t *testing.T) (*httptest.Server, *Store) {
	t.Helper()
	st := open(t, t.TempDir())
	srv, err := NewServer(st, token)
	must(t, err)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, st
}

func do(t *testing.T, ts *httptest.Server, tok, method, path string, body []byte) (int, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, ts.URL+path, bytes.NewReader(body))
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestTheAPIStoresAndServesChunks(t *testing.T) {
	ts, st := serve(t)
	data := []byte("a chunk of a backup")
	h := chunk.Sum(data)
	path := "/v1/chunks/" + h.String()
	if code, _ := do(t, ts, token, "HEAD", path, nil); code != http.StatusNotFound {
		t.Fatalf("head before: %d", code)
	}
	if code, _ := do(t, ts, token, "PUT", path, data); code != http.StatusCreated {
		t.Fatalf("put: %d", code)
	}
	if code, _ := do(t, ts, token, "PUT", path, data); code != http.StatusOK {
		t.Fatalf("put again: %d", code)
	}
	if code, b := do(t, ts, token, "GET", path, nil); code != http.StatusOK || !bytes.Equal(b, data) {
		t.Fatalf("get: %d %q", code, b)
	}
	if code, _ := do(t, ts, token, "HEAD", path, nil); code != http.StatusOK {
		t.Fatalf("head after: %d", code)
	}
	code, b := do(t, ts, token, "GET", "/v1/chunks?limit=10", nil)
	var inv Inventory
	json.Unmarshal(b, &inv)
	if code != http.StatusOK || len(inv.Chunks) != 1 || inv.Chunks[0] != h || inv.Next != "" {
		t.Fatalf("inventory: %d %s", code, b)
	}
	damage(t, st, h)
	if code, _ := do(t, ts, token, "GET", path, nil); code != http.StatusNotFound {
		t.Fatalf("a damaged copy: %d", code)
	}
	code, b = do(t, ts, token, "GET", "/v1/status", nil)
	var s Status
	json.Unmarshal(b, &s)
	if code != http.StatusOK || s.Chunks != 0 || s.Quarantined != 1 {
		t.Fatalf("status: %d %s", code, b)
	}
}

func TestTheAPIRefusesWhatItShould(t *testing.T) {
	ts, _ := serve(t)
	data := []byte("x")
	path := "/v1/chunks/" + chunk.Sum(data).String()
	for what, c := range map[string]struct {
		tok, method, path string
		body              []byte
		want              int
	}{
		"no token":         {"", "GET", "/v1/status", nil, http.StatusUnauthorized},
		"a wrong token":    {"a-cluster-token-for-test!", "GET", "/v1/status", nil, http.StatusUnauthorized},
		"a token prefix":   {token[:10], "GET", "/v1/status", nil, http.StatusUnauthorized},
		"not its name":     {token, "PUT", path, []byte("y"), http.StatusBadRequest},
		"not a hash":       {token, "GET", "/v1/chunks/abc", nil, http.StatusBadRequest},
		"an uppercase one": {token, "GET", "/v1/chunks/" + strings.ToUpper(chunk.Sum(data).String()), nil, http.StatusBadRequest},
		"too big":          {token, "PUT", "/v1/chunks/" + chunk.Sum(make([]byte, chunk.Max+1)).String(), make([]byte, chunk.Max+1), http.StatusRequestEntityTooLarge},
		"a bad limit":      {token, "GET", "/v1/chunks?limit=0", nil, http.StatusBadRequest},
		"a bad after":      {token, "GET", "/v1/chunks?after=../../", nil, http.StatusBadRequest},
		"a delete":         {token, "DELETE", path, nil, http.StatusMethodNotAllowed},
	} {
		if code, b := do(t, ts, c.tok, c.method, c.path, c.body); code != c.want {
			t.Errorf("%s: %d %s, want %d", what, code, b, c.want)
		}
	}
}

func TestATokenMustBeLongEnough(t *testing.T) {
	if _, err := NewServer(open(t, t.TempDir()), "short"); err == nil {
		t.Fatal("took a short token")
	}
}

// An inventory page says the gen it was listed at, and no call deletes a
// chunk.
func TestTheAPIListsWithAGenAndDeletesNothing(t *testing.T) {
	ts, st := serve(t)
	h := put(t, st, "kept")
	code, body := do(t, ts, token, http.MethodGet, "/v1/chunks", nil)
	var inv Inventory
	must(t, json.Unmarshal(body, &inv))
	if code != http.StatusOK || inv.Gen != st.Gen() || len(inv.Chunks) != 1 {
		t.Fatalf("%d %+v", code, inv)
	}
	for _, method := range []string{http.MethodDelete, http.MethodPost, http.MethodPatch} {
		if code, _ := do(t, ts, token, method, "/v1/chunks/"+h.String(), nil); code != http.StatusMethodNotAllowed {
			t.Errorf("%s: %d", method, code)
		}
	}
	if !st.Has(h) {
		t.Fatal("the chunk is gone")
	}
}
