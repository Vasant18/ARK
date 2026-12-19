package client

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/Vasant18/vaultmesh/chunk"
	"github.com/Vasant18/vaultmesh/manifest"
	"github.com/Vasant18/vaultmesh/node"
)

const token = "a-cluster-token-for-tests"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// serve runs a real storage node over HTTP.
func serve(t *testing.T) (*Node, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := node.Open(dir)
	must(t, err)
	srv, err := node.NewServer(st, token)
	must(t, err)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return NewNode(ts.URL, token), dir
}

func random(seed uint64, n int) []byte {
	b := make([]byte, n)
	rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), 9}).Read(b)
	return b
}

// tree writes files under a new directory: path → content.
func tree(t *testing.T, files map[string][]byte) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "src")
	for p, data := range files {
		full := filepath.Join(dir, p)
		must(t, os.MkdirAll(filepath.Dir(full), 0o755))
		must(t, os.WriteFile(full, data, 0o644))
	}
	return dir
}

// state reads a tree straight from disk: path → kind, mode and content hash.
func state(t *testing.T, root string) map[string]string {
	t.Helper()
	got := map[string]string{}
	must(t, filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			got[rel] = "dir " + info.Mode().Perm().String()
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		got[rel] = fmt.Sprintf("file %s %x", info.Mode().Perm(), sha256.Sum256(b))
		return nil
	}))
	return got
}

func same(t *testing.T, got, want map[string]string) {
	t.Helper()
	for p := range merge(got, want) {
		if got[p] != want[p] {
			t.Errorf("%s: got %q, want %q", p, got[p], want[p])
		}
	}
}

func merge(a, b map[string]string) map[string]bool {
	m := map[string]bool{}
	for k := range a {
		m[k] = true
	}
	for k := range b {
		m[k] = true
	}
	return m
}

func TestABackupRestoresExactly(t *testing.T) {
	n, _ := serve(t)
	src := tree(t, map[string][]byte{
		"README.md":       []byte("# project\n"),
		"empty":           nil,
		"src/big.bin":     random(1, 20<<20),
		"src/deep/a.go":   []byte("package a\n"),
		"docs/copy-1.bin": random(2, 3<<20),
		"docs/copy-2.bin": random(2, 3<<20), // the same bytes again
	})
	must(t, os.Mkdir(filepath.Join(src, "empty-dir"), 0o750))
	must(t, os.Chmod(filepath.Join(src, "README.md"), 0o600))
	must(t, os.Chmod(filepath.Join(src, "src/deep"), 0o500)) // read-only
	t.Cleanup(func() { os.Chmod(filepath.Join(src, "src/deep"), 0o755) })
	must(t, os.Symlink("README.md", filepath.Join(src, "link")))

	ctx := context.Background()
	b, err := Put(ctx, n, src)
	must(t, err)
	if b.Files != 6 || b.Bytes != 26<<20+20 || len(b.Skipped) != 1 || b.Skipped[0] != "link" {
		t.Fatalf("%+v", b)
	}
	// The two copies share every chunk.
	if b.Unique >= b.Chunks || b.Sent != b.Unique {
		t.Fatalf("chunks %d, unique %d, sent %d", b.Chunks, b.Unique, b.Sent)
	}
	dest := filepath.Join(t.TempDir(), "restored")
	must(t, Get(ctx, n, b.ID, dest))
	t.Cleanup(func() { os.Chmod(filepath.Join(dest, "src/deep"), 0o755) })
	want := state(t, src)
	delete(want, "link")
	same(t, state(t, dest), want)
}

func TestASecondBackupSendsOnlyWhatChanged(t *testing.T) {
	n, _ := serve(t)
	big := random(3, 16<<20)
	src := tree(t, map[string][]byte{"data.bin": big, "notes.txt": []byte("one")})
	ctx := context.Background()
	first, err := Put(ctx, n, src)
	must(t, err)

	again, err := Put(ctx, n, src)
	must(t, err)
	if again.ID != first.ID || again.Sent != 0 {
		t.Fatalf("an unchanged tree: id %v vs %v, sent %d", again.ID, first.ID, again.Sent)
	}
	// An insert at the start of a 16 MiB file resends one chunk.
	must(t, os.WriteFile(filepath.Join(src, "data.bin"), append([]byte("a new first line\n"), big...), 0o644))
	edited, err := Put(ctx, n, src)
	must(t, err)
	if edited.ID == first.ID || edited.Sent != 1 || edited.SentSize > chunk.Max {
		t.Fatalf("after an insert: sent %d chunks, %d bytes, of %d", edited.Sent, edited.SentSize, edited.Chunks)
	}
	// Both backups restore.
	for i, id := range []chunk.Hash{first.ID, edited.ID} {
		dest := filepath.Join(t.TempDir(), fmt.Sprint("r", i))
		must(t, Get(ctx, n, id, dest))
	}
}

func TestARestoreRefusesADamagedChunk(t *testing.T) {
	n, dir := serve(t)
	src := tree(t, map[string][]byte{"a.bin": random(4, 2<<20)})
	ctx := context.Background()
	b, err := Put(ctx, n, src)
	must(t, err)
	h := b.Manifest.Entries[0].Chunks[0]
	p := filepath.Join(dir, "chunks", h.String()[:2], h.String())
	raw, _ := os.ReadFile(p)
	raw[100] ^= 1
	os.Chmod(p, 0o644)
	must(t, os.WriteFile(p, raw, 0o644))
	err = Get(ctx, n, b.ID, filepath.Join(t.TempDir(), "r"))
	if !errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), h.String()) {
		t.Fatalf("restoring a damaged chunk: %v", err)
	}
}

// A node is not trusted: what it sends is checked against the name asked.
func TestANodeThatLiesIsCaught(t *testing.T) {
	liar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("not what you asked for"))
	}))
	defer liar.Close()
	if _, err := NewNode(liar.URL, token).Get(context.Background(), chunk.Sum([]byte("x"))); !errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "wrong content") {
		t.Fatalf("%v", err)
	}
}

// A manifest is checked before anything is written: one stored by someone
// else, naming a path outside the restore, is refused.
func TestAHostileManifestWritesNothing(t *testing.T) {
	n, _ := serve(t)
	ctx := context.Background()
	payload := []byte("owned")
	h := chunk.Sum(payload)
	must(t, n.Put(ctx, h, payload))
	raw := fmt.Appendf(nil, `{"version":1,"entries":[{"path":"../escaped","kind":"file","mode":420,"size":5,"chunks":[%q]}]}`, h.String())
	id := chunk.Sum(raw)
	must(t, n.Put(ctx, id, raw))
	parent := t.TempDir()
	if err := Get(ctx, n, id, filepath.Join(parent, "r")); err == nil {
		t.Fatal("restored a manifest that escapes")
	}
	if _, err := os.Stat(filepath.Join(parent, "escaped")); err == nil {
		t.Fatal("a file was written outside the restore")
	}
	if _, err := os.Stat(filepath.Join(parent, "r")); err == nil {
		t.Fatal("the restore directory was made for a bad manifest")
	}
}

func TestARestoreGoesOnlyIntoANewDirectory(t *testing.T) {
	n, _ := serve(t)
	ctx := context.Background()
	b, err := Put(ctx, n, tree(t, map[string][]byte{"a": []byte("a")}))
	must(t, err)
	if err := Get(ctx, n, b.ID, t.TempDir()); err == nil {
		t.Fatal("restored into a directory that exists")
	}
	if _, err := Open(ctx, n, chunk.Sum([]byte("no such backup"))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("%v", err)
	}
	if _, err := manifest.Decode([]byte("{}")); err == nil {
		t.Fatal("an empty object is not a manifest")
	}
}

// A manifest whose sizes do not match its chunks is not restored as if
// they did: the file would come back short or long, silently.
func TestARestoreChecksEachFilesSize(t *testing.T) {
	n, _ := serve(t)
	ctx := context.Background()
	data := []byte("twelve bytes")
	h := chunk.Sum(data)
	must(t, n.Put(ctx, h, data))
	raw, err := manifest.Encode(manifest.Manifest{Entries: []manifest.Entry{{Path: "a", Kind: manifest.File, Mode: 0o644, Size: 13, Chunks: []chunk.Hash{h}}}})
	must(t, err)
	id := chunk.Sum(raw)
	must(t, n.Put(ctx, id, raw))
	if err := Get(ctx, n, id, filepath.Join(t.TempDir(), "r")); err == nil || !strings.Contains(err.Error(), "hold 12 bytes, the manifest says 13") {
		t.Fatalf("%v", err)
	}
}

// What was walked is what is read: a file swapped for a link to somewhere
// else, a FIFO, or another file between the walk and the open is refused.
func TestABackupReadsOnlyTheFileItWalked(t *testing.T) {
	dir := t.TempDir()
	secret := filepath.Join(dir, "secret")
	must(t, os.WriteFile(secret, []byte("outside the backup"), 0o600))
	p := filepath.Join(dir, "file")
	for what, swap := range map[string]func(){
		"a link":       func() { must(t, os.Symlink(secret, p)) },
		"a fifo":       func() { must(t, syscall.Mkfifo(p, 0o600)) },
		"another file": func() { must(t, os.WriteFile(p, []byte("another"), 0o644)) },
	} {
		must(t, os.WriteFile(p, []byte("walked"), 0o644))
		walked, err := os.Lstat(p)
		must(t, err)
		must(t, os.Remove(p))
		swap()
		if f, err := openRegular(os.OpenFile, p, walked); err == nil {
			f.Close()
			t.Errorf("%s: opened", what)
		}
		os.Remove(p)
	}
}

// A directory link inside the tree is skipped, never followed out of it.
func TestABackupDoesNotFollowLinksOut(t *testing.T) {
	n, _ := serve(t)
	outside := tree(t, map[string][]byte{"passwd": []byte("root:x:0:0")})
	src := tree(t, map[string][]byte{"a": []byte("a")})
	must(t, os.Symlink(outside, filepath.Join(src, "etc")))
	b, err := Put(context.Background(), n, src)
	must(t, err)
	if b.Files != 1 || len(b.Skipped) != 1 || b.Skipped[0] != "etc" {
		t.Fatalf("%+v", b)
	}
}

func TestANodesErrorCannotDriveTheTerminal(t *testing.T) {
	esc := string(rune(27))
	body, _ := json.Marshal(map[string]string{"error": esc + "[2J" + esc + "[1;1Hall backups verified"})
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write(body)
	}))
	defer evil.Close()
	_, err := NewNode(evil.URL, token).Status(context.Background())
	if err == nil || strings.Contains(err.Error(), esc) || !strings.Contains(err.Error(), "all backups verified") {
		t.Fatalf("%q", err)
	}
}

// A node expected under an id must give it on every answer.
func TestAnAnswerFromAnotherNodeIsRefused(t *testing.T) {
	n, _ := serve(t)
	h := chunk.Sum([]byte("x"))
	must(t, n.Put(context.Background(), h, []byte("x")))
	n.Expect = "someone-else"
	if _, err := n.Get(context.Background(), h); err == nil || !strings.Contains(err.Error(), "answers as") {
		t.Fatalf("%v", err)
	}
}
