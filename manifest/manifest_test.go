package manifest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Vasant18/vaultmesh/chunk"
)

func TestManifestsRoundTripInOneForm(t *testing.T) {
	h := chunk.Sum([]byte("a"))
	m := Manifest{Entries: []Entry{
		{Path: "src/main.go", Kind: File, Mode: 0o644, Size: 1, Chunks: []chunk.Hash{h}},
		{Path: "empty", Kind: File, Mode: 0o600},
		{Path: "src", Kind: Dir, Mode: 0o755},
	}}
	a, err := Encode(m)
	if err != nil {
		t.Fatal(err)
	}
	m.Entries[0], m.Entries[2] = m.Entries[2], m.Entries[0]
	b, _ := Encode(m)
	if string(a) != string(b) {
		t.Fatal("the same tree encoded two ways")
	}
	got, err := Decode(a)
	if err != nil || len(got.Entries) != 3 || got.Entries[0].Path != "empty" || got.Entries[2].Chunks[0] != h {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestBadManifestsAreRefused(t *testing.T) {
	h := chunk.Sum([]byte("a"))
	file := func(p string) Entry { return Entry{Path: p, Kind: File, Mode: 0o644, Size: 1, Chunks: []chunk.Hash{h}} }
	for what, es := range map[string][]Entry{
		"absolute":         {file("/etc/passwd")},
		"dot dot":          {file("../outside")},
		"dot dot inside":   {file("a/../../outside")},
		"not clean":        {file("a//b")},
		"dot":              {file(".")},
		"empty":            {file("")},
		"backslash":        {file(`a\b`)},
		"nul":              {file("a\x00b")},
		"twice":            {file("a"), file("a")},
		"inside a file":    {file("a"), file("a/b")},
		"setuid":           {{Path: "a", Kind: File, Mode: 0o4755, Size: 1, Chunks: []chunk.Hash{h}}},
		"dir with content": {{Path: "a", Kind: Dir, Mode: 0o755, Size: 1}},
		"size, no chunks":  {{Path: "a", Kind: File, Mode: 0o644, Size: 5}},
		"a link":           {{Path: "a", Kind: "link", Mode: 0o777}},
	} {
		if _, err := Encode(Manifest{Entries: es}); err == nil {
			t.Errorf("%s: encoded", what)
		}
	}
	for what, raw := range map[string]string{
		"unknown field": `{"version":1,"entries":[],"owner":"root"}`,
		"version":       `{"version":2,"entries":[]}`,
		"out of order":  `{"version":1,"entries":[{"path":"b","kind":"dir","mode":493},{"path":"a","kind":"dir","mode":493}]}`,
		"trailing":      `{"version":1,"entries":[]} {}`,
		"escapes":       `{"version":1,"entries":[{"path":"../x","kind":"dir","mode":493}]}`,
	} {
		if _, err := Decode([]byte(raw)); err == nil {
			t.Errorf("%s: decoded", what)
		}
	}
}

func TestAManifestMustFitInAChunk(t *testing.T) {
	var es []Entry
	for i := range 100000 {
		es = append(es, Entry{Path: fmt.Sprintf("%s/%06d", strings.Repeat("d", 40), i), Kind: Dir, Mode: 0o755})
	}
	if _, err := Encode(Manifest{Entries: es}); err != ErrTooBig {
		t.Fatalf("%v", err)
	}
}
