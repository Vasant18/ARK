package manifest

import (
	"bytes"
	"testing"

	"github.com/Vasant18/ark/chunk"
)

// A manifest that decodes is one Encode would have written, to the byte: one
// tree, one name.
func FuzzDecode(f *testing.F) {
	h := chunk.Sum([]byte("a")).String()
	f.Add([]byte(`{"version":1,"entries":[{"path":"a","kind":"file","mode":420,"size":1,"chunks":["` + h + `"]},{"path":"d","kind":"dir","mode":493}]}`))
	f.Add([]byte(`{"version":1,"entries":[]}`))
	f.Add([]byte(`{"version":2}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := Decode(b)
		if err != nil {
			return
		}
		again, err := Encode(m)
		if err != nil {
			t.Fatalf("decoded but cannot encode: %v", err)
		}
		m2, err := Decode(again)
		if err != nil {
			t.Fatalf("what Encode wrote does not decode: %v", err)
		}
		if again2, _ := Encode(m2); !bytes.Equal(again, again2) {
			t.Fatal("encoding is not stable")
		}
	})
}

func FuzzValidPath(f *testing.F) {
	for _, s := range []string{"a", "a/b", "../x", "/x", "a//b", ".", "", "a/./b", "a\x00b", "a\\b"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, p string) {
		if !ValidPath(p) {
			return
		}
		// A valid path cannot climb out of, or be rooted outside, a restore directory.
		for _, bad := range []string{"..", "."} {
			for _, part := range bytes.Split([]byte(p), []byte("/")) {
				if string(part) == bad || len(part) == 0 {
					t.Fatalf("%q is valid but has part %q", p, part)
				}
			}
		}
		if bytes.ContainsRune([]byte(p), 0) {
			t.Fatalf("%q has a NUL", p)
		}
	})
}
