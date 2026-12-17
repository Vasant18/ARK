package chunk

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func random(seed uint64, n int) []byte {
	b := make([]byte, n)
	rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8)}).Read(b)
	return b
}

func split(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var out [][]byte
	if err := Split(bytes.NewReader(b), func(c []byte) error {
		out = append(out, bytes.Clone(c))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestChunksJoinBackAndStayWithinBounds(t *testing.T) {
	b := random(1, 64<<20)
	cs := split(t, b)
	if got := bytes.Join(cs, nil); !bytes.Equal(got, b) {
		t.Fatal("the chunks do not join back into the input")
	}
	for i, c := range cs {
		if len(c) > Max || (len(c) < Min && i != len(cs)-1) {
			t.Fatalf("chunk %d is %d bytes", i, len(c))
		}
	}
	// Normalised chunking keeps the mean near the average.
	if mean := len(b) / len(cs); mean < Avg*3/4 || mean > Avg*3/2 {
		t.Fatalf("%d chunks, mean %d bytes", len(cs), mean)
	}
}

// An insert at the start changes the first chunk only: the boundary after
// it is found again, and every chunk from there on is the same.
func TestAnInsertAtTheStartChangesOnlyTheFirstChunk(t *testing.T) {
	b := random(2, 16<<20)
	before := split(t, b)
	after := split(t, append([]byte("a line someone added at the top\n"), b...))
	if len(after) != len(before) {
		t.Fatalf("%d chunks became %d", len(before), len(after))
	}
	for i := 1; i < len(before); i++ {
		if !bytes.Equal(before[i], after[i]) {
			t.Fatalf("chunk %d changed", i)
		}
	}
}

// The boundaries are part of the format: every chunk already stored was
// cut by them. Changing the gear table or the masks fails this.
func TestBoundariesNeverChange(t *testing.T) {
	var sizes []int
	for _, c := range split(t, random(3, 12<<20)) {
		sizes = append(sizes, len(c))
	}
	want := []int{1261534, 1067455, 907741, 530917, 1137621, 1138857, 1050488, 1147323, 1161687, 1065051, 1342721, 771517}
	if !slices.Equal(sizes, want) {
		t.Fatalf("boundaries moved: %v, want %v", sizes, want)
	}
}

func TestShortAndEmptyInputs(t *testing.T) {
	if cs := split(t, nil); len(cs) != 0 {
		t.Fatalf("empty input gave %d chunks", len(cs))
	}
	if cs := split(t, []byte("tiny")); len(cs) != 1 || string(cs[0]) != "tiny" {
		t.Fatalf("%q", cs)
	}
}

func TestHashesHaveOneSpelling(t *testing.T) {
	h := Sum([]byte("x"))
	if p, err := ParseHash(h.String()); err != nil || p != h {
		t.Fatalf("round trip: %v", err)
	}
	for _, bad := range []string{"", "abc", h.String()[:63] + "g", strings.ToUpper(h.String())} {
		if _, err := ParseHash(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
