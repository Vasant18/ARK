package chunk

import (
	"bytes"
	"math/rand"
	"testing"
)

// Whatever the bytes and however the reader hands them out, the chunks put
// back together are the input, none is over Max and only the last is under Min.
func FuzzSplit(f *testing.F) {
	f.Add([]byte("seed"), uint32(3<<20))
	f.Add([]byte{0}, uint32(0))
	f.Add([]byte("abc"), uint32(Min))
	f.Add([]byte("abc"), uint32(Max+1))
	f.Fuzz(func(t *testing.T, seed []byte, size uint32) {
		n := int(size % (9 << 20))
		data := make([]byte, n)
		if len(seed) > 0 {
			rnd := rand.New(rand.NewSource(int64(Sum(seed)[0]) | int64(len(seed))<<8))
			rnd.Read(data)
			copy(data, seed)
		}
		var got bytes.Buffer
		var sizes []int
		err := Split(&oneByteAtATimeAfter{r: bytes.NewReader(data), every: 7919}, func(c []byte) error {
			sizes = append(sizes, len(c))
			got.Write(c)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), data) {
			t.Fatal("the chunks are not the input")
		}
		for i, s := range sizes {
			if s > Max || s == 0 || (i < len(sizes)-1 && s < Min) {
				t.Fatalf("chunk %d of %d is %d bytes", i, len(sizes), s)
			}
		}
		// The same bytes give the same boundaries, however they arrive.
		var again []int
		Split(bytes.NewReader(data), func(c []byte) error { again = append(again, len(c)); return nil })
		if len(again) != len(sizes) {
			t.Fatalf("%d chunks one way and %d the other", len(sizes), len(again))
		}
		for i := range again {
			if again[i] != sizes[i] {
				t.Fatalf("boundary %d moved: %d against %d", i, again[i], sizes[i])
			}
		}
	})
}

// oneByteAtATimeAfter hands out short reads, so boundaries cannot depend on how
// the stream is delivered.
type oneByteAtATimeAfter struct {
	r     *bytes.Reader
	every int
	n     int
}

func (o *oneByteAtATimeAfter) Read(p []byte) (int, error) {
	o.n++
	if o.n%o.every == 0 && len(p) > 1 {
		p = p[:1]
	} else if len(p) > 4099 {
		p = p[:4099]
	}
	return o.r.Read(p)
}

// A hash that parses prints back as the same text, in lower case, and nothing
// else parses.
func FuzzParseHash(f *testing.F) {
	f.Add(Sum([]byte("x")).String())
	f.Add("")
	f.Add("ABCDEF")
	f.Fuzz(func(t *testing.T, s string) {
		h, err := ParseHash(s)
		if err != nil {
			return
		}
		if h.String() != s {
			t.Fatalf("%q parsed to %s", s, h)
		}
		var text Hash
		if err := text.UnmarshalText([]byte(s)); err != nil || text != h {
			t.Fatalf("UnmarshalText differs from ParseHash for %q", s)
		}
	})
}
