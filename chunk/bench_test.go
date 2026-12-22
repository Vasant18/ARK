package chunk

import (
	"bytes"
	"math/rand"
	"testing"
)

func BenchmarkSplit(b *testing.B) {
	data := make([]byte, 64<<20)
	rand.New(rand.NewSource(1)).Read(data)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		Split(bytes.NewReader(data), func([]byte) error { return nil })
	}
}

func BenchmarkSum(b *testing.B) {
	data := make([]byte, Avg)
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		Sum(data)
	}
}
