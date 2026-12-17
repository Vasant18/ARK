// Package place decides which nodes hold a chunk, by rendezvous hashing:
// every node gets a score for the chunk, and the highest hold it. Anyone
// with the member list computes the same answer, with no lookup, and a
// node leaving or joining moves only the chunks it gains or loses.
package place

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/Vasant18/vaultmesh/chunk"
)

// Member is a storage node: a stable id, which placement hashes, and the
// address it is reached at, which may change.
type Member struct {
	ID  string `json:"id"`
	URL string `json:"url"`
}

var validID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Check refuses a member list placement cannot use: no members, an id
// that is not lowercase letters, digits and dashes, or one given twice.
func Check(ms []Member) error {
	if len(ms) == 0 {
		return errors.New("no members")
	}
	seen := map[string]bool{}
	for _, m := range ms {
		if !validID.MatchString(m.ID) {
			return fmt.Errorf("member id %q: lowercase letters, digits and dashes, up to 63", m.ID)
		}
		if seen[m.ID] {
			return fmt.Errorf("member id %q twice", m.ID)
		}
		seen[m.ID] = true
		if m.URL == "" {
			return fmt.Errorf("member %s has no URL", m.ID)
		}
	}
	return nil
}

// score is a member's claim on a chunk.
func score(h chunk.Hash, id string) uint64 {
	s := sha256.New()
	s.Write(h[:])
	s.Write([]byte(id))
	return binary.BigEndian.Uint64(s.Sum(nil))
}

// Rank orders every member by its claim on h, strongest first. The first R
// hold the chunk; the rest are where to look, or write, when they cannot.
func Rank(h chunk.Hash, ms []Member) []Member {
	type scored struct {
		m Member
		s uint64
	}
	ss := make([]scored, len(ms))
	for i, m := range ms {
		ss[i] = scored{m, score(h, m.ID)}
	}
	slices.SortFunc(ss, func(a, b scored) int {
		if a.s != b.s {
			if a.s > b.s {
				return -1
			}
			return 1
		}
		return strings.Compare(a.m.ID, b.m.ID)
	})
	out := make([]Member, len(ss))
	for i, s := range ss {
		out[i] = s.m
	}
	return out
}

// Pick is the n members that hold h.
func Pick(h chunk.Hash, ms []Member, n int) []Member {
	r := Rank(h, ms)
	return r[:min(n, len(r))]
}
