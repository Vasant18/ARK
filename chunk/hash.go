package chunk

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Hash names a chunk: the SHA-256 of its bytes. Any copy can be checked
// against its name, so copies never need to agree on anything else.
type Hash [32]byte

// Sum is the hash of b.
func Sum(b []byte) Hash { return sha256.Sum256(b) }

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

// IsZero reports whether h is unset.
func (h Hash) IsZero() bool { return h == Hash{} }

// ParseHash reads a hash's 64 lowercase hex characters. Uppercase is
// refused, so each hash has one spelling, in paths and URLs alike.
func ParseHash(s string) (Hash, error) {
	var h Hash
	if len(s) != 2*len(h) {
		return h, fmt.Errorf("hash %q: want %d hex characters", s, 2*len(h))
	}
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return h, fmt.Errorf("hash %q: want lowercase hex", s)
		}
	}
	hex.Decode(h[:], []byte(s))
	return h, nil
}

func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }

func (h *Hash) UnmarshalText(b []byte) error {
	p, err := ParseHash(string(b))
	if err != nil {
		return err
	}
	*h = p
	return nil
}
