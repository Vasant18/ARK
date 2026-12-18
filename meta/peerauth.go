package meta

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Replicas sign what they send each other, each with its own key, and each
// checks a batch against the sender's public key. The cluster token, which
// every client and storage node holds, is not enough to speak Raft, and a
// replica broken into can speak only as itself: a forged vote, entry or
// snapshot from another replica's name does not verify.
//
// A batch carries, in a header, its sender, time, body length and body
// hash, signed:
//
//	X-Vaultmesh-Raft: <from> <unix seconds> <length> <sha-256 hex> <base64 signature>
//
// The signature covers those and the receiver, so it is checked before a
// byte of the body is read: a claim nobody signed never holds a slot. The
// body is then read up to its length and held to its hash. Raft takes old
// and repeated messages in its stride, so the time only bounds how long a
// captured batch could be replayed.
const (
	raftHeader = "X-Vaultmesh-Raft"
	maxSkew    = 60 * time.Second
)

func signed(from, to uint64, at, length int64, sum [32]byte) []byte {
	return fmt.Appendf(nil, "vaultmesh raft v2\n%d\n%d\n%d\n%d\n%x\n", from, to, at, length, sum)
}

func sign(key ed25519.PrivateKey, from, to uint64, at time.Time, body []byte) string {
	sum := sha256.Sum256(body)
	sig := ed25519.Sign(key, signed(from, to, at.Unix(), int64(len(body)), sum))
	return fmt.Sprintf("%d %d %d %x %s", from, at.Unix(), len(body), sum, base64.StdEncoding.EncodeToString(sig))
}

// claim is a batch's header, signature checked: who sent it, and the body
// it vouches for.
type claim struct {
	from   uint64
	length int64
	sum    [32]byte
}

// parseClaim checks a header in full, signature and all, without the body:
// a peer other than self, signed near now for this replica, vouching for a
// body no longer than limit.
func parseClaim(header string, keys map[uint64]ed25519.PublicKey, self uint64, now time.Time, limit int64) (claim, error) {
	var c claim
	parts := strings.Fields(header)
	if len(parts) != 5 {
		return c, errors.New("no signature")
	}
	from, err1 := strconv.ParseUint(parts[0], 10, 64)
	at, err2 := strconv.ParseInt(parts[1], 10, 64)
	length, err3 := strconv.ParseInt(parts[2], 10, 64)
	sum, err4 := hex.DecodeString(parts[3])
	sig, err5 := base64.StdEncoding.DecodeString(parts[4])
	switch {
	case err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || len(sum) != 32 || len(sig) != ed25519.SignatureSize:
		return c, errors.New("a malformed signature")
	case keys[from] == nil || from == self:
		return c, fmt.Errorf("replica %d is not a peer", from)
	case now.Sub(time.Unix(at, 0)).Abs() > maxSkew:
		return c, errors.New("signed too long ago, or in the future")
	case length < 0 || length > limit:
		return c, fmt.Errorf("a body of %d bytes", length)
	}
	c = claim{from: from, length: length}
	copy(c.sum[:], sum)
	if !ed25519.Verify(keys[from], signed(from, self, at, length, c.sum), sig) {
		return claim{}, fmt.Errorf("not signed by replica %d", from)
	}
	return c, nil
}

// matches checks the body read is the one the claim vouched for.
func (c claim) matches(body []byte) error {
	if int64(len(body)) != c.length || sha256.Sum256(body) != c.sum {
		return errors.New("the body is not the one signed for")
	}
	return nil
}

// NewRaftKey makes a replica's key pair.
func NewRaftKey() (ed25519.PrivateKey, ed25519.PublicKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	return priv, pub, err
}

// WriteRaftKey saves a private key, readable by its owner only, and
// returns the public key in hex, for the other replicas' configuration.
func WriteRaftKey(path string, key ed25519.PrivateKey) (string, error) {
	if err := os.WriteFile(path, []byte(hex.EncodeToString(key.Seed())+"\n"), 0o600); err != nil {
		return "", err
	}
	return hex.EncodeToString(key.Public().(ed25519.PublicKey)), nil
}

// ReadRaftKey loads a private key saved by WriteRaftKey. A key file others
// can read is refused.
func ReadRaftKey(path string) (ed25519.PrivateKey, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s can be read by others: chmod 600 it", path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	seed, err := hex.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("%s is not a raft key", path)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// ParsePublicKey reads a public key in hex.
func ParsePublicKey(s string) (ed25519.PublicKey, error) {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%q is not a public key", s)
	}
	return ed25519.PublicKey(b), nil
}
