package meta

import (
	"crypto/ed25519"
	"crypto/rand"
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
// A batch carries its sender, its time and its signature:
//
//	X-Vaultmesh-Raft: <from> <unix seconds> <base64 signature>
//
// signed over the context, sender, receiver, time and body. Raft takes old
// and repeated messages in its stride, so the time only bounds how long a
// captured batch could be replayed.
const (
	raftHeader = "X-Vaultmesh-Raft"
	maxSkew    = 60 * time.Second
)

func signed(from, to uint64, at int64, body []byte) []byte {
	return append(fmt.Appendf(nil, "vaultmesh raft v1\n%d\n%d\n%d\n", from, to, at), body...)
}

func sign(key ed25519.PrivateKey, from, to uint64, at time.Time, body []byte) string {
	sig := ed25519.Sign(key, signed(from, to, at.Unix(), body))
	return fmt.Sprintf("%d %d %s", from, at.Unix(), base64.StdEncoding.EncodeToString(sig))
}

// verify returns the replica a batch for to came from, if it is signed by
// that replica's key, now enough.
func verify(header string, keys map[uint64]ed25519.PublicKey, to uint64, now time.Time, body []byte) (uint64, error) {
	parts := strings.Fields(header)
	if len(parts) != 3 {
		return 0, errors.New("no signature")
	}
	from, err1 := strconv.ParseUint(parts[0], 10, 64)
	at, err2 := strconv.ParseInt(parts[1], 10, 64)
	sig, err3 := base64.StdEncoding.DecodeString(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, errors.New("a malformed signature")
	}
	key, ok := keys[from]
	switch {
	case !ok:
		return 0, fmt.Errorf("replica %d is not a peer", from)
	case now.Sub(time.Unix(at, 0)).Abs() > maxSkew:
		return 0, errors.New("signed too long ago, or in the future")
	case !ed25519.Verify(key, signed(from, to, at, body), sig):
		return 0, fmt.Errorf("not signed by replica %d", from)
	}
	return from, nil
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
