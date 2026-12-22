package meta

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// A storage node that has a key signs its heartbeats. The cluster token only
// proves a caller belongs to the cluster, so without a signature any holder of it
// could beat for another node: keep a dead one looking alive, or take its repair
// tasks. A member added with a public key is believed only when its heartbeat is
// signed with the matching private key.
//
//	X-Ark-Node: <unix nanoseconds> <sha-256 hex of the body> <base64 signature>
//
// The signature covers the node's id, the time and the body's hash, so it cannot
// be moved to another node or another report. The time must be near the leader's
// and later than the last beat the leader accepted from that node, so a captured
// heartbeat is not played again.
const (
	nodeHeader   = "X-Ark-Node"
	maxBeatSkew  = 10 * time.Second
	keyHexLength = 2 * ed25519.PublicKeySize
)

func beatText(id string, nanos int64, sum [32]byte) []byte {
	return fmt.Appendf(nil, "ark beat v1\n%s\n%d\n%x\n", id, nanos, sum)
}

// signBeat is the header a node with key sends with a heartbeat body.
func signBeat(key ed25519.PrivateKey, id string, at time.Time, body []byte) string {
	sum := sha256.Sum256(body)
	sig := ed25519.Sign(key, beatText(id, at.UnixNano(), sum))
	return fmt.Sprintf("%d %x %s", at.UnixNano(), sum, base64.StdEncoding.EncodeToString(sig))
}

var errUnsigned = errors.New("this node has a key: its heartbeat must be signed with it")

// checkBeat verifies a heartbeat header for node id against the key it was added
// with, and returns the time it was signed at.
func checkBeat(header string, pub ed25519.PublicKey, id string, now time.Time, body []byte) (int64, error) {
	parts := strings.Fields(header)
	if len(parts) != 3 {
		return 0, errUnsigned
	}
	nanos, err1 := strconv.ParseInt(parts[0], 10, 64)
	sum, err2 := hex.DecodeString(parts[1])
	sig, err3 := base64.StdEncoding.DecodeString(parts[2])
	if err1 != nil || err2 != nil || err3 != nil || len(sum) != 32 || len(sig) != ed25519.SignatureSize {
		return 0, errors.New("a malformed signature")
	}
	if now.Sub(time.Unix(0, nanos)).Abs() > maxBeatSkew {
		return 0, errors.New("signed too long ago, or in the future")
	}
	got := sha256.Sum256(body)
	var want [32]byte
	copy(want[:], sum)
	if got != want {
		return 0, errors.New("the body is not the one signed for")
	}
	if !ed25519.Verify(pub, beatText(id, nanos, want), sig) {
		return 0, fmt.Errorf("not signed by node %s's key", id)
	}
	return nanos, nil
}

// validKey says whether s is a public key in hex, as a member carries it.
func validKey(s string) bool {
	_, err := ParsePublicKey(s)
	return err == nil
}
