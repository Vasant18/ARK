// Package manifest is a backup's list of files: each one's path, mode,
// size and chunks. A manifest is stored as a chunk itself, so a backup is
// named by its manifest's hash.
package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/Vasant18/vaultmesh/chunk"
)

// Kind is what an entry is.
type Kind string

const (
	File Kind = "file"
	Dir  Kind = "dir"
)

// Entry is one file or directory. Paths are relative, slash-separated and
// clean; a restore writes nowhere else.
type Entry struct {
	Path   string       `json:"path"`
	Kind   Kind         `json:"kind"`
	Mode   uint32       `json:"mode"` // permission bits only
	Size   int64        `json:"size,omitempty"`
	Chunks []chunk.Hash `json:"chunks,omitempty"`
}

// Manifest lists a backup's entries, sorted by path.
type Manifest struct {
	Version int     `json:"version"`
	Entries []Entry `json:"entries"`
}

// Version is the only format there is.
const Version = 1

// ErrTooBig means a manifest would not fit in one chunk.
var ErrTooBig = fmt.Errorf("manifest: more than %d bytes", chunk.Max)

// Encode checks m and writes it in its one canonical form: entries sorted
// by path, so the same tree always has the same name.
func Encode(m Manifest) ([]byte, error) {
	m.Version = Version
	m.Entries = slices.Clone(m.Entries)
	slices.SortFunc(m.Entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	if err := m.check(); err != nil {
		return nil, err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if len(b) > chunk.Max {
		return nil, ErrTooBig
	}
	return b, nil
}

// Decode reads a manifest and refuses anything Encode would not write.
func Decode(b []byte) (Manifest, error) {
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return m, fmt.Errorf("manifest: %w", err)
	}
	if dec.More() {
		return m, errors.New("manifest: data after the manifest")
	}
	if m.Version != Version {
		return m, fmt.Errorf("manifest: version %d", m.Version)
	}
	if !slices.IsSortedFunc(m.Entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) }) {
		return m, errors.New("manifest: entries out of order")
	}
	return m, m.check()
}

func (m Manifest) check() error {
	kinds := map[string]Kind{}
	for _, e := range m.Entries {
		if err := e.check(); err != nil {
			return fmt.Errorf("manifest: %q: %w", e.Path, err)
		}
		if _, dup := kinds[e.Path]; dup {
			return fmt.Errorf("manifest: %q twice", e.Path)
		}
		kinds[e.Path] = e.Kind
	}
	// A file cannot also be a directory something else is in.
	for p := range kinds {
		for d := path.Dir(p); d != "."; d = path.Dir(d) {
			if kinds[d] == File {
				return fmt.Errorf("manifest: %q is inside %q, a file", p, d)
			}
		}
	}
	return nil
}

func (e Entry) check() error {
	switch {
	case !ValidPath(e.Path):
		return errors.New("not a clean relative path")
	case e.Mode&^0o777 != 0:
		return errors.New("mode has more than permission bits")
	case e.Kind == Dir && (e.Size != 0 || len(e.Chunks) > 0):
		return errors.New("a directory has no content")
	case e.Kind == File && e.Size < 0:
		return errors.New("negative size")
	case e.Kind == File && (e.Size == 0) != (len(e.Chunks) == 0):
		return errors.New("size and chunks disagree")
	case e.Kind != File && e.Kind != Dir:
		return fmt.Errorf("kind %q", e.Kind)
	}
	return nil
}

// ValidPath reports whether p is relative, slash-separated and clean, with
// no element that leaves the directory it is restored into.
func ValidPath(p string) bool {
	if p == "" || p == "." || strings.HasPrefix(p, "/") || path.Clean(p) != p || strings.ContainsAny(p, "\x00\\") {
		return false
	}
	for el := range strings.SplitSeq(p, "/") {
		if el == ".." {
			return false
		}
	}
	return true
}
