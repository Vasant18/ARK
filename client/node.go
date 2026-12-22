// Package client backs up files to ARK and restores them.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/node"
)

// ErrNotFound means a node has no good copy of a chunk.
var ErrNotFound = errors.New("chunk not found")

// Chunks is where a backup's chunks are kept.
type Chunks interface {
	Has(ctx context.Context, h chunk.Hash) (bool, error)
	Put(ctx context.Context, h chunk.Hash, data []byte) error
	// Get returns a copy checked against h, or ErrNotFound.
	Get(ctx context.Context, h chunk.Hash) ([]byte, error)
}

// Node is one storage node, reached over HTTP with the cluster token.
type Node struct {
	URL string
	// Expect, if set, is the id the node must give on every answer: an
	// answer from another node at the address, however it got there, is
	// refused.
	Expect string
	token  string
	http   *http.Client
}

// NewNode is a client for the node at url.
func NewNode(url, token string) *Node {
	return &Node{URL: strings.TrimRight(url, "/"), token: token, http: &http.Client{Timeout: time.Minute}}
}

func (n *Node) do(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, n.URL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+n.token)
	resp, err := n.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", n.URL, err)
	}
	if got := resp.Header.Get(node.IDHeader); n.Expect != "" && got != n.Expect {
		resp.Body.Close()
		return nil, fmt.Errorf("node %s answers as %q, not %s", n.URL, printable(got), n.Expect)
	}
	return resp, nil
}

func (n *Node) failure(resp *http.Response) error {
	var e struct {
		Error string `json:"error"`
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if json.Unmarshal(b, &e) != nil || e.Error == "" {
		e.Error = strings.TrimSpace(string(b))
	}
	return fmt.Errorf("node %s: %s: %s", n.URL, resp.Status, printable(e.Error))
}

// printable keeps what a node says from carrying control characters into
// whoever prints the error.
func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return '?'
		}
		return r
	}, s)
}

// Has reports whether the node holds a copy of h.
func (n *Node) Has(ctx context.Context, h chunk.Hash) (bool, error) {
	resp, err := n.do(ctx, http.MethodHead, "/v1/chunks/"+h.String(), nil)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}
	return false, n.failure(resp)
}

// Put stores a chunk on the node.
func (n *Node) Put(ctx context.Context, h chunk.Hash, data []byte) error {
	resp, err := n.do(ctx, http.MethodPut, "/v1/chunks/"+h.String(), data)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return n.failure(resp)
	}
	return nil
}

// Get reads a chunk and checks it: the node is not trusted to.
func (n *Node) Get(ctx context.Context, h chunk.Hash) ([]byte, error) {
	resp, err := n.do(ctx, http.MethodGet, "/v1/chunks/"+h.String(), nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, ErrNotFound
	default:
		return nil, n.failure(resp)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, chunk.Max+1))
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", n.URL, err)
	}
	if len(b) > chunk.Max || chunk.Sum(b) != h {
		return nil, fmt.Errorf("node %s sent chunk %s with the wrong content: %w", n.URL, h, ErrNotFound)
	}
	return b, nil
}

// List returns one page of the node's inventory.
func (n *Node) List(ctx context.Context, after string, limit int) (node.Inventory, error) {
	var inv node.Inventory
	q := url.Values{"limit": {fmt.Sprint(limit)}}
	if after != "" {
		q.Set("after", after)
	}
	resp, err := n.do(ctx, http.MethodGet, "/v1/chunks?"+q.Encode(), nil)
	if err != nil {
		return inv, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return inv, n.failure(resp)
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&inv)
	return inv, err
}

// Changes asks what happened to the node's store since gen. A node that does not
// know how (an older one has no such route) answers as if it could not tell: Full.
func (n *Node) Changes(ctx context.Context, since node.Gen) (node.Changes, error) {
	var c node.Changes
	resp, err := n.do(ctx, http.MethodGet, fmt.Sprintf("/v1/changes?epoch=%d&since=%d", since.Epoch, since.N), nil)
	if err != nil {
		return c, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed {
		return node.Changes{Full: true}, nil
	}
	if resp.StatusCode != http.StatusOK {
		return c, n.failure(resp)
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&c)
	return c, err
}

// Status is the node's counts and its last scrub.
func (n *Node) Status(ctx context.Context) (node.Status, error) {
	var s node.Status
	resp, err := n.do(ctx, http.MethodGet, "/v1/status", nil)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, n.failure(resp)
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&s)
	return s, err
}
