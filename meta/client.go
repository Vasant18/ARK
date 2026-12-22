package meta

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/Vasant18/ark/chunk"
	"github.com/Vasant18/ark/client"
	"github.com/Vasant18/ark/repair"
)

// Client talks to the metadata replicas. It finds the leader by asking,
// follows a 421 to where it points, and tries the others, backing off, while
// there is none. Every command is idempotent, so a write retried after a
// failure that may have taken effect is safe.
type Client struct {
	urls  []string
	token string
	http  *http.Client

	nodeKey ed25519.PrivateKey // signs a storage node's heartbeats, if it has one

	mu     sync.Mutex
	leader string
}

// signKey carries the function that signs one request's body through the call.
type signKey struct{}

// SignWith makes the client sign heartbeats with a storage node's private key.
func (c *Client) SignWith(key ed25519.PrivateKey) { c.nodeKey = key }

// WithKey is a client for the same replicas that signs heartbeats with key.
func (c *Client) WithKey(key ed25519.PrivateKey) *Client {
	n := NewClient(c.urls, c.token)
	n.nodeKey = key
	return n
}

// NewClient reaches the replicas at urls with the cluster token.
func NewClient(urls []string, token string) *Client {
	var us []string
	for _, u := range urls {
		us = append(us, strings.TrimRight(u, "/"))
	}
	return &Client{urls: us, token: token, http: &http.Client{Timeout: 15 * time.Second}}
}

// ErrConflict is a command the cluster refused.
var ErrConflict = errors.New("refused by the cluster")

func (c *Client) order() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader == "" {
		return c.urls
	}
	out := []string{c.leader}
	for _, u := range c.urls {
		if u != c.leader {
			out = append(out, u)
		}
	}
	return out
}

func (c *Client) setLeader(u string) {
	c.mu.Lock()
	c.leader = u
	c.mu.Unlock()
}

// call sends one request to the leader, wherever it is, until ctx ends.
func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	wait := 50 * time.Millisecond
	var last error
	for {
		for _, u := range c.order() {
			// A 421 may point somewhere: follow it once before moving on.
		hops:
			for hop := 0; hop < 2 && u != ""; hop++ {
				status, msg, leader, code, err := c.once(ctx, method, u+path, body, out)
				switch {
				case err == nil && status/100 == 2:
					c.setLeader(u)
					return nil
				case err == nil && status == http.StatusMisdirectedRequest:
					// Followed only to a replica the client was given: the
					// token goes nowhere a replica's answer names.
					last, u = fmt.Errorf("%s does not lead", u), ""
					if slices.Contains(c.urls, leader) {
						u = leader
					}
					continue
				case err == nil && status == http.StatusConflict && code == "swept":
					return fmt.Errorf("%w: %w", ErrConflict, ErrSwept)
				case err == nil && status == http.StatusConflict && code == "sweeping":
					return fmt.Errorf("%w: %w", ErrConflict, ErrSweeping)
				case err == nil && status == http.StatusConflict && code == "locked":
					return fmt.Errorf("%w: %w: %s", ErrConflict, ErrLocked, msg)
				case err == nil && status == http.StatusConflict:
					return fmt.Errorf("%w: %s", ErrConflict, msg)
				case err == nil && status == http.StatusUnauthorized:
					return fmt.Errorf("%s: %s", u, msg)
				case err == nil && (status == http.StatusBadRequest || status == http.StatusNotFound):
					return fmt.Errorf("%s: %s", u, msg)
				case err == nil:
					last = fmt.Errorf("%s: %d: %s", u, status, msg)
				default:
					last = err
				}
				break hops
			}
			if ctx.Err() != nil {
				return fmt.Errorf("no metadata leader answered: %w", last)
			}
		}
		c.setLeader("")
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return fmt.Errorf("no metadata leader answered: %w", last)
		}
		wait = min(2*wait, time.Second)
	}
}

func (c *Client) once(ctx context.Context, method, u string, body []byte, out any) (int, string, string, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	if err != nil {
		return 0, "", "", "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if sign, ok := ctx.Value(signKey{}).(func([]byte) string); ok {
		req.Header.Set(nodeHeader, sign(body))
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, "", "", "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return 0, "", "", "", err
	}
	if resp.StatusCode/100 == 2 {
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				return 0, "", "", "", fmt.Errorf("%s: %w", u, err)
			}
		}
		return resp.StatusCode, "", "", "", nil
	}
	var e NotLeader
	json.Unmarshal(raw, &e)
	return resp.StatusCode, printable(e.Error), strings.TrimRight(e.Leader, "/"), e.Code, nil
}

func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return '?'
		}
		return r
	}, s)
}

// AddMember adds a storage node.
func (c *Client) AddMember(ctx context.Context, id, nodeURL string) error {
	return c.AddMemberWithKey(ctx, id, nodeURL, "")
}

// AddMemberWithKey adds a storage node with its public key (hex), so that its
// heartbeats must be signed. Giving an existing member without a key its key is
// allowed, once.
func (c *Client) AddMemberWithKey(ctx context.Context, id, nodeURL, key string) error {
	return c.call(ctx, http.MethodPost, "/v1/meta/members", Member{ID: id, URL: nodeURL, Key: key}, nil)
}

// Members lists the storage nodes, as the leader has them now.
func (c *Client) Members(ctx context.Context) ([]Member, error) {
	var out []Member
	err := c.call(ctx, http.MethodGet, "/v1/meta/members", nil, &out)
	return out, err
}

// Begin opens an upload's session.
func (c *Client) Begin(ctx context.Context) (Began, error) {
	var out Began
	err := c.call(ctx, http.MethodPost, "/v1/meta/sessions", struct{}{}, &out)
	return out, err
}

// RecordBackup commits a backup uploaded in session to the catalog. If a
// sweep ran during the upload, the error is ErrSwept: upload it again, in
// a new session.
func (c *Client) RecordBackup(ctx context.Context, b Backup, session string) error {
	return c.call(ctx, http.MethodPost, "/v1/meta/backups", Commit{Backup: b, Session: session}, nil)
}

// Backup backs up src to the chunks cs and commits it to set: it begins a
// session, uploads, and commits; if a sweep ran meanwhile it does it all
// again, up to five times, sending only what the sweep took. While a sweep
// is under way it waits to begin.
func (c *Client) Backup(ctx context.Context, cs client.Chunks, set, src string) (client.Backup, error) {
	var err error
	for range 5 {
		var se Began
		wait := 100 * time.Millisecond
		for {
			if se, err = c.Begin(ctx); !errors.Is(err, ErrSweeping) {
				break
			}
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return client.Backup{}, fmt.Errorf("waiting for a sweep to finish: %w", ctx.Err())
			}
			wait = min(2*wait, 2*time.Second)
		}
		if err != nil {
			return client.Backup{}, err
		}
		var b client.Backup
		if b, err = client.Put(ctx, cs, src); err != nil {
			return b, err
		}
		err = c.RecordBackup(ctx, Backup{Set: set, ID: b.ID, Files: b.Files, Bytes: b.Bytes}, se.Session)
		if !errors.Is(err, ErrSwept) {
			if err != nil {
				return b, fmt.Errorf("stored as %s, but not recorded in the catalog: %w", b.ID, err)
			}
			return b, nil
		}
	}
	return client.Backup{}, err
}

// Forget removes a backup from the catalog, if its lock has ended.
func (c *Client) Forget(ctx context.Context, set string, id chunk.Hash) error {
	return c.call(ctx, http.MethodDelete, "/v1/meta/backups?"+url.Values{"set": {set}, "id": {id.String()}}.Encode(), nil, nil)
}

// Lock lengthens a backup's lock to until; a lock is never shortened.
func (c *Client) Lock(ctx context.Context, set string, id chunk.Hash, until time.Time) error {
	return c.call(ctx, http.MethodPost, "/v1/meta/locks", LockRequest{Set: set, ID: id, Until: until}, nil)
}

// SetPolicy sets a set's retention; its lock may only grow.
func (c *Client) SetPolicy(ctx context.Context, set string, p Policy) error {
	return c.call(ctx, http.MethodPost, "/v1/meta/policies", SetPolicy{Set: set, Policy: p}, nil)
}

// Policies is every set's policy.
func (c *Client) Policies(ctx context.Context) (map[string]Policy, error) {
	out := map[string]Policy{}
	err := c.call(ctx, http.MethodGet, "/v1/meta/policies", nil, &out)
	return out, err
}

// GC is how far collection has got.
func (c *Client) GC(ctx context.Context) (GCStatus, error) {
	var out GCStatus
	err := c.call(ctx, http.MethodGet, "/v1/meta/gc", nil, &out)
	return out, err
}

// Backups lists the catalog, or one set of it.
func (c *Client) Backups(ctx context.Context, set string) ([]Backup, error) {
	var out []Backup
	err := c.call(ctx, http.MethodGet, "/v1/meta/backups?set="+url.QueryEscape(set), nil, &out)
	return out, err
}

// Heartbeat tells the leader a storage node is up, and how it is, and
// returns the node's repair tasks.
func (c *Client) Heartbeat(ctx context.Context, hb Heartbeat) ([]repair.Task, error) {
	if c.nodeKey != nil {
		key := c.nodeKey
		ctx = context.WithValue(ctx, signKey{}, func(body []byte) string { return signBeat(key, hb.ID, time.Now(), body) })
	}
	var out Beaten
	err := c.call(ctx, http.MethodPost, "/v1/meta/heartbeat", hb, &out)
	return out.Tasks, err
}

// Repair is the leader's view of every chunk's copies.
func (c *Client) Repair(ctx context.Context) (RepairStatus, error) {
	var out RepairStatus
	err := c.call(ctx, http.MethodGet, "/v1/meta/repair", nil, &out)
	return out, err
}

// Health is the leader's view of every storage node.
func (c *Client) Health(ctx context.Context) ([]Seen, error) {
	var out []Seen
	err := c.call(ctx, http.MethodGet, "/v1/meta/health", nil, &out)
	return out, err
}
