package meta

import (
	"bytes"
	"context"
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

	"github.com/Vasant18/vaultmesh/repair"
)

// Client talks to the metadata replicas. It finds the leader by asking,
// follows a 421 to where it points, and tries the others, backing off, while
// there is none. Every command is idempotent, so a write retried after a
// failure that may have taken effect is safe.
type Client struct {
	urls  []string
	token string
	http  *http.Client

	mu     sync.Mutex
	leader string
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
				status, msg, leader, err := c.once(ctx, method, u+path, body, out)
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

func (c *Client) once(ctx context.Context, method, u string, body []byte, out any) (int, string, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(body))
	if err != nil {
		return 0, "", "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, "", "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return 0, "", "", err
	}
	if resp.StatusCode/100 == 2 {
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				return 0, "", "", fmt.Errorf("%s: %w", u, err)
			}
		}
		return resp.StatusCode, "", "", nil
	}
	var e NotLeader
	json.Unmarshal(raw, &e)
	return resp.StatusCode, printable(e.Error), strings.TrimRight(e.Leader, "/"), nil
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
	return c.call(ctx, http.MethodPost, "/v1/meta/members", Member{ID: id, URL: nodeURL}, nil)
}

// Members lists the storage nodes, as the leader has them now.
func (c *Client) Members(ctx context.Context) ([]Member, error) {
	var out []Member
	err := c.call(ctx, http.MethodGet, "/v1/meta/members", nil, &out)
	return out, err
}

// RecordBackup adds a backup to the catalog.
func (c *Client) RecordBackup(ctx context.Context, b Backup) error {
	return c.call(ctx, http.MethodPost, "/v1/meta/backups", b, nil)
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
