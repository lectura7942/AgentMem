// Package client is the library agents link against to use AgentMem.
//
// Sprint 1 version: every call goes to the coordinator. The local cache,
// callback invalidation, Append, Scan and exactly-once retries are Sprint 2
// work (Partner 2) and build on this Clerk.
// A Clerk runs one operation at a time. Use one Clerk per agent or goroutine for parallelism.
package client

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"agentmem/common"
	"agentmem/transport"
)

var (
	ErrNotFound    = errors.New("agentmem: key not found")
	ErrUnavailable = errors.New("agentmem: no coordinator answered in time")
	// ErrWrongType: the key is a list and the call needs a plain value (Get,
	// Put, CAS), or the key is a plain value and the call is Append.
	ErrWrongType = errors.New("agentmem: key has the wrong type")
)

// final reports whether the coordinator's answer ends the operation. Any
// other Err (not coordinator, not ready, timeout) is retried.
func final(e common.Err) bool {
	return e == common.OK || e == common.ErrNoKey || e == common.ErrWrongType
}

// toError converts a final application-level answer into the client's error.
func toError(e common.Err) error {
	switch e {
	case common.ErrNoKey:
		return ErrNotFound
	case common.ErrWrongType:
		return ErrWrongType
	}
	return nil
}

type Clerk struct {
	ep transport.Endpoint
	vm string
	id string

	// opMu makes the clerk run one operation at a time. The server's
	// duplicate table keeps only each client's latest Seq, so a write with a
	// newer Seq must never overtake an unfinished older one.
	opMu sync.Mutex

	mu      sync.Mutex
	seq     uint64
	primary string // last known coordinator

	// Timeout bounds one operation, including all retries.
	Timeout time.Duration
	// RetryInterval is the pause between attempts.
	RetryInterval time.Duration
}

// New returns a clerk with the given unique client ID that finds the
// coordinator through the view manager vm.
func New(ep transport.Endpoint, vm, id string) *Clerk {
	return &Clerk{ep: ep, vm: vm, id: id, Timeout: 5 * time.Second, RetryInterval: 10 * time.Millisecond}
}

func (c *Clerk) ID() string { return c.id }

func (c *Clerk) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

func (c *Clerk) currentPrimary() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.primary
}

// refresh asks the view manager for the coordinator. If the view manager is
// unreachable, the last known coordinator is kept.
func (c *Clerk) refresh() {
	var reply common.GetViewReply
	if err := c.ep.Call(c.vm, "GetView", &common.GetViewArgs{Client: c.id}, &reply); err == nil && reply.View.Primary != "" {
		c.mu.Lock()
		c.primary = reply.View.Primary
		c.mu.Unlock()
	}
}

// retry runs op against the coordinator until it returns a final answer or the timeout passes. Every attempt reuses the same args, and so the same
// Seq: the coordinator's duplicate table recognises a retry of a write it
// already logged and returns the original result instead of applying it
// again, even when the retry reaches a newly promoted coordinator.
func (c *Clerk) retry(op func(primary string) (common.Err, error)) (common.Err, error) {
	deadline := time.Now().Add(c.Timeout)
	for {
		p := c.currentPrimary()
		if p == "" {
			c.refresh()
			p = c.currentPrimary()
		}
		if p != "" {
			e, err := op(p)
			if err == nil && final(e) {
				return e, nil
			}
		}
		if !time.Now().Before(deadline) {
			return "", ErrUnavailable
		}
		time.Sleep(c.RetryInterval)
		c.refresh()
	}
}

// Get reads a key. TODO(Partner 2): serve from the local cache when valid.
func (c *Clerk) Get(ns, key string) ([]byte, uint64, error) {
	return c.StrongGet(ns, key)
}

// StrongGet reads a key at the coordinator, skipping any cache.
func (c *Clerk) StrongGet(ns, key string) ([]byte, uint64, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	args := common.GetArgs{NS: ns, Key: key, ClientID: c.id, Seq: c.nextSeq()}
	var out common.GetReply
	e, err := c.retry(func(p string) (common.Err, error) {
		var reply common.GetReply
		if err := c.ep.Call(p, "Get", &args, &reply); err != nil {
			return "", err
		}
		out = reply
		return reply.Err, nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("get %s/%s: %w", ns, key, err)
	}
	if err := toError(e); err != nil {
		return nil, 0, err
	}
	return out.Value, out.Version, nil
}

// Put writes a key and returns its new version.
func (c *Clerk) Put(ns, key string, value []byte) (uint64, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	args := common.PutArgs{NS: ns, Key: key, Value: value, ClientID: c.id, Seq: c.nextSeq()}
	var out common.PutReply
	e, err := c.retry(func(p string) (common.Err, error) {
		var reply common.PutReply
		if err := c.ep.Call(p, "Put", &args, &reply); err != nil {
			return "", err
		}
		out = reply
		return reply.Err, nil
	})
	if err != nil {
		return 0, fmt.Errorf("put %s/%s: %w", ns, key, err)
	}
	if err := toError(e); err != nil {
		return 0, err
	}
	return out.Version, nil
}

// CAS sets key to value only if its version is expectedVersion (0 means the
// key must not exist). It returns whether it swapped and the key's version
// afterwards.
func (c *Clerk) CAS(ns, key string, expectedVersion uint64, value []byte) (bool, uint64, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	args := common.CASArgs{NS: ns, Key: key, ExpectedVersion: expectedVersion, Value: value, ClientID: c.id, Seq: c.nextSeq()}
	var out common.CASReply
	e, err := c.retry(func(p string) (common.Err, error) {
		var reply common.CASReply
		if err := c.ep.Call(p, "CAS", &args, &reply); err != nil {
			return "", err
		}
		out = reply
		return reply.Err, nil
	})
	if err != nil {
		return false, 0, fmt.Errorf("cas %s/%s: %w", ns, key, err)
	}
	if err := toError(e); err != nil {
		return false, 0, err
	}
	return out.Swapped, out.Version, nil
}

// Append adds value to the end of the list at key (creating the list if the
// key does not exist) and returns the item's 1-based index. A retried Append
// is applied once, so an item never appears twice.
func (c *Clerk) Append(ns, key string, value []byte) (uint64, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	args := common.AppendArgs{NS: ns, Key: key, Value: value, ClientID: c.id, Seq: c.nextSeq()}
	var out common.AppendReply
	e, err := c.retry(func(p string) (common.Err, error) {
		var reply common.AppendReply
		if err := c.ep.Call(p, "Append", &args, &reply); err != nil {
			return "", err
		}
		out = reply
		return reply.Err, nil
	})
	if err != nil {
		return 0, fmt.Errorf("append %s/%s: %w", ns, key, err)
	}
	if err := toError(e); err != nil {
		return 0, err
	}
	return out.Index, nil
}

// Scan returns every key in ns starting with prefix ("" for all), sorted by
// key. Like StrongGet it always asks the coordinator. List keys come back
// with IsList set and their items in Items.
func (c *Clerk) Scan(ns, prefix string) ([]common.KV, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	args := common.ScanArgs{NS: ns, Prefix: prefix, ClientID: c.id, Seq: c.nextSeq()}
	var out common.ScanReply
	_, err := c.retry(func(p string) (common.Err, error) {
		var reply common.ScanReply
		if err := c.ep.Call(p, "Scan", &args, &reply); err != nil {
			return "", err
		}
		out = reply
		return reply.Err, nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan %s/%s: %w", ns, prefix, err)
	}
	return out.KVs, nil
}
