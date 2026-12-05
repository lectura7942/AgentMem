// Package client is the library agents link against to use AgentMem.
//
// Get is served from a local cache when the key is cached. The coordinator
// records which clients cache which keys and calls Invalidate on them before
// it acknowledges a write to the key. Writes, CAS, Append, Scan and StrongGet
// always go to the coordinator.
//
// A Clerk is also a network node: register it under its ID so the
// coordinator can call Invalidate.
//
// A Clerk runs one operation at a time. Use one Clerk per agent or goroutine for parallelism.
package client

import (
	"errors"
	"fmt"
	"sort"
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

	// mu guards everything below. Invalidate takes only mu, never opMu: the
	// coordinator may invalidate this client while one of its own writes is
	// waiting for that same invalidation round.
	mu      sync.Mutex
	seq     uint64
	primary string // last known coordinator

	cache map[cacheKey]cached
	// minVersion is the newest version each key was invalidated to. A Get
	// reply older than that arrived after the invalidation and is stale, so
	// it is returned but not cached.
	minVersion map[cacheKey]uint64
	hits       uint64
	misses     uint64
	// The cache is served only before leaseUntil, which is CacheLease after
	// the send time of the latest KeepAlive or cached Get answered OK.
	leaseUntil time.Time
	// (cacheView, cacheEpoch) is the newest coordinator view and disconnect
	// epoch seen. When a reply shows a newer pair, the cache may hold values
	// that missed an invalidation, so it is cleared.
	cacheView  uint64
	cacheEpoch uint64

	keepAliveOnce sync.Once
	closeOnce     sync.Once
	stop          chan struct{}

	// Timeout bounds one operation, including all retries.
	Timeout time.Duration
	// RetryInterval is the pause between attempts.
	RetryInterval time.Duration
	// CacheLease and KeepAliveInterval: see common.Timing. Set them before
	// the first Get.
	CacheLease        time.Duration
	KeepAliveInterval time.Duration
}

// New returns a clerk with the given unique client ID that finds the
// coordinator through the view manager vm.
func New(ep transport.Endpoint, vm, id string) *Clerk {
	t := common.DefaultTiming()
	return &Clerk{
		ep: ep, vm: vm, id: id,
		cache:      make(map[cacheKey]cached),
		minVersion: make(map[cacheKey]uint64),
		stop:       make(chan struct{}),
		Timeout:    5 * time.Second, RetryInterval: 10 * time.Millisecond,
		CacheLease: t.CacheLease, KeepAliveInterval: t.KeepAliveInterval,
	}
}

// Close stops the clerk's keep-alive loop. The clerk still works afterwards,
// but its cache expires within CacheLease and isn't renewed.
func (c *Clerk) Close() {
	c.closeOnce.Do(func() { close(c.stop) })
}

type cacheKey struct{ ns, key string }

type cached struct {
	value   []byte
	version uint64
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

// Get reads a key from the local cache, or on a miss from the coordinator,
// which then records this client as caching the key.
func (c *Clerk) Get(ns, key string) ([]byte, uint64, error) {
	k := cacheKey{ns, key}
	c.mu.Lock()
	if !time.Now().Before(c.leaseUntil) {
		// Lease expired: nothing cached can be trusted any more.
		clear(c.cache)
	}
	if e, ok := c.cache[k]; ok {
		c.hits++
		c.mu.Unlock()
		return append([]byte(nil), e.value...), e.version, nil
	}
	c.misses++
	c.mu.Unlock()
	c.keepAliveOnce.Do(func() { go c.keepAliveLoop() })

	r, sent, err := c.get(ns, key, true)
	if err != nil {
		return nil, 0, err
	}
	c.mu.Lock()
	// A reply older than (cacheView, cacheEpoch), or older than an
	// invalidation already received, is returned but not cached.
	if c.observeLocked(r.View, r.Epoch) {
		c.renewLeaseLocked(sent)
		if r.Version >= c.minVersion[k] {
			c.cache[k] = cached{value: append([]byte(nil), r.Value...), version: r.Version}
		}
	}
	c.mu.Unlock()
	return r.Value, r.Version, nil
}

// observeLocked compares a coordinator reply's (view, epoch) with the
// cache's. A newer pair clears the cache and is adopted. It returns false if
// the reply is older, so nothing in it may be cached or renew the lease.
func (c *Clerk) observeLocked(view, epoch uint64) bool {
	switch {
	case view > c.cacheView || (view == c.cacheView && epoch > c.cacheEpoch):
		clear(c.cache)
		c.cacheView, c.cacheEpoch = view, epoch
		return true
	case view == c.cacheView && epoch == c.cacheEpoch:
		return true
	default:
		return false
	}
}

// renewLeaseLocked extends the lease from the send time of a request the
// coordinator answered OK. Using the send time, not the receive time, keeps
// the lease safe when the reply is delayed.
//
// If the lease already ran out, the cache is cleared first: once the lease
// is gone, nothing cached may be trusted again, even if a renewal arrives
// before the next Get would have cleared it. The disconnect epoch can't
// always flag those entries: a coordinator restarted from disk into the
// same view starts its epochs from zero.
func (c *Clerk) renewLeaseLocked(sent time.Time) {
	if !time.Now().Before(c.leaseUntil) {
		clear(c.cache)
	}
	if until := sent.Add(c.CacheLease); until.After(c.leaseUntil) {
		c.leaseUntil = until
	}
}

// keepAliveLoop renews the cache lease every KeepAliveInterval until Close.
// It starts on the first cached Get.
func (c *Clerk) keepAliveLoop() {
	tick := time.NewTicker(c.KeepAliveInterval)
	defer tick.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-tick.C:
		}
		c.keepAlive()
	}
}

func (c *Clerk) keepAlive() {
	p := c.currentPrimary()
	if p == "" {
		c.refresh()
		if p = c.currentPrimary(); p == "" {
			return
		}
	}
	sent := time.Now()
	var reply common.KeepAliveReply
	if err := c.ep.Call(p, "KeepAlive", &common.KeepAliveArgs{ClientID: c.id}, &reply); err != nil {
		return // no renewal; the lease runs out if this keeps failing
	}
	switch reply.Err {
	case common.OK:
		c.mu.Lock()
		if c.observeLocked(reply.View, reply.Epoch) {
			c.renewLeaseLocked(sent)
		}
		c.mu.Unlock()
	case common.ErrWrongServer:
		c.refresh()
	}
}

// StrongGet reads a key at the coordinator, skipping any cache.
func (c *Clerk) StrongGet(ns, key string) ([]byte, uint64, error) {
	r, _, err := c.get(ns, key, false)
	if err != nil {
		return nil, 0, err
	}
	return r.Value, r.Version, nil
}

// Invalidate is called by the coordinator before it acknowledges a write to
// a key this client caches.
func (c *Clerk) Invalidate(args *common.InvalidateArgs, reply *common.InvalidateReply) error {
	c.dropCached(args.NS, args.Key, args.Version)
	return nil
}

// dropCached removes a key from the cache and refuses to cache any version
// of it older than version from now on.
func (c *Clerk) dropCached(ns, key string, version uint64) {
	k := cacheKey{ns, key}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.cache, k)
	if version > c.minVersion[k] {
		c.minVersion[k] = version
	}
}

// CacheStats returns how many Gets were served from the cache and how many
// went to the coordinator.
func (c *Clerk) CacheStats() (hits, misses uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses
}

// CachedEntry is one key held in a clerk's cache (see CacheContents).
type CachedEntry struct {
	NS, Key string
	Value   []byte
	Version uint64
}

// CacheContents returns the entries a cached Get would serve right now,
// sorted by key. Once the lease has expired nothing is served, so it returns
// none. For tests and the demo.
func (c *Clerk) CacheContents() []CachedEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !time.Now().Before(c.leaseUntil) {
		return nil
	}
	out := make([]CachedEntry, 0, len(c.cache))
	for k, e := range c.cache {
		out = append(out, CachedEntry{NS: k.ns, Key: k.key, Value: append([]byte(nil), e.value...), Version: e.version})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NS < out[j].NS || (out[i].NS == out[j].NS && out[i].Key < out[j].Key)
	})
	return out
}

// get reads a key at the coordinator. cache asks it to record this client
// as caching the key. It returns the reply and when the answered attempt was
// sent.
func (c *Clerk) get(ns, key string, cache bool) (common.GetReply, time.Time, error) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	args := common.GetArgs{NS: ns, Key: key, ClientID: c.id, Seq: c.nextSeq(), Cache: cache}
	var out common.GetReply
	var sent time.Time
	e, err := c.retry(func(p string) (common.Err, error) {
		var reply common.GetReply
		start := time.Now()
		if err := c.ep.Call(p, "Get", &args, &reply); err != nil {
			return "", err
		}
		out, sent = reply, start
		return reply.Err, nil
	})
	if err != nil {
		return common.GetReply{}, time.Time{}, fmt.Errorf("get %s/%s: %w", ns, key, err)
	}
	if err := toError(e); err != nil {
		return common.GetReply{}, time.Time{}, err
	}
	return out, sent, nil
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
	c.dropCached(ns, key, out.Version)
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
	// Swapped or not, the key is now at out.Version; an older copy is stale.
	c.dropCached(ns, key, out.Version)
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
