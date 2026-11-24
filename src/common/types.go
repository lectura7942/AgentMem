// Package common holds the types shared by the coordinator, backups, view
// manager and client library: views, log entries, RPC messages and timing.
package common

import (
	"fmt"
	"time"
)

// Err is the application-level result of an RPC. Transport failures are
// reported separately as a Go error from transport.Endpoint.Call.
type Err string

const (
	OK Err = "OK"
	// ErrNoKey: the key does not exist.
	ErrNoKey Err = "ErrNoKey"
	// ErrWrongServer: the receiver is not the coordinator of the current view.
	ErrWrongServer Err = "ErrWrongServer"
	// ErrNotReady: the receiver is the coordinator but cannot answer yet
	// (activation in progress, post-promotion wait, or read lease expired).
	ErrNotReady Err = "ErrNotReady"
	// ErrTimeout: the write was not committed in time; its outcome is unknown.
	ErrTimeout Err = "ErrTimeout"
	// ErrStaleView: the sender's view number is older than the receiver's.
	ErrStaleView Err = "ErrStaleView"
	// ErrLogMismatch: the backup is missing entries before PrevIndex.
	ErrLogMismatch Err = "ErrLogMismatch"
	// ErrOldRequest: a delayed copy of a write older than the client's
	// latest one. It is not applied; the client no longer waits for it.
	ErrOldRequest Err = "ErrOldRequest"
	// ErrWrongType: the operation needs a plain value but the key is a list
	// (Get, Put, CAS), or needs a list but the key is a plain value (Append).
	ErrWrongType Err = "ErrWrongType"
)

// View is one configuration chosen by the view manager. View numbers only
// grow; every server-to-server message carries one, which fences off servers
// from older views.
//
// Joining lists new or restarted servers that the coordinator is bringing up
// to date. A joining server holds no guarantees: it is never promoted, and
// the view manager moves it into Backups only after the coordinator of the
// current view reports it caught up (PingArgs.CaughtUp).
type View struct {
	Num     uint64
	Primary string
	Backups []string
	Joining []string
}

func (v View) Clone() View {
	v.Backups = append([]string(nil), v.Backups...)
	v.Joining = append([]string(nil), v.Joining...)
	return v
}

func (v View) IsBackup(name string) bool {
	for _, b := range v.Backups {
		if b == name {
			return true
		}
	}
	return false
}

func (v View) IsJoining(name string) bool {
	for _, j := range v.Joining {
		if j == name {
			return true
		}
	}
	return false
}

// Has reports whether name is in the view in any role.
func (v View) Has(name string) bool {
	return v.Primary == name || v.IsBackup(name) || v.IsJoining(name)
}

// Members returns the coordinator followed by the backups.
func (v View) Members() []string {
	if v.Primary == "" {
		return nil
	}
	return append([]string{v.Primary}, v.Backups...)
}

// OpKind names the kind of a log entry. The coordinator resolves CAS before
// logging, so a successful Put or CAS is logged as a plain OpSet.
type OpKind uint8

const (
	// OpSet sets a plain key to Value.
	OpSet OpKind = iota + 1
	// OpAppend adds Value as the next item of a list key. Only Append writes
	// a list key, so its Version is also the item's 1-based index.
	OpAppend
)

// Entry is one write in the replicated log. Entries are deterministic: a
// replica applies them without re-evaluating any condition.
type Entry struct {
	Index    uint64 // position in the log, starting at 1
	View     uint64 // view in which the coordinator created the entry
	Kind     OpKind
	NS       string
	Key      string
	Value    []byte
	Version  uint64 // the key's version after this entry
	ClientID string
	Seq      uint64
}

// SameAs reports whether e and o are the same log entry.
func (e Entry) SameAs(o Entry) bool {
	return e.Index == o.Index && e.View == o.View
}

// ---- Client -> coordinator ----

// GetArgs: Cache is set by a cached Get. The coordinator then records the
// client as caching the key and invalidates it before acknowledging the next
// write to the key. StrongGet leaves it false.
type GetArgs struct {
	NS, Key  string
	ClientID string
	Seq      uint64
	Cache    bool
}

// GetReply: Epoch is the client's disconnect epoch at the coordinator (see
// KeepAliveReply).
type GetReply struct {
	Err     Err
	Value   []byte
	Version uint64
	View    uint64
	Epoch   uint64
}

// KeepAliveArgs renews a client's cache lease. The coordinator answers OK
// only while it may serve reads (ready, and its own read lease is valid).
type KeepAliveArgs struct {
	ClientID string
}

// KeepAliveReply: Epoch counts how many invalidations the client has missed
// at this coordinator. A client that sees (View, Epoch) go up clears its whole
// cache, since an entry in it may have missed an invalidation. Every reply
// carries the epoch, so losing one doesn't lose the signal.
type KeepAliveReply struct {
	Err   Err
	View  uint64
	Epoch uint64
}

type PutArgs struct {
	NS, Key  string
	Value    []byte
	ClientID string
	Seq      uint64
}

type PutReply struct {
	Err     Err
	Version uint64
	View    uint64
}

// CASArgs: ExpectedVersion 0 means "only if the key does not exist yet".
type CASArgs struct {
	NS, Key         string
	ExpectedVersion uint64
	Value           []byte
	ClientID        string
	Seq             uint64
}

// CASReply: when Swapped, Version is the new version; otherwise it is the
// key's current version.
type CASReply struct {
	Err     Err
	Swapped bool
	Version uint64
	View    uint64
}

// AppendArgs adds Value to the list at (NS, Key), creating it if needed.
type AppendArgs struct {
	NS, Key  string
	Value    []byte
	ClientID string
	Seq      uint64
}

// AppendReply: Index is the new item's 1-based position, which is also the
// list's version.
type AppendReply struct {
	Err   Err
	Index uint64
	View  uint64
}

// ScanArgs asks for every key in NS that starts with Prefix ("" for all).
type ScanArgs struct {
	NS, Prefix string
	ClientID   string
	Seq        uint64
}

type ScanReply struct {
	Err  Err
	KVs  []KV // sorted by key
	View uint64
}

// KV is one key returned by Scan. A plain key has Value; a list key has
// IsList set and its items, in append order, in Items.
type KV struct {
	Key     string
	Value   []byte
	IsList  bool
	Items   [][]byte
	Version uint64
}

// ---- Coordinator -> client ----

// InvalidateArgs tells a client that (NS, Key) changed to Version, so it must
// drop its cached copy and must not cache any older version it receives late.
type InvalidateArgs struct {
	NS, Key string
	Version uint64
}

type InvalidateReply struct{}

// ---- Coordinator -> backup ----

// ReplicateArgs carries log entries (possibly none, as a heartbeat) from the
// coordinator to one backup. Entries start at PrevIndex+1.
type ReplicateArgs struct {
	View        uint64
	Primary     string
	PrevIndex   uint64
	Entries     []Entry
	CommitIndex uint64
}

type ReplicateReply struct {
	Err        Err
	View       uint64
	MatchIndex uint64 // backup's log matches the coordinator's up to here
	LastIndex  uint64 // backup's last log index
}

// FetchLogArgs is sent by a newly promoted coordinator to each backup. It
// moves the backup into the new view (fencing the old coordinator) and
// returns any log suffix the new coordinator lacks.
type FetchLogArgs struct {
	View      uint64
	Primary   string
	FromIndex uint64
}

type FetchLogReply struct {
	Err         Err
	View        uint64
	Entries     []Entry
	LastIndex   uint64
	CommitIndex uint64
}

// Snapshot is a server's applied state at log index Index: every key
// (plain values and lists) and the duplicate table. Applying entries
// Index+1, Index+2, ... to it gives the same state as applying the whole log.
// It is used for state transfer to a joining server that is far behind, and
// is meant to double as the on-disk checkpoint format.
// KVs are sorted by (NS, Key) and Dups by ClientID, so equal states encode
// identically.
type Snapshot struct {
	Index uint64
	KVs   []SnapshotKV
	Dups  []SnapshotDup
}

// SnapshotKV is one key. A list key has IsList set and its items in Items.
type SnapshotKV struct {
	NS, Key string
	Value   []byte
	IsList  bool
	Items   [][]byte
	Version uint64
}

// SnapshotDup is one client's latest logged write (duplicate table row).
type SnapshotDup struct {
	ClientID string
	Seq      uint64
	Index    uint64 // log index of the write
	Version  uint64 // the reply it got
}

// InstallSnapshotArgs replaces a far-behind joining server's state with the
// coordinator's snapshot; replication then continues from Snapshot.Index+1.
type InstallSnapshotArgs struct {
	View     uint64
	Primary  string
	Snapshot Snapshot
}

type InstallSnapshotReply struct {
	Err        Err
	View       uint64
	MatchIndex uint64 // the receiver now holds the log up to here
	LastIndex  uint64
}

// ---- Server/client -> view manager ----

type PingArgs struct {
	Server    string
	ViewNum   uint64 // latest view the server knows
	LastIndex uint64
	// CaughtUp, sent by the coordinator of view ViewNum: joining servers
	// that hold every committed entry and that the coordinator now waits for
	// before committing, so they may become backups.
	CaughtUp []string
}

type PingReply struct {
	View View
}

type GetViewArgs struct {
	Client string // gob needs at least one exported field
}

type GetViewReply struct {
	View View
}

// Timing collects every timeout in the system. The safety argument needs
// PromotionWait > LeaseTimeout + CacheLease (plus a margin for clock drift):
// the old coordinator renews client cache leases until its own read lease
// runs out, and a client then serves its cache for up to one more CacheLease.
// Check reports whether a Timing satisfies this.
type Timing struct {
	// PingInterval: how often servers ping the view manager and the view
	// manager checks for dead servers.
	PingInterval time.Duration
	// DeadTimeout: the view manager declares a server dead after this long
	// without a ping.
	DeadTimeout time.Duration
	// ReplicateInterval: idle heartbeat period from coordinator to backups.
	ReplicateInterval time.Duration
	// LeaseTimeout: the coordinator answers reads only while every backup
	// confirmed its view within this window.
	LeaseTimeout time.Duration
	// PromotionWait: a newly promoted coordinator answers nothing for this
	// long, so the old coordinator's read lease and every client cache lease
	// it renewed have expired first.
	PromotionWait time.Duration
	// WriteTimeout: how long the coordinator waits for a write to commit
	// before telling the client to retry.
	WriteTimeout time.Duration
	// InvalidateTimeout: how long the coordinator keeps trying to invalidate
	// a client's cached copy before marking the client disconnected and
	// acknowledging the write anyway.
	InvalidateTimeout time.Duration
	// CacheLease: a client serves its cache only until CacheLease after it
	// sent the latest request the coordinator answered OK (a KeepAlive or a
	// cached Get). This bounds staleness for a partitioned or disconnected
	// client (property 5).
	CacheLease time.Duration
	// KeepAliveInterval: how often a client with a cache renews its lease.
	KeepAliveInterval time.Duration
}

func DefaultTiming() Timing {
	return Timing{
		PingInterval:      10 * time.Millisecond,
		DeadTimeout:       100 * time.Millisecond,
		ReplicateInterval: 10 * time.Millisecond,
		LeaseTimeout:      100 * time.Millisecond,
		PromotionWait:     250 * time.Millisecond, // LeaseTimeout + CacheLease + 50 ms drift margin
		WriteTimeout:      500 * time.Millisecond,
		InvalidateTimeout: 100 * time.Millisecond,
		CacheLease:        100 * time.Millisecond,
		KeepAliveInterval: 20 * time.Millisecond,
	}
}

// Check reports an error if t breaks a timing assumption the safety
// argument relies on (see Timing).
func (t Timing) Check() error {
	if t.PromotionWait <= t.LeaseTimeout+t.CacheLease {
		return fmt.Errorf("timing: PromotionWait %v must exceed LeaseTimeout %v + CacheLease %v",
			t.PromotionWait, t.LeaseTimeout, t.CacheLease)
	}
	return nil
}
