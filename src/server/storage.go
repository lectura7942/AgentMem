package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"agentmem/common"
)

// Write-ahead log (durability, property 1).
//
// Every log entry is written to the WAL, and fsynced, before anyone counts it
// as stored: a backup before it acknowledges a Replicate, and the coordinator
// before the entry can commit. A restarted server replays the WAL to rebuild
// its log, then applies it up to the last commit record.
//
// The WAL is a sequence of records, each framed as
//
//	length uint32 | crc32(payload) uint32 | payload
//
// so a record torn by a crash mid-write is detected on replay and cut off.
// Payloads start with a record kind:
//
//   - walEntry: one log entry.
//   - walTruncate: the log now ends at Index. A backup writes this when it
//     drops conflicting uncommitted entries.
//   - walCommit: entries up to Index are committed. Not fsynced: it is only
//     a lower bound, and a lost one is learned again from the coordinator.

const walFile = "wal"

type walKind byte

const (
	walEntry walKind = iota + 1
	walTruncate
	walCommit
)

// maxRecord bounds a record's length on replay; anything larger is treated
// as a torn or garbage tail. Values are at most 1 MB (proposal), so this is
// generous.
const maxRecord = 64 << 20

type wal struct {
	f   *os.File
	buf []byte // records added since the last flush
}

// recoveredLog is what replaying a WAL yields.
//
// base is the index of the snapshot the WAL continues from (0 if none; see
// snapshot.go). Records for entries at or below base are already covered by
// the snapshot and are skipped.
type recoveredLog struct {
	base    uint64
	entries []common.Entry // entries[i].Index == base+i+1
	commit  uint64         // highest commit record, at most base+len(entries)
}

func (rec *recoveredLog) last() uint64 { return rec.base + uint64(len(rec.entries)) }

// openWAL replays dir's WAL (creating dir and the file if needed), cuts off
// a torn tail, and returns the WAL opened for appending.
func openWAL(dir string) (*wal, recoveredLog, error) { return openWALFrom(dir, 0) }

// openWALFrom is openWAL for a WAL that continues a snapshot at index base.
func openWALFrom(dir string, base uint64) (*wal, recoveredLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, recoveredLog{}, err
	}
	f, err := os.OpenFile(filepath.Join(dir, walFile), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, recoveredLog{}, err
	}
	rec, good, err := replayWALFrom(f, base)
	if err == nil {
		// Drop a torn tail so later records follow the last good one.
		err = f.Truncate(good)
	}
	if err == nil {
		_, err = f.Seek(good, io.SeekStart)
	}
	if err != nil {
		f.Close()
		return nil, recoveredLog{}, fmt.Errorf("wal %s: %w", dir, err)
	}
	return &wal{f: f}, rec, nil
}

// replayWAL reads every complete record and returns the rebuilt log and the
// offset just past the last good record.
func replayWAL(r io.ReaderAt) (recoveredLog, int64, error) { return replayWALFrom(r, 0) }

func replayWALFrom(r io.ReaderAt, base uint64) (recoveredLog, int64, error) {
	rec := recoveredLog{base: base}
	var off int64
	hdr := make([]byte, 8)
	for {
		if _, err := r.ReadAt(hdr, off); err != nil {
			break // end of file, or a torn header
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n == 0 || n > maxRecord {
			break
		}
		payload := make([]byte, n)
		if _, err := r.ReadAt(payload, off+8); err != nil {
			break // torn payload
		}
		if crc32.ChecksumIEEE(payload) != sum {
			break
		}
		if err := rec.apply(payload); err != nil {
			return recoveredLog{}, 0, fmt.Errorf("record at offset %d: %w", off, err)
		}
		off += 8 + int64(n)
	}
	rec.commit = min(max(rec.commit, base), rec.last())
	return rec, off, nil
}

func (rec *recoveredLog) apply(p []byte) error {
	d := decoder{b: p[1:]}
	switch walKind(p[0]) {
	case walEntry:
		e := d.entry()
		if d.err != nil {
			return d.err
		}
		if e.Index <= rec.base {
			return nil // covered by the snapshot
		}
		last := rec.last()
		if e.Index > last+1 {
			return fmt.Errorf("entry %d after log end %d", e.Index, last)
		}
		rec.entries = append(rec.entries[:e.Index-rec.base-1], e)
	case walTruncate:
		last := d.uvarint()
		if d.err != nil {
			return d.err
		}
		if last < rec.last() {
			rec.entries = rec.entries[:max(last, rec.base)-rec.base]
		}
	case walCommit:
		idx := d.uvarint()
		if d.err != nil {
			return d.err
		}
		rec.commit = max(rec.commit, idx)
	default:
		return fmt.Errorf("unknown record kind %d", p[0])
	}
	return nil
}

func (w *wal) addEntry(e common.Entry) {
	p := []byte{byte(walEntry)}
	p = binary.AppendUvarint(p, e.Index)
	p = binary.AppendUvarint(p, e.View)
	p = append(p, byte(e.Kind))
	p = appendBytes(p, []byte(e.NS))
	p = appendBytes(p, []byte(e.Key))
	p = appendBytes(p, e.Value)
	p = binary.AppendUvarint(p, e.Version)
	p = appendBytes(p, []byte(e.ClientID))
	p = binary.AppendUvarint(p, e.Seq)
	w.frame(p)
}

func (w *wal) addTruncate(last uint64) {
	w.frame(binary.AppendUvarint([]byte{byte(walTruncate)}, last))
}

func (w *wal) addCommit(idx uint64) {
	w.frame(binary.AppendUvarint([]byte{byte(walCommit)}, idx))
}

func (w *wal) frame(p []byte) {
	w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(p)))
	w.buf = binary.LittleEndian.AppendUint32(w.buf, crc32.ChecksumIEEE(p))
	w.buf = append(w.buf, p...)
}

// flush writes the buffered records, then fsyncs if sync is set.
func (w *wal) flush(sync bool) error {
	if len(w.buf) > 0 {
		if _, err := w.f.Write(w.buf); err != nil {
			return err
		}
		w.buf = w.buf[:0]
	}
	if sync {
		return w.f.Sync()
	}
	return nil
}

func (w *wal) close() error { return w.f.Close() }

// rewrite replaces the WAL in dir with one holding only entries, followed
// by a commit record for commit, and keeps w open for appending to the new
// file. A checkpoint uses it to drop the entries its snapshot covers while
// keeping the ones after it, which may be uncommitted entries this server
// has already told a coordinator it stores.
//
// The new WAL is written to a temporary file and renamed over the old one,
// so a crash leaves either the old WAL or the new one, never a mix.
func (w *wal) rewrite(dir string, entries []common.Entry, commit uint64, sync bool) error {
	var nw wal
	for _, e := range entries {
		nw.addEntry(e)
	}
	nw.addCommit(commit)
	if err := replaceFile(dir, walFile, nw.buf, sync); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, walFile), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.f.Close() // the old file, now unlinked
	w.f, w.buf = f, w.buf[:0]
	return nil
}

// replaceFile writes data to dir/name.tmp, fsyncs it if sync is set, renames
// it over dir/name, and then fsyncs dir so the rename itself survives a crash.
func replaceFile(dir, name string, data []byte, sync bool) error {
	tmp := filepath.Join(dir, name+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil && sync {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return err
	}
	if !sync {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func appendBytes(p, b []byte) []byte {
	p = binary.AppendUvarint(p, uint64(len(b)))
	return append(p, b...)
}

var errShortRecord = errors.New("short record")

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errShortRecord
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) byte() byte {
	if d.err != nil || len(d.b) == 0 {
		d.err = errShortRecord
		return 0
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)) {
		d.err = errShortRecord
		return nil
	}
	if n == 0 {
		return nil
	}
	out := append([]byte(nil), d.b[:n]...)
	d.b = d.b[n:]
	return out
}

func (d *decoder) entry() common.Entry {
	var e common.Entry
	e.Index = d.uvarint()
	e.View = d.uvarint()
	e.Kind = common.OpKind(d.byte())
	e.NS = string(d.bytes())
	e.Key = string(d.bytes())
	e.Value = d.bytes()
	e.Version = d.uvarint()
	e.ClientID = string(d.bytes())
	e.Seq = d.uvarint()
	return e
}
