package viewmgr

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"agentmem/common"
)

// Durability of the view manager (crash-recovery).
//
// Every new view is written to disk, and fsynced, before the view manager
// sets it as current, so no server or client can see a view that a restart
// would forget. A restarted view manager continues from the saved view. If
// it started over at view 1 instead, it could hand out view numbers that
// servers already used for a different configuration, which would defeat
// view-number fencing.
//
// Views change rarely and only the latest one matters, so the record is a
// single file replaced atomically: write a temp file, fsync, rename, fsync
// the directory. A crash leaves either the old view or the new one.

const viewFile = "view"

// Options configure the view manager's persistence.
type Options struct {
	// Dir holds the saved view. Empty keeps it in memory only.
	Dir string
}

func saveView(dir string, v common.View) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return err
	}
	tmp := filepath.Join(dir, viewFile+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, viewFile)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// loadView returns the saved view, or ok=false if there is none.
func loadView(dir string) (v common.View, ok bool, err error) {
	data, err := os.ReadFile(filepath.Join(dir, viewFile))
	if errors.Is(err, os.ErrNotExist) {
		return common.View{}, false, nil
	}
	if err != nil {
		return common.View{}, false, err
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&v); err != nil {
		return common.View{}, false, fmt.Errorf("view file: %w", err)
	}
	return v, true, nil
}
