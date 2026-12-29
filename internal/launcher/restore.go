package launcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/relaykeeper"
)

// RestoreOptions are the inputs of Restore.
type RestoreOptions struct {
	StateDir string
	Backup   string // a directory under backups/, as upgrade made it
	Log      io.Writer
	// Now is the clock of the restore record; nil is time.Now.
	Now func() time.Time
}

// RestoreReport is the outcome of a restore.
type RestoreReport struct {
	Version  string `json:"version"`  // the release that wrote the restored store: what up starts next
	Backup   string `json:"backup"`   // what was restored
	Replaced string `json:"replaced"` // where the store it replaced was moved; empty when there was none
	// KeeperFencesCleared is whether the relay keeper's accepted Lease epochs were cleared: there
	// was a keeper state file (HBEP-6, The relay keeper).
	KeeperFencesCleared bool `json:"keeper_fences_cleared,omitempty"`
	// EventLog says what became of the durable log's copy (HBEP-8, Backup and restore): restored when
	// it sits beside this backup, and otherwise the live log store was left alone, and why. Empty when
	// there is no copy.
	EventLog string `json:"event_log,omitempty"`
}

// Restore puts a backup's store and server token back in place of the current ones, with the host
// stopped, and records the backup's release as the store's writer. It is HBEP-11's way down: the
// only way to start an earlier release on a store a later one has written. Changes made after
// the backup are lost from the store, but the replaced store is moved aside, not deleted.
func Restore(o RestoreOptions) (*RestoreReport, error) {
	l, err := newLayout(o.StateDir)
	if err != nil {
		return nil, err
	}
	if o.Backup == "" {
		return nil, errors.New("no backup given")
	}
	src, err := filepath.Abs(o.Backup)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(l.dir); err != nil {
		return nil, fmt.Errorf("state directory %s: %w", l.dir, err)
	}
	unlock, err := l.lockState()
	if err != nil {
		return nil, err
	}
	defer unlock()
	// The relay keeper's lock first, when it ever ran here: a keeper that runs (one started by
	// hand) refuses the restore before anything changes, a stale launcher record included (the
	// review of PR 361). Held to the end, so none starts meanwhile.
	keeperState := relaykeeper.StatePath(l.dir)
	var releaseKeeper func()
	if _, err := os.Stat(keeperState); err == nil {
		if releaseKeeper, err = relaykeeper.LockState(l.dir); err != nil {
			return nil, fmt.Errorf("nothing was restored or cleared: %w (a host may be running here; stop it with hpcburst down)", err)
		}
		defer releaseKeeper()
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("the relay keeper's state file %s: %w", keeperState, err)
	}
	st, err := l.loadState()
	if err != nil {
		return nil, err
	}
	if st != nil {
		for _, rec := range st.Procs {
			switch v, d := identify(rec); v {
			case Ours:
				return nil, fmt.Errorf("a host is running in %s (%s pid %d); stop it first with hpcburst down", l.dir, rec.Name, rec.PID)
			case Unknown:
				return nil, fmt.Errorf("cannot tell whether the recorded %s still runs (%s); nothing was restored", rec.Name, d)
			}
		}
		if err := l.clearRecord(); err != nil {
			return nil, err
		}
	}
	info, err := readBackupInfo(src)
	if err != nil {
		return nil, err
	}
	// The stack id, checked before anything changes (stackid.go): an unreadable or malformed one refuses, and so does
	// a backup that recorded another stack's id. A backup that recorded none (taken before the marker) changes nothing.
	localID, err := l.readStackID()
	if err != nil {
		return nil, fmt.Errorf("nothing was restored: %w", err)
	}
	if info.StackID != "" && localID != "" && info.StackID != localID {
		return nil, fmt.Errorf("nothing was restored: the backup %s is of the stack %s, and %s is the stack %s; restore into an empty state directory instead",
			src, info.StackID, l.dir, localID)
	}

	// Move the current store aside rather than copy over it: a write-ahead log the later release
	// left next to state.db would otherwise be replayed onto the restored file.
	rep := &RestoreReport{Version: info.Version, Backup: src}
	// A restored store rolls the Providers' Leases back, so the relay keeper's accepted Lease
	// epochs are cleared, or it would refuse the real leaders' lower epochs (HBEP-6, The relay
	// keeper). Under the keeper's lock, taken before anything else changed.
	if releaseKeeper != nil {
		if err := relaykeeper.ClearLeaseEpochsHeld(keeperState); err != nil {
			return nil, fmt.Errorf("nothing of the store was restored: the relay keeper's accepted Lease epochs could not be cleared: %w", err)
		}
		rep.KeeperFencesCleared = true
		logf(o.Log, "cleared the relay keeper's accepted Lease epochs in %s", keeperState)
	}
	server := filepath.Dir(l.sqliteDir())
	if err := os.MkdirAll(server, 0o700); err != nil {
		return nil, err
	}
	aside := filepath.Join(server, "replaced-"+time.Now().UTC().Format("20060102T150405Z"))
	for _, p := range []string{l.sqliteDir(), l.tokenFile()} {
		if _, err := os.Lstat(p); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return nil, err
		}
		if rep.Replaced == "" {
			if err := os.Mkdir(aside, 0o700); err != nil {
				return nil, err
			}
			rep.Replaced = aside
		}
		if err := os.Rename(p, filepath.Join(aside, filepath.Base(p))); err != nil {
			return nil, fmt.Errorf("move the current %s aside: %w", p, err)
		}
	}
	if err := os.Mkdir(l.sqliteDir(), 0o700); err != nil {
		return nil, err
	}
	for _, f := range info.Files {
		if err := copyFileSync(filepath.Join(src, f), filepath.Join(server, f)); err != nil {
			return nil, fmt.Errorf("restore %s: %w", f, err)
		}
	}
	for _, d := range []string{l.sqliteDir(), server} {
		if err := syncDir(d); err != nil {
			return nil, err
		}
	}
	if err := l.saveStoreVersion(info.Version, "restore"); err != nil {
		return nil, err
	}
	// The store is restored: record when, before anything else can fail, so can-submit knows that jobs submitted
	// before now may be orphans of Providers the restore dropped (HBEP-11, Can anything still submit).
	now := time.Now
	if o.Now != nil {
		now = o.Now
	}
	// A recovery into a state directory without a stack id keeps the backup's, written before the record says so, so
	// the record never claims an id the state directory lacks; a failed write is recorded as none.
	recorded := info.StackID != ""
	var idErr error
	if recorded && localID == "" {
		if idErr = l.writeStackID(info.StackID); idErr != nil {
			recorded = false
		}
	}
	if err := writeRestoreRecord(l.dir, RestoreRecord{RestoredAt: now().UTC(), Backup: src, StackIDRecorded: recorded}); err != nil {
		return rep, fmt.Errorf("the API store is restored, but the restore record was not written, so hpcburst can-submit cannot know of the restore: %w", err)
	}
	if idErr != nil {
		return rep, fmt.Errorf("the API store is restored, but the backup's stack id was not written (the restore record says none was recorded): %w", idErr)
	}
	logf(o.Log, "restored the store of k3s %s from %s", info.Version, src)
	if rep.Replaced != "" {
		logf(o.Log, "the store it replaced is in %s", rep.Replaced)
	}
	// The log's copy goes back only with the backup it sits beside (R5), after the API store, which
	// is restored by now: a failure here names what is left to do.
	if rep.EventLog, err = restoreEventLog(l, src, aside); err != nil {
		return rep, fmt.Errorf("the API store is restored, but the event log's copy was not: %w", err)
	}
	if rep.EventLog != "" {
		logf(o.Log, "%s", rep.EventLog)
	}
	return rep, nil
}

// readBackupInfo reads and checks backup.json: a known release, and the store and token present.
func readBackupInfo(dir string) (backupInfo, error) {
	var info backupInfo
	b, err := os.ReadFile(filepath.Join(dir, backupInfoFile))
	if err != nil {
		return info, fmt.Errorf("%s is not a backup made by hpcburst upgrade: %w", dir, err)
	}
	if err := json.Unmarshal(b, &info); err != nil {
		return info, fmt.Errorf("%s: %w", filepath.Join(dir, backupInfoFile), err)
	}
	if info.StackID != "" && !v1alpha1.ValidStackID(info.StackID) {
		return info, fmt.Errorf("%s: its stack_id %q is not 12 lowercase hex characters", filepath.Join(dir, backupInfoFile), info.StackID)
	}
	if _, err := ParseVersion(info.Version); err != nil {
		return info, fmt.Errorf("%s: %w", filepath.Join(dir, backupInfoFile), err)
	}
	have := map[string]bool{}
	for _, f := range info.Files {
		if !filepath.IsLocal(f) || (f != "token" && filepath.Dir(f) != "db") {
			return info, fmt.Errorf("%s lists %q, which is not a store file", filepath.Join(dir, backupInfoFile), f)
		}
		if fi, err := os.Stat(filepath.Join(dir, f)); err != nil || !fi.Mode().IsRegular() {
			return info, fmt.Errorf("the backup %s lacks %s: %v", dir, f, err)
		}
		have[f] = true
	}
	if !have["db/state.db"] || !have["token"] {
		return info, fmt.Errorf("the backup %s must hold db/state.db and token, and holds %v", dir, info.Files)
	}
	return info, nil
}
