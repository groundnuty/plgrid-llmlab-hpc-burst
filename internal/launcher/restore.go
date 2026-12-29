package launcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	// AgentBuilds says what became of the agent builds (HBEP-11, amended 2026-12-29, a build-only upgrade): put back
	// from the backup, the ones they replaced moved aside; or, from a backup taken before upgrade backed them up, left
	// as they are, with a warning.
	AgentBuilds string `json:"agent_builds,omitempty"`
}

// noAgentBuildsInBackupWarning is restore's warning for a backup without the agent builds.
const noAgentBuildsInBackupWarning = "warning: the backup holds no agent builds (an upgrade before they were backed up took it), so the agent builds in %s were left as they are: if they are newer than the restored build's, put its builds back (hack/build-agents.sh, hack/fetch-frp.sh --agent-builds) before the first submission"

// Restore puts a backup's store and server token back in place of the current ones, with the host
// stopped, and records the backup's release as the store's writer, then puts back the agent builds
// the backup holds. It is HBEP-11's way down: the only way to start an earlier release on a store a
// later one has written, or an earlier build of the framework. Changes made after the backup are
// lost from the store, but the replaced store and agent builds are moved aside, not deleted.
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
	if err := writeRestoreRecord(l.dir, RestoreRecord{RestoredAt: now().UTC(), Backup: src}); err != nil {
		return rep, fmt.Errorf("the API store is restored, but the restore record was not written, so hpcburst can-submit cannot know of the restore: %w", err)
	}
	logf(o.Log, "restored the store of k3s %s from %s", info.Version, src)
	if rep.Replaced != "" {
		logf(o.Log, "the store it replaced is in %s", rep.Replaced)
	}
	// The agent builds go back with the store, as the backup holds them, so that the restored controllers do not
	// stage the newer builds of a later build-only upgrade. After the store, which is restored by now: a failure
	// here names what is left to do, and the event log's copy below is still restored.
	var buildsErr error
	if info.AgentBuilds == nil {
		rep.AgentBuilds = fmt.Sprintf(noAgentBuildsInBackupWarning, l.agentBuildsDir())
	} else if rep.AgentBuilds, buildsErr = restoreAgentBuilds(l, src, info.AgentBuilds.Files, aside); buildsErr != nil {
		buildsErr = fmt.Errorf("the API store is restored, but the agent builds were not: %w", buildsErr)
	}
	if rep.AgentBuilds != "" {
		logf(o.Log, "%s", rep.AgentBuilds)
	}
	// The copy of the agent builds that ran (ranbuilds.go) follows: the backup's agent builds ran with the restored
	// store, so they become the copy, refreshed from the agent-builds directory they were just put in; with none in
	// the backup, or none put back, the copy is removed, so that the next upgrade copies the live builds, with its
	// warning, rather than trust a copy of the rolled-back build's agents.
	if what, err := restoreRanBuilds(l, info.AgentBuilds != nil && buildsErr == nil); err != nil {
		buildsErr = errors.Join(buildsErr, fmt.Errorf("the API store is restored, but the copy of the agent builds that ran, %s, was not set to the restored builds (remove it by hand): %w", l.ranBuildsDir(), err))
	} else if what != "" {
		if rep.AgentBuilds != "" {
			what = rep.AgentBuilds + "; " + what
		}
		rep.AgentBuilds = what
		logf(o.Log, "%s", what)
	}
	// The log's copy goes back only with the backup it sits beside (R5), after the API store, which
	// is restored by now: a failure here names what is left to do.
	if rep.EventLog, err = restoreEventLog(l, src, aside); err != nil {
		return rep, errors.Join(fmt.Errorf("the API store is restored, but the event log's copy was not: %w", err), buildsErr)
	}
	if rep.EventLog != "" {
		logf(o.Log, "%s", rep.EventLog)
	}
	return rep, buildsErr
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
	if info.AgentBuilds != nil {
		for _, f := range info.AgentBuilds.Files {
			if f == "" || filepath.Base(f) != f || !filepath.IsLocal(f) || strings.HasPrefix(f, ".") {
				return info, fmt.Errorf("%s lists the agent build %q, which is not a file name", filepath.Join(dir, backupInfoFile), f)
			}
			if fi, err := os.Stat(filepath.Join(dir, backupAgentBuildsDir, f)); err != nil || !fi.Mode().IsRegular() {
				return info, fmt.Errorf("the backup %s lacks the agent build %s: %v", dir, f, err)
			}
		}
	}
	return info, nil
}

// restoreRanBuilds sets the copy of the agent builds that ran after a restore: from the agent-builds directory when
// the backup's builds were put back there (restored), and removed otherwise. It says what it did.
func restoreRanBuilds(l layout, restored bool) (string, error) {
	if restored {
		if _, err := l.keepRanBuilds(); err != nil {
			return "", err
		}
		return "the copy of the agent builds that ran, " + l.ranBuildsDir() + ", now holds the restored builds", nil
	}
	dropped, err := l.dropRanBuilds()
	if err != nil || !dropped {
		return "", err
	}
	return "removed the copy of the agent builds that ran, " + l.ranBuildsDir() + ": the next upgrade's backup copies the agent-builds directory, with its warning", nil
}

// restoreAgentBuilds puts the backup's agent builds in place of the agent-builds directory, as the store is put
// back: the backup's files are copied, mode kept, into a new directory beside it, the current directory (a symbolic
// link itself, if it is one) is moved into aside, and the copy takes its name. A failed copy changes nothing. It
// returns what it did, in words.
func restoreAgentBuilds(l layout, backup string, files []string, aside string) (string, error) {
	live := l.agentBuildsDir()
	if _, err := os.Lstat(live); len(files) == 0 && errors.Is(err, os.ErrNotExist) {
		return "the backup holds no agent builds, and there are none to replace", nil
	}
	tmp, err := os.MkdirTemp(l.dir, "."+backupAgentBuildsDir+".restore-")
	if err != nil {
		return "", err
	}
	for _, f := range files {
		src := filepath.Join(backup, backupAgentBuildsDir, f)
		fi, err := os.Stat(src)
		if err == nil {
			err = copyFileSyncMode(src, filepath.Join(tmp, f), fi.Mode().Perm())
		}
		if err != nil {
			_ = os.RemoveAll(tmp)
			return "", fmt.Errorf("copy %s from the backup (the agent builds in %s are as they were): %w", f, live, err)
		}
	}
	if err := syncDir(tmp); err != nil {
		_ = os.RemoveAll(tmp)
		return "", err
	}
	moved := ""
	if _, err := os.Lstat(live); err == nil {
		if err := os.MkdirAll(aside, 0o700); err != nil {
			_ = os.RemoveAll(tmp)
			return "", err
		}
		moved = filepath.Join(aside, backupAgentBuildsDir)
		if err := os.Rename(live, moved); err != nil {
			_ = os.RemoveAll(tmp)
			return "", fmt.Errorf("move the current agent builds aside (they are as they were in %s): %w", live, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = os.RemoveAll(tmp)
		return "", err
	}
	if err := os.Rename(tmp, live); err != nil {
		return "", fmt.Errorf("put the backup's agent builds in place: they are in %s, and the ones they replace in %s; move the first to %s by hand: %w", tmp, moved, live, err)
	}
	if err := syncDir(l.dir); err != nil {
		return "", err
	}
	what := fmt.Sprintf("restored %d agent builds to %s from the backup", len(files), live)
	if moved != "" {
		what += "; the ones they replaced are in " + moved
	}
	return what, nil
}
