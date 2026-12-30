package launcher

// The copy of the agent builds that ran (HBEP-11, amended 2026-12-29, a build-only upgrade; the science agent's
// ruling of 29 Dec 2026 on the agent builds' backup, option (a)). A new build of the agents is put in place before
// the upgrade that starts it, so the agent-builds directory no longer holds the builds the running controllers
// started with when the upgrade's backup is taken. So every successful up and upgrade, once its builds check has
// passed, keeps a copy of the builds it started with in <state>/agent-builds.ran, and the upgrade's backup copies
// that copy: a restore of it then puts back the agents the restored controllers ran with. The copy is refreshed only
// when the live builds' digests differ from the ones it records, so its disk and I/O are paid once per build change.
// A new copy is written beside the old one and takes its name by an atomic exchange, so a crash leaves the old copy
// or the new one, never half of one.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

const (
	// ranBuildsDirName is the copy of the agent builds that ran, beside the agent-builds directory.
	ranBuildsDirName = "agent-builds.ran"
	// ranBuildsRecordFile, inside the copy, records the digests of the builds the copy holds.
	ranBuildsRecordFile = "ran.json"
)

func (l layout) ranBuildsDir() string { return filepath.Join(l.dir, ranBuildsDirName) }

// ranBuildsRecord is ran.json: when the copy was kept, and the digest of each build it holds, by name.
type ranBuildsRecord struct {
	KeptAt      time.Time         `json:"kept_at"`
	AgentBuilds map[string]string `json:"agent_builds"`
}

// readRanBuilds reads the copy's record: (nil, nil) when there is no copy, and an error for a copy whose record can't
// be read, or names a build the copy lacks. Either way the caller has no copy it can use.
func (l layout) readRanBuilds() (*ranBuildsRecord, error) {
	b, err := os.ReadFile(filepath.Join(l.ranBuildsDir(), ranBuildsRecordFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var rec ranBuildsRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(l.ranBuildsDir(), ranBuildsRecordFile), err)
	}
	if rec.AgentBuilds == nil {
		return nil, fmt.Errorf("%s records no agent builds", filepath.Join(l.ranBuildsDir(), ranBuildsRecordFile))
	}
	for name := range rec.AgentBuilds {
		fi, err := os.Stat(filepath.Join(l.ranBuildsDir(), name))
		if buildKind(name) == "" || filepath.Base(name) != name || err != nil || !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("the copy of the agent builds that ran, %s, lacks the build %q its record names: %v", l.ranBuildsDir(), name, err)
		}
	}
	return &rec, nil
}

// neededBuildNames is the agent builds a stack needs, by name, sorted: for each cpuArch a partition of some
// PlatformProfile has, its agent and frpc builds, and its Envoy build when the host runs Instances behind a router;
// the set the builds check reads (CheckAgentBuildsFor).
func neededBuildNames(refs []partitionArch, router bool) []string {
	set := map[string]bool{}
	for _, r := range refs {
		set[agentapi.AgentBuildName(r.CPUArch)] = true
		set[agentapi.FrpcBuildName(r.CPUArch)] = true
		if router {
			set[agentapi.EnvoyBuildName(r.CPUArch)] = true
		}
	}
	return slices.Sorted(maps.Keys(set))
}

// ranCopyUnusable says why a copy of the agent builds that ran can't be the upgrade's backup, "" when it can: one rule,
// it lacks a build the stack needs at the upgrade (needed, read then), or what the stack needs can't be read
// (neededErr). Such a backup could restore to builds missing (team-lead's ruling of 29 Dec 2026). An empty copy is no
// case of its own: with nothing needed (no PlatformProfile partitions) it is whole, and with a cpuArch needed it lacks
// that cpuArch's builds.
func ranCopyUnusable(rec *ranBuildsRecord, needed []string, neededErr error) string {
	if neededErr != nil {
		return fmt.Sprintf("the agent builds the stack needs can't be read (%v)", neededErr)
	}
	var lacks []string
	for _, n := range needed {
		if _, ok := rec.AgentBuilds[n]; !ok {
			lacks = append(lacks, n)
		}
	}
	if len(lacks) > 0 {
		return fmt.Sprintf("it lacks %s, which the stack needs", strings.Join(lacks, ", "))
	}
	return ""
}

// liveAgentBuilds is the digests of the builds in the agent-builds directory, none when it is missing.
func (l layout) liveAgentBuilds() (map[string]string, error) {
	if _, err := os.Stat(l.agentBuildsDir()); errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	return agentBuildDigests(l.agentBuildsDir())
}

// copyBuildFile copies one build into a copy of the agent builds; a variable so that a test can fail a copy halfway.
var copyBuildFile = copyFileSyncMode

// keepRanBuilds keeps the copy of the agent builds that ran, after a start whose builds check passed: it refreshes
// the copy only when the live builds' digests differ from the ones it records, or there is no usable copy, and says
// whether it did. The new copy is made in a directory of its own beside the old one, its record holding the digests
// of the files copied, and then takes the copy's name: by an atomic exchange with the old copy, which is then removed,
// or by a rename when there is none. A failed copy leaves the old copy as it was.
func (l layout) keepRanBuilds() (bool, error) {
	live, err := l.liveAgentBuilds()
	if err != nil {
		return false, err
	}
	if rec, err := l.readRanBuilds(); err == nil && rec != nil && maps.Equal(rec.AgentBuilds, live) {
		return false, nil
	}
	tmp, err := os.MkdirTemp(l.dir, "."+ranBuildsDirName+".new-")
	if err != nil {
		return false, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(tmp)
		}
	}()
	if _, err := os.Stat(l.agentBuildsDir()); err == nil {
		if _, err := copyAgentBuilds(l.agentBuildsDir(), tmp); err != nil {
			return false, err
		}
	}
	copied, err := agentBuildDigests(tmp)
	if err != nil {
		return false, err
	}
	b, err := json.MarshalIndent(ranBuildsRecord{KeptAt: time.Now().UTC(), AgentBuilds: copied}, "", "  ")
	if err != nil {
		return false, err
	}
	if err := writeFileAtomic(filepath.Join(tmp, ranBuildsRecordFile), append(b, '\n'), 0o600); err != nil {
		return false, err
	}
	if err := syncDir(tmp); err != nil {
		return false, err
	}
	if err := exchangeIntoPlace(tmp, l.ranBuildsDir()); err != nil {
		return false, err
	}
	// tmp is the old copy now, or nothing; the deferred removal takes it.
	return true, syncDir(l.dir)
}

// exchangeIntoPlace puts the directory src at dst: a rename when dst does not exist, and otherwise an atomic exchange
// of the two (renameat2 RENAME_EXCHANGE), which leaves the old dst at src. On a file system without the exchange,
// the old dst is renamed to src first, which leaves, for an instant, no dst at all, but never half of one.
func exchangeIntoPlace(src, dst string) error {
	if _, err := os.Lstat(dst); errors.Is(err, os.ErrNotExist) {
		return os.Rename(src, dst)
	} else if err != nil {
		return err
	}
	err := unix.Renameat2(unix.AT_FDCWD, src, unix.AT_FDCWD, dst, unix.RENAME_EXCHANGE)
	if err == nil || !(errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOSYS)) {
		return err
	}
	aside := src + ".old"
	if err := os.Rename(dst, aside); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err != nil {
		_ = os.Rename(aside, dst)
		return err
	}
	return os.Rename(aside, src)
}

// ranBuildsAfterCheck keeps the copy of the agent builds that ran after a start's builds check: refreshed when the
// check passed (checkErr nil), and removed when it failed, since the start has recorded a new build in last-up.json
// whose agents did not pass: the next upgrade then copies the live builds, with its warning, until a start whose check
// passes keeps a copy again. What it did goes to the log, and a failure is a warning, since the host is up and only a
// later upgrade's backup needs the copy.
func (l layout) ranBuildsAfterCheck(checkErr error, log io.Writer) string {
	if checkErr != nil {
		dropped, err := l.dropRanBuilds()
		if err != nil {
			w := fmt.Sprintf("warning: the copy of the agent builds that ran, %s, holds an earlier start's builds and could not be removed (%v): remove it by hand, or the next upgrade's backup copies those", l.ranBuildsDir(), err)
			logf(log, "%s", w)
			return w
		}
		if dropped {
			logf(log, "removed the copy of the agent builds that ran, %s: this start's agent builds did not pass their check, so the next upgrade's backup copies the agent-builds directory, until a start whose check passes keeps a copy again", l.ranBuildsDir())
		}
		return ""
	}
	refreshed, err := l.keepRanBuilds()
	if err != nil {
		// The copy left would hold an earlier start's builds: removed, as after a failed check.
		_, derr := l.dropRanBuilds()
		w := fmt.Sprintf("warning: the copy of the agent builds that ran, %s, was not refreshed (%v), and so is removed (%v): the next upgrade's backup copies them from the agent-builds directory as they are then", l.ranBuildsDir(), err, derr)
		logf(log, "%s", w)
		return w
	}
	if refreshed {
		logf(log, "kept a copy of the agent builds this start runs in %s, for the next upgrade's backup", l.ranBuildsDir())
	}
	return ""
}

// dropRanBuilds removes the copy of the agent builds that ran, and says whether there was one. The copy is first
// renamed away, so that it is gone in one step, and a removal cut short leaves nothing that reads as a copy.
func (l layout) dropRanBuilds() (bool, error) {
	if _, err := os.Lstat(l.ranBuildsDir()); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	gone := filepath.Join(l.dir, fmt.Sprintf(".%s.gone-%d", ranBuildsDirName, time.Now().UnixNano()))
	if err := os.Rename(l.ranBuildsDir(), gone); err != nil {
		return false, err
	}
	if err := syncDir(l.dir); err != nil {
		return true, err
	}
	return true, os.RemoveAll(gone)
}

// buildCopies are the bytes of the agent builds' copies an upgrade writes on the state directory's file system: the
// backup's copy of the builds that ran (of the live builds, when no copy of those is kept), and the refreshed copy of
// the builds that ran, which the upgrade writes once its builds check has passed when the live builds differ from it.
// store is the backup of the API store beside them (storeBackupSize), which the same space check counts;
// buildCopiesFor leaves it 0.
type buildCopies struct{ store, backup, refresh int64 }

// buildCopiesFor reads the sizes of an upgrade's agent build copies: the backup copies src; the copy of the builds
// that ran is refreshed from the agent-builds directory when refresh is set. Each is the sum of the apparent sizes of
// the files the copy writes (agentBuildFiles): symbolic links followed, as the copy follows them, and a sparse file
// counted whole, as the copy writes it whole; never the blocks a tree holds, which would count a link and a hole as
// nothing.
func buildCopiesFor(l layout, src string, refresh bool) (buildCopies, error) {
	var b buildCopies
	var err error
	if b.backup, err = buildFilesSize(src); err != nil {
		return b, fmt.Errorf("the size of the agent builds the backup copies (%s): %w", src, err)
	}
	if refresh {
		if b.refresh, err = buildFilesSize(l.agentBuildsDir()); err != nil {
			return b, fmt.Errorf("the size of the agent builds (%s): %w", l.agentBuildsDir(), err)
		}
	}
	return b, nil
}

// buildFilesSize is the sum of the apparent sizes of agentBuildFiles(dir).
func buildFilesSize(dir string) (int64, error) {
	files, err := agentBuildFiles(dir)
	var n int64
	for _, f := range files {
		n += f.size
	}
	return n, err
}

// checkUpgradeCopiesFit is the upgrade's check of the space for what it writes, for a host without the event log,
// whose floor check counts the same itself: made before anything stops, it refuses when
//
//	free − store − backup − refresh < floor
//
// on the state directory's file system, naming the sizes: the backup of the API store (its files and the server
// token), the backup's copy of the agent builds, and the refreshed copy of the builds that run after the upgrade, and
// the floor. All three land under the state directory (backups/ and agent-builds.ran/), so its free space is the one
// read. The floor is log rotation's: the larger of 256 MiB and 1% of the file system (spaceFloor, logFloorMin and
// logFloorDivisor), so an upgrade never leaves a shared disk empty; the file system's size is read through the same
// seam as its free space, and the message names the floor as the rotation's does (approxBytes).
func checkUpgradeCopiesFit(d diskReader, l layout, b buildCopies) error {
	free, err := d.Free(l.dir)
	if err != nil {
		return fmt.Errorf("the free space of the state directory: %w", err)
	}
	total, err := d.Total(l.dir)
	if err != nil {
		return fmt.Errorf("the size of the state directory's file system: %w", err)
	}
	floor := spaceFloor(total, logFloorMin, logFloorDivisor)
	if left := free - b.store - b.backup - b.refresh; left < floor {
		return fmt.Errorf("refusing to upgrade, nothing was stopped: the backup and the agent builds' copies do not fit: %s free on the state directory's file system, less %s for the backup of the API store and the server token, %s for the backup's copy of the agent builds that ran and %s for the refreshed copy of the builds that run after the upgrade, is %s, under the floor of %s (the larger of 256 MiB and 1%% of the file system); free space first",
			FormatByteSize(free), FormatByteSize(b.store), FormatByteSize(b.backup), FormatByteSize(b.refresh), FormatByteSize(left), approxBytes(floor))
	}
	return nil
}
