package launcher

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// checkRanCopy compares the copy of the agent builds that ran with the builds the test put in place, by its own
// sha256 of each content: exactly those files, with those bytes and mode 755, and ran.json recording those digests.
func checkRanCopy(t *testing.T, l layout, want map[string]string) {
	t.Helper()
	var rec ranBuildsRecord
	if err := json.Unmarshal([]byte(fileText(t, filepath.Join(l.ranBuildsDir(), ranBuildsRecordFile))), &rec); err != nil {
		t.Fatalf("ran.json: %v", err)
	}
	ents, err := os.ReadDir(l.ranBuildsDir())
	if err != nil {
		t.Fatal(err)
	}
	var names, wantNames []string
	for _, e := range ents {
		names = append(names, e.Name())
	}
	for name, content := range want {
		wantNames = append(wantNames, name)
		p := filepath.Join(l.ranBuildsDir(), name)
		if got := fileText(t, p); got != content {
			t.Errorf("the copy's %s holds %q, want %q", name, got, content)
		}
		if fi, err := os.Stat(p); err != nil || fi.Mode().Perm() != 0o755 {
			t.Errorf("the copy's %s: %v, %v; want mode 755", name, fi, err)
		}
		sum := sha256.Sum256([]byte(content))
		if rec.AgentBuilds[name] != hex.EncodeToString(sum[:]) {
			t.Errorf("ran.json records %s as %q, want the sha256 of %q", name, rec.AgentBuilds[name], content)
		}
	}
	wantNames = append(wantNames, ranBuildsRecordFile)
	slices.Sort(wantNames)
	if !slices.Equal(names, wantNames) || len(rec.AgentBuilds) != len(want) {
		t.Errorf("the copy holds %v and records %v; want %v", names, rec.AgentBuilds, wantNames)
	}
}

// noNewCopiesLeft fails when a copy in the making is left in the state directory.
func noNewCopiesLeft(t *testing.T, l layout) {
	t.Helper()
	if left, _ := filepath.Glob(filepath.Join(l.dir, "."+ranBuildsDirName+".new-*")); len(left) != 0 {
		t.Errorf("a copy in the making is left: %v", left)
	}
}

// The copy of the agent builds that ran is made at the first start, then refreshed only when the live builds' digests
// differ from the ones it records: a start with the same builds writes nothing (its files keep their inodes), and a
// new build, renamed into place or written in place, refreshes it (HBEP-11, amended 2026-12-29).
func TestRanBuildsRefreshOnlyOnAChange(t *testing.T) {
	f := newBuildFixture(t)
	if refreshed, err := f.l.keepRanBuilds(); err != nil || !refreshed {
		t.Fatalf("the first keep: refreshed %v, %v; want a copy made", refreshed, err)
	}
	checkRanCopy(t, f.l, map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"})
	_, agentIno := inodeOf(t, filepath.Join(f.l.ranBuildsDir(), "hb-agent-x86_64"))
	_, recIno := inodeOf(t, filepath.Join(f.l.ranBuildsDir(), ranBuildsRecordFile))

	if refreshed, err := f.l.keepRanBuilds(); err != nil || refreshed {
		t.Fatalf("a keep with the same builds: refreshed %v, %v; want nothing written", refreshed, err)
	}
	_, agentIno2 := inodeOf(t, filepath.Join(f.l.ranBuildsDir(), "hb-agent-x86_64"))
	_, recIno2 := inodeOf(t, filepath.Join(f.l.ranBuildsDir(), ranBuildsRecordFile))
	if agentIno2 != agentIno || recIno2 != recIno {
		t.Errorf("a keep with the same builds rewrote the copy (inodes %d, %d, were %d, %d)", agentIno2, recIno2, agentIno, recIno)
	}

	replaceByRename(t, f.agent, "agent build 2")
	if refreshed, err := f.l.keepRanBuilds(); err != nil || !refreshed {
		t.Fatalf("a keep after a new agent build: refreshed %v, %v; want the copy refreshed", refreshed, err)
	}
	checkRanCopy(t, f.l, map[string]string{"hb-agent-x86_64": "agent build 2", "frpc-x86_64": "frpc build 1"})

	writeBuildFile(t, f.frpc, "frpc build 2")
	if refreshed, err := f.l.keepRanBuilds(); err != nil || !refreshed {
		t.Fatalf("a keep after a frpc written in place: refreshed %v, %v; want the copy refreshed", refreshed, err)
	}
	checkRanCopy(t, f.l, map[string]string{"hb-agent-x86_64": "agent build 2", "frpc-x86_64": "frpc build 2"})
	noNewCopiesLeft(t, f.l)
}

// A refresh that fails halfway, as a crash or a full disk would leave it, leaves the old copy whole: the new copy is
// made beside it and takes its name only once complete. The next refresh, once the copy works, is done.
func TestRanBuildsRefreshIsAtomic(t *testing.T) {
	f := newBuildFixture(t)
	if _, err := f.l.keepRanBuilds(); err != nil {
		t.Fatal(err)
	}
	replaceByRename(t, f.agent, "agent build 2")
	replaceByRename(t, f.frpc, "frpc build 2")
	old := copyBuildFile
	t.Cleanup(func() { copyBuildFile = old })
	n := 0
	copyBuildFile = func(src, dst string, mode os.FileMode) error {
		if n++; n == 2 {
			return errors.New("the disk filled up")
		}
		return old(src, dst, mode)
	}
	if refreshed, err := f.l.keepRanBuilds(); err == nil || refreshed {
		t.Fatalf("a refresh whose second copy fails: refreshed %v, %v; want the error", refreshed, err)
	}
	if n != 2 {
		t.Fatalf("the refresh copied %d files before the failure, want the first and then the failing second", n)
	}
	checkRanCopy(t, f.l, map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"})
	noNewCopiesLeft(t, f.l)

	copyBuildFile = old
	if refreshed, err := f.l.keepRanBuilds(); err != nil || !refreshed {
		t.Fatalf("the refresh once the copy works: refreshed %v, %v", refreshed, err)
	}
	checkRanCopy(t, f.l, map[string]string{"hb-agent-x86_64": "agent build 2", "frpc-x86_64": "frpc build 2"})
	noNewCopiesLeft(t, f.l)
}

// The documented flow (a new build of the agents put in place, then the upgrade): the backup takes the copy of the
// agent builds that ran, not the live ones, says so in backup.json, and gives no fallback warning; the copy then holds
// the new builds, which passed the upgrade's builds check; and the rollback, a restore of that backup, puts back the
// OLD agents, the ones the restored controllers ran with.
func TestUpgradeBackupTakesTheAgentBuildsThatRan(t *testing.T) {
	r := newUpgradeRig(t)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	if _, err := r.l.keepRanBuilds(); err != nil { // as the last start left it
		t.Fatal(err)
	}
	replaceByRename(t, r.agent, "agent build 2")
	writeBuildFile(t, r.frpc, "frpc build 2")
	rep, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"} {
		if got := fileText(t, filepath.Join(rep.Backup, backupAgentBuildsDir, name)); got != want {
			t.Errorf("the backup's %s holds %q, want the one that ran, %q", name, got, want)
		}
	}
	if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "ran" {
		t.Errorf("backup.json's agent builds: %+v, want them from the copy of the builds that ran", info.AgentBuilds)
	}
	if slices.ContainsFunc(rep.Warnings, func(w string) bool { return strings.Contains(w, "as they are now") }) {
		t.Errorf("the upgrade warned that its backup holds the new agent builds: %q", rep.Warnings)
	}
	checkRanCopy(t, r.l, map[string]string{"hb-agent-x86_64": "agent build 2", "frpc-x86_64": "frpc build 2"})

	if err := r.l.clearRecord(); err != nil { // as down leaves it
		t.Fatal(err)
	}
	if _, err := Restore(RestoreOptions{StateDir: r.l.dir, Backup: rep.Backup}); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{r.agent: "agent build 1", r.frpc: "frpc build 1"} {
		if got := fileText(t, p); got != want {
			t.Errorf("after the rollback %s holds %q, want the agent that ran with the old controllers, %q", p, got, want)
		}
	}
}

// setSize gives the file at path the apparent size n, sparse: the bytes past its content are a hole.
func setSize(t *testing.T, path string, n int64) {
	t.Helper()
	if err := os.Truncate(path, n); err != nil {
		t.Fatal(err)
	}
}

// The upgrade's space check counts both copies of the agent builds it writes, before anything stops: the backup's
// copy of the builds that ran (3 MiB: a 2 MiB agent and a 1 MiB frpc) and the refreshed copy of the new builds
// (5 MiB: a 4 MiB agent and the frpc), each by the apparent sizes of the files it writes. One byte short of both
// refuses, naming the sizes, with no step that reaches k3s past the binary's resolution and no backup; exactly both
// fits. With the copy equal to the live builds (only the controller changed), no refreshed copy is written, so only
// the backup's counts. The fake disk answers the state directory's free space and its file system's size, here 10 GiB
// with the floor of 256 MiB (smallFS, smallFloor: TestUpgradeSpaceCountsTheStoreBackup writes the floor out), and
// "fits" means leaving that floor. The rig's store is backed up beside them and counted too: 5 bytes, "v1" in state.db
// and "tok" in the server token (putStore; TestUpgradeSpaceCountsTheStoreBackup sizes it).
func TestUpgradeSpaceCountsBothBuildCopies(t *testing.T) {
	const ran, live, store = 3 << 20, 5 << 20, 5
	run := func(t *testing.T, newAgents bool, free int64) (*upgradeRig, error) {
		r := newUpgradeRig(t)
		setSize(t, r.agent, 2<<20)
		setSize(t, r.frpc, 1<<20)
		r.writeLastUp(t, lastUpSchema, r.recorded(t))
		if _, err := r.l.keepRanBuilds(); err != nil {
			t.Fatal(err)
		}
		if newAgents {
			replaceByRename(t, r.agent, "agent build 2")
			setSize(t, r.agent, 4<<20)
		} else {
			replaceByRename(t, r.ctl, "controller build 2")
		}
		_, err := Upgrade(t.Context(), UpgradeOptions{StateDir: r.l.dir, BinDir: t.TempDir(), ManifestsDir: r.manifests,
			supervisorArgv: []string{"/bin/true"}, ops: r.ops, disk: stateDirDisk(r, free, smallFS)})
		return r, err
	}
	refused := func(t *testing.T, r *upgradeRig, err error, sizes ...string) {
		t.Helper()
		if err == nil {
			t.Fatal("not refused")
		}
		for _, w := range append([]string{"nothing was stopped", "do not fit"}, sizes...) {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("the refusal does not say %q: %v", w, err)
			}
		}
		if slices.Contains(r.ops.steps, "health") || slices.Contains(r.ops.steps, "stop") {
			t.Errorf("a refused upgrade ran %v", r.ops.steps)
		}
		if _, err := os.Stat(r.l.backupsDir()); !os.IsNotExist(err) {
			t.Errorf("a refused upgrade made a backup: %v", err)
		}
	}
	t.Run("new agents, one byte short of both copies", func(t *testing.T) {
		r, err := run(t, true, store+ran+live+smallFloor-1)
		refused(t, r, err, "3 MiB for the backup's copy", "5 MiB for the refreshed copy")
	})
	t.Run("new agents, room for both copies", func(t *testing.T) {
		if _, err := run(t, true, store+ran+live+smallFloor); err != nil {
			t.Fatalf("refused with room for both copies: %v", err)
		}
	})
	t.Run("the same agents, room for the backup's copy alone", func(t *testing.T) {
		if _, err := run(t, false, store+ran+smallFloor); err != nil {
			t.Fatalf("refused with room for the one copy written: %v", err)
		}
	})
	t.Run("the same agents, one byte short of the backup's copy", func(t *testing.T) {
		r, err := run(t, false, store+ran+smallFloor-1)
		refused(t, r, err, "3 MiB for the backup's copy", "0 B for the refreshed copy")
	})
}

// The copies' sizes are those of the files the copies write, resolved as the copy resolves them: an agent-builds
// directory that is a symbolic link, and a build that is one, count their targets, and a sparse build counts its
// apparent size, as the copy writes it whole. The blocks of the tree, which a du-style walk would count, are nearly
// nothing here, so a check that read them would pass a copy that does not fit.
func TestBuildCopySizesFollowLinksAndCountApparentSizes(t *testing.T) {
	l := storeLayout(t)
	elsewhere := t.TempDir()
	builds := filepath.Join(elsewhere, "builds")
	if err := os.Mkdir(builds, 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(elsewhere, "an-agent-build")
	writeBuildFile(t, target, "agent")
	setSize(t, target, 3<<20)
	if err := os.Symlink(target, filepath.Join(builds, "hb-agent-x86_64")); err != nil {
		t.Fatal(err)
	}
	frpc := filepath.Join(builds, "frpc-x86_64")
	writeBuildFile(t, frpc, "frpc")
	setSize(t, frpc, 2<<20)
	if err := os.Symlink(builds, l.agentBuildsDir()); err != nil {
		t.Fatal(err)
	}
	const want = 5 << 20
	blocks, err := osDisk{}.Size(l.agentBuildsDir())
	if err != nil {
		t.Fatal(err)
	}
	if blocks >= want {
		t.Fatalf("the tree's blocks are %d here, not under the files' %d: the test can't tell the two apart", blocks, want)
	}
	b, err := buildCopiesFor(l, l.agentBuildsDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	if b.backup != want || b.refresh != want {
		t.Errorf("the copies count %d and %d bytes, want the files' %d (the tree's blocks are %d)", b.backup, b.refresh, want, blocks)
	}
	// And the copy writes what was counted.
	dst := filepath.Join(t.TempDir(), "copy")
	if _, err := backupAgentBuildsTo(l.agentBuildsDir(), dst); err != nil {
		t.Fatal(err)
	}
	var written int64
	for _, name := range []string{"hb-agent-x86_64", "frpc-x86_64"} {
		fi, err := os.Lstat(filepath.Join(dst, name))
		if err != nil || !fi.Mode().IsRegular() {
			t.Fatalf("the copy's %s: %v, %v; want a regular file", name, fi, err)
		}
		written += fi.Size()
	}
	if written != want {
		t.Errorf("the copy wrote %d bytes, the check counted %d", written, want)
	}
}

// After a rollback, the copy of the agent builds that ran holds the restored builds, which ran with the restored
// store: the next upgrade, on the restored host, backs up those, from the copy, and not the rolled-back build's
// agents, which the copy held before the restore.
func TestRestoreSetsTheCopyOfTheBuildsThatRan(t *testing.T) {
	r := newUpgradeRig(t)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	if _, err := r.l.keepRanBuilds(); err != nil {
		t.Fatal(err)
	}
	replaceByRename(t, r.agent, "agent build 2")
	replaceByRename(t, r.frpc, "frpc build 2")
	rep, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	checkRanCopy(t, r.l, map[string]string{"hb-agent-x86_64": "agent build 2", "frpc-x86_64": "frpc build 2"})
	if err := r.l.clearRecord(); err != nil { // as down leaves it
		t.Fatal(err)
	}
	rr, err := Restore(RestoreOptions{StateDir: r.l.dir, Backup: rep.Backup})
	if err != nil {
		t.Fatal(err)
	}
	checkRanCopy(t, r.l, map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"})
	if !strings.Contains(rr.AgentBuilds, "now holds the restored builds") {
		t.Errorf("the restore's report says %q", rr.AgentBuilds)
	}
	// The restored host runs again (its record as up writes it); last-up.json still records the rolled-back build,
	// so the next upgrade is one of a changed build.
	if err := r.l.saveState(r.state(t)); err != nil {
		t.Fatal(err)
	}
	rep2, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"} {
		if got := fileText(t, filepath.Join(rep2.Backup, backupAgentBuildsDir, name)); got != want {
			t.Errorf("the next upgrade's backup holds %s %q, want the restored %q", name, got, want)
		}
	}
	if info := readBackupJSON(t, rep2.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "ran" {
		t.Errorf("the next upgrade's backup.json: %+v, want the agent builds from the copy of those that ran", info.AgentBuilds)
	}
}

// A restore of a backup that holds no agent builds removes the copy of the agent builds that ran, which would hold
// builds that did not run with the restored store: the next upgrade's backup copies the live builds, with its warning.
func TestRestoreWithoutAgentBuildsRemovesTheCopy(t *testing.T) {
	r := newUpgradeRig(t)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	if _, err := r.l.keepRanBuilds(); err != nil {
		t.Fatal(err)
	}
	backup, err := backupStore(r.l, "v1.35.9+k3s1")
	if err != nil {
		t.Fatal(err)
	}
	// As an earlier upgrade wrote it: no agent_builds, and no agent-builds directory.
	var m map[string]any
	if err := json.Unmarshal([]byte(fileText(t, filepath.Join(backup, backupInfoFile))), &m); err != nil {
		t.Fatal(err)
	}
	delete(m, "agent_builds")
	b, _ := json.Marshal(m)
	if err := os.WriteFile(filepath.Join(backup, backupInfoFile), b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(backup, backupAgentBuildsDir)); err != nil {
		t.Fatal(err)
	}
	replaceByRename(t, r.agent, "agent build 2")
	if err := r.l.clearRecord(); err != nil {
		t.Fatal(err)
	}
	rr, err := Restore(RestoreOptions{StateDir: r.l.dir, Backup: backup})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(r.l.ranBuildsDir()); !os.IsNotExist(err) {
		t.Errorf("the copy of the agent builds that ran is still there after the restore: %v", err)
	}
	if !strings.Contains(rr.AgentBuilds, "the backup holds no agent builds") || !strings.Contains(rr.AgentBuilds, "removed the copy of the agent builds that ran") {
		t.Errorf("the restore's report says %q", rr.AgentBuilds)
	}
	if err := r.l.saveState(r.state(t)); err != nil {
		t.Fatal(err)
	}
	rep, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "live" {
		t.Errorf("the next upgrade's backup.json: %+v, want the agent builds from the live directory", info.AgentBuilds)
	}
	if !slices.ContainsFunc(rep.Warnings, func(w string) bool { return strings.Contains(w, "no copy of the agent builds that ran is kept") }) {
		t.Errorf("the next upgrade did not warn: %q", rep.Warnings)
	}
}

// An upgrade whose agent builds fail their check (exit 4) removes the copy of the agent builds that ran: last-up.json
// records the new start, whose agents did not pass, and the copy holds the previous build's. Once the operator fixes
// the builds, as exit 4 says, the next upgrade's backup copies the live builds, with its warning, not the copy two
// builds old; and that upgrade, whose check passes, keeps a copy again. up runs the same step on its own check.
func TestAFailedBuildsCheckRemovesTheCopy(t *testing.T) {
	r := newUpgradeRig(t)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	if _, err := r.l.keepRanBuilds(); err != nil {
		t.Fatal(err)
	}
	replaceByRename(t, r.agent, "agent build 2")
	r.ops.buildsErr = &AgentBuildsError{&AgentBuilds{Dir: r.l.agentBuildsDir(), Detail: "hb-agent-x86_64 is not an ELF file"}}
	_, err := r.upgrade(t, "", r.manifests)
	var be *AgentBuildsError
	if !errors.As(err, &be) {
		t.Fatalf("the upgrade returned %v, want the agent builds' error", err)
	}
	if _, err := os.Lstat(r.l.ranBuildsDir()); !os.IsNotExist(err) {
		t.Errorf("the copy of the agent builds that ran is still there after a failed check: %v", err)
	}

	replaceByRename(t, r.agent, "agent build 3")
	r.ops.buildsErr = nil
	rep, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	if got := fileText(t, filepath.Join(rep.Backup, backupAgentBuildsDir, "hb-agent-x86_64")); got != "agent build 3" {
		t.Errorf("the next upgrade's backup holds %q, want the live, fixed build", got)
	}
	if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "live" {
		t.Errorf("the next upgrade's backup.json: %+v, want the agent builds from the live directory", info.AgentBuilds)
	}
	if !slices.ContainsFunc(rep.Warnings, func(w string) bool { return strings.Contains(w, "no copy of the agent builds that ran is kept") }) {
		t.Errorf("the next upgrade did not warn: %q", rep.Warnings)
	}
	checkRanCopy(t, r.l, map[string]string{"hb-agent-x86_64": "agent build 3", "frpc-x86_64": "frpc build 1"})
}

// With the durable log, the floor counts the agent builds' copies with the log's: free + previous copy − store −
// the two build copies, under the floor, refuses naming them. 20 GB free, a 1 GiB old copy and a 4 GiB store leave
// 20e9 + 1 GiB − 4 GiB = 16,778,774,528 with no build copies, over the 15 GB floor; two 1 GiB build copies take it
// to 14,631,290,880, under it.
func TestUpgradeFloorCountsTheBuildCopies(t *testing.T) {
	l := layout{dir: "/run/st"}
	cfg := EventLogConfig{Floor: floor15gb}
	d := newFakeDisk()
	d.set(map[string]int64{l.eventLogDir(): 20 * gb}, map[string]int64{l.eventLogDir(): 4 * gib, l.eventLogCopyDir(): gib})
	// A 100 GiB file system, whose shared-disk floor (1 GiB) is well under the log's 15 GB.
	d.setTotal(map[string]int64{l.eventLogDir(): 100 * gib})
	if err := checkUpgradeFloor(d, l, cfg, buildCopies{}); err != nil {
		t.Fatalf("with no build copies: %v", err)
	}
	err := checkUpgradeFloor(d, l, cfg, buildCopies{backup: gib, refresh: gib})
	if err == nil {
		t.Fatal("two 1 GiB build copies under the floor were not refused")
	}
	for _, w := range []string{"1 GiB for the backup's copy of the agent builds that ran", "1 GiB for the refreshed copy", "floor of 15 GB", "nothing was stopped"} {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("the refusal %q does not name %q", err, w)
		}
	}
}

// Backups of the same release made back to back, within one second, each get their own complete directory: the
// second and third get a counter, and none fails after the host has stopped.
func TestBackupsInTheSameSecondDoNotCollide(t *testing.T) {
	l := storeLayout(t)
	putStore(t, l, "v1", "tok", "")
	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		b, err := backupStore(l, "v1.35.9+k3s1")
		if err != nil {
			t.Fatalf("backup %d: %v", i+1, err)
		}
		if seen[b] || fileText(t, filepath.Join(b, "db", "state.db")) != "v1" {
			t.Errorf("backup %d at %s: seen before %v", i+1, b, seen[b])
		}
		seen[b] = true
	}
}

// upTail runs what up runs at its end, after the controllers have started, with the fixture's host: its record, then
// last-up.json with the build's digests (keepLastUp), then the agent builds' check, whose outcome checkErr stands for
// (nil passes; an *AgentBuildsError is exit 4), and the copy of the agent builds that ran following it. Up itself
// needs a k3s; these are the very functions it calls, in its order.
func upTail(t *testing.T, r *upgradeRig, checkErr error) {
	t.Helper()
	st := r.state(t)
	if err := r.l.saveState(st); err != nil {
		t.Fatal(err)
	}
	if w := r.l.keepLastUp(st, "/opt/hb/bins", false, "up", nil); w != "" {
		t.Fatal(w)
	}
	_ = r.l.ranBuildsAfterCheck(checkErr, nil)
}

// putBuild puts build n in place, every part by a rename, as hack/build-agents.sh and a go build -o do: the
// controller, the front and both agent builds get n's bytes.
func putBuild(t *testing.T, r *upgradeRig, n string) {
	t.Helper()
	for p, c := range map[string]string{r.ctl: "controller build " + n, r.front: "front build " + n, r.agent: "agent build " + n, r.frpc: "frpc build " + n} {
		replaceByRename(t, p, c)
	}
}

// checkBackupAgents compares a backup's agent builds, where they came from, and their digests, with build n's,
// by the test's own sha256.
func checkBackupAgents(t *testing.T, backup, from, n string) {
	t.Helper()
	info := readBackupJSON(t, backup)
	if info.AgentBuilds == nil || info.AgentBuilds.From != from {
		t.Errorf("%s's agent builds: %+v, want them from %q", backup, info.AgentBuilds, from)
	}
	for name, content := range map[string]string{"hb-agent-x86_64": "agent build " + n, "frpc-x86_64": "frpc build " + n} {
		sum := sha256.Sum256([]byte(content))
		if got := fileDigest(t, filepath.Join(backup, backupAgentBuildsDir, name)); got != hex.EncodeToString(sum[:]) {
			t.Errorf("%s holds %s with digest %s, want build %s's %s", backup, name, got, n, hex.EncodeToString(sum[:]))
		}
	}
}

// The rollback path, whole, with fake binaries and the fake ops: up on build 1, so the copy of the agent builds that
// ran holds build 1's agents; build 2 put in place and upgraded to, whose backup holds build 1's agents from that
// copy; restore of that backup; and a second upgrade to build 2. Two ways back to the second upgrade:
//
//   - by an hpcburst that keeps no such copy (an earlier build's): it writes a schema-1 last-up.json and leaves the
//     copy as the restore made it. The second upgrade's backup holds build 1's agents, from the copy, with build 1's
//     digests: restore made the restored agents the copy, where before it left build 2's.
//   - by an up whose agent builds fail their check (exit 4): the copy is removed, so the second upgrade's backup takes
//     the live builds, with its warning, rather than the copy the restore made.
func TestRollbackFullCycle(t *testing.T) {
	rollback := func(t *testing.T) *upgradeRig {
		t.Helper()
		r := newUpgradeRig(t)
		upTail(t, r, nil)
		checkRanCopy(t, r.l, map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"})
		putBuild(t, r, "2")
		rep, err := r.upgrade(t, "", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		checkBackupAgents(t, rep.Backup, "ran", "1")
		if err := r.l.clearRecord(); err != nil { // as down leaves it
			t.Fatal(err)
		}
		if _, err := Restore(RestoreOptions{StateDir: r.l.dir, Backup: rep.Backup}); err != nil {
			t.Fatal(err)
		}
		putBuild(t, r, "1") // the earlier binaries back where the host runs them; the agents are the restored ones
		return r
	}
	t.Run("started again by an hpcburst that keeps no copy", func(t *testing.T) {
		r := rollback(t)
		if err := r.l.saveState(r.state(t)); err != nil {
			t.Fatal(err)
		}
		r.writeLastUp(t, 1, nil)
		putBuild(t, r, "2")
		rep, err := r.upgrade(t, "", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		checkBackupAgents(t, rep.Backup, "ran", "1")
	})
	t.Run("started again by an up that exits 4", func(t *testing.T) {
		r := rollback(t)
		upTail(t, r, &AgentBuildsError{&AgentBuilds{Dir: r.l.agentBuildsDir(), Detail: "a partition's cpuArch has no build"}})
		if _, err := os.Lstat(r.l.ranBuildsDir()); !os.IsNotExist(err) {
			t.Errorf("the copy of the agent builds that ran is still there after a failed check: %v", err)
		}
		putBuild(t, r, "2")
		rep, err := r.upgrade(t, "", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		checkBackupAgents(t, rep.Backup, "live", "2")
		if !slices.ContainsFunc(rep.Warnings, func(w string) bool { return strings.Contains(w, "no copy of the agent builds that ran is kept") }) {
			t.Errorf("the second upgrade did not warn: %q", rep.Warnings)
		}
	})
}

// neededPresent is the next start's builds check, as far as the restore can fail it: every build the stack needs is a
// file in the agent-builds directory (the check's MISSING). The real check also reads each file's ELF machine and the
// frpc pin, which the fixture's builds are not made for.
func neededPresent(t *testing.T, l layout, needed []string) {
	t.Helper()
	for _, n := range needed {
		if fi, err := os.Stat(filepath.Join(l.agentBuildsDir(), n)); err != nil || !fi.Mode().IsRegular() {
			t.Errorf("after the restore the next start's builds check would find %s MISSING: %v", n, err)
		}
	}
}

// A restore never leaves the live agent builds worse than it found them: it puts back the backup's builds and keeps
// any live build the backup lacks. The first row is the keeper rehearsal's sequence, where CI found builds MISSING
// after a restore: the stack starts with no agent builds, so the copy of the agent builds that ran is empty; the
// harness writes the builds in place with os.WriteFile, with no restart; then a k3s step with --manifests, down and
// restore. Two fixes cover it, the empty copy counting as no usable copy and the restore keeping live builds, so
// either alone passes it. The second row tells the restore's apart: the copy is whole, a build the stack does not
// need is placed after the start, and the backup, from the copy, lacks it.
func TestRestoreKeepsTheLiveBuildsTheBackupLacks(t *testing.T) {
	t.Run("the keeper rehearsal's sequence", func(t *testing.T) {
		r := newUpgradeRig(t)
		for _, p := range []string{r.agent, r.frpc} {
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
		}
		upTail(t, r, nil)
		checkRanCopy(t, r.l, map[string]string{})
		writeBuildFile(t, r.agent, "agent build 1") // os.WriteFile, as PlaceAgentBuild
		writeBuildFile(t, r.frpc, "frpc build 1")
		rep, err := r.upgrade(t, "1.36.5", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.l.clearRecord(); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(RestoreOptions{StateDir: r.l.dir, Backup: rep.Backup}); err != nil {
			t.Fatal(err)
		}
		neededPresent(t, r.l, r.ops.neededList())
		for p, want := range map[string]string{r.agent: "agent build 1", r.frpc: "frpc build 1"} {
			if got := fileText(t, p); got != want {
				t.Errorf("%s holds %q after the restore, want %q", p, got, want)
			}
		}
	})
	t.Run("a live build the backup lacks", func(t *testing.T) {
		r := newUpgradeRig(t)
		upTail(t, r, nil)
		extra := filepath.Join(r.l.agentBuildsDir(), "hb-agent-aarch64")
		writeBuildFile(t, extra, "agent build 1 for aarch64")
		rep, err := r.upgrade(t, "1.36.5", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "ran" || slices.Contains(info.AgentBuilds.Files, "hb-agent-aarch64") {
			t.Fatalf("the backup's agent builds: %+v; want the copy's, which lacks hb-agent-aarch64", info.AgentBuilds)
		}
		if err := r.l.clearRecord(); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(RestoreOptions{StateDir: r.l.dir, Backup: rep.Backup}); err != nil {
			t.Fatal(err)
		}
		neededPresent(t, r.l, r.ops.neededList())
		if got, err := os.ReadFile(extra); err != nil || string(got) != "agent build 1 for aarch64" {
			t.Errorf("the live build the backup lacks after the restore: %q, %v; want it kept", got, err)
		}
	})
}

// A copy of the agent builds that ran is no usable copy when it lacks a build the stack needs at the upgrade, the one
// rule (team-lead's ruling of 29 Dec 2026): its backup could restore to builds missing, so the upgrade's backup takes
// the live builds, with its warning naming why. An empty copy is no case of its own: unusable with a cpuArch needed,
// whole with nothing needed.
func TestAnEmptyOrPartialCopyIsNoUsableCopy(t *testing.T) {
	t.Run("an empty copy, x86_64 needed", func(t *testing.T) {
		r := newUpgradeRig(t)
		for _, p := range []string{r.agent, r.frpc} {
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
		}
		upTail(t, r, nil)
		writeBuildFile(t, r.agent, "agent build 1")
		writeBuildFile(t, r.frpc, "frpc build 1")
		rep, err := r.upgrade(t, "", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		checkBackupAgents(t, rep.Backup, "live", "1")
		if !slices.ContainsFunc(rep.Warnings, func(w string) bool {
			return strings.Contains(w, "can't be used (it lacks frpc-x86_64, hb-agent-x86_64, which the stack needs)")
		}) {
			t.Errorf("the upgrade does not warn that the copy lacks x86_64's builds: %q", rep.Warnings)
		}
	})
	t.Run("an empty copy, nothing needed", func(t *testing.T) {
		r := newUpgradeRig(t)
		r.ops.needed = []string{} // no PlatformProfile partitions
		for _, p := range []string{r.agent, r.frpc} {
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
		}
		upTail(t, r, nil)
		writeBuildFile(t, r.agent, "agent build 1")
		rep, err := r.upgrade(t, "", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "ran" || len(info.AgentBuilds.Files) != 0 {
			t.Errorf("the backup's agent builds: %+v; want the empty copy, whole since nothing is needed", info.AgentBuilds)
		}
		if slices.ContainsFunc(rep.Warnings, func(w string) bool { return strings.Contains(w, "agent builds that ran") }) {
			t.Errorf("the upgrade warned about the copy: %q", rep.Warnings)
		}
	})
	t.Run("a copy that lacks an architecture's builds", func(t *testing.T) {
		r := newUpgradeRig(t)
		upTail(t, r, nil) // x86_64's builds; a profile with aarch64 partitions comes after
		r.ops.needed = []string{"frpc-aarch64", "frpc-x86_64", "hb-agent-aarch64", "hb-agent-x86_64"}
		writeBuildFile(t, filepath.Join(r.l.agentBuildsDir(), "hb-agent-aarch64"), "agent build 1 for aarch64")
		writeBuildFile(t, filepath.Join(r.l.agentBuildsDir(), "frpc-aarch64"), "frpc build 1 for aarch64")
		rep, err := r.upgrade(t, "", r.manifests)
		if err != nil {
			t.Fatal(err)
		}
		if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "live" || !slices.Contains(info.AgentBuilds.Files, "hb-agent-aarch64") {
			t.Errorf("the backup's agent builds: %+v; want the live ones, aarch64's among them", info.AgentBuilds)
		}
		if !slices.ContainsFunc(rep.Warnings, func(w string) bool {
			return strings.Contains(w, "it lacks frpc-aarch64, hb-agent-aarch64, which the stack needs")
		}) {
			t.Errorf("the upgrade does not warn that the copy lacks aarch64's builds: %q", rep.Warnings)
		}
	})
}

// The builds a stack needs are its partitions' cpuArchs' agent and frpc builds, each once, and their Envoy builds
// with a router: the set the builds check reads.
func TestNeededBuildNames(t *testing.T) {
	refs := []partitionArch{{"helios", "gpu", "aarch64"}, {"athena", "a100", "x86_64"}, {"helios", "cpu", "x86_64"}}
	if got, want := neededBuildNames(refs, false), []string{"frpc-aarch64", "frpc-x86_64", "hb-agent-aarch64", "hb-agent-x86_64"}; !slices.Equal(got, want) {
		t.Errorf("without a router: %v, want %v", got, want)
	}
	if got, want := neededBuildNames(refs, true), []string{"envoy-aarch64", "envoy-x86_64", "frpc-aarch64", "frpc-x86_64", "hb-agent-aarch64", "hb-agent-x86_64"}; !slices.Equal(got, want) {
		t.Errorf("with a router: %v, want %v", got, want)
	}
	if got := neededBuildNames(nil, true); len(got) != 0 {
		t.Errorf("no profiles: %v, want none", got)
	}
}

// TestUpgrade's build-only leg (cmd/hpcburst, a k3s test) at unit level: a host with no PlatformProfiles, so nothing is
// needed, whose up ran no agent builds, so the copy of the agent builds that ran is empty; a build-only upgrade (a new
// controller) takes that copy, from "ran", with no warning: whole, since the stack needs nothing.
func TestBuildOnlyUpgradeOfAHostThatNeedsNoBuildsTakesItsEmptyCopy(t *testing.T) {
	r := newUpgradeRig(t)
	r.ops.needed = []string{}
	for _, p := range []string{r.agent, r.frpc} {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	upTail(t, r, nil)
	checkRanCopy(t, r.l, map[string]string{})
	replaceByRename(t, r.ctl, "controller build 2")
	rep, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "ran" {
		t.Errorf("the build-only upgrade's backup.json: %+v; want the agent builds that ran", info.AgentBuilds)
	}
	if slices.ContainsFunc(rep.Warnings, func(w string) bool { return strings.Contains(w, "agent builds that ran") }) {
		t.Errorf("the upgrade warned about the copy: %q", rep.Warnings)
	}
}
