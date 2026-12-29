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

// The upgrade's space check counts both copies of the agent builds it writes, before anything stops: the backup's
// copy of the builds that ran and the refreshed copy of the new builds. One byte short of both refuses, naming the
// sizes, with no step that reaches k3s past the binary's resolution and no backup; exactly both fits. With the copy
// equal to the live builds (only the controller changed), no refreshed copy is written, so only the backup's counts.
func TestUpgradeSpaceCountsBothBuildCopies(t *testing.T) {
	const ran, live = 100 << 20, 120 << 20
	run := func(t *testing.T, newAgents bool, free int64) (*upgradeRig, error) {
		r := newUpgradeRig(t)
		r.writeLastUp(t, lastUpSchema, r.recorded(t))
		if _, err := r.l.keepRanBuilds(); err != nil {
			t.Fatal(err)
		}
		if newAgents {
			replaceByRename(t, r.agent, "agent build 2")
		} else {
			replaceByRename(t, r.ctl, "controller build 2")
		}
		d := newFakeDisk()
		d.set(map[string]int64{r.l.dir: free}, map[string]int64{r.l.ranBuildsDir(): ran, r.l.agentBuildsDir(): live})
		_, err := Upgrade(t.Context(), UpgradeOptions{StateDir: r.l.dir, BinDir: t.TempDir(), ManifestsDir: r.manifests,
			supervisorArgv: []string{"/bin/true"}, ops: r.ops, disk: d})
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
		r, err := run(t, true, ran+live-1)
		refused(t, r, err, "100 MiB for the backup's copy", "120 MiB for the refreshed copy")
	})
	t.Run("new agents, room for both copies", func(t *testing.T) {
		if _, err := run(t, true, ran+live); err != nil {
			t.Fatalf("refused with room for both copies: %v", err)
		}
	})
	t.Run("the same agents, room for the backup's copy alone", func(t *testing.T) {
		if _, err := run(t, false, ran); err != nil {
			t.Fatalf("refused with room for the one copy written: %v", err)
		}
	})
	t.Run("the same agents, one byte short of the backup's copy", func(t *testing.T) {
		r, err := run(t, false, ran-1)
		refused(t, r, err, "100 MiB for the backup's copy", "0 B for the refreshed copy")
	})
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
