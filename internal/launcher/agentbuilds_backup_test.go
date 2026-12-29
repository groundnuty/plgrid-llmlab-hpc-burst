package launcher

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// inodeOf is a file's device and inode.
func inodeOf(t *testing.T, path string) (dev, ino uint64) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st := fi.Sys().(*syscall.Stat_t)
	return uint64(st.Dev), st.Ino
}

// readBackupJSON reads a backup's backup.json.
func readBackupJSON(t *testing.T, backup string) backupInfo {
	t.Helper()
	var info backupInfo
	if err := json.Unmarshal([]byte(fileText(t, filepath.Join(backup, backupInfoFile))), &info); err != nil {
		t.Fatal(err)
	}
	return info
}

// The upgrade's backup holds the agent builds (HBEP-11, amended 2026-12-29), as copies, never hard links: a build
// written over an existing one the way each real writer writes leaves the backup's bytes as they were. The
// truncating write (cp onto the file, as docs/quickstart.md installs the release archive's builds, and os.WriteFile,
// as the rehearsal's harness places them) is the one a hard link would not survive; the rename (hack/build-agents.sh,
// hack/fetch-frp.sh and hack/fetch-envoy.sh, mv -fT) is the other. The backup lists the builds apart from its store
// files, which an earlier restore checks one by one, and holds no file that is no build.
func TestBackupCopiesTheAgentBuilds(t *testing.T) {
	f := newBuildFixture(t)
	putStore(t, f.l, "v1", "tok", "")
	writeBuildFile(t, filepath.Join(f.l.agentBuildsDir(), ".envoy.part.x1"), "a fetch script's partial download")
	writeBuildFile(t, filepath.Join(f.l.agentBuildsDir(), "README"), "no build")
	backup, err := backupStore(f.l, "v1.35.9+k3s1")
	if err != nil {
		t.Fatal(err)
	}
	info := readBackupJSON(t, backup)
	if info.AgentBuilds == nil || !slices.Equal(info.AgentBuilds.Files, []string{"frpc-x86_64", "hb-agent-x86_64"}) {
		t.Fatalf("backup.json lists the agent builds %+v, want frpc-x86_64 and hb-agent-x86_64", info.AgentBuilds)
	}
	for _, f := range info.Files {
		if f != "token" && !strings.HasPrefix(f, "db/") {
			t.Errorf("backup.json's files hold %q, which an earlier restore refuses", f)
		}
	}
	saved := map[string]string{"hb-agent-x86_64": "agent build 1", "frpc-x86_64": "frpc build 1"}
	for name, want := range saved {
		p := filepath.Join(backup, backupAgentBuildsDir, name)
		if got := fileText(t, p); got != want {
			t.Errorf("the backup's %s holds %q, want %q", name, got, want)
		}
		if fi, err := os.Stat(p); err != nil || fi.Mode().Perm() != 0o755 {
			t.Errorf("the backup's %s: %v, %v; want mode 755, as the build", name, fi, err)
		}
	}
	for _, name := range []string{".envoy.part.x1", "README"} {
		if _, err := os.Stat(filepath.Join(backup, backupAgentBuildsDir, name)); !os.IsNotExist(err) {
			t.Errorf("the backup holds %s, which is no build: %v", name, err)
		}
	}
	// A copy has its own inode. The backups and the builds share the state directory's file system here, so a hard
	// link would share the inode: the check can tell the two apart.
	liveDev, liveIno := inodeOf(t, f.agent)
	bakDev, bakIno := inodeOf(t, filepath.Join(backup, backupAgentBuildsDir, "hb-agent-x86_64"))
	if liveDev != bakDev {
		t.Fatalf("the builds and the backup are on two file systems here (%d, %d): the inode check would prove nothing", liveDev, bakDev)
	}
	if liveIno == bakIno {
		t.Errorf("the backup's agent build is the live build's inode %d: a hard link, which a write in place rewrites", liveIno)
	}
	// Each writer's way over the live builds.
	writeBuildFile(t, f.agent, "agent build 2")
	if _, ino := inodeOf(t, f.agent); ino != liveIno {
		t.Fatalf("the write in place made a new inode (%d, was %d): it is not the write it stands for", ino, liveIno)
	}
	replaceByRename(t, f.frpc, "frpc build 2")
	for name, want := range saved {
		if got := fileText(t, filepath.Join(backup, backupAgentBuildsDir, name)); got != want {
			t.Errorf("after a new build over the live one, the backup's %s holds %q, want %q", name, got, want)
		}
	}
}

// restore puts the backup's agent builds back: the old bytes and mode, and the current version of each build they
// replace copied aside with the store, not deleted; a live build the backup lacks is kept, so a restore never leaves
// the agent builds worse than it found them. The new builds are written both ways a writer writes.
func TestRestorePutsTheBackupsAgentBuildsBack(t *testing.T) {
	f := newBuildFixture(t)
	putStore(t, f.l, "v1", "tok1", "")
	backup, err := backupStore(f.l, "v1.35.9+k3s1")
	if err != nil {
		t.Fatal(err)
	}
	putStore(t, f.l, "v2", "tok2", "")
	if err := f.l.saveStoreVersion("v1.35.9+k3s1", "upgrade"); err != nil {
		t.Fatal(err)
	}
	writeBuildFile(t, f.agent, "agent build 2")
	replaceByRename(t, f.frpc, "frpc build 2")
	envoy := filepath.Join(f.l.agentBuildsDir(), "envoy-x86_64")
	writeBuildFile(t, envoy, "envoy build 2")

	rep, err := Restore(RestoreOptions{StateDir: f.l.dir, Backup: backup})
	if err != nil {
		t.Fatal(err)
	}
	if fileText(t, f.l.storeDB()) != "v1" {
		t.Error("the store was not restored")
	}
	ents, err := os.ReadDir(f.l.agentBuildsDir())
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range ents {
		names = append(names, e.Name())
	}
	if !slices.Equal(names, []string{"envoy-x86_64", "frpc-x86_64", "hb-agent-x86_64"}) {
		t.Errorf("after the restore the agent-builds directory holds %v, want the backup's frpc-x86_64 and hb-agent-x86_64, and the live envoy-x86_64 it lacks", names)
	}
	if got := fileText(t, envoy); got != "envoy build 2" {
		t.Errorf("the live build the backup lacks holds %q after the restore, want it kept", got)
	}
	for p, want := range map[string]string{f.agent: "agent build 1", f.frpc: "frpc build 1"} {
		if got := fileText(t, p); got != want {
			t.Errorf("%s holds %q after the restore, want the backup's %q", p, got, want)
		}
		if fi, err := os.Stat(p); err != nil || fi.Mode().Perm() != 0o755 {
			t.Errorf("%s after the restore: %v, %v; want mode 755", p, fi, err)
		}
	}
	aside := filepath.Join(rep.Replaced, backupAgentBuildsDir)
	for name, want := range map[string]string{"hb-agent-x86_64": "agent build 2", "frpc-x86_64": "frpc build 2"} {
		if got := fileText(t, filepath.Join(aside, name)); got != want {
			t.Errorf("the replaced %s holds %q, want %q", name, got, want)
		}
	}
	if _, err := os.Stat(filepath.Join(aside, "envoy-x86_64")); !os.IsNotExist(err) {
		t.Errorf("the build the backup lacks went aside: %v", err)
	}
	if !strings.Contains(rep.AgentBuilds, "restored 2 agent builds") || !strings.Contains(rep.AgentBuilds, "keeping the 1 live builds the backup lacks") ||
		!strings.Contains(rep.AgentBuilds, aside) {
		t.Errorf("the report says %q", rep.AgentBuilds)
	}
	left, _ := filepath.Glob(filepath.Join(f.l.agentBuildsDir(), ".*.restore-*"))
	if len(left) != 0 {
		t.Errorf("the restore left %v", left)
	}
}

// A backup taken before the upgrade backed the agent builds up restores as before, store and token, and leaves the
// agent builds as they are, with a warning that its agent builds were not in it.
func TestRestoreOfABackupWithoutAgentBuildsWarns(t *testing.T) {
	f := newBuildFixture(t)
	putStore(t, f.l, "v1", "tok1", "")
	backup, err := backupStore(f.l, "v1.35.9+k3s1")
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
	putStore(t, f.l, "v2", "tok2", "")
	writeBuildFile(t, f.agent, "agent build 2")

	rep, err := Restore(RestoreOptions{StateDir: f.l.dir, Backup: backup})
	if err != nil {
		t.Fatal(err)
	}
	if fileText(t, f.l.storeDB()) != "v1" || fileText(t, f.l.tokenFile()) != "tok1" {
		t.Error("the store or the token was not restored")
	}
	if !strings.Contains(rep.AgentBuilds, "the backup holds no agent builds") || !strings.Contains(rep.AgentBuilds, f.l.agentBuildsDir()) {
		t.Errorf("the report says %q; want the warning naming the agent-builds directory", rep.AgentBuilds)
	}
	if got := fileText(t, f.agent); got != "agent build 2" {
		t.Errorf("the agent build holds %q, want it left as it was", got)
	}
	if _, err := os.Stat(filepath.Join(rep.Replaced, backupAgentBuildsDir)); !os.IsNotExist(err) {
		t.Errorf("the agent builds were moved aside: %v", err)
	}
}

// A backup.json that lists an agent build which is no file name, or one the backup lacks, is refused before
// anything changes.
func TestRestoreRefusesABackupWithBadAgentBuilds(t *testing.T) {
	for _, c := range []struct {
		name  string
		files []string
	}{
		{"a path", []string{"../hb-agent-x86_64"}},
		{"a build the backup lacks", []string{"hb-agent-aarch64"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newBuildFixture(t)
			putStore(t, f.l, "v1", "tok1", "")
			backup, err := backupStore(f.l, "v1.35.9+k3s1")
			if err != nil {
				t.Fatal(err)
			}
			info := readBackupJSON(t, backup)
			info.AgentBuilds.Files = c.files
			b, _ := json.Marshal(info)
			if err := os.WriteFile(filepath.Join(backup, backupInfoFile), b, 0o600); err != nil {
				t.Fatal(err)
			}
			putStore(t, f.l, "v2", "tok2", "")
			if _, err := Restore(RestoreOptions{StateDir: f.l.dir, Backup: backup}); err == nil || !strings.Contains(err.Error(), "agent build") {
				t.Fatalf("restore: %v; want a refusal naming the agent build", err)
			}
			if fileText(t, f.l.storeDB()) != "v2" || fileText(t, f.agent) != "agent build 1" {
				t.Error("a refused restore changed the store or the agent builds")
			}
		})
	}
}
