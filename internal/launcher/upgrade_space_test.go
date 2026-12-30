package launcher

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The upgrade's space check counts the backup of the API store (HBEP-11, amended 2026-12-30): backupStore writes it
// after the host has stopped, so a host short of space for it must be refused before anything stops, not fail
// mid-backup. These tests size the store by files whose apparent sizes are written out here, never by the function
// that sizes it.

// sizedStoreBytes is what putSizedStore's store backs up: a 6 MiB state.db, a 1 MiB state.db-wal and a 1 MiB server
// token.
const sizedStoreBytes = 8 << 20

// putSizedStore makes the host's store the one sizedStoreBytes adds up, each file sparse (setSize), so it takes no
// disk. Beside them in data/server/db, a symbolic link to a 5 MiB file and a directory holding a 5 MiB file, which
// the backup does not copy and so the check must not count: counted, they would refuse an upgrade that fits.
func putSizedStore(t *testing.T, l layout) {
	t.Helper()
	putStore(t, l, "v1", "tok", "wal")
	setSize(t, l.storeDB(), 6<<20)
	setSize(t, l.storeDB()+"-wal", 1<<20)
	setSize(t, l.tokenFile(), 1<<20)
	other := filepath.Join(t.TempDir(), "not-the-store")
	if err := os.WriteFile(other, []byte("not the store"), 0o600); err != nil {
		t.Fatal(err)
	}
	setSize(t, other, 5<<20)
	if err := os.Symlink(other, filepath.Join(l.sqliteDir(), "state.db-link")); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(l.sqliteDir(), "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "big"), []byte("not the store"), 0o600); err != nil {
		t.Fatal(err)
	}
	setSize(t, filepath.Join(sub, "big"), 5<<20)
}

// spaceRig is an upgrade rig whose store is putSizedStore's, with a changed build, so the upgrade runs with
// --manifests. agents says which agent builds it has: "none", 0-byte builds, so the agent builds' copies are 0 B and
// the store's backup is all that is written; "same", a 2 MiB agent and a 1 MiB frpc that the last start ran (a 3 MiB
// backup copy) and a new controller; "new", the same that ran, then a new 4 MiB agent (a 5 MiB refreshed copy).
func spaceRig(t *testing.T, agents string) *upgradeRig {
	t.Helper()
	r := newUpgradeRig(t)
	putSizedStore(t, r.l)
	agent, frpc := int64(2<<20), int64(1<<20)
	if agents == "none" {
		agent, frpc = 0, 0
	}
	setSize(t, r.agent, agent)
	setSize(t, r.frpc, frpc)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	if _, err := r.l.keepRanBuilds(); err != nil {
		t.Fatal(err)
	}
	if agents == "new" {
		replaceByRename(t, r.agent, "agent build 2")
		setSize(t, r.agent, 4<<20)
	} else {
		replaceByRename(t, r.ctl, "controller build 2")
	}
	return r
}

func (r *upgradeRig) upgradeOn(t *testing.T, d diskReader) error {
	t.Helper()
	_, err := Upgrade(t.Context(), UpgradeOptions{StateDir: r.l.dir, BinDir: t.TempDir(), ManifestsDir: r.manifests,
		supervisorArgv: []string{"/bin/true"}, ops: r.ops, disk: d})
	return err
}

// refusedBeforeStop checks a refusal that names each of says, and that nothing ran past the binary's resolution: no
// health check, no stop, no backup.
func refusedBeforeStop(t *testing.T, r *upgradeRig, err error, says ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("not refused")
	}
	for _, w := range append([]string{"nothing was stopped"}, says...) {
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

// Without the event log, the state directory's file system must hold the store's backup (8 MiB) and the agent builds'
// copies: free − store − backup − refresh < 0 refuses, naming each size. With no agent builds to copy, the store's
// backup alone decides; with new agents, the store's 8 MiB, the 3 MiB backup copy and the 5 MiB refreshed copy are
// 16 MiB: exactly that fits, one byte less refuses. The fake disk answers the state directory's free space alone.
func TestUpgradeSpaceCountsTheStoreBackup(t *testing.T) {
	const ran, live = 3 << 20, 5 << 20
	disk := func(r *upgradeRig, free int64) diskReader {
		d := newFakeDisk()
		d.set(map[string]int64{r.l.dir: free}, nil)
		return d
	}
	t.Run("no agent builds, one byte short of the store's backup", func(t *testing.T) {
		r := spaceRig(t, "none")
		err := r.upgradeOn(t, disk(r, sizedStoreBytes-1))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "0 B for the backup's copy", "0 B for the refreshed copy")
	})
	t.Run("no agent builds, room for the store's backup", func(t *testing.T) {
		r := spaceRig(t, "none")
		if err := r.upgradeOn(t, disk(r, sizedStoreBytes)); err != nil {
			t.Fatalf("refused with room for the store's backup: %v", err)
		}
	})
	t.Run("the same agents, room for their copy but not the store's backup", func(t *testing.T) {
		r := spaceRig(t, "same")
		err := r.upgradeOn(t, disk(r, ran))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "3 MiB for the backup's copy")
	})
	t.Run("new agents, one byte short of the store's backup and both copies", func(t *testing.T) {
		r := spaceRig(t, "new")
		err := r.upgradeOn(t, disk(r, sizedStoreBytes+ran+live-1))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "5 MiB for the refreshed copy")
	})
	t.Run("new agents, room for the store's backup and both copies", func(t *testing.T) {
		r := spaceRig(t, "new")
		if err := r.upgradeOn(t, disk(r, sizedStoreBytes+ran+live)); err != nil {
			t.Fatalf("refused with room for the store's backup and both copies: %v", err)
		}
	})
}

// With the durable log, the floor counts the store's backup on top of the log store's copy and the agent builds'
// copies: free + previous copy − log store − API store's backup − backup copy − refreshed copy, under the floor,
// refuses. With a 1 GiB floor, a 2 MiB log store, a 1 MiB previous copy, the 8 MiB store and new agents (3 MiB and
// 5 MiB), the upgrade needs 1 GiB + 2 MiB − 1 MiB + 8 MiB + 3 MiB + 5 MiB free: exactly that runs, one byte less is
// refused before anything stops, naming the store's backup. And the backup is written before the previous copy is
// removed, so a previous copy larger than the log's store earns no credit against it: with a 64 MiB previous copy
// and 1 GiB + 11 MiB − 1 free, the end state is 64 − 2 − 8 − 3 − 5 = 46 MiB over the free space, well over the
// floor, but the store's 8 MiB and the backup's 3 MiB copy, written first, leave one byte under it; that is refused,
// and 1 GiB + 11 MiB runs. The fake disk answers the log's paths alone, as the floor reads them.
func TestUpgradeFloorCountsTheStoreBackup(t *testing.T) {
	const floor, logStore, ran, live = 1 << 30, 2 << 20, 3 << 20, 5 << 20
	run := func(t *testing.T, free, prevCopy int64) (*upgradeRig, error) {
		r := spaceRig(t, "new")
		st := r.state(t)
		ports, err := st.Ports.WithEventLog()
		if err != nil {
			t.Fatal(err)
		}
		st.Ports, st.EventLog = ports, &EventLogConfig{Floor: floor}
		if err := r.l.saveState(st); err != nil {
			t.Fatal(err)
		}
		// The log's store as the copy after the stop finds it.
		if err := os.MkdirAll(filepath.Join(r.l.eventLogDir(), "jetstream"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(r.l.eventLogDir(), "jetstream", "1.blk"), []byte("an event"), 0o600); err != nil {
			t.Fatal(err)
		}
		d := newFakeDisk()
		d.set(map[string]int64{r.l.eventLogDir(): free}, map[string]int64{r.l.eventLogDir(): logStore, r.l.eventLogCopyDir(): prevCopy})
		return r, r.upgradeOn(t, d)
	}
	ranUpgrade := func(t *testing.T, r *upgradeRig, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("refused with exactly the floor left: %v", err)
		}
		if !slices.Contains(r.ops.steps, "stop") {
			t.Errorf("the upgrade ran %v, without the stop", r.ops.steps)
		}
	}
	const smallPrev = 1 << 20
	const need = floor + logStore - smallPrev + sizedStoreBytes + ran + live
	t.Run("one byte short", func(t *testing.T) {
		r, err := run(t, need-1, smallPrev)
		refusedBeforeStop(t, r, err, "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "5 MiB for the refreshed copy", "under the floor of 1 GiB")
	})
	t.Run("exactly the floor left", func(t *testing.T) {
		r, err := run(t, need, smallPrev)
		ranUpgrade(t, r, err)
	})
	const bigPrev = 64 << 20
	const needFirst = floor + sizedStoreBytes + ran
	t.Run("a large previous copy, one byte short before its removal", func(t *testing.T) {
		r, err := run(t, needFirst-1, bigPrev)
		refusedBeforeStop(t, r, err, "before the previous copy of the event log's store is removed", "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "under the floor of 1 GiB")
	})
	t.Run("a large previous copy, exactly the floor left before its removal", func(t *testing.T) {
		r, err := run(t, needFirst, bigPrev)
		ranUpgrade(t, r, err)
	})
}

// The store's backup is sized as backupStore copies it: the regular files of data/server/db and the server token,
// each by its apparent size, a link and a directory there neither copied nor counted. The backup then writes what
// was counted, file by file.
func TestStoreBackupSizeIsWhatTheBackupWrites(t *testing.T) {
	l := storeLayout(t)
	putSizedStore(t, l)
	n, err := storeBackupSize(l)
	if err != nil {
		t.Fatal(err)
	}
	if n != sizedStoreBytes {
		t.Errorf("the store's backup counts %d bytes, want %d: a 6 MiB state.db, a 1 MiB -wal and a 1 MiB token", n, sizedStoreBytes)
	}
	backup, err := backupStore(l, "v1.35.9+k3s1")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{"db/state.db": 6 << 20, "db/state.db-wal": 1 << 20, "token": 1 << 20}
	got := map[string]int64{}
	for _, rel := range []string{"db", "."} {
		ents, err := os.ReadDir(filepath.Join(backup, rel))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range ents {
			if e.IsDir() || e.Name() == backupInfoFile {
				continue
			}
			fi, err := e.Info()
			if err != nil {
				t.Fatal(err)
			}
			got[filepath.Join(rel, e.Name())] = fi.Size()
		}
	}
	for name, size := range want {
		if got[name] != size {
			t.Errorf("the backup's %s is %d bytes, want %d", name, got[name], size)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("the backup holds %s, which it does not copy", name)
		}
	}
	// No store file is refused before the backup would be, with the backup's own words.
	empty := storeLayout(t)
	if err := os.MkdirAll(empty.sqliteDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := storeBackupSize(empty); err == nil || !strings.Contains(err.Error(), "no store files found") {
		t.Errorf("an empty store sized as %v, want the backup's refusal", err)
	}
}
