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

// The floor without the event log is log rotation's: the larger of 256 MiB and 1% of the file system, which the tests
// write out for both of its arms. A 10 GiB file system has 1% = 107,374,182 bytes (about 102 MiB), under 256 MiB, so
// its floor is 256 MiB; a 100 GiB one has 1% = 1 GiB exactly, over 256 MiB, so its floor is 1 GiB.
const (
	smallFS, smallFloor = 10 << 30, 256 << 20
	bigFS, bigFloor     = 100 << 30, 1 << 30
)

// stateDirDisk is a fake disk that answers the state directory's free space and its file system's size, and nothing
// else: a path that is not the state directory's fails the test.
func stateDirDisk(r *upgradeRig, free, total int64) *fakeDisk {
	d := newFakeDisk()
	d.set(map[string]int64{r.l.dir: free}, nil)
	d.setTotal(map[string]int64{r.l.dir: total})
	return d
}

// Without the event log, the state directory's file system must hold the store's backup (8 MiB) and the agent builds'
// copies and still leave the floor: free − store − backup − refresh < floor refuses, naming each size and the floor.
// With no agent builds to copy, the store's backup alone counts; with new agents, the store's 8 MiB, the 3 MiB backup
// copy and the 5 MiB refreshed copy are 16 MiB. On a 10 GiB file system, whose floor is 256 MiB, exactly the sizes and
// the floor fits and one byte less refuses; so does a disk that would end exactly at zero, or one byte above it, since
// the old rule stopped at zero and left a shared disk empty. On a 100 GiB file system the floor is 1 GiB: 256 MiB left
// is refused, and exactly 1 GiB runs. The fake disk answers the state directory's free space and file system size
// alone.
func TestUpgradeSpaceCountsTheStoreBackup(t *testing.T) {
	const ran, live = 3 << 20, 5 << 20
	const floorWords = "the larger of 256 MiB and 1% of the file system"
	t.Run("no agent builds, one byte short of the store's backup and the floor", func(t *testing.T) {
		r := spaceRig(t, "none")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+smallFloor-1, smallFS))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "0 B for the backup's copy", "0 B for the refreshed copy",
			"under the floor of 256.0 MiB", floorWords)
	})
	t.Run("no agent builds, room for the store's backup and the floor", func(t *testing.T) {
		r := spaceRig(t, "none")
		if err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+smallFloor, smallFS)); err != nil {
			t.Fatalf("refused with room for the store's backup and the floor: %v", err)
		}
	})
	t.Run("no agent builds, one byte above zero left, under the floor", func(t *testing.T) {
		r := spaceRig(t, "none")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+1, smallFS))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "is 1 B,", "under the floor of 256.0 MiB", floorWords)
	})
	t.Run("no agent builds, exactly zero left", func(t *testing.T) {
		r := spaceRig(t, "none")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes, smallFS))
		refusedBeforeStop(t, r, err, "do not fit", "is 0 B,", "under the floor of 256.0 MiB", floorWords)
	})
	t.Run("the same agents, room for their copy and the floor but not the store's backup", func(t *testing.T) {
		r := spaceRig(t, "same")
		err := r.upgradeOn(t, stateDirDisk(r, ran+smallFloor, smallFS))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "under the floor of 256.0 MiB")
	})
	t.Run("new agents, one byte short of the store's backup, both copies and the floor", func(t *testing.T) {
		r := spaceRig(t, "new")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+ran+live+smallFloor-1, smallFS))
		refusedBeforeStop(t, r, err, "do not fit", "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "5 MiB for the refreshed copy",
			"under the floor of 256.0 MiB", floorWords)
	})
	t.Run("new agents, room for the store's backup, both copies and the floor", func(t *testing.T) {
		r := spaceRig(t, "new")
		if err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+ran+live+smallFloor, smallFS)); err != nil {
			t.Fatalf("refused with room for the store's backup, both copies and the floor: %v", err)
		}
	})
	t.Run("new agents, one byte above zero left, under the floor", func(t *testing.T) {
		r := spaceRig(t, "new")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+ran+live+1, smallFS))
		refusedBeforeStop(t, r, err, "do not fit", "is 1 B,", "under the floor of 256.0 MiB", floorWords)
	})
	t.Run("a 100 GiB file system, the floor is 1 GiB: 256 MiB left is refused", func(t *testing.T) {
		r := spaceRig(t, "none")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+smallFloor, bigFS))
		refusedBeforeStop(t, r, err, "do not fit", "under the floor of 1.0 GiB", floorWords)
	})
	t.Run("a 100 GiB file system, one byte short of 1 GiB left", func(t *testing.T) {
		r := spaceRig(t, "none")
		err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+bigFloor-1, bigFS))
		refusedBeforeStop(t, r, err, "do not fit", "under the floor of 1.0 GiB", floorWords)
	})
	t.Run("a 100 GiB file system, exactly 1 GiB left", func(t *testing.T) {
		r := spaceRig(t, "none")
		if err := r.upgradeOn(t, stateDirDisk(r, sizedStoreBytes+bigFloor, bigFS)); err != nil {
			t.Fatalf("refused with exactly the 1 GiB floor left: %v", err)
		}
	})
}

// With the durable log and new agents, spaceRig's upgrade writes beside the 8 MiB store's backup a 3 MiB copy of the
// agent builds that ran and a 5 MiB refreshed copy, and copies the log's store, which is 2 MiB.
const logStoreBytes, ranCopyBytes, liveCopyBytes = 2 << 20, 3 << 20, 5 << 20

// upgradeWithLog runs spaceRig's upgrade (new agents) on a host with the durable log, whose floor is logFloor, the
// previous copy prevCopy bytes, and the log's store's file system total bytes with free bytes of them left; the fake
// disk answers the log's paths alone, as the floor reads them.
func upgradeWithLog(t *testing.T, logFloor, total, free, prevCopy int64) (*upgradeRig, error) {
	t.Helper()
	r := spaceRig(t, "new")
	st := r.state(t)
	ports, err := st.Ports.WithEventLog()
	if err != nil {
		t.Fatal(err)
	}
	st.Ports, st.EventLog = ports, &EventLogConfig{Floor: logFloor}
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
	d.set(map[string]int64{r.l.eventLogDir(): free}, map[string]int64{r.l.eventLogDir(): logStoreBytes, r.l.eventLogCopyDir(): prevCopy})
	d.setTotal(map[string]int64{r.l.eventLogDir(): total})
	return r, r.upgradeOn(t, d)
}

func ranUpgrade(t *testing.T, r *upgradeRig, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("refused with exactly the floor left: %v", err)
	}
	if !slices.Contains(r.ops.steps, "stop") {
		t.Errorf("the upgrade ran %v, without the stop", r.ops.steps)
	}
}

// With the durable log, the floor counts the store's backup on top of the log store's copy and the agent builds'
// copies: free + previous copy − log store − API store's backup − backup copy − refreshed copy, under the floor,
// refuses. With a 1 GiB log floor on a 10 GiB file system (whose shared-disk floor, 256 MiB, is the lower), a 2 MiB
// log store, a 1 MiB previous copy, the 8 MiB store and new agents (3 MiB and 5 MiB), the upgrade needs
// 1 GiB + 2 MiB − 1 MiB + 8 MiB + 3 MiB + 5 MiB free: exactly that runs, one byte less is refused before anything
// stops, naming the store's backup. And the backup is written before the previous copy is removed, so a previous
// copy larger than the log's store earns no credit against it: with a 64 MiB previous copy and 1 GiB + 11 MiB − 1
// free, the end state is 64 − 2 − 8 − 3 − 5 = 46 MiB over the free space, well over the floor, but the store's 8 MiB
// and the backup's 3 MiB copy, written first, leave one byte under it; that is refused, and 1 GiB + 11 MiB runs.
func TestUpgradeFloorCountsTheStoreBackup(t *testing.T) {
	const floor = 1 << 30
	const smallPrev = 1 << 20
	const need = floor + logStoreBytes - smallPrev + sizedStoreBytes + ranCopyBytes + liveCopyBytes
	t.Run("one byte short", func(t *testing.T) {
		r, err := upgradeWithLog(t, floor, smallFS, need-1, smallPrev)
		refusedBeforeStop(t, r, err, "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "5 MiB for the refreshed copy", "under the floor of 1 GiB")
	})
	t.Run("exactly the floor left", func(t *testing.T) {
		r, err := upgradeWithLog(t, floor, smallFS, need, smallPrev)
		ranUpgrade(t, r, err)
	})
	const bigPrev = 64 << 20
	const needFirst = floor + sizedStoreBytes + ranCopyBytes
	t.Run("a large previous copy, one byte short before its removal", func(t *testing.T) {
		r, err := upgradeWithLog(t, floor, smallFS, needFirst-1, bigPrev)
		refusedBeforeStop(t, r, err, "before the previous copy of the event log's store is removed", "8 MiB for the backup of the API store", "3 MiB for the backup's copy", "under the floor of 1 GiB")
	})
	t.Run("a large previous copy, exactly the floor left before its removal", func(t *testing.T) {
		r, err := upgradeWithLog(t, floor, smallFS, needFirst, bigPrev)
		ranUpgrade(t, r, err)
	})
}

// With the durable log, the floor is the larger of the log's own and the shared-disk floor (the larger of 256 MiB and
// 1% of the file system), in both bounds: an operator's low --event-log-floor never lets the upgrade go under the
// shared disk's. On a 100 GiB file system the shared-disk floor is 1 GiB (1% = 1 GiB exactly); the log floor here is
// 100 MiB, so the end state needs 1 GiB + 2 MiB − 1 MiB + 8 MiB + 3 MiB + 5 MiB = 1 GiB + 17 MiB free (the log floor
// alone would need 100 MiB + 17 MiB): one byte under that is refused naming both floors, and exactly that runs, with
// the 100 MiB log floor far below it. The same holds before the previous copy's removal, with a 64 MiB previous copy:
// 1 GiB + 8 MiB + 3 MiB = 1 GiB + 11 MiB free runs and one byte less is refused. And a large log floor still governs:
// 15 GB on a 20 GiB file system (1% = 214,748,364 bytes, under 256 MiB, so the shared-disk floor is 256 MiB, and the
// file system is bigger than the free space the row sets) needs 15 GB + 17 MiB free. The file system's size is read of
// the log's store, and one that cannot be read is refused before anything stops.
func TestUpgradeFloorIsTheLargerOfTheLogsAndTheSharedDisks(t *testing.T) {
	const lowLogFloor, hugeLogFloor = 100 << 20, 15_000_000_000
	const midFS = 20 << 30 // shared-disk floor 256 MiB, and more bytes than hugeLogFloor + endNeed
	const smallPrev, bigPrev = 1 << 20, 64 << 20
	const endNeed = logStoreBytes - smallPrev + sizedStoreBytes + ranCopyBytes + liveCopyBytes // beyond the floor: 17 MiB
	const midNeed = sizedStoreBytes + ranCopyBytes                                             // beyond the floor: 11 MiB
	both := []string{"the larger of the event log's floor (100 MiB) and the shared-disk floor (1.0 GiB, the larger of 256 MiB and 1% of the file system)", "under the floor of 1.0 GiB"}
	t.Run("the shared-disk floor, one byte short at the end", func(t *testing.T) {
		r, err := upgradeWithLog(t, lowLogFloor, bigFS, bigFloor+endNeed-1, smallPrev)
		refusedBeforeStop(t, r, err, both...)
		if strings.Contains(err.Error(), "lower --event-log-floor") {
			t.Errorf("the refusal tells the operator to lower the log's floor, which is not the one that binds: %v", err)
		}
	})
	t.Run("the shared-disk floor, exactly left at the end", func(t *testing.T) {
		r, err := upgradeWithLog(t, lowLogFloor, bigFS, bigFloor+endNeed, smallPrev)
		ranUpgrade(t, r, err)
	})
	t.Run("the shared-disk floor, one byte short before the previous copy's removal", func(t *testing.T) {
		r, err := upgradeWithLog(t, lowLogFloor, bigFS, bigFloor+midNeed-1, bigPrev)
		refusedBeforeStop(t, r, err, append([]string{"before the previous copy of the event log's store is removed"}, both...)...)
	})
	t.Run("the shared-disk floor, exactly left before the previous copy's removal", func(t *testing.T) {
		r, err := upgradeWithLog(t, lowLogFloor, bigFS, bigFloor+midNeed, bigPrev)
		ranUpgrade(t, r, err)
	})
	t.Run("a large log floor still governs, one byte short", func(t *testing.T) {
		r, err := upgradeWithLog(t, hugeLogFloor, midFS, hugeLogFloor+endNeed-1, smallPrev)
		refusedBeforeStop(t, r, err, "the larger of the event log's floor (15 GB) and the shared-disk floor (256.0 MiB, the larger of 256 MiB and 1% of the file system)", "under the floor of 15 GB", "lower --event-log-floor")
	})
	t.Run("a large log floor still governs, exactly left", func(t *testing.T) {
		r, err := upgradeWithLog(t, hugeLogFloor, midFS, hugeLogFloor+endNeed, smallPrev)
		ranUpgrade(t, r, err)
	})
	t.Run("a file system whose size cannot be read", func(t *testing.T) {
		r := spaceRig(t, "new")
		st := r.state(t)
		ports, err := st.Ports.WithEventLog()
		if err != nil {
			t.Fatal(err)
		}
		st.Ports, st.EventLog = ports, &EventLogConfig{Floor: lowLogFloor}
		if err := r.l.saveState(st); err != nil {
			t.Fatal(err)
		}
		d := newFakeDisk()
		d.set(map[string]int64{r.l.eventLogDir(): 1 << 40}, map[string]int64{r.l.eventLogDir(): logStoreBytes, r.l.eventLogCopyDir(): smallPrev})
		refusedBeforeStop(t, r, r.upgradeOn(t, d), "the size of the event log's store's file system")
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
