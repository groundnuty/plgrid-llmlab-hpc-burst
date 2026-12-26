package launcher

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Port bases of these tests, each a block no other test or live stack uses.
const (
	resumeTestBase        = 29860
	unfinishedTestBase    = 29880
	resumeUpgradeTestBase = 29900
)

// plentyFree is the preflight's free-space seam for these tests: the development VM's own disk
// would otherwise add a warning that says nothing about a resume.
func plentyFree(string) (int64, error) { return 100 * gb, nil }

// A start that succeeded keeps its options; after down, up from them starts the stack with the
// same port block and nice value, compared with this test's own literals (HBEP-11, Test plan,
// Resuming a stopped stack). It runs in CI's launcher-k3s job.
func TestResumeAfterDownStartsWithTheKeptOptions(t *testing.T) {
	t.Parallel()
	bins := k3sBinDir(t)
	guardRoot(t)
	sd := filepath.Join(shortDir(t), "st")
	ctx := context.Background()
	if _, err := Up(ctx, UpOptions{StateDir: sd, BinDir: bins, PortBase: resumeTestBase, Nice: 9, ReadyTimeout: 3 * time.Minute,
		Log: testLog{t}, Preflight: true, preflightFree: plentyFree}); err != nil {
		t.Fatal(err)
	}
	downOnCleanup(t, sd) // whatever runs at the end; the downs below leave nothing for it when they fail
	lu, err := ReadLastUp(sd)
	if err != nil {
		t.Fatalf("a successful up kept no options: %v", err)
	}
	if lu.WrittenBy != "up" || lu.PortBase != resumeTestBase || lu.Nice != 9 {
		t.Fatalf("kept options: by %q, port base %d, nice %d; want up, %d, 9", lu.WrittenBy, lu.PortBase, lu.Nice, resumeTestBase)
	}
	if _, err := Down(ctx, DownOptions{StateDir: sd, Grace: 20 * time.Second, Log: testLog{t}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(sd, LastUpFileName)); err != nil {
		t.Fatalf("down removed %s: %v", LastUpFileName, err)
	}
	lu, err = ReadLastUp(sd)
	if err != nil {
		t.Fatal(err)
	}
	o := lu.Options(sd)
	o.ReadyTimeout, o.Log, o.Preflight, o.preflightFree = 3*time.Minute, testLog{t}, true, plentyFree
	if _, err := Up(ctx, o); err != nil {
		t.Fatalf("resume: %v", err)
	}
	l, err := newLayout(sd)
	if err != nil {
		t.Fatal(err)
	}
	st, err := l.loadState()
	if err != nil || st == nil {
		t.Fatalf("the resumed stack's record: %v", err)
	}
	if st.Ports.Base() != resumeTestBase || st.Nice != 9 {
		t.Errorf("the resumed stack runs with port base %d and nice %d; want %d and 9", st.Ports.Base(), st.Nice, resumeTestBase)
	}

	// After a crash: k3s is killed and its record stays, stale. A resume replaces the record, as up
	// does, and starts with the kept options.
	pid := st.Procs[0].PID
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(30 * time.Second); syscall.Kill(pid, 0) == nil; time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("k3s pid %d did not exit after SIGKILL", pid)
		}
	}
	// The kept options are read again from the file, as a resume after a crash reads them, beside the
	// stale record.
	if _, err := os.Stat(l.stateFile()); err != nil {
		t.Fatalf("the crash left no stale record to replace: %v", err)
	}
	lu, err = ReadLastUp(sd)
	if err != nil {
		t.Fatalf("after a crash: %v", err)
	}
	o = lu.Options(sd)
	o.ReadyTimeout, o.Log, o.Preflight, o.preflightFree = 3*time.Minute, testLog{t}, true, plentyFree
	if _, err := Up(ctx, o); err != nil {
		t.Fatalf("resume after a crash: %v", err)
	}
	if st, err = l.loadState(); err != nil || st == nil || st.Ports.Base() != resumeTestBase || st.Nice != 9 {
		t.Errorf("after a crash, the resumed record: %+v, %v; want port base %d and nice 9", st, err, resumeTestBase)
	}
}

// A start that never finished writes no last-up.json on a new stack, and leaves an earlier one as
// it was: the record is written before readiness, the kept options only after it.
func TestAStartThatNeverFinishedKeepsNoOptions(t *testing.T) {
	t.Parallel()
	bins := k3sBinDir(t)
	guardRoot(t)
	ctx := context.Background()

	fresh := filepath.Join(shortDir(t), "st")
	_, err := Up(ctx, UpOptions{StateDir: fresh, BinDir: bins, PortBase: unfinishedTestBase, ReadyTimeout: time.Millisecond, Log: testLog{t}})
	if err == nil {
		_, _ = Down(ctx, DownOptions{StateDir: fresh, Grace: 20 * time.Second, Log: testLog{t}})
		t.Fatal("an up with a readiness timeout of 1 ms succeeded")
	}
	if _, err := os.Stat(filepath.Join(fresh, LastUpFileName)); !os.IsNotExist(err) {
		t.Errorf("a start that never finished kept its options: %v", err)
	}

	earlier := filepath.Join(shortDir(t), "st")
	if err := os.MkdirAll(earlier, 0o700); err != nil { // an earlier start made it; up would too
		t.Fatal(err)
	}
	l, err := newLayout(earlier)
	if err != nil {
		t.Fatal(err)
	}
	lu, err := lastUpFrom(keptState(t), bins, false, "up", time.Date(2026, 12, 26, 21, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.saveLastUp(lu); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(l.lastUpFile())
	if _, err := Up(ctx, UpOptions{StateDir: earlier, BinDir: bins, PortBase: unfinishedTestBase, ReadyTimeout: time.Millisecond, Log: testLog{t}}); err == nil {
		_, _ = Down(ctx, DownOptions{StateDir: earlier, Grace: 20 * time.Second, Log: testLog{t}})
		t.Fatal("an up with a readiness timeout of 1 ms succeeded")
	}
	if after, err := os.ReadFile(l.lastUpFile()); err != nil || string(after) != string(before) {
		t.Errorf("a start that never finished changed the earlier %s: %v", LastUpFileName, err)
	}
}

// The kept options hold no k3s release: after an upgrade to the next minor and a down, a resume
// starts the release the store was last written by, not the one the first up named; after a
// restore of the upgrade's backup, it starts the earlier release, though the upgrade wrote the
// file last.
func TestResumeAfterUpgradeStartsTheStoresRelease(t *testing.T) {
	t.Parallel()
	bins := k3sBinDir(t)
	if _, err := os.Stat(filepath.Join(bins, "k3s-1.35.9", "k3s")); err != nil {
		skipOrFail(t, "no pinned k3s 1.35.9: "+err.Error())
	}
	guardRoot(t)
	sd := filepath.Join(shortDir(t), "st")
	ctx := context.Background()
	if _, err := Up(ctx, UpOptions{StateDir: sd, BinDir: bins, Version: "1.35.9", PortBase: resumeUpgradeTestBase, Nice: 10,
		ReadyTimeout: 3 * time.Minute, Log: testLog{t}}); err != nil {
		t.Fatal(err)
	}
	urep, err := Upgrade(ctx, UpgradeOptions{StateDir: sd, BinDir: bins, To: "1.36.5", ReadyTimeout: 3 * time.Minute, Grace: 20 * time.Second, Log: testLog{t}})
	if err != nil {
		_, _ = Down(ctx, DownOptions{StateDir: sd, Grace: 20 * time.Second, Log: testLog{t}})
		t.Fatal(err)
	}
	lu, err := ReadLastUp(sd)
	if err != nil || lu.WrittenBy != "upgrade" {
		_, _ = Down(ctx, DownOptions{StateDir: sd, Grace: 20 * time.Second, Log: testLog{t}})
		t.Fatalf("after the upgrade: %+v, %v; want options written by the upgrade", lu, err)
	}
	if _, err := Down(ctx, DownOptions{StateDir: sd, Grace: 20 * time.Second, Log: testLog{t}}); err != nil {
		t.Fatal(err)
	}
	o := lu.Options(sd)
	o.ReadyTimeout, o.Log = 3*time.Minute, testLog{t}
	rep, err := Up(ctx, o)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	downOnCleanup(t, sd)
	if !strings.Contains(rep.Version, "1.36.5") {
		t.Errorf("the resume started %s; want the store's release, 1.36.5", rep.Version)
	}

	// A restore of the upgrade's backup takes the store back to 1.35.9; the file, written by the
	// upgrade, names no release, so the next resume starts 1.35.9.
	if _, err := Down(ctx, DownOptions{StateDir: sd, Grace: 20 * time.Second, Log: testLog{t}}); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(RestoreOptions{StateDir: sd, Backup: urep.Backup, Log: testLog{t}}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	// The resume after the upgrade wrote the file last; the restore leaves it, and it names no
	// release.
	if lu, err = ReadLastUp(sd); err != nil || lu.WrittenBy != "up" {
		t.Fatalf("after the restore: %+v, %v; want the post-upgrade resume's file, untouched", lu, err)
	}
	o = lu.Options(sd)
	o.ReadyTimeout, o.Log = 3*time.Minute, testLog{t}
	if rep, err = Up(ctx, o); err != nil {
		t.Fatalf("resume after the restore: %v", err)
	}
	if !strings.Contains(rep.Version, "1.35.9") {
		t.Errorf("the resume after the restore started %s; want the restored store's release, 1.35.9", rep.Version)
	}
}
