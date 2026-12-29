package slurm_test

// ListStaged and RemoveStaged's command lines run by a real login shell (bash -c, as ssh hands a line to the remote
// user's shell), with the real find, du, flock and sh, on a temporary tree: the fake's grammar can't show quoting, a
// tool's exit codes, its output format or its traversal order. The tree is the test's own; nothing outside it is
// touched.

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// bashRunner runs each line with bash -c, HOME and SCRATCH set to the test's tree.
type bashRunner struct{ home, scratch string }

func (r bashRunner) Run(ctx context.Context, cmd slurm.Command) (slurm.Result, error) {
	c := exec.CommandContext(ctx, "bash", "-c", cmd.Line)
	c.Env = []string{"HOME=" + r.home, "SCRATCH=" + r.scratch, "PATH=/usr/bin:/bin", "LC_ALL=C"}
	var out, errOut bytes.Buffer
	c.Stdout, c.Stderr = &out, &errOut
	err := c.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return slurm.Result{Stdout: out.Bytes(), Stderr: errOut.Bytes(), ExitCode: exit.ExitCode()}, nil
	}
	if err != nil {
		return slurm.Result{}, err
	}
	return slurm.Result{Stdout: out.Bytes(), Stderr: errOut.Bytes()}, nil
}

func (bashRunner) Generation() uint64 { return 1 }

func TestStagingLinesOnARealShell(t *testing.T) {
	for _, tool := range []string{"bash", "find", "du", "flock", "sh"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	base := t.TempDir()
	home, scratch := filepath.Join(base, "home"), filepath.Join(base, "scratch")
	root := filepath.Join(scratch, "stage")
	put := func(rel string, n int) {
		t.Helper()
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	os.MkdirAll(home, 0o755)
	put("images/"+stHex+".sif", 5000)
	put("images/"+stHex+".sif.sha256", 100)
	put("images/"+stHex2+".sandbox/bin/sh", 2048)
	put("images/"+stHex2+".sandbox.manifest", 300)
	os.Chmod(filepath.Join(root, "images", stHex2+".sandbox", "bin"), 0o555) // a sandbox's read-only directory
	put("images/.tmp-"+stHex+"-77", 10)
	put("checkpoints/org/model/"+stRev+"/model.safetensors", 3000)
	put("checkpoints/org/model/"+stRev+"/original/consolidated.pth", 9000)
	put("checkpoints/org/model/"+stRev+"/weights v2's (final);$x.bin", 10) // shell syntax in a Hub file name
	put("checkpoints/org/model/"+stRev+"/.hpcburst-stage.lock", 0)
	put("checkpoints/org/keep/"+stRev+"/model.safetensors", 10) // no lock file yet
	put("agent/"+stHex+"/hb-agent", 4000)
	put("alloc/hb-example-1234-0123456789ab/agent.json", 100)
	t.Cleanup(func() { exec.Command("chmod", "-R", "u+w", base).Run() })

	b := slurm.NewBatch(bashRunner{home: home, scratch: scratch}, exampleProfile("$SCRATCH/stage"),
		provider.Settings{Provider: "example", Account: "example-account", Partition: fakePart}, slurm.Options{})
	ctx := context.Background()
	items, err := b.ListStaged(ctx)
	if err != nil {
		t.Fatalf("ListStaged on a real shell: %v", err)
	}
	got := byPath(items)
	for p, k := range map[string]provider.StagedKind{
		"images/" + stHex + ".sif": provider.StagedImage, "images/" + stHex2 + ".sandbox": provider.StagedImage,
		"images/.tmp-" + stHex + "-77": provider.StagedUnrecognised, "checkpoints/org/model/" + stRev: provider.StagedCheckpoint,
		"checkpoints/org/keep/" + stRev: provider.StagedCheckpoint, "agent/" + stHex: provider.StagedBuild,
		"alloc/hb-example-1234-0123456789ab": provider.StagedAllocation,
	} {
		if it, ok := got[p]; !ok || it.Kind != k || it.SizeKiB < 0 || it.Stamp == "" && k != provider.StagedBuild && k != provider.StagedAllocation && k != provider.StagedUnrecognised {
			t.Errorf("%s: %+v, want kind %s, a size and a stamp", p, it, k)
		}
	}

	// A held lock: the test holds the checkpoint's lock itself with flock(2) throughout, so the real flock waits out
	// its -w (30 s) and exits with -E's code, and nothing is removed. -short skips this wait.
	ck := got["checkpoints/org/model/"+stRev]
	lk, err := os.OpenFile(filepath.Join(root, "checkpoints/org/model", stRev, ".hpcburst-stage.lock"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lk.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	if testing.Short() {
		syscall.Flock(int(lk.Fd()), syscall.LOCK_UN)
	} else if err := b.RemoveStaged(ctx, ck); !errors.Is(err, provider.ErrStagedLocked) {
		t.Fatalf("a removal under a held lock on a real shell: %v, want ErrStagedLocked", err)
	}
	syscall.Flock(int(lk.Fd()), syscall.LOCK_UN)
	lk.Close()

	// The unchanged copies go: the in-lock comparisons pass on the real tools' own output (find's order and %T@, du's
	// line), the shell-syntax file name goes with its checkpoint, the lock files stay, the sandbox's read-only tree
	// goes, and a checkpoint with no lock file yet goes too.
	for _, p := range []string{"checkpoints/org/model/" + stRev, "checkpoints/org/keep/" + stRev, "images/" + stHex + ".sif", "images/" + stHex2 + ".sandbox", "agent/" + stHex} {
		if err := b.RemoveStaged(ctx, got[p]); err != nil {
			t.Fatalf("remove %s on a real shell: %v", p, err)
		}
	}
	gone := []string{"checkpoints/org/model/" + stRev + "/model.safetensors", "checkpoints/org/model/" + stRev + "/original",
		"checkpoints/org/model/" + stRev + "/weights v2's (final);$x.bin", "checkpoints/org/keep/" + stRev + "/model.safetensors",
		"images/" + stHex + ".sif", "images/" + stHex + ".sif.sha256", "images/" + stHex2 + ".sandbox", "images/" + stHex2 + ".sandbox.manifest", "agent/" + stHex}
	for _, p := range gone {
		if _, err := os.Lstat(filepath.Join(root, p)); err == nil {
			t.Errorf("%s is still there", p)
		}
	}
	for _, p := range []string{"checkpoints/org/model/" + stRev + "/.hpcburst-stage.lock", "images/." + stHex + ".lock", "images/.tmp-" + stHex + "-77", "alloc/hb-example-1234-0123456789ab/agent.json"} {
		if _, err := os.Lstat(filepath.Join(root, p)); err != nil {
			t.Errorf("%s was removed: %v", p, err)
		}
	}
	matches, _ := filepath.Glob(filepath.Join(root, "images", ".pruned-*"))
	if len(matches) != 0 {
		t.Errorf("aside copies left: %v", matches)
	}

	// A copy staged again between the listing and the removal is kept: a file renamed into a subdirectory moves its
	// directory's time, which the in-lock comparison reads.
	put("checkpoints/org/again/"+stRev+"/sub/a.bin", 10)
	again, err := b.ListStaged(ctx)
	if err != nil {
		t.Fatal(err)
	}
	it := byPath(again)["checkpoints/org/again/"+stRev]
	time.Sleep(20 * time.Millisecond)
	put("checkpoints/org/again/"+stRev+"/sub/.b.part", 10)
	os.Rename(filepath.Join(root, "checkpoints/org/again", stRev, "sub/.b.part"), filepath.Join(root, "checkpoints/org/again", stRev, "sub/a.bin"))
	if err := b.RemoveStaged(ctx, it); !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("a copy staged again on a real shell: %v, want ErrStagedChanged", err)
	}
	if _, err := os.Stat(filepath.Join(root, "checkpoints/org/again", stRev, "sub/a.bin")); err != nil {
		t.Errorf("the copy staged again lost its file: %v", err)
	}
	if items, err := b.ListStagedAllocations(ctx); err != nil || len(items) != 1 {
		t.Errorf("ListStagedAllocations on a real shell: %v, %v", items, err)
	}
}
