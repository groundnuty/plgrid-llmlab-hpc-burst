package slurm_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// HBEP-4's Test plan row "What is staged", against the fake Slurm and a fake staging tree, never a real one.

const (
	stHex  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	stHex2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	stRev  = "0123456789abcdef0123456789abcdef01234567"
	stRoot = fakeScratch + "/stage"
)

// stagedTreeRig is a fake login with a staging tree of every kind: a SIF image and its record, a sandbox image (a
// tree) and its manifest, an orphan record, an image's lock, an aside copy, the agent's temporary and mismatch
// names, a checkpoint with files and its lock, a pruned checkpoint (only its lock), a bad checkpoint name, a build of
// each kind, an Allocation's directory and a stray file.
func stagedTreeRig(t *testing.T) *fakeRig {
	t.Helper()
	r := newFakeRig(t, "$SCRATCH/stage")
	put := func(rel string, n int) {
		if err := r.plat.WriteFile(stRoot+"/"+rel, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	put("images/"+stHex+".sif", 5000)
	put("images/"+stHex+".sif.sha256", 100)
	put("images/"+stHex2+".sandbox/bin/sh", 2048)
	put("images/"+stHex2+".sandbox/etc/os-release", 10)
	put("images/"+stHex2+".sandbox.manifest", 300)
	put("images/"+stHex+".sandbox.manifest", 300) // a sandbox's record beside a SIF of the same digest: no sandbox, an orphan
	put("images/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.sif.sha256", 100)
	put("images/."+stHex+".lock", 0)
	put("images/.pruned-dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd-0011223344556677", 4096)
	put("images/.tmp-"+stHex+"-77", 10)
	put("images/"+stHex+".sif.mismatch-20261229T000000.000000000Z", 10)
	put("checkpoints/org/model/"+stRev+"/model.safetensors", 3000)
	put("checkpoints/org/model/"+stRev+"/config.json", 10)
	put("checkpoints/org/model/"+stRev+"/original/consolidated.pth", 9000)
	put("checkpoints/org/model/"+stRev+"/.hpcburst-stage.lock", 0)
	put("checkpoints/org/pruned/"+stRev+"/.hpcburst-stage.lock", 0)
	put("checkpoints/org/model/not-a-revision/x", 10)
	put("agent/"+stHex+"/hb-agent", 4000)
	put("frpc/"+stHex+"/frpc", 2000)
	put("envoy/"+stHex+"/envoy", 2000)
	put("alloc/hb-example-1234-0123456789ab/agent.json", 100)
	put("alloc/stray/x", 10)
	put("alloc/not-a-tag/x", 10)
	return r
}

func byPath(items []provider.StagedItem) map[string]provider.StagedItem {
	m := map[string]provider.StagedItem{}
	for _, it := range items {
		m[it.Path] = it
	}
	return m
}

// ListStaged lists each kind with its key, size and staged-at time, recognises only the layout's names, lists no lock
// file and no pruned checkpoint, and gives no path outside stagingDir.
func TestListStagedListsEachKind(t *testing.T) {
	r := stagedTreeRig(t)
	items, err := r.batch.ListStaged(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := byPath(items)
	want := map[string]provider.StagedKind{
		"images/" + stHex + ".sif":      provider.StagedImage,
		"images/" + stHex2 + ".sandbox": provider.StagedImage,
		"images/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.sif.sha256":               provider.StagedSidecar,
		"images/.pruned-dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd-0011223344556677": provider.StagedAside,
		"images/.tmp-" + stHex + "-77":                                 provider.StagedUnrecognised,
		"images/" + stHex + ".sif.mismatch-20261229T000000.000000000Z": provider.StagedUnrecognised,
		"checkpoints/org/model/" + stRev:                               provider.StagedCheckpoint,
		"checkpoints/org/model/not-a-revision":                         provider.StagedUnrecognised,
		"agent/" + stHex:                                               provider.StagedBuild,
		"frpc/" + stHex:                                                provider.StagedBuild,
		"envoy/" + stHex:                                               provider.StagedBuild,
		"alloc/hb-example-1234-0123456789ab":                           provider.StagedAllocation,
		"alloc/stray":                                                  provider.StagedUnrecognised,
		"alloc/not-a-tag":                                              provider.StagedUnrecognised,
		"images/" + stHex + ".sandbox.manifest":                        provider.StagedSidecar,
	}
	for p, k := range want {
		it, ok := got[p]
		if !ok || it.Kind != k {
			t.Errorf("%s: listed %v as %q, want %q", p, ok, it.Kind, k)
		}
	}
	if len(got) != len(want) {
		t.Errorf("%d items, want %d: %v", len(got), len(want), items)
	}
	for _, it := range items {
		if strings.HasPrefix(it.Path, "/") || strings.Contains(it.Path, "..") || strings.HasSuffix(it.Path, ".lock") {
			t.Errorf("listed %q: a path outside stagingDir, or a lock file", it.Path)
		}
		if it.SizeKiB < 0 {
			t.Errorf("%s: no size", it.Path)
		}
	}
	if img := got["images/"+stHex+".sif"]; img.Key != "sha256:"+stHex || img.ImageFormat != "sif" || img.SizeKiB != 5 {
		t.Errorf("the SIF image: %+v, want key sha256:<hex>, format sif, 5 KiB", img)
	}
	if sb := got["images/"+stHex2+".sandbox"]; sb.ImageFormat != "sandbox" || sb.SizeKiB < 3 {
		t.Errorf("the sandbox image: %+v, want format sandbox and its tree's size", sb)
	}
	if ck := got["checkpoints/org/model/"+stRev]; ck.Key != "org/model@"+stRev || ck.SizeKiB < 12 {
		t.Errorf("the checkpoint: %+v, want key org/model@<rev> and its whole tree's size, original/ included", ck)
	}
	if b := got["agent/"+stHex]; b.Key != "agent/"+stHex || b.BuildKind != "agent" {
		t.Errorf("the agent build: %+v, want key agent/<digest>", b)
	}
}

// An image's staged-at time is its record's, not its own: a pull renames the record into place before the image.
func TestListStagedAnImageIsStagedAtItsRecord(t *testing.T) {
	r := stagedTreeRig(t)
	rec := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	if !r.plat.SetModTime(stRoot+"/images/"+stHex+".sif.sha256", rec) || !r.plat.SetModTime(stRoot+"/images/"+stHex+".sif", rec.Add(time.Minute)) {
		t.Fatal("set the times")
	}
	items, err := r.batch.ListStaged(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if at := byPath(items)["images/"+stHex+".sif"].StagedAt; !at.Equal(rec) {
		t.Errorf("staged at %s, want the record's %s", at, rec)
	}
}

// A missing staging subdirectory lists nothing, and a staging directory with none of them is an empty listing.
func TestListStagedAnEmptyStagingDirectory(t *testing.T) {
	r := newFakeRig(t, "$SCRATCH/stage")
	if err := r.plat.MkdirAll(stRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	items, err := r.batch.ListStaged(context.Background())
	if err != nil || len(items) != 0 {
		t.Fatalf("items %v, err %v; want none and no error", items, err)
	}
}

func listed(t *testing.T, r *fakeRig, rel string) provider.StagedItem {
	t.Helper()
	items, err := r.batch.ListStaged(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	it, ok := byPath(items)[rel]
	if !ok {
		t.Fatalf("%s is not listed", rel)
	}
	return it
}

// A SIF image is renamed aside and its record removed under its lock, then the aside copy goes; the lock file stays.
// A sandbox image, a tree whose directories are read-only, goes whole. It fails a removal that takes the lock file or
// leaves the tree.
func TestRemoveStagedAnImage(t *testing.T) {
	r := stagedTreeRig(t)
	if res, err := r.runner.Run(context.Background(), slurm.Command{Line: "chmod 555 " + stRoot + "/images/" + stHex2 + ".sandbox/bin"}); err != nil || res.ExitCode != 0 {
		t.Fatalf("make the sandbox's bin/ read-only: %v", err)
	}
	for _, rel := range []string{"images/" + stHex + ".sif", "images/" + stHex2 + ".sandbox"} {
		if err := r.batch.RemoveStaged(context.Background(), listed(t, r, rel)); err != nil {
			t.Fatalf("remove %s: %v", rel, err)
		}
	}
	files := r.plat.Files()
	dirs := r.plat.Dirs()
	for _, gone := range []string{"/images/" + stHex + ".sif", "/images/" + stHex + ".sif.sha256", "/images/" + stHex2 + ".sandbox.manifest", "/images/" + stHex2 + ".sandbox/bin/sh"} {
		if _, ok := files[stRoot+gone]; ok {
			t.Errorf("%s is still there", gone)
		}
	}
	if _, ok := dirs[stRoot+"/images/"+stHex2+".sandbox"]; ok {
		t.Error("the sandbox tree is still there")
	}
	if _, ok := files[stRoot+"/images/."+stHex+".lock"]; !ok {
		t.Error("the image's lock file was removed")
	}
	for p := range files {
		if strings.Contains(p, "/.pruned-"+stHex) || strings.Contains(p, "/.pruned-"+stHex2) {
			t.Errorf("an aside copy is left: %s", p)
		}
	}
	if _, ok := files[stRoot+"/checkpoints/org/model/"+stRev+"/model.safetensors"]; !ok {
		t.Error("an item not removed went too")
	}
}

// A checkpoint's files go under its lock, its directory and lock kept, and the pruned directory is then no item. It
// fails a removal that takes the directory or the lock, and a listing that keeps offering a pruned checkpoint.
func TestRemoveStagedACheckpointKeepsItsLock(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	if err := r.batch.RemoveStaged(context.Background(), listed(t, r, rel)); err != nil {
		t.Fatal(err)
	}
	files := r.plat.Files()
	if _, ok := files[stRoot+"/"+rel+"/.hpcburst-stage.lock"]; !ok {
		t.Error("the checkpoint's lock file was removed")
	}
	for _, f := range []string{"model.safetensors", "config.json", "original/consolidated.pth"} {
		if _, ok := files[stRoot+"/"+rel+"/"+f]; ok {
			t.Errorf("%s is still there", f)
		}
	}
	items, err := r.batch.ListStaged(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := byPath(items)[rel]; ok {
		t.Error("the pruned checkpoint is still listed")
	}
}

// A copy staged again since the listing (another staged-at time or size) is not removed, nor one gone. It fails a
// removal that names only a key.
func TestRemoveStagedOnlyTheCopyListed(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	r.clock.Advance(time.Minute)
	if err := r.plat.WriteFile(stRoot+"/"+rel+"/tokenizer.json", make([]byte, 4000), 0o644); err != nil {
		t.Fatal(err) // the agent stages a file into it: the directory's time and size move
	}
	if err := r.batch.RemoveStaged(context.Background(), it); !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("remove a copy staged again: %v, want ErrStagedChanged", err)
	}
	if _, ok := r.plat.Files()[stRoot+"/"+rel+"/model.safetensors"]; !ok {
		t.Fatal("the copy staged again lost a file")
	}
	b := listed(t, r, "agent/"+stHex)
	if err := r.batch.RemoveStaged(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	if err := r.batch.RemoveStaged(context.Background(), b); !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("remove a build already gone: %v, want ErrStagedChanged", err)
	}
}

// A lock the agent holds past the wait removes nothing (ErrStagedLocked); a file system without flock support
// removes nothing (ErrStagedNoLock). It fails a removal that goes on without the agent's lock.
func TestRemoveStagedWaitsForTheAgentsLock(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	r.plat.HoldLock(stRoot + "/" + rel + "/.hpcburst-stage.lock")
	if err := r.batch.RemoveStaged(context.Background(), it); !errors.Is(err, provider.ErrStagedLocked) {
		t.Fatalf("remove under a held lock: %v, want ErrStagedLocked", err)
	}
	r.plat.ReleaseLock(stRoot + "/" + rel + "/.hpcburst-stage.lock")
	r.plat.SetFlockUnsupported(fakeslurm.FlockENOSYS)
	img := listed(t, r, "images/"+stHex+".sif")
	if err := r.batch.RemoveStaged(context.Background(), img); !errors.Is(err, provider.ErrStagedNoLock) {
		t.Fatalf("remove without flock support: %v, want ErrStagedNoLock", err)
	}
	files := r.plat.Files()
	if _, ok := files[stRoot+"/"+rel+"/model.safetensors"]; !ok {
		t.Error("the checkpoint lost a file under a held lock")
	}
	if _, ok := files[stRoot+"/images/"+stHex+".sif"]; !ok {
		t.Error("the image went without flock support")
	}
}

// An orphan record goes only while no image is beside it; an aside copy goes whole. An item of a kind the inventory
// never removes, and one whose path isn't its key's, is refused.
func TestRemoveStagedSidecarsAsidesAndRefusals(t *testing.T) {
	r := stagedTreeRig(t)
	orphan := listed(t, r, "images/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.sif.sha256")
	if err := r.plat.WriteFile(stRoot+"/images/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.sif", make([]byte, 10), 0o644); err != nil {
		t.Fatal(err) // its image is pulled in the meantime
	}
	if err := r.batch.RemoveStaged(context.Background(), orphan); !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("remove a record whose image came: %v, want ErrStagedChanged", err)
	}
	aside := listed(t, r, "images/.pruned-dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd-0011223344556677")
	if err := r.batch.RemoveStaged(context.Background(), aside); err != nil {
		t.Fatal(err)
	}
	un := listed(t, r, "images/.tmp-"+stHex+"-77")
	if err := r.batch.RemoveStaged(context.Background(), un); !errors.Is(err, provider.ErrInvalidRequest) {
		t.Fatalf("remove an unrecognised item: %v, want ErrInvalidRequest", err)
	}
	b := listed(t, r, "frpc/"+stHex)
	b.Path = "agent/" + stHex
	if err := r.batch.RemoveStaged(context.Background(), b); !errors.Is(err, provider.ErrInvalidRequest) {
		t.Fatalf("remove with a path that isn't the key's: %v, want ErrInvalidRequest", err)
	}
}

// The copy is compared again under the agent's lock: an agent that stages the checkpoint again after RemoveStaged's
// first read, and before its locked command runs, keeps its fresh copy. The flock command is held at a gate while the
// agent writes a file into the directory (its time moves). It fails a comparison made only before the lock.
func TestRemoveStagedComparesTheCopyUnderTheLock(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	gate := r.plat.Gate("flock")
	done := make(chan error, 1)
	go func() { done <- r.batch.RemoveStaged(context.Background(), it) }()
	gate.Wait()
	r.clock.Advance(time.Second)
	if err := r.plat.WriteFile(stRoot+"/"+rel+"/tokenizer.json", make([]byte, 10), 0o644); err != nil {
		t.Fatal(err)
	}
	gate.Release()
	if err := <-done; !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("a copy staged again before the lock: %v, want ErrStagedChanged", err)
	}
	for _, f := range []string{"model.safetensors", "tokenizer.json"} {
		if _, ok := r.plat.Files()[stRoot+"/"+rel+"/"+f]; !ok {
			t.Errorf("the fresh copy lost %s", f)
		}
	}
}

// The disk use is compared under the lock too: a file replaced in the checkpoint by one of another size, its
// directory's time kept, is not removed.
func TestRemoveStagedComparesTheSizeUnderTheLock(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	gate := r.plat.Gate("flock")
	done := make(chan error, 1)
	go func() { done <- r.batch.RemoveStaged(context.Background(), it) }()
	gate.Wait()
	at := it.StagedAt
	if err := r.plat.WriteFile(stRoot+"/"+rel+"/model.safetensors", make([]byte, 9000), 0o644); err != nil {
		t.Fatal(err)
	}
	r.plat.SetModTime(stRoot+"/"+rel, at) // the directory's time as listed: only the size tells
	gate.Release()
	if err := <-done; !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("a copy of another size under the lock: %v, want ErrStagedChanged", err)
	}
	if _, ok := r.plat.Files()[stRoot+"/"+rel+"/model.safetensors"]; !ok {
		t.Error("the copy of another size lost its file")
	}
}

// A file in a checkpoint's subdirectory staged again with the same size, as the agent stages it (a temporary name in
// that directory, renamed into place, under the checkpoint's lock), moves only that subdirectory's time: the stamp
// covers every directory in the checkpoint, so the copy is kept. It fails a stamp of the revision directory alone.
func TestRemoveStagedSeesASameSizeRestageInASubdirectory(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	gate := r.plat.Gate("flock")
	done := make(chan error, 1)
	go func() { done <- r.batch.RemoveStaged(context.Background(), it) }()
	gate.Wait()
	r.clock.Advance(time.Second)
	sub := stRoot + "/" + rel + "/original"
	if err := r.plat.WriteFile(sub+"/.consolidated.pth.part-1", make([]byte, 9000), 0o644); err != nil {
		t.Fatal(err)
	}
	if res, err := r.runner.Run(context.Background(), slurm.Command{Line: "mv -f " + sub + "/.consolidated.pth.part-1 " + sub + "/consolidated.pth"}); err != nil || res.ExitCode != 0 {
		t.Fatalf("the agent's rename: %v, exit %d", err, res.ExitCode)
	}
	gate.Release()
	if err := <-done; !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("a same-size re-stage in a subdirectory: %v, want ErrStagedChanged", err)
	}
	if _, ok := r.plat.Files()[sub+"/consolidated.pth"]; !ok {
		t.Error("the re-staged file was removed")
	}
}

// The copy's staged-at time alone tells: a file of the same size replaced at the top level of a checkpoint, the
// clock moved, is not removed. It fails a check of the size alone.
func TestRemoveStagedTheTimeAloneTells(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	r.clock.Advance(time.Minute)
	if err := r.plat.WriteFile(stRoot+"/"+rel+"/.config.json.part-1", make([]byte, 10), 0o644); err != nil {
		t.Fatal(err)
	}
	if res, err := r.runner.Run(context.Background(), slurm.Command{Line: "mv -f " + stRoot + "/" + rel + "/.config.json.part-1 " + stRoot + "/" + rel + "/config.json"}); err != nil || res.ExitCode != 0 {
		t.Fatalf("the agent's rename: %v", err)
	}
	if err := r.batch.RemoveStaged(context.Background(), it); !errors.Is(err, provider.ErrStagedChanged) {
		t.Fatalf("a same-size re-stage, the time moved: %v, want ErrStagedChanged", err)
	}
}

// An image's lock held, or a file system without locks (ENOLCK as well as ENOSYS), removes no image and no orphan
// record; an orphan record with no image goes; an Allocation's tag outside the tag form is refused before any
// command. It fails a removal that locks the wrong path for an image, misses ENOLCK, or acts on a path outside
// stagingDir.
func TestRemoveStagedImagesLocksAndRefusals(t *testing.T) {
	r := stagedTreeRig(t)
	img := listed(t, r, "images/"+stHex+".sif")
	r.plat.HoldLock(stRoot + "/images/." + stHex + ".lock")
	if err := r.batch.RemoveStaged(context.Background(), img); !errors.Is(err, provider.ErrStagedLocked) {
		t.Fatalf("an image under its held lock: %v, want ErrStagedLocked", err)
	}
	r.plat.ReleaseLock(stRoot + "/images/." + stHex + ".lock")
	r.plat.SetFlockUnsupported(fakeslurm.FlockENOLCK)
	if err := r.batch.RemoveStaged(context.Background(), img); !errors.Is(err, provider.ErrStagedNoLock) {
		t.Fatalf("an image with no locks available: %v, want ErrStagedNoLock", err)
	}
	r.plat.SetFlockUnsupported(fakeslurm.FlockOK)
	if _, ok := r.plat.Files()[stRoot+"/images/"+stHex+".sif"]; !ok {
		t.Fatal("the image went under a held lock or with no locks")
	}
	orphan := listed(t, r, "images/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.sif.sha256")
	r.plat.HoldLock(stRoot + "/images/.cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.lock")
	if err := r.batch.RemoveStaged(context.Background(), orphan); !errors.Is(err, provider.ErrStagedLocked) {
		t.Fatalf("an orphan record under its image's held lock: %v, want ErrStagedLocked", err)
	}
	r.plat.ReleaseLock(stRoot + "/images/.cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.lock")
	r.plat.SetFlockUnsupported(fakeslurm.FlockENOSYS)
	if err := r.batch.RemoveStaged(context.Background(), orphan); !errors.Is(err, provider.ErrStagedNoLock) {
		t.Fatalf("an orphan record without flock support: %v, want ErrStagedNoLock", err)
	}
	r.plat.SetFlockUnsupported(fakeslurm.FlockOK)
	if err := r.batch.RemoveStaged(context.Background(), orphan); err != nil {
		t.Fatalf("an orphan record: %v", err)
	}
	if _, ok := r.plat.Files()[stRoot+"/images/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.sif.sha256"]; ok {
		t.Error("the orphan record is still there")
	}
	n := len(r.plat.Calls())
	for _, tag := range []string{"../../x", "not-a-tag"} {
		bad := provider.StagedItem{Kind: provider.StagedAllocation, Tag: tag, Key: tag, Path: "alloc/" + tag, SizeKiB: 1}
		if err := r.batch.RemoveStaged(context.Background(), bad); !errors.Is(err, provider.ErrInvalidRequest) {
			t.Fatalf("tag %q outside the form: %v, want ErrInvalidRequest", tag, err)
		}
	}
	if len(r.plat.Calls()) != n {
		t.Errorf("a refused item ran %d commands, want none", len(r.plat.Calls())-n)
	}
}

// A checkpoint file named in shell syntax (a space, a quote, parentheses, a semicolon, a dollar) is removed with its
// checkpoint: no file name reaches the command line (the fake refuses such a line, as a real shell would misread it).
func TestStagedNamesOutsideTheSafeCharacters(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	odd := "weights v2's (final);$x.bin" // a space, a quote, parentheses, a semicolon and a dollar: shell syntax
	if err := r.plat.WriteFile(stRoot+"/"+rel+"/"+odd, make([]byte, 10), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := r.batch.RemoveStaged(context.Background(), listed(t, r, rel)); err != nil {
		t.Fatalf("a checkpoint with a file name in shell syntax: %v", err)
	}
	if _, ok := r.plat.Files()[stRoot+"/"+rel+"/"+odd]; ok {
		t.Error("the file named in shell syntax is still there")
	}
}

// A checkpoint with no lock file yet (staged by older code) is removed: flock creating the lock moves the revision
// directory's time, which the stamp leaves out. It fails a stamp that includes the revision directory's own time.
func TestRemoveStagedACheckpointWithNoLockFileYet(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/nolock/" + stRev
	if err := r.plat.WriteFile(stRoot+"/"+rel+"/model.safetensors", make([]byte, 3000), 0o644); err != nil {
		t.Fatal(err)
	}
	it := listed(t, r, rel)
	r.clock.Advance(time.Minute)
	if err := r.batch.RemoveStaged(context.Background(), it); err != nil {
		t.Fatalf("a checkpoint with no lock file: %v", err)
	}
	files := r.plat.Files()
	if _, ok := files[stRoot+"/"+rel+"/model.safetensors"]; ok {
		t.Error("the checkpoint's file is still there")
	}
	if _, ok := files[stRoot+"/"+rel+"/.hpcburst-stage.lock"]; !ok {
		t.Error("flock left no lock file")
	}
}

// A removal that fails part way, or a lock file flock can't open, is a failure, never "changed" (which promises
// nothing was removed). It fails an implementation that reads every non-zero exit as a copy that changed.
func TestRemoveStagedAFailureIsNotChanged(t *testing.T) {
	r := stagedTreeRig(t)
	rel := "checkpoints/org/model/" + stRev
	it := listed(t, r, rel)
	run := func(line string) {
		t.Helper()
		if res, err := r.runner.Run(context.Background(), slurm.Command{Line: line}); err != nil || res.ExitCode != 0 {
			t.Fatalf("%s: %v", line, err)
		}
	}
	run("chmod 555 " + stRoot + "/" + rel + "/original") // holds a file: rm -rf through it fails
	err := r.batch.RemoveStaged(context.Background(), it)
	if err == nil || errors.Is(err, provider.ErrStagedChanged) || errors.Is(err, provider.ErrStagedLocked) {
		t.Fatalf("a removal that fails part way: %v, want a failure that is not ErrStagedChanged", err)
	}
	img := listed(t, r, "images/"+stHex+".sif")
	if err := r.plat.MkdirAll(stRoot+"/images/x", 0o755); err != nil {
		t.Fatal(err)
	}
	run("rm -f " + stRoot + "/images/." + stHex + ".lock")
	if err := r.plat.MkdirAll(stRoot+"/images/."+stHex+".lock", 0o755); err != nil {
		t.Fatal(err) // a directory where the lock file goes: flock can't open it
	}
	err = r.batch.RemoveStaged(context.Background(), img)
	if err == nil || errors.Is(err, provider.ErrStagedChanged) || errors.Is(err, provider.ErrStagedNoLock) {
		t.Fatalf("a lock file flock can't open: %v, want a failure", err)
	}
	if _, ok := r.plat.Files()[stRoot+"/images/"+stHex+".sif"]; !ok {
		t.Error("the image went without its lock")
	}
}

// ListStagedAllocations lists alloc/ alone, as ListStaged lists it, with no disk use: one find, no du.
func TestListStagedAllocations(t *testing.T) {
	r := stagedTreeRig(t)
	n := len(r.plat.Calls())
	items, err := r.batch.ListStagedAllocations(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := byPath(items)
	if len(got) != 3 || got["alloc/hb-example-1234-0123456789ab"].Kind != provider.StagedAllocation ||
		got["alloc/stray"].Kind != provider.StagedUnrecognised || got["alloc/not-a-tag"].Kind != provider.StagedUnrecognised {
		t.Errorf("items %v, want the Allocation's directory and two unrecognised entries", items)
	}
	for _, c := range r.plat.Calls()[n:] {
		if len(c.Words) > 0 && c.Words[0] == "du" {
			t.Errorf("ran du: %v", c.Words)
		}
	}
}
