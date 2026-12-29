package fake

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The fake staging directory: placed items and the directories the stored files imply are listed; a removal takes
// only the copy listed, waits for nothing under a held lock, refuses without flock support, and never removes an
// unrecognised item; an Allocation's or a build's directory goes with its files.
func TestFakeStaged(t *testing.T) {
	b, _ := newTestBatch(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 29, 8, 0, 0, 0, time.UTC)
	img := provider.StagedItem{Kind: provider.StagedImage, Path: "images/x.sif", Key: "sha256:x", SizeKiB: 10, StagedAt: at}
	ck := provider.StagedItem{Kind: provider.StagedCheckpoint, Path: "checkpoints/o/n/r", Key: "o/n@r", SizeKiB: 5, StagedAt: at}
	un := provider.StagedItem{Kind: provider.StagedUnrecognised, Path: "images/.tmp-x", Key: "images/.tmp-x", StagedAt: at}
	for _, it := range []provider.StagedItem{img, ck, un} {
		b.PutStaged(it)
	}
	for _, p := range []string{"alloc/hb-x-0123456789ab/credential", "alloc/stray/x", "agent/dd/hb-agent"} {
		if err := b.EnsureFile(ctx, file(p, "example", 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	items, err := b.ListStaged(ctx)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]provider.StagedKind{}
	for _, it := range items {
		kinds[it.Path] = it.Kind
	}
	for p, k := range map[string]provider.StagedKind{"images/x.sif": provider.StagedImage, "checkpoints/o/n/r": provider.StagedCheckpoint,
		"images/.tmp-x": provider.StagedUnrecognised, "alloc/hb-x-0123456789ab": provider.StagedAllocation, "alloc/stray": provider.StagedUnrecognised, "agent/dd": provider.StagedBuild} {
		if kinds[p] != k {
			t.Errorf("%s listed as %q, want %q", p, kinds[p], k)
		}
	}
	b.PutStaged(provider.StagedItem{Kind: provider.StagedImage, Path: "images/x.sif", Key: "sha256:x", SizeKiB: 10, StagedAt: at.Add(time.Hour)})
	if err := b.RemoveStaged(ctx, img); !errors.Is(err, provider.ErrStagedChanged) {
		t.Errorf("a copy staged again: %v, want ErrStagedChanged", err)
	}
	b.HoldStagedLock(ck.Path)
	if err := b.RemoveStaged(ctx, ck); !errors.Is(err, provider.ErrStagedLocked) {
		t.Errorf("under a held lock: %v, want ErrStagedLocked", err)
	}
	b.ReleaseStagedLock(ck.Path)
	b.SetStagedNoLock(true)
	if err := b.RemoveStaged(ctx, ck); !errors.Is(err, provider.ErrStagedNoLock) {
		t.Errorf("without flock support: %v, want ErrStagedNoLock", err)
	}
	b.SetStagedNoLock(false)
	if err := b.RemoveStaged(ctx, ck); err != nil {
		t.Errorf("remove the checkpoint: %v", err)
	}
	if err := b.RemoveStaged(ctx, un); !errors.Is(err, provider.ErrInvalidRequest) {
		t.Errorf("an unrecognised item: %v, want ErrInvalidRequest", err)
	}
	var alloc provider.StagedItem
	for _, it := range items {
		if it.Kind == provider.StagedAllocation {
			alloc = it
		}
	}
	if err := b.RemoveStaged(ctx, alloc); err != nil {
		t.Fatal(err)
	}
	if _, ok := b.Files()["alloc/hb-x-0123456789ab/credential"]; ok {
		t.Error("the Allocation's directory kept its credential")
	}
}
