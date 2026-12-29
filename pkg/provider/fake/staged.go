package fake

// ListStaged and RemoveStaged over a fake staging directory (HBEP-4, Core operations; HBEP-11, What is staged):
// the items a test places (PutStaged) and, from the stored files, the Allocations' directories (alloc/<tag>/...) and
// the builds (agent/<digest>/..., frpc/<digest>/..., envoy/<digest>/...).

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// PutStaged places an item in the fake staging directory, as an agent's staging would; a later one at the same
// path replaces it (staged again: another copy).
func (b *Batch) PutStaged(it provider.StagedItem) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.staged == nil {
		b.staged = map[string]provider.StagedItem{}
	}
	b.staged[it.Path] = it
}

// HoldStagedLock makes the agent's lock of the item at path held, so a removal's wait runs out, until
// ReleaseStagedLock.
func (b *Batch) HoldStagedLock(path string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stagedLocks == nil {
		b.stagedLocks = map[string]bool{}
	}
	b.stagedLocks[path] = true
}

// ReleaseStagedLock ends HoldStagedLock.
func (b *Batch) ReleaseStagedLock(path string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.stagedLocks, path)
}

// SetStagedNoLock makes every locked removal fail as on a file system without flock support.
func (b *Batch) SetStagedNoLock(v bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stagedNoLock = v
}

// ListStaged implements provider.Batch.
func (b *Batch) ListStaged(context.Context) ([]provider.StagedItem, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readErr != nil {
		return nil, b.readErr
	}
	b.log("list-staged")
	return b.stagedLocked(), nil
}

// ListStagedAllocations implements provider.Batch: the Allocation directories (and unrecognised alloc/ entries)
// alone, with no disk use.
func (b *Batch) ListStagedAllocations(context.Context) ([]provider.StagedItem, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readErr != nil {
		return nil, b.readErr
	}
	b.log("list-staged-allocations")
	var out []provider.StagedItem
	for _, it := range b.stagedLocked() {
		if strings.HasPrefix(it.Path, "alloc/") {
			it.SizeKiB = -1
			out = append(out, it)
		}
	}
	return out, nil
}

// stagedLocked is every item, b.mu held: the placed ones, then the directories the stored files imply.
func (b *Batch) stagedLocked() []provider.StagedItem {
	out := make([]provider.StagedItem, 0, len(b.staged))
	for _, it := range b.staged {
		out = append(out, it)
	}
	dirs := map[string]provider.StagedItem{}
	for p, f := range b.files {
		parts := strings.SplitN(p, "/", 3)
		if len(parts) < 3 {
			continue
		}
		var it provider.StagedItem
		switch parts[0] {
		case "alloc":
			it = provider.StagedItem{Kind: provider.StagedAllocation, Path: "alloc/" + parts[1], Key: parts[1], Tag: parts[1]}
			if !agentapi.IsTag(parts[1]) {
				it = provider.StagedItem{Kind: provider.StagedUnrecognised, Path: "alloc/" + parts[1], Key: "alloc/" + parts[1]}
			}
		case provider.BuildAgent, provider.BuildFrpc, provider.BuildEnvoy:
			it = provider.StagedItem{Kind: provider.StagedBuild, Path: parts[0] + "/" + parts[1], Key: parts[0] + "/" + parts[1], BuildKind: parts[0], Digest: parts[1]}
		default:
			continue
		}
		d := dirs[it.Path]
		it.SizeKiB = d.SizeKiB + (int64(len(f.Content))+1023)/1024
		dirs[it.Path] = it
	}
	for _, it := range dirs {
		out = append(out, it)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

// RemoveStaged implements provider.Batch: the item's copy must be the one listed (its staged-at time and size), the
// agent's lock free and supported where the item has one; an Allocation's directory goes as RemoveAllocationFiles
// would, a build's with its files.
func (b *Batch) RemoveStaged(_ context.Context, it provider.StagedItem) error {
	switch {
	case strings.HasPrefix(it.Path, "/") || strings.Contains(it.Path, ".."):
		return fmt.Errorf("%w: a path outside the staging directory", provider.ErrInvalidRequest)
	case it.Kind == provider.StagedAllocation && (!agentapi.IsTag(it.Tag) || it.Path != agentapi.AllocationDir(it.Tag)):
		return fmt.Errorf("%w: not an Allocation's directory by its tag", provider.ErrInvalidRequest)
	case it.Kind == provider.StagedBuild && it.Path != it.BuildKind+"/"+it.Digest:
		return fmt.Errorf("%w: a build's path is not its key's", provider.ErrInvalidRequest)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.log("remove-staged", it.Path)
	var now *provider.StagedItem
	for _, x := range b.stagedLocked() {
		if x.Path == it.Path && x.Kind == it.Kind {
			x := x
			now = &x
		}
	}
	switch {
	case it.Kind == provider.StagedUnrecognised:
		return fmt.Errorf("%w: an unrecognised item is never removed", provider.ErrInvalidRequest)
	case now == nil:
		return fmt.Errorf("%w: it is gone", provider.ErrStagedChanged)
	case !now.StagedAt.Equal(it.StagedAt) || now.SizeKiB != it.SizeKiB:
		return fmt.Errorf("%w: staged %s, %d KiB now; %s, %d KiB listed", provider.ErrStagedChanged,
			now.StagedAt.Format(time.RFC3339), now.SizeKiB, it.StagedAt.Format(time.RFC3339), it.SizeKiB)
	}
	locked := it.Kind == provider.StagedImage || it.Kind == provider.StagedCheckpoint || it.Kind == provider.StagedSidecar
	if locked && b.stagedNoLock {
		return provider.ErrStagedNoLock
	}
	if locked && b.stagedLocks[it.Path] {
		return provider.ErrStagedLocked
	}
	delete(b.staged, it.Path)
	prefix := it.Path + "/"
	for p := range b.files {
		if strings.HasPrefix(p, prefix) {
			delete(b.files, p)
		}
	}
	return nil
}
