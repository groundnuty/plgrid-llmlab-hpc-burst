package provider

import (
	"errors"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// What a batch Provider's staging directory holds (HBEP-4, Core operations, ListStaged and RemoveStaged; HBEP-11,
// What is staged).

// StagedKind is the kind of a staged item.
type StagedKind string

const (
	// StagedImage is an image by digest and format: images/<64 hex>.sif, or images/<64 hex>.sandbox.
	StagedImage StagedKind = "image"
	// StagedCheckpoint is a checkpoint's revision directory, checkpoints/<owner>/<name>/<revision>, holding at least
	// one file besides its lock.
	StagedCheckpoint StagedKind = "checkpoint"
	// StagedBuild is a build's directory: agent/<digest>, frpc/<digest> or envoy/<digest>.
	StagedBuild StagedKind = "build"
	// StagedAllocation is an Allocation's directory, alloc/<tag>.
	StagedAllocation StagedKind = "allocation"
	// StagedAside is an image's copy that a removal renamed aside and did not finish removing: images/.pruned-*.
	// Always prunable.
	StagedAside StagedKind = "aside"
	// StagedSidecar is an image's integrity record with no image beside it. Always prunable, under the image's lock.
	StagedSidecar StagedKind = "sidecar"
	// StagedUnrecognised is anything else: the agent's own temporary and moved-aside names, and names the staging
	// layout doesn't have. Listed, never prunable.
	StagedUnrecognised StagedKind = "unrecognised"
)

// The build kinds, each a top-level directory of stagingDir.
const (
	BuildAgent = "agent"
	BuildFrpc  = "frpc"
	BuildEnvoy = "envoy"
)

// StagedItem is one item of a staging directory. Every path is relative to the resolved stagingDir.
type StagedItem struct {
	Kind StagedKind
	// Path is the item's path relative to stagingDir.
	Path string
	// Key names the item: an image's "sha256:<hex>", a checkpoint's "<owner>/<name>@<revision>", a build's
	// "<kind>/<digest>", an Allocation directory's tag, or, for the other kinds, its path.
	Key string
	// ImageFormat is an image's or a sidecar's format.
	ImageFormat agentapi.ImageFormat
	// Digest is an image's or a build's digest (sha256:<hex> for an image, <hex> for a build); BuildKind a build's
	// kind; Repository and Revision a checkpoint's; Tag an Allocation directory's.
	Digest     string
	BuildKind  string
	Repository string
	Revision   string
	Tag        string
	// SizeKiB is the item's disk use (du -sk).
	SizeKiB int64
	// StagedAt is when the item was staged: an image's integrity record's modification time when it has one, else
	// the item's own. With SizeKiB it identifies the copy: an item staged again since has another.
	StagedAt time.Time
	// Stamp is StagedAt as the platform printed it, and StampPath (relative to stagingDir) the entry it is the
	// modification time of. RemoveStaged compares it exactly, under the agent's lock, before it removes anything.
	Stamp     string
	StampPath string
}

// Errors of RemoveStaged. A caller tells them apart with errors.Is.
var (
	// ErrStagedChanged says the item's copy is not the one listed (another size or staged-at time: staged again
	// since), or that it is gone. Nothing was removed.
	ErrStagedChanged = errors.New("the staged item is not the copy listed")
	// ErrStagedLocked says the agent's lock for the item stayed held past the wait. Nothing was removed.
	ErrStagedLocked = errors.New("the staged item's lock stayed held")
	// ErrStagedNoLock says the staging directory's file system has no flock support, so the agent stages there
	// without a lock and a removal can't take it. Nothing was removed; the prune refuses such a directory.
	ErrStagedNoLock = errors.New("the staging directory has no flock support")
)

// StagingCommandTimeout bounds each command of ListStaged and RemoveStaged: a listing, the disk use of every item,
// and a removal walk a directory that can hold hundreds of GB on a parallel file system, which CommandTimeout's
// 30 s does not cover.
const StagingCommandTimeout = 10 * time.Minute
