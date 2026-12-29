package slurm

// ListStaged and RemoveStaged (HBEP-4, Core operations; HBEP-11, What is staged): what the staging directory holds,
// and the removal of one item under the agent's own lock. Every path is built from stagingDir and a name the
// staging layout allows (pkg/agentapi); nothing a caller typed reaches a command line as a path.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// stagedLockWait is how long a removal waits for the agent's lock (flock -w), and stagedLockBusy the exit flock gives
// when the wait runs out (-E), told apart from its other failures. util-linux flock exits EX_DATAERR (65) when flock(2)
// fails with ENOSYS or EOPNOTSUPP and EX_OSERR (71) with ENOLCK: the errors the agent stages without a lock on
// (internal/agent/stage/lock.go, flockUnsupported), told by the exit, never by a message in the login node's locale.
const (
	stagedLockWait    = 30
	stagedLockBusy    = 75
	flockUnsupported  = 65
	flockNoLocksAvail = 71
	flockNoInput      = 66 // EX_NOINPUT: the lock file can't be opened
	flockCantCreate   = 73 // EX_CANTCREAT: nor created
	// The locked line's own exits for "nothing was removed": the copy is not the one listed (3), or an orphan record's
	// image is there now (4). The removal's own failures exit otherwise.
	stagedCopyChanged = 3
	stagedImageThere  = 4
)

// The staging layout's names (pkg/agentapi, layout.go).
var (
	hex64           = regexp.MustCompile(`^[0-9a-f]{64}$`)
	stagedImageName = regexp.MustCompile(`^([0-9a-f]{64})\.(sif|sandbox)$`)
	stagedSidecar   = regexp.MustCompile(`^([0-9a-f]{64})\.(sif\.sha256|sandbox\.manifest)$`)
	stagedImageLock = regexp.MustCompile(`^\.[0-9a-f]{64}\.lock$`)
	stagedAsideName = regexp.MustCompile(`^\.pruned-[0-9a-f]{64}-[0-9a-f]{16}$`)
)

// findLine lists dir's entries between the depths, one line each: kind, size, modification time, relative path.
func findLine(dir string, minDepth, maxDepth int) string {
	return fmt.Sprintf("find %s -mindepth %d -maxdepth %d -printf '%%y %%s %%T@ %%P\\n'", dir, minDepth, maxDepth)
}

type foundEntry struct {
	dir   bool
	size  int64
	mtime time.Time
	stamp string // the modification time as find printed it
	rel   string
	// other is an entry that is neither a directory nor a regular file (a symbolic link, a FIFO ...): never an item
	// of the layout, so listed unrecognised.
	other bool
}

// parseFound reads findLine's output. A line it can't read is an error: the listing is then not read.
func parseFound(out []byte) ([]foundEntry, error) {
	var es []foundEntry
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		f := strings.SplitN(line, " ", 4)
		if len(f) != 4 || len(f[0]) != 1 {
			return nil, fmt.Errorf("a listing line has %d fields", len(f))
		}
		size, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("a listing line's size: %w", err)
		}
		t, err := parseEpoch(f[2])
		if err != nil {
			return nil, err
		}
		es = append(es, foundEntry{dir: f[0] == "d", other: f[0] != "d" && f[0] != "f", size: size, mtime: t, stamp: f[2], rel: f[3]})
	}
	return es, sc.Err()
}

// parseEpoch reads find's %T@: seconds since the epoch with a fraction.
func parseEpoch(s string) (time.Time, error) {
	sec, frac, _ := strings.Cut(s, ".")
	n, err := strconv.ParseInt(sec, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("a listing line's time: %w", err)
	}
	var ns int64
	if frac != "" {
		if len(frac) > 9 {
			frac = frac[:9]
		}
		for len(frac) < 9 {
			frac += "0"
		}
		if ns, err = strconv.ParseInt(frac, 10, 64); err != nil {
			return time.Time{}, fmt.Errorf("a listing line's time: %w", err)
		}
	}
	return time.Unix(n, ns).UTC(), nil
}

// dirStampsLine prints the time of every directory below checkpoints/ two levels under a revision directory or
// deeper, in find's order.
func dirStampsLine(dir string) string {
	return fmt.Sprintf("find %s -mindepth 5 -type d -printf '%%T@ %%P\\n'", dir)
}

// treeStampLine prints one checkpoint's stamp: the time of each top-level entry but the lock, then of each directory
// two levels down or deeper, in find's order, each followed by a comma.
func treeStampLine(abs string) string {
	return "find " + abs + " -mindepth 1 -maxdepth 1 ! -name " + agentapi.CheckpointLockName + " -printf %T@, && find " +
		abs + " -mindepth 2 -type d -printf %T@,"
}

// dirStamps is the deep part of each revision directory's stamp (treeStampLine's second find) from one listing of
// checkpoints/. A missing checkpoints/ is no stamps.
func (b *Batch) dirStamps(ctx context.Context, dir string) (map[string]string, error) {
	res, err := b.runStaging(ctx, dirStampsLine(dir))
	if err != nil {
		return nil, fmt.Errorf("list the checkpoints' directories: %w", err)
	}
	if res.ExitCode != 0 {
		if t, err := b.runStaging(ctx, "test -d "+dir); err == nil && t.ExitCode == 1 {
			return nil, nil
		}
		return nil, fmt.Errorf("list the checkpoints' directories: exit %d", res.ExitCode)
	}
	out := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(res.Stdout))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		stamp, rel, ok := strings.Cut(sc.Text(), " ")
		if !ok || !stampForm.MatchString(stamp) {
			continue
		}
		parts := strings.SplitN(rel, "/", 4)
		if len(parts) < 3 {
			continue
		}
		r := strings.Join(parts[:3], "/")
		out[r] += stamp + ","
	}
	return out, sc.Err()
}

// runStaging runs one command of the inventory under its own timeout.
func (b *Batch) runStaging(ctx context.Context, line string) (Result, error) {
	return b.runner.Run(ctx, Command{Line: line, Timeout: provider.StagingCommandTimeout})
}

// listDir runs findLine on stagingDir/rel. A directory that isn't there lists nothing: find's failure is told from a
// missing directory by a test -d of its own.
func (b *Batch) listDir(ctx context.Context, staging, rel string, minDepth, maxDepth int) ([]foundEntry, error) {
	dir := staging + "/" + rel
	res, err := b.runStaging(ctx, findLine(dir, minDepth, maxDepth))
	if err != nil {
		return nil, fmt.Errorf("list %s/: %w", rel, err)
	}
	if res.ExitCode != 0 {
		t, err := b.runStaging(ctx, "test -d "+dir)
		if err == nil && t.ExitCode == 1 {
			return nil, nil
		}
		return nil, fmt.Errorf("list %s/: exit %d", rel, res.ExitCode)
	}
	return parseFound(res.Stdout)
}

// ListStaged implements provider.Batch: images/ and the builds to depth 1, checkpoints/ to the revision's depth and
// its files, alloc/ to depth 1, then one du -sk of every item. Lock files are not items; the agent's temporary and
// moved-aside names, and names the layout doesn't have, are listed unrecognised.
func (b *Batch) ListStaged(ctx context.Context) ([]provider.StagedItem, error) {
	paths, err := b.Paths(ctx)
	if err != nil {
		return nil, err
	}
	s := paths.Staging
	var items []provider.StagedItem
	add := func(it provider.StagedItem) { items = append(items, it) }

	imgs, err := b.listDir(ctx, s, agentapi.ImagesDir, 1, 1)
	if err != nil {
		return nil, err
	}
	sidecars := map[string]foundEntry{}
	images := map[string]bool{} // "<hex>.sif" for a SIF file, "<hex>.sandbox" for a sandbox directory
	for _, e := range imgs {
		if m := stagedImageName.FindStringSubmatch(e.rel); m != nil && (m[2] == "sandbox") == e.dir {
			images[e.rel] = true
		}
		if m := stagedSidecar.FindStringSubmatch(e.rel); m != nil && !e.dir {
			sidecars[e.rel] = e
		}
	}
	for _, e := range imgs {
		rel := agentapi.ImagesDir + "/" + e.rel
		switch m := stagedImageName.FindStringSubmatch(e.rel); {
		case e.other:
			add(provider.StagedItem{Kind: provider.StagedUnrecognised, Path: rel, Key: rel, StagedAt: e.mtime})
		case m != nil && (m[2] == "sandbox") == e.dir:
			format := agentapi.ImageFormatSIF
			sidecar := e.rel + ".sha256"
			if m[2] == "sandbox" {
				format, sidecar = agentapi.ImageFormatSandbox, e.rel+".manifest"
			}
			at, stamp, stampPath := e.mtime, e.stamp, rel
			if sc, ok := sidecars[sidecar]; ok {
				at, stamp, stampPath = sc.mtime, sc.stamp, agentapi.ImagesDir+"/"+sidecar
			}
			add(provider.StagedItem{Kind: provider.StagedImage, Path: rel, Key: "sha256:" + m[1], ImageFormat: format, Digest: "sha256:" + m[1],
				StagedAt: at, Stamp: stamp, StampPath: stampPath})
		case stagedSidecar.MatchString(e.rel) && !e.dir:
			m := stagedSidecar.FindStringSubmatch(e.rel)
			if images[strings.TrimSuffix(strings.TrimSuffix(e.rel, ".sha256"), ".manifest")] {
				continue // the record of an image listed above, of its own format
			}
			format := agentapi.ImageFormatSIF
			if strings.HasPrefix(m[2], "sandbox") {
				format = agentapi.ImageFormatSandbox
			}
			add(provider.StagedItem{Kind: provider.StagedSidecar, Path: rel, Key: rel, ImageFormat: format, Digest: "sha256:" + m[1],
				StagedAt: e.mtime, Stamp: e.stamp, StampPath: rel})
		case stagedImageLock.MatchString(e.rel) && !e.dir:
			// The agent's lock: never an item, never removed.
		case stagedAsideName.MatchString(e.rel):
			add(provider.StagedItem{Kind: provider.StagedAside, Path: rel, Key: rel, StagedAt: e.mtime})
		default:
			add(provider.StagedItem{Kind: provider.StagedUnrecognised, Path: rel, Key: rel, StagedAt: e.mtime})
		}
	}

	ckpts, err := b.listDir(ctx, s, agentapi.CheckpointsDir, 3, 4)
	if err != nil {
		return nil, err
	}
	revs := map[string]foundEntry{}
	files := map[string]int{} // a revision directory's entries besides its lock
	for _, e := range ckpts {
		parts := strings.Split(e.rel, "/")
		switch len(parts) {
		case 3:
			revs[e.rel] = e
		case 4:
			if parts[3] != agentapi.CheckpointLockName {
				files[strings.Join(parts[:3], "/")]++
			}
		}
	}
	// A checkpoint's stamp (treeStampLine) is the time of each of its top-level entries but the lock, then of each
	// directory below them, in find's own order, each followed by a comma. An agent stages a file under the
	// checkpoint's lock by a temporary name renamed into place in the file's own directory, so a re-stage anywhere in
	// it moves one of them: a top-level file's own time, or its directory's. The revision directory's own time is
	// not in it: flock creating a missing lock file there moves it.
	deepStamps, err := b.dirStamps(ctx, s+"/"+agentapi.CheckpointsDir)
	if err != nil {
		return nil, err
	}
	topStamps := map[string]string{}
	for _, e := range ckpts {
		if parts := strings.Split(e.rel, "/"); len(parts) == 4 && parts[3] != agentapi.CheckpointLockName {
			topStamps[strings.Join(parts[:3], "/")] += e.stamp + ","
		}
	}
	revNames := make([]string, 0, len(revs))
	for r := range revs {
		revNames = append(revNames, r)
	}
	sort.Strings(revNames)
	for _, r := range revNames {
		e := revs[r]
		parts := strings.Split(r, "/")
		repo, rev := parts[0]+"/"+parts[1], parts[2]
		rel := agentapi.CheckpointsDir + "/" + r
		switch {
		case !e.dir || !agentapi.CheckpointRepositoryForm.MatchString(repo) || !agentapi.CheckpointRevisionForm.MatchString(rev):
			add(provider.StagedItem{Kind: provider.StagedUnrecognised, Path: rel, Key: rel, StagedAt: e.mtime})
		case files[r] == 0:
			// Only its lock: a pruned checkpoint whose directory the agent's lock keeps. No item.
		default:
			add(provider.StagedItem{Kind: provider.StagedCheckpoint, Path: rel, Key: repo + "@" + rev, Repository: repo, Revision: rev,
				StagedAt: e.mtime, Stamp: topStamps[r] + deepStamps[r], StampPath: rel})
		}
	}

	for _, kind := range []string{provider.BuildAgent, provider.BuildFrpc, provider.BuildEnvoy} {
		es, err := b.listDir(ctx, s, kind, 1, 1)
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			rel := kind + "/" + e.rel
			if e.dir && hex64.MatchString(e.rel) {
				add(provider.StagedItem{Kind: provider.StagedBuild, Path: rel, Key: kind + "/" + e.rel, BuildKind: kind, Digest: e.rel, StagedAt: e.mtime})
			} else {
				add(provider.StagedItem{Kind: provider.StagedUnrecognised, Path: rel, Key: rel, StagedAt: e.mtime})
			}
		}
	}

	allocs, err := b.allocationItems(ctx, s)
	if err != nil {
		return nil, err
	}
	items = append(items, allocs...)

	if err := b.stagedSizes(ctx, s, items); err != nil {
		return nil, err
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].Path < items[j].Path })
	return items, nil
}

// allocationItems lists alloc/ to depth 1: an Allocation's directory by the tag form, anything else unrecognised.
func (b *Batch) allocationItems(ctx context.Context, staging string) ([]provider.StagedItem, error) {
	es, err := b.listDir(ctx, staging, "alloc", 1, 1)
	if err != nil {
		return nil, err
	}
	var items []provider.StagedItem
	for _, e := range es {
		rel := "alloc/" + e.rel
		if e.dir && agentapi.IsTag(e.rel) {
			items = append(items, provider.StagedItem{Kind: provider.StagedAllocation, Path: rel, Key: e.rel, Tag: e.rel, StagedAt: e.mtime, SizeKiB: -1})
		} else {
			items = append(items, provider.StagedItem{Kind: provider.StagedUnrecognised, Path: rel, Key: rel, StagedAt: e.mtime, SizeKiB: -1})
		}
	}
	return items, nil
}

// ListStagedAllocations implements provider.Batch: alloc/ alone, one find, no disk use (each item's SizeKiB is -1).
func (b *Batch) ListStagedAllocations(ctx context.Context) ([]provider.StagedItem, error) {
	paths, err := b.Paths(ctx)
	if err != nil {
		return nil, err
	}
	items, err := b.allocationItems(ctx, paths.Staging)
	if err != nil {
		return nil, err
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].Path < items[j].Path })
	return items, nil
}

// stagedSizes fills each item's SizeKiB from du -sk of the items' paths, as few commands as keep each line under
// stagedDuLine bytes (a long line is refused by the login node's exec). An item whose path is outside the safe
// characters (an unrecognised one) is not measured, nor one that went between the listing and du: both keep -1.
func (b *Batch) stagedSizes(ctx context.Context, staging string, items []provider.StagedItem) error {
	const stagedDuLine = 64 * 1024
	sizes := map[string]int64{}
	var batch []string
	length := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		res, err := b.runStaging(ctx, "du -sk "+strings.Join(batch, " "))
		batch, length = nil, 0
		if err != nil {
			return fmt.Errorf("disk use of the staged items: %w", err)
		}
		if res.ExitCode != 0 && res.ExitCode != 1 { // 1: a path went since the listing
			return fmt.Errorf("disk use of the staged items: exit %d", res.ExitCode)
		}
		sc := bufio.NewScanner(bytes.NewReader(res.Stdout))
		for sc.Scan() {
			kib, p, ok := strings.Cut(sc.Text(), "\t")
			if !ok {
				continue
			}
			n, err := strconv.ParseInt(kib, 10, 64)
			if err != nil {
				return fmt.Errorf("disk use of the staged items: %w", err)
			}
			sizes[p] = n
		}
		return nil
	}
	for i := range items {
		items[i].SizeKiB = -1
		if checkRelPath(items[i].Path) != nil {
			continue
		}
		p := staging + "/" + items[i].Path
		if length+len(p)+1 > stagedDuLine {
			if err := flush(); err != nil {
				return err
			}
		}
		batch, length = append(batch, p), length+len(p)+1
	}
	if err := flush(); err != nil {
		return err
	}
	for i := range items {
		if n, ok := sizes[staging+"/"+items[i].Path]; ok {
			items[i].SizeKiB = n
		}
	}
	return nil
}

// stagedPath rebuilds an item's path from its typed key, through the layout's own helpers, and checks it is the path
// listed: a removal never takes a path from its caller.
func stagedPath(it provider.StagedItem) (string, error) {
	var want string
	switch it.Kind {
	case provider.StagedImage:
		if !hex64.MatchString(strings.TrimPrefix(it.Digest, "sha256:")) || !strings.HasPrefix(it.Digest, "sha256:") {
			return "", fmt.Errorf("%w: an image's digest", provider.ErrInvalidRequest)
		}
		want = agentapi.StagedImagePath(it.Digest, it.ImageFormat)
	case provider.StagedSidecar:
		if !hex64.MatchString(strings.TrimPrefix(it.Digest, "sha256:")) {
			return "", fmt.Errorf("%w: a sidecar's digest", provider.ErrInvalidRequest)
		}
		want = agentapi.StagedImagePath(it.Digest, it.ImageFormat) + ".sha256"
		if it.ImageFormat == agentapi.ImageFormatSandbox {
			want = agentapi.StagedImagePath(it.Digest, it.ImageFormat) + ".manifest"
		}
	case provider.StagedCheckpoint:
		if !agentapi.CheckpointRepositoryForm.MatchString(it.Repository) || !agentapi.CheckpointRevisionForm.MatchString(it.Revision) {
			return "", fmt.Errorf("%w: a checkpoint's repository or revision", provider.ErrInvalidRequest)
		}
		want = agentapi.StagedCheckpointDir(it.Repository, it.Revision)
	case provider.StagedBuild:
		if (it.BuildKind != provider.BuildAgent && it.BuildKind != provider.BuildFrpc && it.BuildKind != provider.BuildEnvoy) || !hex64.MatchString(it.Digest) {
			return "", fmt.Errorf("%w: a build's kind or digest", provider.ErrInvalidRequest)
		}
		want = it.BuildKind + "/" + it.Digest
	case provider.StagedAside:
		if !strings.HasPrefix(it.Path, agentapi.ImagesDir+"/") || !stagedAsideName.MatchString(path.Base(it.Path)) || path.Dir(it.Path) != agentapi.ImagesDir {
			return "", fmt.Errorf("%w: an aside copy's name", provider.ErrInvalidRequest)
		}
		want = it.Path
	default:
		return "", fmt.Errorf("%w: a %s item is not removed here", provider.ErrInvalidRequest, it.Kind)
	}
	if want != it.Path {
		return "", fmt.Errorf("%w: the item's path is not its key's", provider.ErrInvalidRequest)
	}
	return want, nil
}

// RemoveStaged implements provider.Batch. It first reads the item's copy again (its staged-at time and its disk use,
// as ListStaged read them) and removes nothing when it differs. Then, under the agent's lock where the item has one
// (flock -w, the wait bounded; a file system without flock support refuses), it removes the item and no lock file:
//   - an image: renamed aside (images/.pruned-<hex>-<nonce>) and its record removed under images/.<hex>.lock, then
//     the aside copy made writable (a sandbox tree may hold read-only directories) and removed;
//   - a checkpoint: every entry of its revision directory but the lock, under the lock, the directory and lock kept;
//   - a sidecar: removed under its image's lock only while no image is there;
//   - a build or an aside copy: removed whole;
//   - an Allocation's directory: RemoveAllocationFiles.
func (b *Batch) RemoveStaged(ctx context.Context, it provider.StagedItem) error {
	if it.Kind == provider.StagedAllocation {
		if !agentapi.IsTag(it.Tag) || it.Path != agentapi.AllocationDir(it.Tag) || it.Key != it.Tag {
			return fmt.Errorf("%w: the item is not an Allocation's directory by its tag", provider.ErrInvalidRequest)
		}
		if err := b.checkStagedCopy(ctx, it); err != nil {
			return err
		}
		return b.RemoveAllocationFiles(ctx, it.Tag)
	}
	rel, err := stagedPath(it)
	if err != nil {
		return err
	}
	paths, err := b.Paths(ctx)
	if err != nil {
		return err
	}
	s := paths.Staging
	abs := s + "/" + rel
	if err := b.checkStagedCopy(ctx, it); err != nil {
		return err
	}
	switch it.Kind {
	case provider.StagedImage:
		sidecar := abs + ".sha256"
		if it.ImageFormat == agentapi.ImageFormatSandbox {
			sidecar = abs + ".manifest"
		}
		aside := s + "/" + agentapi.ImagesDir + "/.pruned-" + strings.TrimPrefix(it.Digest, "sha256:") + "-" + nonce()
		if err := b.underLock(ctx, s, it, s+"/"+agentapi.StagedImageLockPath(it.Digest), "mv -fT "+abs+" "+aside+" && rm -f "+sidecar); err != nil {
			return err
		}
		return b.removeAside(ctx, aside)
	case provider.StagedCheckpoint:
		// Every entry but the lock, by find itself: no file name of the checkpoint reaches the command line, so a
		// Hub file name outside the safe characters is removed as any other.
		return b.underLock(ctx, s, it, abs+"/"+agentapi.CheckpointLockName,
			"find "+abs+" -mindepth 1 -maxdepth 1 ! -name "+agentapi.CheckpointLockName+" -exec rm -rf \"{}\" +")
	case provider.StagedSidecar:
		img := s + "/" + agentapi.StagedImagePath(it.Digest, it.ImageFormat)
		return b.underLock(ctx, s, it, s+"/"+agentapi.StagedImageLockPath(it.Digest),
			fmt.Sprintf("test ! -e %s || exit %d && rm -f %s", img, stagedImageThere, abs))
	case provider.StagedAside:
		return b.removeAside(ctx, abs)
	case provider.StagedBuild:
		res, err := b.runStaging(ctx, removeTreeLine(abs))
		if err != nil {
			return fmt.Errorf("remove the build: %w", err)
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("remove the build: exit %d", res.ExitCode)
		}
		return nil
	}
	return fmt.Errorf("%w: a %s item is not removed here", provider.ErrInvalidRequest, it.Kind)
}

// stagedExit is a locked command's own non-zero exit.
type stagedExit struct{ code int }

func (e *stagedExit) Error() string { return fmt.Sprintf("exit %d", e.code) }

// underLock runs line under the lock file with flock -w, after comparing the item's stamp (its staged-at time as
// ListStaged printed it) and its disk use with what the same lock reads: a copy staged again since, in the seconds
// since checkStagedCopy too, is never removed. The disk use is read while the agent's lock is held, so an agent that
// wants the item waits for it; the prune touches only items no deployment names. A wait that runs out is ErrStagedLocked, a file system without flock
// support ErrStagedNoLock, and a stamp that differs, or an entry gone, ErrStagedChanged. The line is run by sh -c,
// its words in the safe characters.
func (b *Batch) underLock(ctx context.Context, staging string, it provider.StagedItem, lock, line string) error {
	stampAbs, err := stampPath(staging, it)
	if err != nil {
		return err
	}
	if it.SizeKiB < 0 {
		return fmt.Errorf("%w: the item's size was not read", provider.ErrInvalidRequest)
	}
	abs := staging + "/" + it.Path
	// Its time as listed, and its disk use as listed (du's own line: the KiB, a tab, the path as named).
	check := fmt.Sprintf(`test "$(%s)" = %s || exit %d && test "$(du -sk %s)" = "%d`+"\t"+`%s" || exit %d`,
		stampLine(it, stampAbs), it.Stamp, stagedCopyChanged, abs, it.SizeKiB, abs, stagedCopyChanged)
	cmd := fmt.Sprintf("flock -E %d -w %d %s sh -c '%s && %s'", stagedLockBusy, stagedLockWait, lock, check, line)
	res, err := b.runStaging(ctx, cmd)
	if err != nil {
		return fmt.Errorf("remove under the agent's lock: %w", err)
	}
	switch {
	case res.ExitCode == 0:
		return nil
	case res.ExitCode == stagedLockBusy:
		return provider.ErrStagedLocked
	case res.ExitCode == flockUnsupported, res.ExitCode == flockNoLocksAvail:
		return provider.ErrStagedNoLock
	case res.ExitCode == stagedCopyChanged:
		return fmt.Errorf("%w: its time or disk use under the lock is not the one listed", provider.ErrStagedChanged)
	case res.ExitCode == stagedImageThere:
		return fmt.Errorf("%w: its image is there now", provider.ErrStagedChanged)
	case res.ExitCode == flockNoInput, res.ExitCode == flockCantCreate:
		return fmt.Errorf("remove under the agent's lock: flock can't open the lock file: exit %d", res.ExitCode)
	}
	// The removal itself failed, possibly part way: not "changed", which promises nothing was removed.
	return fmt.Errorf("remove under the agent's lock: the removal failed: %w", &stagedExit{code: res.ExitCode})
}

// stampForm is find's %T@: seconds since the epoch, with a fraction; treeStampForm a checkpoint's list of them.
var (
	stampForm     = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)
	treeStampForm = regexp.MustCompile(`^([0-9]+(\.[0-9]+)?,)+$`)
)

// stampLine prints an item's stamp: a checkpoint's every directory's time (treeStampLine), else the time of its
// stamp's entry.
func stampLine(it provider.StagedItem, abs string) string {
	if it.Kind == provider.StagedCheckpoint {
		return treeStampLine(abs)
	}
	return "find " + abs + " -maxdepth 0 -printf %T@"
}

// stampPath is the absolute path of the entry an item's stamp is the time of: the item itself, or an image's record.
func stampPath(staging string, it provider.StagedItem) (string, error) {
	form := stampForm
	if it.Kind == provider.StagedCheckpoint {
		form = treeStampForm
	}
	if !form.MatchString(it.Stamp) {
		return "", fmt.Errorf("%w: the item's stamp", provider.ErrInvalidRequest)
	}
	ok := it.StampPath == it.Path
	if it.Kind == provider.StagedImage {
		ok = ok || it.StampPath == it.Path+".sha256" || it.StampPath == it.Path+".manifest"
	}
	if !ok {
		return "", fmt.Errorf("%w: the item's stamp is not of the item or its record", provider.ErrInvalidRequest)
	}
	return staging + "/" + it.StampPath, nil
}

// removeAside makes an aside copy writable and removes it.
func (b *Batch) removeAside(ctx context.Context, abs string) error {
	res, err := b.runStaging(ctx, "chmod -R u+w "+abs+" && rm -rf "+abs)
	if err != nil {
		return fmt.Errorf("remove the copy moved aside: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("remove the copy moved aside: exit %d", res.ExitCode)
	}
	return nil
}

// checkStagedCopy reads the item's staged-at time and disk use again, as ListStaged read them (for an image, its
// record's time when it has one), and is ErrStagedChanged when either differs or the item is gone.
func (b *Batch) checkStagedCopy(ctx context.Context, it provider.StagedItem) error {
	paths, err := b.Paths(ctx)
	if err != nil {
		return err
	}
	abs := paths.Staging + "/" + it.Path
	at, ok, err := b.stagedTime(ctx, abs)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: it is gone", provider.ErrStagedChanged)
	}
	if it.Kind == provider.StagedImage {
		sidecar := abs + ".sha256"
		if it.ImageFormat == agentapi.ImageFormatSandbox {
			sidecar = abs + ".manifest"
		}
		if t, found, err := b.stagedTime(ctx, sidecar); err != nil {
			return err
		} else if found {
			at = t
		}
	}
	res, err := b.runStaging(ctx, "du -sk "+abs)
	if err != nil {
		return fmt.Errorf("read the item again: %w", err)
	}
	kib := int64(-1)
	if res.ExitCode == 0 {
		f, _, _ := strings.Cut(string(res.Stdout), "\t")
		if kib, err = strconv.ParseInt(strings.TrimSpace(f), 10, 64); err != nil {
			return fmt.Errorf("read the item again: %w", err)
		}
	}
	if !at.Equal(it.StagedAt) || kib != it.SizeKiB {
		return fmt.Errorf("%w: staged %s, %d KiB now; %s, %d KiB listed", provider.ErrStagedChanged,
			at.Format(time.RFC3339Nano), kib, it.StagedAt.Format(time.RFC3339Nano), it.SizeKiB)
	}
	return nil
}

// stagedTime is one entry's modification time; found is false when it isn't there.
func (b *Batch) stagedTime(ctx context.Context, abs string) (time.Time, bool, error) {
	res, err := b.runStaging(ctx, findLine(abs, 0, 0))
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read the item again: %w", err)
	}
	if res.ExitCode != 0 {
		return time.Time{}, false, nil
	}
	es, err := parseFound(res.Stdout)
	if err != nil || len(es) != 1 {
		return time.Time{}, false, fmt.Errorf("read the item again: %d entries", len(es))
	}
	return es[0].mtime, true, nil
}

func nonce() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
