package fakeslurm

// New. What the staging inventory needs of the platform's file system (HBEP-4, Core operations, ListStaged and
// RemoveStaged; HBEP-11, What is staged): an entry's kind, size and modification time, a directory's children, a
// rename of a whole tree, and a mode added to a tree. In memory here; on disk in diskfs_staging.go.

import (
	"io/fs"
	"path"
	"sort"
	"strings"
	"time"
)

// fsEntry is what find and du read of one entry.
type fsEntry struct {
	dir   bool
	size  int64
	mtime time.Time
}

// newFSAt is the in-memory file system on the platform's clock.
func newFSAt(c Clock) *fsState {
	f := newFS()
	if c != nil {
		f.now = c.Now
	}
	return f
}

// touch sets p's modification time to now; "/" and "." are left as they are.
func (f *fsState) touch(p string) {
	if p == "" || p == "." {
		return
	}
	f.mtimes[p] = f.now()
}

func (f *fsState) entry(p string) (fsEntry, bool) {
	if file := f.files[p]; file != nil {
		return fsEntry{size: int64(len(file.Content)), mtime: f.mtimes[p]}, true
	}
	if f.isDir(p) {
		return fsEntry{dir: true, mtime: f.mtimes[p]}, true
	}
	return fsEntry{}, false
}

// children are the names directly in the directory p, sorted.
func (f *fsState) children(p string) []string {
	prefix := strings.TrimSuffix(p, "/") + "/"
	seen := map[string]bool{}
	add := func(q string) {
		if rest, ok := strings.CutPrefix(q, prefix); ok && rest != "" && !strings.Contains(rest, "/") {
			seen[rest] = true
		}
	}
	for q := range f.files {
		add(q)
	}
	for q := range f.dirs {
		add(q)
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// renameTree moves a file, or a directory and everything below it, from from to to. The caller has checked that from
// exists and to does not.
func (f *fsState) renameTree(from, to string) error {
	if f.files[from] != nil {
		return f.rename(from, to)
	}
	move := func(q string) (string, bool) {
		if q == from {
			return to, true
		}
		if rest, ok := strings.CutPrefix(q, from+"/"); ok {
			return to + "/" + rest, true
		}
		return "", false
	}
	files, dirs, mtimes := map[string]*File{}, map[string]fs.FileMode{}, map[string]time.Time{}
	for q, v := range f.files {
		if n, ok := move(q); ok {
			files[n] = v
			delete(f.files, q)
		}
	}
	for q, v := range f.dirs {
		if n, ok := move(q); ok {
			dirs[n] = v
			delete(f.dirs, q)
		}
	}
	for q, v := range f.mtimes {
		if n, ok := move(q); ok {
			mtimes[n] = v
			delete(f.mtimes, q)
		}
	}
	for q, v := range files {
		f.files[q] = v
	}
	for q, v := range dirs {
		f.dirs[q] = v
	}
	for q, v := range mtimes {
		f.mtimes[q] = v
	}
	f.touch(path.Dir(from))
	f.touch(path.Dir(to))
	return nil
}

// setMtime sets an entry's modification time for test setup; false when there is no entry.
func (f *fsState) setMtime(p string, t time.Time) bool {
	if _, ok := f.entry(p); !ok {
		return false
	}
	f.mtimes[p] = t
	return true
}

// chmodTree adds the mode bits to p and everything below it.
func (f *fsState) chmodTree(p string, add fs.FileMode) error {
	for q, file := range f.files {
		if q == p || strings.HasPrefix(q, p+"/") {
			file.Mode |= add
		}
	}
	for q, m := range f.dirs {
		if q == p || strings.HasPrefix(q, p+"/") {
			f.dirs[q] = m | add
		}
	}
	return nil
}

// SetModTime sets a file's or a directory's modification time for test setup: which of two staged items is older.
func (p *Platform) SetModTime(name string, t time.Time) bool {
	abs, err := absolute(name)
	if err != nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fs.setMtime(abs, t)
}

// HoldLock makes flock find the lock file held, as by an agent staging the item it guards, until ReleaseLock. The
// fake waits for nothing: a held lock is a wait that runs out (flock -w).
func (p *Platform) HoldLock(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.locks == nil {
		p.locks = map[string]bool{}
	}
	p.locks[path.Clean(name)] = true
}

// ReleaseLock ends HoldLock.
func (p *Platform) ReleaseLock(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.locks, path.Clean(name))
}

// FlockSupport is how the platform's file system answers flock(2): FlockOK, or one of the errors on which the agent
// stages without a lock.
type FlockSupport int

const (
	FlockOK     FlockSupport = iota
	FlockENOSYS              // "Function not implemented": no flock mount option
	FlockENOLCK              // "No locks available"
)

// SetFlockUnsupported makes flock fail as on a file system without flock support, where the agent stages without a
// lock.
func (p *Platform) SetFlockUnsupported(v FlockSupport) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flockUnsupported = v
}
