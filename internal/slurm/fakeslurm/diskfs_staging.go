package fakeslurm

// New. diskFS's side of fs_staging.go: the real entries under the root.

import (
	"io/fs"
	"os"
	"sort"
	"time"
)

func (d *diskFS) entry(p string) (fsEntry, bool) {
	rel, ok := d.rel(p)
	if !ok {
		return fsEntry{}, false
	}
	fi, err := d.rt.Lstat(rel)
	if err != nil {
		return fsEntry{}, false
	}
	return fsEntry{dir: fi.IsDir(), size: fi.Size(), mtime: fi.ModTime()}, true
}

func (d *diskFS) children(p string) []string {
	rel, ok := d.rel(p)
	if !ok {
		return nil
	}
	dir, err := d.rt.Open(rel)
	if err != nil {
		return nil
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil
	}
	sort.Strings(names)
	return names
}

func (d *diskFS) renameTree(from, to string) error { return d.rename(from, to) }

func (d *diskFS) setMtime(p string, t time.Time) bool {
	rel, ok := d.rel(p)
	if !ok {
		return false
	}
	return d.rt.Chtimes(rel, t, t) == nil
}

func (d *diskFS) chmodTree(p string, add fs.FileMode) error {
	rel, ok := d.rel(p)
	if !ok {
		return errOutside
	}
	return fs.WalkDir(d.rt.FS(), rel, func(q string, de fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if de.Type()&os.ModeSymlink != 0 {
			return nil
		}
		fi, err := de.Info()
		if err != nil {
			return err
		}
		return d.rt.Chmod(q, fi.Mode().Perm()|add)
	})
}
