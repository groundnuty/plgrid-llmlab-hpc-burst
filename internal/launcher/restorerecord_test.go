package launcher

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A restore leaves its record in the state directory, mode 600, with its own clock's time and the backup, so
// can-submit knows that jobs submitted before it may be orphans of Providers it dropped (HBEP-11, the launcher; Can
// anything still submit). A later restore replaces it. With no restore there is no record.
func TestRestoreLeavesItsRecord(t *testing.T) {
	l := storeLayout(t)
	if rec, err := ReadRestoreRecord(l.dir); rec != nil || err != nil {
		t.Fatalf("before any restore: %v, %v; want no record", rec, err)
	}
	putStore(t, l, "v1", "tok1", "")
	backup, err := backupStore(l, "v1.35.9+k3s1")
	if err != nil {
		t.Fatal(err)
	}
	putStore(t, l, "v2", "tok2", "")
	when := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	if _, err := Restore(RestoreOptions{StateDir: l.dir, Backup: backup, Now: func() time.Time { return when }}); err != nil {
		t.Fatal(err)
	}
	rec, err := ReadRestoreRecord(l.dir)
	if err != nil || rec == nil {
		t.Fatalf("the record: %v, %v", rec, err)
	}
	abs, _ := filepath.Abs(backup)
	if !rec.RestoredAt.Equal(when) || rec.Backup != abs {
		t.Errorf("the record %+v, want restored at %s from %s", rec, when, abs)
	}
	fi, err := os.Stat(filepath.Join(l.dir, RestoreRecordName))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the record's mode: %v, %v; want 0600", fi, err)
	}
	// A later restore's record replaces it (restore writes it the same way, in one rename).
	later := when.Add(90 * time.Minute)
	if err := writeRestoreRecord(l.dir, RestoreRecord{RestoredAt: later, Backup: "b2"}); err != nil {
		t.Fatal(err)
	}
	if rec, err := ReadRestoreRecord(l.dir); err != nil || rec == nil || !rec.RestoredAt.Equal(later) || rec.Backup != "b2" {
		t.Errorf("the later record: %+v, %v; want restored at %s from b2", rec, err, later)
	}
}
