package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The stack id is read as written, absent is "" and no error, and an unreadable or malformed one is an error that
// names the file and the fix (stackid.go; HBEP-11, The launcher, names the stack).
func TestReadStackID(t *testing.T) {
	l := storeLayout(t)
	if id, err := l.readStackID(); id != "" || err != nil {
		t.Fatalf("absent: %q, %v; want \"\" and no error", id, err)
	}
	for _, c := range []struct{ content, want, err string }{
		{"0123456789ab\n", "0123456789ab", ""},
		{"0123456789ab", "0123456789ab", ""},
		{"0123456789AB\n", "", "does not hold 12 lowercase hex characters"},
		{"", "", "does not hold 12 lowercase hex characters"},
		{"0123456789ab\nextra\n", "", "does not hold 12 lowercase hex characters"},
	} {
		if err := os.WriteFile(l.stackIDFile(), []byte(c.content), 0o600); err != nil {
			t.Fatal(err)
		}
		id, err := l.readStackID()
		if c.err == "" {
			if id != c.want || err != nil {
				t.Errorf("%q: %q, %v; want %q", c.content, id, err, c.want)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.err) || !strings.Contains(err.Error(), l.stackIDFile()) ||
			!strings.Contains(err.Error(), "write the stack's id back") || !strings.Contains(err.Error(), "only once no job of the stack is live") {
			t.Errorf("%q: %q, %v; want the refusal naming the file and the fix", c.content, id, err)
		}
	}
}

// ensureStackID writes a new id once, mode 600, with no temporary file left, and never rewrites it.
func TestEnsureStackIDWritesOnceAndNeverRewrites(t *testing.T) {
	l := storeLayout(t)
	id, err := l.ensureStackID()
	if err != nil || !v1alpha1.ValidStackID(id) {
		t.Fatalf("the first ensure: %q, %v", id, err)
	}
	fi, err := os.Stat(l.stackIDFile())
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode: %v, %v; want 0600", fi, err)
	}
	ents, _ := os.ReadDir(l.dir)
	for _, e := range ents {
		if strings.Contains(e.Name(), ".tmp") {
			t.Errorf("leftover %s", e.Name())
		}
	}
	again, err := l.ensureStackID()
	if err != nil || again != id {
		t.Errorf("the second ensure: %q, %v; want %q, unchanged", again, err, id)
	}
	other := storeLayout(t)
	if o, _ := other.ensureStackID(); o == id {
		t.Errorf("two state directories got one id %q", id)
	}
	// A malformed one is refused, never replaced.
	if err := os.WriteFile(l.stackIDFile(), []byte("bad\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ensureStackID(); err == nil {
		t.Error("ensure replaced a malformed stack id instead of refusing")
	}
	if b, _ := os.ReadFile(l.stackIDFile()); string(b) != "bad\n" {
		t.Errorf("the malformed file was rewritten: %q", b)
	}
}

// restoreWithIDs takes a backup of a store whose state directory holds backupID ("" for none, as before the marker),
// and gives back the backup and a second state directory holding localID ("" for none), with a store of its own.
func restoreWithIDs(t *testing.T, backupID, localID string) (string, layout) {
	t.Helper()
	src := storeLayout(t)
	putStore(t, src, "v1", "tok1", "")
	if backupID != "" {
		if err := src.writeStackID(backupID); err != nil {
			t.Fatal(err)
		}
	}
	backup, err := backupStore(src, "v1.35.9+k3s1")
	if err != nil {
		t.Fatal(err)
	}
	info, err := readBackupInfo(backup)
	if err != nil || info.StackID != backupID {
		t.Fatalf("backup.json's stack id %q, %v; want %q", info.StackID, err, backupID)
	}
	dst := storeLayout(t)
	putStore(t, dst, "v2", "tok2", "")
	if localID != "" {
		if err := dst.writeStackID(localID); err != nil {
			t.Fatal(err)
		}
	}
	return backup, dst
}

// The upgrade's backup records the stack id; restore writes a recorded id into a state directory without one, keeps
// an equal one, and refuses another stack's, naming both ids, before anything changes; a backup that recorded none
// changes nothing. restored.json records whether the backup recorded one.
func TestRestoreByTheBackupsStackID(t *testing.T) {
	const a, b = "aaaaaaaaaaaa", "bbbbbbbbbbbb"
	for _, c := range []struct {
		name, backupID, localID, wantID string
		recorded                        bool
		refused                         string
	}{
		{"a recovery into a directory without an id keeps the stack's", a, "", a, true, ""},
		{"the same stack", a, a, a, true, ""},
		{"another stack's backup is refused", b, a, a, false, "the backup " /* names both */},
		{"a pre-marker backup changes nothing", "", a, a, false, ""},
		{"a pre-marker backup into a directory without an id writes none", "", "", "", false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			backup, dst := restoreWithIDs(t, c.backupID, c.localID)
			_, err := Restore(RestoreOptions{StateDir: dst.dir, Backup: backup})
			if c.refused != "" {
				if err == nil || !strings.Contains(err.Error(), "nothing was restored") || !strings.Contains(err.Error(), c.backupID) ||
					!strings.Contains(err.Error(), c.localID) || !strings.Contains(err.Error(), "restore into an empty state directory instead") {
					t.Fatalf("restore: %v; want the refusal naming both ids", err)
				}
				if rec, _ := ReadRestoreRecord(dst.dir); rec != nil {
					t.Errorf("a refused restore wrote its record: %+v", rec)
				}
				if db, _ := os.ReadFile(dst.storeDB()); string(db) != "v2" {
					t.Errorf("a refused restore changed the store: %q", db)
				}
			} else if err != nil {
				t.Fatalf("restore: %v", err)
			}
			if id, err := dst.readStackID(); err != nil || id != c.wantID {
				t.Errorf("the stack id after: %q, %v; want %q", id, err, c.wantID)
			}
			if c.refused == "" {
				rec, err := ReadRestoreRecord(dst.dir)
				if err != nil || rec == nil || rec.StackIDRecorded != c.recorded {
					t.Errorf("the restore record %+v, %v; want stackIDRecorded %v", rec, err, c.recorded)
				}
			}
		})
	}
	// A malformed local id refuses the restore before anything changes.
	backup, dst := restoreWithIDs(t, a, "")
	if err := os.WriteFile(dst.stackIDFile(), []byte("x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(RestoreOptions{StateDir: dst.dir, Backup: backup}); err == nil || !strings.Contains(err.Error(), "nothing was restored") {
		t.Errorf("restore over a malformed stack id: %v; want a refusal", err)
	}
	// A record written before the marker reads as no stack id recorded.
	if err := os.WriteFile(filepath.Join(dst.dir, RestoreRecordName), []byte(`{"restoredAt":"2026-12-01T00:00:00Z","backup":"b"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if rec, err := ReadRestoreRecord(dst.dir); err != nil || rec == nil || rec.StackIDRecorded {
		t.Errorf("an old record: %+v, %v; want stackIDRecorded false", rec, err)
	}
}

// An up refused after preflight, on the store's version rule (a store with no record of the release that wrote it),
// writes no stack id: the id comes only after the last refusal. It needs no k3s binary; the refusal at the very last
// check, the ports, is TestAnUpRefusedAtItsLastCheckWritesNoStackID's, with the pinned binary.
func TestAnUpRefusedOnTheStoreVersionWritesNoStackID(t *testing.T) {
	l := storeLayout(t)
	putStore(t, l, "v1", "tok1", "")
	_, err := Up(context.Background(), UpOptions{StateDir: l.dir, BinDir: t.TempDir(), PortBase: 29840})
	if err == nil || !strings.Contains(err.Error(), "refusing to start") || !strings.Contains(err.Error(), "no record of the k3s release") {
		t.Fatalf("up over a store with no release record: %v; want the store-version refusal", err)
	}
	if _, err := os.Stat(l.stackIDFile()); !os.IsNotExist(err) {
		t.Errorf("a refused up wrote %s: %v", l.stackIDFile(), err)
	}
}

// An upgrade writes the stack id once the old host is stopped, so no controller started without one still submits
// beside it, and before the backup, which records it; a stop that fails writes none.
func TestAnUpgradeWritesTheStackIDAfterTheStopAndBeforeTheBackup(t *testing.T) {
	st := &State{Version: "v1.35.9+k3s1", Ports: Ports{API: 1, HTTPS: 2, KCM: 3, LB: 4}}
	newBin := Binary{Version: mustVersion(t, "v1.36.5+k3s1")}
	l := storeLayout(t)
	putStore(t, l, "v1", "tok", "")
	if err := l.saveStoreVersion("v1.35.9+k3s1", "up"); err != nil {
		t.Fatal(err)
	}
	failing := &fakeHostOps{t: t, l: l, stopErr: errors.New("the stop failed")}
	if _, _, _, _, err := replaceHost(context.Background(), l, st, newBin, failing, time.Second, time.Second, nil); err == nil {
		t.Fatal("an upgrade whose stop failed went on")
	}
	if _, err := os.Stat(l.stackIDFile()); !os.IsNotExist(err) {
		t.Errorf("an upgrade whose stop failed wrote %s: %v", l.stackIDFile(), err)
	}
	ops := &fakeHostOps{t: t, l: l}
	_, backup, _, _, err := replaceHost(context.Background(), l, st, newBin, ops, time.Second, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := l.readStackID()
	if err != nil || id == "" {
		t.Fatalf("the stack id after the upgrade: %q, %v", id, err)
	}
	if info, err := readBackupInfo(backup); err != nil || info.StackID != id {
		t.Errorf("backup.json's stack id %q, %v; want %q", info.StackID, err, id)
	}
}

// A backup whose backup.json holds a malformed stack id is refused before anything changes.
func TestRestoreRefusesAMalformedStackIDInTheBackup(t *testing.T) {
	backup, dst := restoreWithIDs(t, "aaaaaaaaaaaa", "")
	path := filepath.Join(backup, backupInfoFile)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var info map[string]any
	if err := json.Unmarshal(b, &info); err != nil {
		t.Fatal(err)
	}
	info["stack_id"] = "AAAAAAAAAAAA"
	if b, err = json.Marshal(info); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = Restore(RestoreOptions{StateDir: dst.dir, Backup: backup})
	if err == nil || !strings.Contains(err.Error(), "not 12 lowercase hex characters") {
		t.Fatalf("restore of a backup with a malformed stack id: %v; want a refusal", err)
	}
	if db, _ := os.ReadFile(dst.storeDB()); string(db) != "v2" {
		t.Errorf("the refused restore changed the store: %q", db)
	}
	if _, err := os.Stat(dst.stackIDFile()); !os.IsNotExist(err) {
		t.Errorf("the refused restore wrote a stack id: %v", err)
	}
}
