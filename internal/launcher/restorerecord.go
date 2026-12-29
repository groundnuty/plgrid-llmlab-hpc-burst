package launcher

// The restore record (HBEP-11, the launcher, and Can anything still submit: a job submitted before a restore). A
// restore drops every Provider, Allocation and accounting record made after the backup, while their jobs may still be
// queued or running. restore leaves this record, and hpcburst can-submit reads it: a tag-shaped job submitted before
// the restore may be an orphan of a Provider the restore dropped, which the stack no longer knows.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// RestoreRecordName is the restore record's file in the state directory.
const RestoreRecordName = "restored.json"

// RestoreRecord is what restore leaves: when it restored, on the host's clock, and which backup.
type RestoreRecord struct {
	RestoredAt time.Time `json:"restoredAt"`
	Backup     string    `json:"backup"`
	// StackIDRecorded says the backup recorded a stack id (stackid.go). A record written before the marker reads
	// false: hpcburst can-submit then keeps a job marked with another id, submitted before the restore, UNKNOWN.
	StackIDRecorded bool `json:"stackIDRecorded,omitempty"`
}

// writeRestoreRecord writes the record into the state directory, mode 600, in one rename. A later restore replaces
// an earlier one's record: jobs submitted before the later restore include those before the earlier one.
func writeRestoreRecord(dir string, rec RestoreRecord) error {
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, RestoreRecordName), append(b, '\n'), 0o600)
}

// ReadRestoreRecord reads the restore record of the state directory. It returns nil and no error when there is none,
// and an error when the file is there and cannot be read or does not hold a restore time.
func ReadRestoreRecord(stateDir string) (*RestoreRecord, error) {
	b, err := os.ReadFile(filepath.Join(stateDir, RestoreRecordName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("the restore record: %w", err)
	}
	var rec RestoreRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, fmt.Errorf("the restore record %s does not parse: %w", filepath.Join(stateDir, RestoreRecordName), err)
	}
	if rec.RestoredAt.IsZero() {
		return nil, fmt.Errorf("the restore record %s holds no restore time", filepath.Join(stateDir, RestoreRecordName))
	}
	return &rec, nil
}
