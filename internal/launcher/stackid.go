package launcher

// The stack id (stable; #834; HBEP-11, The launcher, names the stack): 12 random lowercase hex characters in
// <state>/stack-id, which every up and upgrade write when it is absent, after every check that can refuse them, and
// nothing rewrites. The Provider's controller puts it in every submission's --comment (HBEP-4, The Slurm dialect), and
// hpcburst can-submit tells the stack's jobs from another stack's by it. The upgrade's backup records it, and restore
// writes a recorded id into a state directory without one and refuses one holding another (restore.go).

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// StackIDFileName is the stack id's file in the state directory.
const StackIDFileName = "stack-id"

func (l layout) stackIDFile() string { return filepath.Join(l.dir, StackIDFileName) }

// ReadStackID reads the stack id of the state directory dir: "" and no error when the file is absent (a stack not
// started since the marker came, or one started by hand), and an error that names the file and the fix when it is
// there and cannot be read or does not hold 12 lowercase hex characters. Such a file refuses up, upgrade, restore and
// the Provider's controller's start.
func ReadStackID(dir string) (string, error) {
	path := filepath.Join(dir, StackIDFileName)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", stackIDError(path, err.Error())
	}
	id := strings.TrimSuffix(string(b), "\n")
	if !v1alpha1.ValidStackID(id) {
		return "", stackIDError(path, "it does not hold 12 lowercase hex characters")
	}
	return id, nil
}

// stackIDError is the refusal on an unreadable or malformed stack id, with the fix: put the id back, or remove the
// file only once nothing of the stack runs, since a new id makes the stack's earlier jobs read as another stack's.
func stackIDError(path, what string) error {
	return fmt.Errorf("the stack id %s: %s; write the stack's id back into it (12 lowercase hex characters; its jobs' comments in the queue listing show it as %s<id>), or, only once no job of the stack is live, remove it so that the next hpcburst up writes a new one, since a new id makes the stack's earlier jobs read as another stack's",
		path, what, v1alpha1.StackMarkerPrefix)
}

func (l layout) readStackID() (string, error) { return ReadStackID(l.dir) }

// ensureStackID returns the state directory's stack id, writing a new random one when there is none. Its callers call
// it only after every check that can refuse them has passed, so a refused up or upgrade writes none.
func (l layout) ensureStackID() (string, error) {
	id, err := l.readStackID()
	if err != nil || id != "" {
		return id, err
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("a new stack id: %w", err)
	}
	id = hex.EncodeToString(b[:])
	if err := l.writeStackID(id); err != nil {
		return "", err
	}
	return id, nil
}

// writeStackID writes id to the state directory's stack id file, mode 600, in one rename.
func (l layout) writeStackID(id string) error {
	if !v1alpha1.ValidStackID(id) {
		return fmt.Errorf("the stack id %q is not 12 lowercase hex characters", id)
	}
	if err := writeFileAtomic(l.stackIDFile(), []byte(id+"\n"), 0o600); err != nil {
		return fmt.Errorf("write the stack id %s: %w", l.stackIDFile(), err)
	}
	return nil
}
