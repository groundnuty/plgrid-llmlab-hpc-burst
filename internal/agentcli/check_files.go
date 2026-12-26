package agentcli

// The two private files of `hpcburst check`: the front's client key and, for a gated checkpoint, the Hub token. A key is a secret and goes nowhere but the bearer
// of the command's requests, so it is read once, from a regular file that only its owner can reach, owned by the caller; nothing here prints it, and no message holds
// what the file holds. The files' names are the command's own flags, never the content.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/hubfiles"
)

// maxPrivateFile bounds what is read of a key or token file: a key is one short line.
const maxPrivateFile = 4096

// checkPrivateFile refuses a file that is not a regular file with mode 0600 or 0400, and, when owned is set, one that the caller does not own. It opens the file
// without blocking (a named pipe with no writer would block) and judges the open file (fstat), so a file swapped between a check and the read cannot slip past.
func checkPrivateFile(path string, owned bool) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.New("cannot be opened")
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, errors.New("cannot be read")
	}
	switch {
	case !fi.Mode().IsRegular():
		f.Close()
		return nil, errors.New("is not a regular file")
	case fi.Mode().Perm() != 0o600 && fi.Mode().Perm() != 0o400:
		f.Close()
		return nil, fmt.Errorf("has mode %04o; it must be 0600 or 0400 (owner only)", fi.Mode().Perm())
	}
	if owned {
		if st, ok := fi.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Getuid() {
			f.Close()
			return nil, errors.New("is not owned by the caller")
		}
	}
	return f, nil
}

// readKey is the front's client key from the file at path: mode 0600 or 0400, owned by the caller, one line of printable characters. The error names the file and
// what is wrong with it and never what it holds.
func readKey(path string) (string, error) {
	f, err := checkPrivateFile(path, true)
	if err != nil {
		return "", fmt.Errorf("the key file %s %w", path, err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxPrivateFile+1))
	if err != nil {
		return "", fmt.Errorf("the key file %s cannot be read", path)
	}
	if len(b) > maxPrivateFile {
		return "", fmt.Errorf("the key file %s is larger than %d bytes", path, maxPrivateFile)
	}
	key := strings.TrimSpace(string(b))
	if key == "" {
		return "", fmt.Errorf("the key file %s is empty", path)
	}
	for i := 0; i < len(key); i++ {
		if key[i] <= 0x20 || key[i] >= 0x7f {
			return "", fmt.Errorf("the key file %s holds more than one line, or a character a bearer key cannot have", path)
		}
	}
	return key, nil
}

// checkHubTokenFile refuses a Hub token file that a read of the Hub would refuse, before the command reads anything: by pkg/hubfiles' own rules (hubfiles.CheckTokenFile,
// the code that reads the token: its type and mode, not empty, not too large, one line of characters a token can have), so a token file that cannot be used is a usage error
// here, whether or not the spec has a template of its own, and never an unknown later. The token itself is read, when the Hub is read, by pkg/hubfiles, which holds it in a
// type that prints nothing; the error names the file and what is wrong with it and holds no content.
func checkHubTokenFile(path string) error {
	if err := hubfiles.CheckTokenFile(path); err != nil {
		return fmt.Errorf("the Hub token file cannot be used: %w", err)
	}
	return nil
}
