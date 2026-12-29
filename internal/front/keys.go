package front

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"syscall"
)

// ClientKeysFile is the form of the front's client keys file (HBEP-5,
// Request path step 1; HBEP-11, Credentials): one JSON object,
//
//	{"keys": [{"id": "alice", "key": "<the key>"}]}
//
// mode 0600, owned by the user who runs the front, not a symlink. Each entry
// has an ID, which usage records carry; the key itself is never logged.
// HBEP-5 and HBEP-11 fix no format beyond "mode-600 file of client keys with
// their IDs", so this one is the front's choice. The SIGHUP reload leaves it
// unchanged (HBEP-5, Parameters: clientKeysFile).
type ClientKeysFile struct {
	Keys []ClientKey `json:"keys"`
}

// ClientKey is one client key and its ID.
type ClientKey struct {
	ID  string `json:"id"`
	Key string `json:"key"`
}

// MaxClientKeysBytes bounds the file, so a wrong path cannot load a large file.
const MaxClientKeysBytes = 1 << 20

// ClientKeys checks a bearer key against the configured keys.
type ClientKeys struct {
	keys []ClientKey
}

// KeysProblem is a refusal of the client keys file in the front's own fixed
// words. /healthz's keys.lastError carries only these (HBEP-8, Usage records:
// "the file unreadable, not mode 600, not the user's, a symlink, too large, not
// JSON, an unknown field, no key, an entry with no id or no key, a repeated id
// or key"), so it never names an entry, a key or the file's path; the
// loader's full error, which can name an id, goes to the front's log.
type KeysProblem string

// The problems the loader names. KeysNotRegular is the one that list does not
// spell out: a directory or a device at the path, which is neither unreadable
// nor a symlink.
const (
	KeysUnreadable   KeysProblem = "the file cannot be read"
	KeysNotRegular   KeysProblem = "the file is not a regular file"
	KeysSymlink      KeysProblem = "the file is a symlink"
	KeysNotMode600   KeysProblem = "the file is not mode 600"
	KeysNotOwner     KeysProblem = "the file is not owned by the front's user"
	KeysTooLarge     KeysProblem = "the file is larger than 1 MiB"
	KeysNotJSON      KeysProblem = `the file is not JSON of the form {"keys": [{"id", "key"}]}`
	KeysUnknownField KeysProblem = "the file holds an unknown field"
	KeysNoKey        KeysProblem = "the file holds no key"
	KeysEntryNoID    KeysProblem = "an entry has no id"
	KeysEntryNoKey   KeysProblem = "an entry has no key"
	KeysRepeatedID   KeysProblem = "an id appears twice"
	KeysRepeatedKey  KeysProblem = "a key appears twice"
)

// KeysFileError is the loader's refusal: Problem in fixed words, and Err, the
// full error, which names the file and the problem and can name an id, never a
// key.
type KeysFileError struct {
	Problem KeysProblem
	Err     error
}

func (e *KeysFileError) Error() string { return e.Err.Error() }
func (e *KeysFileError) Unwrap() error { return e.Err }

// ProblemOf is the fixed words of a loader error: its KeysProblem, or
// KeysUnreadable for an error the loader did not classify. It never returns
// the error's own text.
func ProblemOf(err error) KeysProblem {
	var ke *KeysFileError
	if errors.As(err, &ke) && ke.Problem != "" {
		return ke.Problem
	}
	return KeysUnreadable
}

// KeysRead is what one read of the client keys file saw: whether bytes were
// read, and their sha256 (hex), whether or not they were then accepted. A file
// refused before it was read (a symlink, a wrong mode, too large) has none.
type KeysRead struct {
	Read   bool
	SHA256 string
}

// ReadClientKeys reads and checks the client keys file. Errors name the file
// and the problem, never a key.
func ReadClientKeys(path string) (*ClientKeys, error) {
	k, _, err := LoadClientKeys(path)
	return k, err
}

// LoadClientKeys is the front's loader of the client keys file: one read
// (O_NOFOLLOW, a regular file, mode 600, owned by the caller, at most
// MaxClientKeysBytes), the sha256 of exactly the bytes read, and every entry
// checked. The front reads its keys with it at the start and at each SIGHUP,
// and hpcburst keys reads the file with it (HBEP-10, Client keys and the
// front's restart). An error is a *KeysFileError.
func LoadClientKeys(path string) (*ClientKeys, KeysRead, error) {
	b, problem, err := readOwnerOnly(path, MaxClientKeysBytes)
	if err != nil {
		return nil, KeysRead{}, &KeysFileError{Problem: problem, Err: fmt.Errorf("client keys file: %w", err)}
	}
	sum := sha256.Sum256(b)
	read := KeysRead{Read: true, SHA256: hex.EncodeToString(sum[:])}
	k, err := parseClientKeys(path, b)
	return k, read, err
}

// parseClientKeys checks the bytes of a keys file. A decode failure is named
// in fixed words, never with the decoder's own text, which can quote the file.
func parseClientKeys(path string, b []byte) (*ClientKeys, error) {
	fail := func(p KeysProblem, err error) (*ClientKeys, error) {
		return nil, &KeysFileError{Problem: p, Err: err}
	}
	var f ClientKeysFile
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		// The same bytes decoded without the unknown-field check tell the two
		// apart: an unknown field fails only the strict decode.
		var loose ClientKeysFile
		if json.NewDecoder(bytes.NewReader(b)).Decode(&loose) == nil {
			return fail(KeysUnknownField, fmt.Errorf("client keys file %s holds an unknown field: it is not {\"keys\": [{\"id\", \"key\"}]}", path))
		}
		return fail(KeysNotJSON, fmt.Errorf("client keys file %s is not {\"keys\": [{\"id\", \"key\"}]}", path))
	}
	if len(f.Keys) == 0 {
		return fail(KeysNoKey, fmt.Errorf("client keys file %s holds no key", path))
	}
	ids, keys := map[string]bool{}, map[string]bool{}
	for i, k := range f.Keys {
		switch {
		case strings.TrimSpace(k.ID) == "":
			return fail(KeysEntryNoID, fmt.Errorf("client keys file %s: entry %d has no id", path, i))
		case k.Key == "":
			return fail(KeysEntryNoKey, fmt.Errorf("client keys file %s: entry %q has no key", path, k.ID))
		case ids[k.ID]:
			return fail(KeysRepeatedID, fmt.Errorf("client keys file %s: id %q appears twice", path, k.ID))
		case keys[k.Key]:
			return fail(KeysRepeatedKey, fmt.Errorf("client keys file %s: entry %q repeats another entry's key", path, k.ID))
		}
		ids[k.ID], keys[k.Key] = true, true
	}
	return &ClientKeys{keys: f.Keys}, nil
}

// Count is the number of keys in the set.
func (c *ClientKeys) Count() int { return len(c.keys) }

// IDs are the keys' IDs, in the file's order. Never a key.
func (c *ClientKeys) IDs() []string {
	out := make([]string, 0, len(c.keys))
	for _, k := range c.keys {
		out = append(out, k.ID)
	}
	return out
}

// File is a copy of the set in the file's form, for hpcburst keys, which
// writes it back with one entry more or one less. It holds the keys: the caller
// never prints or logs it.
func (c *ClientKeys) File() ClientKeysFile {
	return ClientKeysFile{Keys: append([]ClientKey(nil), c.keys...)}
}

// Match returns the ID of the key equal to bearer. Every key is compared in
// constant time, so the time taken does not tell which one is near.
func (c *ClientKeys) Match(bearer string) (string, bool) {
	id, found := "", false
	for _, k := range c.keys {
		if subtle.ConstantTimeCompare([]byte(k.Key), []byte(bearer)) == 1 {
			id, found = k.ID, true
		}
	}
	return id, found
}

// ReadClientKeyFile reads one client key that an operator imports with
// hpcburst keys issue --key-file (HBEP-10, Client keys and the front's
// restart): the same checks as the keys file (O_NOFOLLOW, a regular file, mode
// 600, owned by the caller, at most MaxClientKeysBytes), then one line, without
// its line end, of printable ASCII with no space, so that a bearer header can
// carry it. Errors name the file and the problem, never the key or any byte of
// it.
func ReadClientKeyFile(path string) (string, error) {
	b, problem, err := readOwnerOnly(path, MaxClientKeysBytes)
	if err != nil {
		return "", &KeysFileError{Problem: problem, Err: fmt.Errorf("key file: %w", err)}
	}
	s := string(b)
	switch {
	case strings.HasSuffix(s, "\r\n"):
		s = strings.TrimSuffix(s, "\r\n")
	case strings.HasSuffix(s, "\n"):
		s = strings.TrimSuffix(s, "\n")
	}
	switch {
	case s == "":
		return "", fmt.Errorf("key file %s holds no key", path)
	case strings.ContainsAny(s, "\r\n"):
		return "", fmt.Errorf("key file %s holds more than one line; it must hold the key alone, on one line", path)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return "", fmt.Errorf("key file %s: the key holds a space, a control character or a byte that is not ASCII (at byte %d); a bearer header carries printable ASCII with no space", path, i)
		}
	}
	return s, nil
}

// readOwnerOnly reads a regular file that only its owner, the current user,
// can read or write, without following a symlink at its last component. A
// refusal comes with its KeysProblem.
func readOwnerOnly(path string, limit int64) ([]byte, KeysProblem, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, KeysSymlink, fmt.Errorf("%s is a symlink, which is not followed: %w", path, err)
		}
		return nil, KeysUnreadable, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, KeysUnreadable, err
	}
	if !fi.Mode().IsRegular() {
		return nil, KeysNotRegular, fmt.Errorf("%s is not a regular file", path)
	}
	if fi.Mode().Perm() != 0o600 {
		return nil, KeysNotMode600, fmt.Errorf("%s has mode %v, want 0600", path, fi.Mode().Perm())
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != os.Getuid() {
		return nil, KeysNotOwner, fmt.Errorf("%s is owned by uid %d, not by the front's user", path, st.Uid)
	}
	if fi.Size() > limit {
		return nil, KeysTooLarge, fmt.Errorf("%s is larger than %d bytes", path, limit)
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, KeysUnreadable, err
	}
	if int64(len(b)) > limit {
		return nil, KeysTooLarge, errors.New(path + " grew while it was read")
	}
	return b, "", nil
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}
