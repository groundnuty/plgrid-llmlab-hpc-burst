package main

// hpcburst keys issue|revoke|list|reload: the front's client keys, changed without a restart (HBEP-10,
// Client keys and the front's restart; HBEP-5, Request path step 1; HBEP-11, Credentials; #834, amended
// 2026-12-29). This file is the command line and every read and write of the keys file, which go through
// the front's own loader (internal/front); the launcher finds the configuration and reloads the running
// front (internal/launcher/frontctl.go). No key is ever printed, logged or put on a command line.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// keysUsage is the help of hpcburst keys.
const keysUsage = `usage: hpcburst keys issue <id> (--out FILE | --key-file FILE) [--front-config FILE] [--state-dir DIR] [--json]
       hpcburst keys revoke <id> [--front-config FILE] [--state-dir DIR] [--json]
       hpcburst keys list [--front-config FILE] [--state-dir DIR] [--json]
       hpcburst keys reload [--front-config FILE] [--state-dir DIR] [--json]

Changes the front's client keys without a restart. The file is the one the front's configuration names
(clientKeysFile), found by --front-config, else the state directory's record of the running host's front,
else the last start's options (last-up.json); a relative clientKeysFile is resolved against the state
directory. Every read of the file is the front's own loader, and each edit writes a mode-600 temporary file
beside it, checks it with that loader, renames it over the file and syncs the directory, under the lock
<keys file>.lock (waited for up to 30 s), held until the reload's result is known.

issue adds a key under a new id: with --out, a new key (256 random bits, 64 hex digits) written to FILE,
which must not exist (mode 600); with --key-file, the operator's own key, one line of printable ASCII with
no space, from a mode-600 file of the caller's. issue creates the keys file when it does not exist. revoke
removes a key, and refuses the last one. list prints the ids. reload signals the running front, for a hand
edit. issue and revoke reload too. No command prints a key.

The reload signals the front (SIGHUP, through a checked pidfd) only when the running front reads the
configuration found, after its /healthz answers with its keys, and waits up to 30 s for the front's attempt
that read the file as it is now. Exit 0: the front loaded it. 1: the front refused it and keeps the set in
force, or the command failed (a file the loader refuses, an id or key already present, the last key). 3:
the outcome is unknown (no front running, which takes the change at its next start; a front that does not
answer, or runs with another configuration): the change stands. 2: a usage error, or no front configuration
that names a keys file.`

// keysLockWait is how long a keys command waits for another one's lock (HBEP-10). A variable only so
// that a test of the wait need not take 30 s.
var keysLockWait = 30 * time.Second

// keysReport is what a keys command did; its JSON form. It never holds a key.
type keysReport struct {
	Command      string                     `json:"command"`
	FrontConfig  string                     `json:"front_config"`
	ConfigSource launcher.FrontConfigSource `json:"front_config_source"`
	KeysFile     string                     `json:"keys_file"`
	ID           string                     `json:"id,omitempty"`
	Out          string                     `json:"out,omitempty"`
	KeyFile      string                     `json:"key_file,omitempty"`
	// Created is true when issue made the keys file, which did not exist.
	Created bool                   `json:"created,omitempty"`
	IDs     []string               `json:"ids,omitempty"`
	Reload  *launcher.ReloadResult `json:"reload,omitempty"`
	Error   string                 `json:"error,omitempty"`
	Exit    int                    `json:"exit"`
}

// keysRun is one keys command's state: where it writes its report and how it ends.
type keysRun struct {
	stdout, stderr io.Writer
	asJSON         bool
	rep            keysReport
}

// fail ends the command with a message on stderr and the exit code.
func (k *keysRun) fail(code int, format string, a ...any) int {
	msg := fmt.Sprintf(format, a...)
	fmt.Fprintf(k.stderr, "hpcburst keys %s: %s\n", k.rep.Command, msg)
	k.rep.Error, k.rep.Exit = msg, code
	if k.asJSON {
		emitJSON(k.stdout, k.rep)
	}
	return code
}

func (k *keysRun) say(format string, a ...any) {
	if !k.asJSON {
		fmt.Fprintf(k.stdout, format+"\n", a...)
	}
}

func cmdKeys(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help") {
		args = []string{"issue", "-h"} // the usage and issue's flags, a superset of the others', and exit 0, as identity does
	}
	verbs := map[string]bool{"issue": true, "revoke": true, "list": true, "reload": true}
	if len(args) == 0 || !verbs[args[0]] {
		fmt.Fprintln(stderr, keysUsage)
		return exitUsage
	}
	verb := args[0]
	fs := flags("keys "+verb, stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, keysUsage)
		fs.PrintDefaults()
	}
	var sd, frontConfig, out, keyFile string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.StringVar(&frontConfig, "front-config", "", "the front's configuration file (default: the state directory's record of the running host's, else its last start's, last-up.json)")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if verb == "issue" {
		fs.StringVar(&out, "out", "", "write a new key to this file, which must not exist (mode 600)")
		fs.StringVar(&keyFile, "key-file", "", "import the operator's own key from this mode-600 file: one line of printable ASCII with no space")
	}
	var id string
	switch verb {
	case "issue", "revoke":
		var code int
		var done bool
		if id, code, done = parseWithName(fs, args[1:]); done {
			return code
		}
		if id == "" {
			fmt.Fprintf(stderr, "hpcburst keys %s: the key's <id> is required\n", verb)
			return exitUsage
		}
	default:
		if code, done := parse(fs, args[1:]); done {
			return code
		}
	}
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	for _, name := range []string{"state-dir", "front-config", "out", "key-file"} {
		if given[name] && fs.Lookup(name).Value.String() == "" {
			fmt.Fprintf(stderr, "hpcburst keys %s: --%s is empty\n", verb, name)
			return exitUsage
		}
	}
	if verb == "issue" && (out == "") == (keyFile == "") {
		fmt.Fprintf(stderr, "hpcburst keys issue: give exactly one of --out FILE (a new key) and --key-file FILE (your own)\n")
		return exitUsage
	}
	k := &keysRun{stdout: stdout, stderr: stderr, asJSON: asJSON, rep: keysReport{Command: verb, ID: id, Out: out, KeyFile: keyFile}}
	dir, err := stateDir(sd)
	if err != nil {
		return k.fail(exitFail, "%v", err)
	}
	found, err := launcher.FindFrontConfig(dir, frontConfig)
	switch {
	case errors.Is(err, launcher.ErrNoFrontConfig):
		return k.fail(exitUsage, "%v", err)
	case err != nil:
		return k.fail(exitFail, "%v", err)
	}
	k.rep.FrontConfig, k.rep.ConfigSource = found.Path, found.Source
	keysFile, code, err := keysFileOf(found)
	if err != nil {
		return k.fail(code, "%v", err)
	}
	k.rep.KeysFile = keysFile
	unlock, err := lockKeysFile(ctx, keysFile, keysLockWait)
	if err != nil {
		return k.fail(exitFail, "%v", err)
	}
	defer unlock()
	switch verb {
	case "list":
		return k.list(keysFile)
	case "reload":
		return k.reload(ctx, found, keysFile)
	case "revoke":
		return k.revoke(ctx, found, keysFile, id)
	}
	return k.issue(ctx, found, keysFile, id, out, keyFile)
}

// keysFileOf reads the configuration with the front's own loader and returns its keys file, resolved. A
// configuration that names no file is a usage error (exit 2); one the loader refuses otherwise is a failure.
func keysFileOf(found launcher.FrontConfigFound) (string, int, error) {
	cfg, err := front.LoadConfig(found.Path)
	if err != nil {
		var raw struct {
			ClientKeysFile string `json:"clientKeysFile"`
		}
		if b, rerr := os.ReadFile(found.Path); rerr == nil && json.Unmarshal(b, &raw) == nil && raw.ClientKeysFile == "" {
			return "", exitUsage, fmt.Errorf("the front's configuration %s (from %s) names no clientKeysFile", found.Path, found.Source)
		}
		return "", exitFail, fmt.Errorf("the front's configuration (from %s): %w", found.Source, err)
	}
	return launcher.ResolveKeysFile(found.StateDir, cfg.ClientKeysFile), 0, nil
}

// lockKeysFile takes the exclusive lock on <keys file>.lock beside the file, waiting up to wait for another
// command's. The lock goes with the process, so a crash never leaves it held.
func lockKeysFile(ctx context.Context, keysFile string, wait time.Duration) (func(), error) {
	path := keysFile + ".lock"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("the keys file's lock: %w", err)
	}
	deadline := time.Now().Add(wait)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, fmt.Errorf("the keys file's lock %s: %w", path, err)
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			f.Close()
			return nil, fmt.Errorf("another hpcburst keys command held %s for %s: nothing was changed", path, wait)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (k *keysRun) list(keysFile string) int {
	keys, _, err := front.LoadClientKeys(keysFile)
	if err != nil {
		return k.fail(exitFail, "%v", err)
	}
	k.rep.IDs = keys.IDs()
	if k.asJSON {
		emitJSON(k.stdout, k.rep)
		return exitOK
	}
	for _, id := range k.rep.IDs {
		fmt.Fprintln(k.stdout, id)
	}
	return exitOK
}

func (k *keysRun) revoke(ctx context.Context, found launcher.FrontConfigFound, keysFile, id string) int {
	keys, _, err := front.LoadClientKeys(keysFile)
	if err != nil {
		return k.fail(exitFail, "%v", err)
	}
	f := keys.File()
	kept := f.Keys[:0:0]
	for _, e := range f.Keys {
		if e.ID != id {
			kept = append(kept, e)
		}
	}
	switch {
	case len(kept) == len(f.Keys):
		return k.fail(exitFail, "no key has the id %q in %s", id, keysFile)
	case len(kept) == 0:
		return k.fail(exitFail, "%q is the last key in %s, and the front refuses a file with no key: issue another first", id, keysFile)
	}
	read, _, err := writeKeysFile(keysFile, front.ClientKeysFile{Keys: kept})
	if err != nil {
		return k.fail(exitFail, "%v", err)
	}
	k.say("revoked %s in %s", id, keysFile)
	return k.reloadAfter(ctx, found, read.SHA256, nil)
}

// minImportedKeyLen is the fewest characters an imported key may have (HBEP-10, Client keys and the front's
// restart): an issued key has 64.
const minImportedKeyLen = 32

func (k *keysRun) issue(ctx context.Context, found launcher.FrontConfigFound, keysFile, id, out, keyFile string) int {
	var f front.ClientKeysFile
	keys, _, err := front.LoadClientKeys(keysFile)
	switch {
	case err == nil:
		f = keys.File()
	case errors.Is(err, fs.ErrNotExist):
		k.rep.Created = true // issue makes the file, with its one key
	default:
		return k.fail(exitFail, "%v", err)
	}
	for _, e := range f.Keys {
		if e.ID == id {
			return k.fail(exitFail, "the id %q is already present in %s; revoke it first to issue it again", id, keysFile)
		}
	}
	var key string
	if keyFile != "" {
		if key, err = front.ReadClientKeyFile(keyFile); err != nil {
			return k.fail(exitFail, "%v", err)
		}
		// /healthz publishes the keys file's sha256 on loopback, which every local user can reach while the file is
		// mode 600: a short key could be guessed from that digest (the science agent's ruling of 29 Dec 2026).
		if len(key) < minImportedKeyLen {
			return k.fail(exitFail, "the key in %s has %d characters, fewer than %d: a short key can be guessed from the sha256 of the keys file that /healthz publishes on loopback, which every local user can reach; nothing was changed",
				keyFile, len(key), minImportedKeyLen)
		}
	} else {
		b := make([]byte, 32)
		if _, err := rand.Read(b); err != nil {
			return k.fail(exitFail, "the system's random source: %v", err)
		}
		key = hex.EncodeToString(b)
	}
	for _, e := range f.Keys {
		if e.Key == key {
			return k.fail(exitFail, "that key is already present in %s (under another id)", keysFile)
		}
	}
	// The new key's file is created exclusively before the keys file changes, and removed again if the
	// edit fails, so a refused issue leaves no key behind.
	if out != "" {
		if err := writeNewKeyFile(out, key); err != nil {
			return k.fail(exitFail, "%v", err)
		}
	}
	f.Keys = append(f.Keys, front.ClientKey{ID: id, Key: key})
	read, replaced, err := writeKeysFile(keysFile, f)
	if err != nil {
		if out != "" && !replaced {
			_ = os.Remove(out)
		}
		return k.fail(exitFail, "%v", err)
	}
	switch {
	case out != "":
		k.say("issued %s in %s; its key is in %s (mode 600)", id, keysFile, out)
	default:
		k.say("issued %s in %s with the key from %s", id, keysFile, keyFile)
	}
	return k.reloadAfter(ctx, found, read.SHA256, nil)
}

func (k *keysRun) reload(ctx context.Context, found launcher.FrontConfigFound, keysFile string) int {
	_, read, err := front.LoadClientKeys(keysFile)
	if err != nil && !read.Read {
		// Refused before a byte was read: no attempt of the front's could be matched to it, so nothing is
		// signalled.
		return k.fail(exitFail, "%v: nothing was signalled, and the front keeps the set in force", err)
	}
	return k.reloadAfter(ctx, found, read.SHA256, err)
}

// reloadAfter reloads the running front for a file whose sha256 the command holds under its lock, and ends
// the command by the outcome: 0 loaded, 1 refused, 3 unknown. loadErr is the command's own loader's refusal
// of those bytes (reload of a hand edit): the outcome then is 1 unless the front loaded them.
func (k *keysRun) reloadAfter(ctx context.Context, found launcher.FrontConfigFound, sha string, loadErr error) int {
	var res launcher.ReloadResult
	switch {
	case found.Recorded == "":
		res = launcher.ReloadResult{Outcome: launcher.ReloadUnknown, NotRunning: true, Detail: "no front is running from " + found.StateDir}
	case !found.RecordedIsThis():
		// The host's record names another configuration. Only a front that runs is said to read it; with none
		// running, the file takes effect for a front started with this configuration, not at the recorded one's start.
		detail := fmt.Sprintf("the running front reads another configuration, %s, not %s: nothing was signalled", found.Recorded, found.Path)
		if running, known, why := launcher.FrontRunning(found.StateDir); known && !running {
			detail = fmt.Sprintf("no front is running from %s (%s), and the host's record names another configuration, %s, not %s: nothing was signalled; the change stands for a front started with %s",
				found.StateDir, why, found.Recorded, found.Path, found.Path)
		}
		res = launcher.ReloadResult{Outcome: launcher.ReloadUnknown, Detail: detail, OtherConfig: true}
	default:
		res = launcher.ReloadFrontKeys(ctx, launcher.ReloadOptions{StateDir: found.StateDir, SHA256: sha})
	}
	k.rep.Reload = &res
	gen := func() uint64 {
		if res.After != nil {
			return res.After.Generation
		}
		return 0
	}
	switch {
	case res.Outcome == launcher.ReloadLoaded:
		k.rep.Exit = exitOK
		k.say("the front (pid %d) loaded the file: generation %d, %d keys in force", res.PID, gen(), res.After.Count)
	case res.Outcome == launcher.ReloadRefused:
		return k.fail(exitFail, "the front refused the file (%s) and keeps the set in force (generation %d)", res.Detail, gen())
	case loadErr != nil:
		return k.fail(exitFail, "%v; the front's outcome is unknown: %s", loadErr, res.Detail)
	case res.OtherConfig:
		k.rep.Exit = exitStopped
		k.say("the outcome is unknown: %s", res.Detail)
	case res.NotRunning:
		k.rep.Exit = exitStopped
		k.say("the outcome is unknown: %s; the change stands and takes effect at the front's next start", res.Detail)
	default:
		k.rep.Exit = exitStopped
		k.say("the outcome is unknown: %s; the change stands: run hpcburst keys reload once the front answers", res.Detail)
	}
	if k.asJSON {
		emitJSON(k.stdout, k.rep)
	} else if k.rep.Exit == exitStopped {
		fmt.Fprintf(k.stderr, "hpcburst keys %s: reload outcome unknown (exit 3)\n", k.rep.Command)
	}
	return k.rep.Exit
}

// writeNewKeyFile writes a new key, with a line end, to path, which it creates exclusively with mode 600.
func writeNewKeyFile(path, key string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("--out %s: %w (an existing file is never overwritten)", path, err)
	}
	fail := func(err error) error { f.Close(); os.Remove(path); return fmt.Errorf("--out %s: %w", path, err) }
	if err := f.Chmod(0o600); err != nil {
		return fail(err)
	}
	if _, err := io.WriteString(f, key+"\n"); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		os.Remove(path)
		return fmt.Errorf("--out %s: %w", path, err)
	}
	return nil
}

// writeKeysFile replaces the keys file in place: an exclusive mode-600 temporary file in its directory,
// checked by the front's own loader, renamed over the file, and the directory synced (HBEP-10, Each edit;
// HBEP-11, Credentials). It returns what the loader read from the temporary file, the bytes the file now
// holds, and whether the file was replaced: an error after the rename (the directory's sync) leaves it
// replaced.
func writeKeysFile(path string, kf front.ClientKeysFile) (front.KeysRead, bool, error) {
	b, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		return front.KeysRead{}, false, err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return front.KeysRead{}, false, fmt.Errorf("a temporary file beside %s: %w", path, err)
	}
	name := tmp.Name()
	fail := func(err error) (front.KeysRead, bool, error) {
		tmp.Close()
		os.Remove(name)
		return front.KeysRead{}, false, err
	}
	if err := tmp.Chmod(0o600); err != nil {
		return fail(err)
	}
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		return fail(err)
	}
	if err := tmp.Sync(); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return front.KeysRead{}, false, err
	}
	_, read, err := front.LoadClientKeys(name)
	if err != nil {
		os.Remove(name)
		return front.KeysRead{}, false, fmt.Errorf("the new keys file failed the front's loader, so %s was not changed: %w", path, err)
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return front.KeysRead{}, false, err
	}
	d, err := os.Open(dir)
	if err == nil {
		err = d.Sync()
		d.Close()
	}
	if err != nil {
		return read, true, fmt.Errorf("%s was replaced, but its directory could not be synced, so the change may not survive a crash; nothing was signalled: %w", path, err)
	}
	return read, true, nil
}
