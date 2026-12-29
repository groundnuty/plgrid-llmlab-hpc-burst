package main

// hpcburst keys without a running front (HBEP-10, Client keys and the front's restart; #834, amended
// 2026-12-29): the file's edits, the lock, the usage errors, and that no key is ever printed. Every read of the
// file in these tests is the front's own loader. The reload against a real front is keys_front_test.go's.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front"
)

// keysEnv is a state directory with no host, and a front configuration whose keys file is keys (relative to the
// state directory when it is relative).
type keysEnv struct {
	t     *testing.T
	state string
	cfg   string
	keys  string // resolved
	work  string
	// outputs is every byte the commands printed, for the leak check.
	outputs bytes.Buffer
}

func newKeysEnv(t *testing.T, keys string) *keysEnv {
	t.Helper()
	work := shortTmp(t, false)
	e := &keysEnv{t: t, state: filepath.Join(work, "st"), work: work, cfg: filepath.Join(work, "front.json")}
	if err := os.MkdirAll(e.state, 0o700); err != nil {
		t.Fatal(err)
	}
	if keys == "" {
		keys = filepath.Join(work, "client-keys.json")
	}
	e.keys = keys
	if !filepath.IsAbs(keys) {
		e.keys = filepath.Join(e.state, keys)
	}
	b, _ := json.Marshal(map[string]string{"clientKeysFile": keys, "usageDir": filepath.Join(work, "usage")})
	if err := os.WriteFile(e.cfg, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return e
}

// run runs hpcburst keys with the environment's configuration and state directory.
func (e *keysEnv) run(args ...string) cliResult {
	e.t.Helper()
	r := cli(e.t, append(append([]string{"keys"}, args...), "--front-config", e.cfg, "--state-dir", e.state)...)
	e.outputs.WriteString(r.out + r.err)
	return r
}

// loaded reads the keys file with the front's loader.
func (e *keysEnv) loaded() *front.ClientKeys {
	e.t.Helper()
	k, err := front.ReadClientKeys(e.keys)
	if err != nil {
		e.t.Fatalf("the front's loader refuses the keys file: %v", err)
	}
	return k
}

// keyOf reads a key file the way a client does: its one line.
func keyOf(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(string(b), "\n")
}

func writeKeyFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// noLeak fails when the outputs hold any of the keys.
func noLeak(t *testing.T, outputs string, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if k != "" && strings.Contains(outputs, k) {
			t.Errorf("a command printed a key")
		}
	}
}

// TestKeysEditTheFileWithoutAFront: issue makes the file when there is none, and adds keys; list prints the ids;
// revoke removes a key and refuses the last; an id or a key already present is refused. With no front running
// each edit exits 3, saying the change takes effect at the front's next start. No output holds a key, every file
// is mode 600, and no temporary file is left.
func TestKeysEditTheFileWithoutAFront(t *testing.T) {
	e := newKeysEnv(t, "")
	if r := e.run("list"); r.code != exitFail || !strings.Contains(r.err, "client keys file") {
		t.Fatalf("list with no file: exit %d, %q", r.code, r.err)
	}
	out1 := filepath.Join(e.work, "alice.key")
	r := e.run("issue", "alice-7c1", "--out", out1)
	if r.code != exitStopped || !strings.Contains(r.out, "issued alice-7c1") || !strings.Contains(r.out, "takes effect at the front's next start") {
		t.Fatalf("issue with no file and no front: exit %d, %q %q", r.code, r.out, r.err)
	}
	alice := keyOf(t, out1)
	if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(alice) {
		t.Fatalf("the new key is not 64 hex digits (%d bytes)", len(alice))
	}
	if b, _ := os.ReadFile(out1); !strings.HasSuffix(string(b), "\n") || strings.Count(string(b), "\n") != 1 {
		t.Error("the --out file is not the key on one line")
	}
	if id, ok := e.loaded().Match(alice); !ok || id != "alice-7c1" {
		t.Fatalf("the keys file does not hold the issued key under its id: %q %v", id, ok)
	}
	// An id already present: refused, and the --out file is not made.
	out2 := filepath.Join(e.work, "alice2.key")
	if r := e.run("issue", "alice-7c1", "--out", out2); r.code != exitFail || !strings.Contains(r.err, "already present") {
		t.Fatalf("issue of a present id: exit %d, %q", r.code, r.err)
	}
	if _, err := os.Stat(out2); err == nil {
		t.Error("a refused issue left its --out file")
	}
	// An id the front's loader refuses (blank) is caught on the temporary file: the keys file is unchanged.
	before, _ := os.ReadFile(e.keys)
	if r := e.run("issue", "  ", "--out", filepath.Join(e.work, "blank.key")); r.code != exitFail || !strings.Contains(r.err, "failed the front's loader") {
		t.Fatalf("issue of a blank id: exit %d, %q", r.code, r.err)
	}
	if after, _ := os.ReadFile(e.keys); string(after) != string(before) {
		t.Error("a refused edit changed the keys file")
	}
	if _, err := os.Stat(filepath.Join(e.work, "blank.key")); err == nil {
		t.Error("a refused edit left its --out file")
	}
	// The operator's own key.
	own := filepath.Join(e.work, "own.key")
	bobKey := "Operator-Own_Key.0f3e~bob-7c1a9d2e4b6f"
	writeKeyFile(t, own, bobKey+"\n", 0o600)
	if r := e.run("issue", "bob-3d9", "--key-file", own); r.code != exitStopped {
		t.Fatalf("issue --key-file: exit %d, %q %q", r.code, r.out, r.err)
	}
	if id, ok := e.loaded().Match(bobKey); !ok || id != "bob-3d9" {
		t.Fatalf("the imported key does not match its id: %q %v", id, ok)
	}
	// A key already present, under another id: refused.
	if r := e.run("issue", "carol-1aa", "--key-file", own); r.code != exitFail || !strings.Contains(r.err, "already present") {
		t.Fatalf("issue of a present key: exit %d, %q", r.code, r.err)
	}
	if r := e.run("list"); r.code != exitOK || r.out != "alice-7c1\nbob-3d9\n" {
		t.Fatalf("list: exit %d, %q", r.code, r.out)
	}
	var listed keysReport
	if r := e.run("list", "--json"); r.code != exitOK || json.Unmarshal([]byte(r.out), &listed) != nil || strings.Join(listed.IDs, ",") != "alice-7c1,bob-3d9" || listed.KeysFile != e.keys {
		t.Fatalf("list --json: exit %d, %q", r.code, r.out)
	}
	// Each edit is a new file renamed over the old one, never a write into it.
	inode := func() uint64 {
		fi, err := os.Stat(e.keys)
		if err != nil {
			t.Fatal(err)
		}
		return fi.Sys().(*syscall.Stat_t).Ino
	}
	ino0 := inode()
	if r := e.run("revoke", "alice-7c1"); r.code != exitStopped || !strings.Contains(r.out, "revoked alice-7c1") {
		t.Fatalf("revoke: exit %d, %q %q", r.code, r.out, r.err)
	}
	if _, ok := e.loaded().Match(alice); ok {
		t.Error("the revoked key still matches")
	}
	if inode() == ino0 {
		t.Error("revoke wrote into the keys file in place; an edit renames a checked temporary file over it")
	}
	if r := e.run("revoke", "nobody"); r.code != exitFail || !strings.Contains(r.err, "no key has the id") {
		t.Fatalf("revoke of an absent id: exit %d, %q", r.code, r.err)
	}
	if r := e.run("revoke", "bob-3d9"); r.code != exitFail || !strings.Contains(r.err, "last key") {
		t.Fatalf("revoke of the last key: exit %d, %q", r.code, r.err)
	}
	if e.loaded().Count() != 1 {
		t.Error("the last key was removed")
	}
	// A revoked id may be issued again.
	if r := e.run("issue", "alice-7c1", "--out", filepath.Join(e.work, "alice3.key")); r.code != exitStopped {
		t.Fatalf("issue of a revoked id: exit %d, %q", r.code, r.err)
	}
	for _, p := range []string{e.keys, out1, filepath.Join(e.work, "alice3.key")} {
		if fi, err := os.Stat(p); err != nil || fi.Mode().Perm() != 0o600 {
			t.Errorf("%s: %v, want mode 600", p, fi)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(e.keys), ".*.tmp-*")); len(left) != 0 {
		t.Errorf("temporary files left: %v", left)
	}
	noLeak(t, e.outputs.String(), alice, bobKey, keyOf(t, filepath.Join(e.work, "alice3.key")))
}

// TestKeysUsageErrors: exactly one of --out and --key-file, an id, and a front configuration that names a keys
// file are required: each is a usage error (exit 2), and nothing is written.
func TestKeysUsageErrors(t *testing.T) {
	e := newKeysEnv(t, "")
	out := filepath.Join(e.work, "k.key")
	own := filepath.Join(e.work, "own.key")
	writeKeyFile(t, own, "own-key\n", 0o600)
	for name, args := range map[string][]string{
		"issue with neither":   {"issue", "a"},
		"issue with both":      {"issue", "a", "--out", out, "--key-file", own},
		"issue with no id":     {"issue", "--out", out},
		"revoke with no id":    {"revoke"},
		"list with an id":      {"list", "a"},
		"an unknown verb":      {"rotate"},
		"an empty --out":       {"issue", "a", "--out", ""},
		"two ids":              {"issue", "a", "b", "--out", out},
		"reload with argument": {"reload", "x"},
	} {
		t.Run(name, func(t *testing.T) {
			if r := e.run(args...); r.code != exitUsage {
				t.Fatalf("exit %d, want 2: %q", r.code, r.err)
			}
			if _, err := os.Stat(e.keys); err == nil {
				t.Fatal("a usage error wrote the keys file")
			}
		})
	}
	t.Run("no front configuration", func(t *testing.T) {
		empty := filepath.Join(shortTmp(t, false), "st")
		if r := cli(t, "keys", "list", "--state-dir", empty); r.code != exitUsage || !strings.Contains(r.err, "no front configuration") {
			t.Fatalf("exit %d: %q", r.code, r.err)
		}
	})
	t.Run("a configuration that names no keys file", func(t *testing.T) {
		cfg := filepath.Join(e.work, "nokeys.json")
		if err := os.WriteFile(cfg, []byte(fmt.Sprintf(`{"usageDir": %q}`, filepath.Join(e.work, "u"))), 0o600); err != nil {
			t.Fatal(err)
		}
		if r := cli(t, "keys", "list", "--front-config", cfg, "--state-dir", e.state); r.code != exitUsage || !strings.Contains(r.err, "names no clientKeysFile") {
			t.Fatalf("exit %d: %q", r.code, r.err)
		}
	})
	t.Run("help", func(t *testing.T) {
		r := cli(t, "keys", "-h")
		if r.code != exitOK || !strings.Contains(r.out+r.err, "hpcburst keys issue <id> (--out FILE | --key-file FILE)") {
			t.Fatalf("exit %d: %q", r.code, r.out+r.err)
		}
		for _, f := range []string{"out", "key-file", "front-config", "state-dir", "json"} {
			if !regexp.MustCompile(`(?m)^\s+-` + f + `\b`).MatchString(r.err) {
				t.Errorf("keys -h does not list -%s", f)
			}
		}
	})
}

// TestKeysImportChecksTheKeyFile: --key-file is read with the keys file's checks and must hold one line of
// printable ASCII with no space; each refusal names the problem, never the key, and changes nothing.
func TestKeysImportChecksTheKeyFile(t *testing.T) {
	e := newKeysEnv(t, "")
	const secret = "imported-secret-5b7d-91c3e0a8f6d2b4"
	link := filepath.Join(e.work, "link.key")
	good := filepath.Join(e.work, "good.key")
	writeKeyFile(t, good, secret+"\n", 0o600)
	if err := os.Symlink(good, link); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		content string
		mode    os.FileMode
		path    string
		want    string
	}{
		"mode 644":       {secret + "\n", 0o644, "", "want 0600"},
		"two lines":      {secret + "\n" + secret + "x\n", 0o600, "", "more than one line"},
		"a space":        {"imported secret 5b7d-91c3e0a8f6d2b4\n", 0o600, "", "space"},
		"31 characters":  {strings.Repeat("k", 31) + "\n", 0o600, "", "fewer than 32: a short key can be guessed"},
		"a control byte": {"imported\tsecret\n", 0o600, "", "control"},
		"not ASCII":      {"imported-sécret\n", 0o600, "", "not ASCII"},
		"empty":          {"\n", 0o600, "", "holds no key"},
		"a symlink":      {"", 0, link, "symlink"},
	} {
		t.Run(name, func(t *testing.T) {
			p := c.path
			if p == "" {
				p = filepath.Join(e.work, strings.ReplaceAll(name, " ", "-")+".key")
				writeKeyFile(t, p, c.content, c.mode)
			}
			r := e.run("issue", "imp", "--key-file", p)
			if r.code != exitFail || !strings.Contains(r.err, c.want) {
				t.Fatalf("exit %d, %q; want 1 naming %q", r.code, r.err, c.want)
			}
			if strings.Contains(r.out+r.err, "imported") {
				t.Errorf("the refusal shows the key: %q", r.err)
			}
			if _, err := os.Stat(e.keys); err == nil {
				t.Fatal("a refused import wrote the keys file")
			}
		})
	}
}

// TestKeysIssueNeverOverwritesOutAndLeavesNoOrphan: an --out that exists is refused, untouched; an edit that
// fails after --out was made removes it, so a refused issue leaves no key behind.
func TestKeysIssueNeverOverwritesOutAndLeavesNoOrphan(t *testing.T) {
	e := newKeysEnv(t, "")
	taken := filepath.Join(e.work, "taken.key")
	writeKeyFile(t, taken, "someone else's\n", 0o600)
	if r := e.run("issue", "a", "--out", taken); r.code != exitFail || !strings.Contains(r.err, "never overwritten") {
		t.Fatalf("exit %d, %q", r.code, r.err)
	}
	if b, _ := os.ReadFile(taken); string(b) != "someone else's\n" {
		t.Error("an existing --out file was overwritten")
	}
	// The keys file's directory refuses new files (its lock file exists already), so the edit fails after
	// --out is written.
	dir := filepath.Join(e.work, "ro")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	ro := newKeysEnv(t, filepath.Join(dir, "client-keys.json"))
	if err := os.WriteFile(ro.keys+".lock", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	out := filepath.Join(e.work, "orphan.key")
	if r := ro.run("issue", "a", "--out", out); r.code != exitFail || !strings.Contains(r.err, "temporary file") {
		t.Fatalf("exit %d, %q", r.code, r.err)
	}
	if _, err := os.Stat(out); err == nil {
		t.Error("a failed edit left its --out file, a key no keys file holds")
	}
}

// TestKeysRelativeFileIsUnderTheStateDirectory: a relative clientKeysFile is the one under the state directory,
// where the supervisor runs the front, whatever the command's working directory.
func TestKeysRelativeFileIsUnderTheStateDirectory(t *testing.T) {
	e := newKeysEnv(t, "keys/client.json")
	if err := os.MkdirAll(filepath.Dir(e.keys), 0o700); err != nil {
		t.Fatal(err)
	}
	r := cliIn(t, e.work, "keys", "issue", "rel", "--out", filepath.Join(e.work, "rel.key"), "--front-config", e.cfg, "--state-dir", e.state)
	if r.code != exitStopped {
		t.Fatalf("exit %d: %q", r.code, r.err)
	}
	if e.loaded().IDs()[0] != "rel" {
		t.Error("the key is not in the file under the state directory")
	}
	if _, err := os.Stat(filepath.Join(e.work, "keys", "client.json")); err == nil {
		t.Error("the file was made relative to the working directory")
	}
}

// TestKeysReloadOfAFileTheLoaderRefuses: a hand edit the loader refuses is a failure (exit 1) that names the
// problem; a file refused before any byte is read cannot be matched to an attempt, so nothing is signalled.
func TestKeysReloadOfAFileTheLoaderRefuses(t *testing.T) {
	e := newKeysEnv(t, "")
	writeKeyFile(t, e.keys, `{"keys":[{"id":"dup-a91","key":"k-one-xyz"},{"id":"dup-a91","key":"k-two-xyz"}]}`, 0o600)
	if r := e.run("reload"); r.code != exitFail || !strings.Contains(r.err, `id "dup-a91" appears twice`) {
		t.Fatalf("reload of a refused file: exit %d, %q", r.code, r.err)
	}
	if err := os.Chmod(e.keys, 0o644); err != nil {
		t.Fatal(err)
	}
	if r := e.run("reload"); r.code != exitFail || !strings.Contains(r.err, "want 0600") || !strings.Contains(r.err, "nothing was signalled") {
		t.Fatalf("reload of a mode-644 file: exit %d, %q", r.code, r.err)
	}
	noLeak(t, e.outputs.String(), "k-one-xyz", "k-two-xyz")
}

// TestKeysLockWaitsForAnotherCommand: a command waits for the lock another holds, up to its wait, and then gives
// up with exit 1 and nothing changed; a command that gets the lock within its wait goes on.
func TestKeysLockWaitsForAnotherCommand(t *testing.T) {
	e := newKeysEnv(t, "")
	writeKeyFile(t, e.keys, `{"keys":[{"id":"a","key":"k-a-lockwait"}]}`, 0o600)
	lf, err := os.OpenFile(e.keys+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	saved := keysLockWait
	t.Cleanup(func() { keysLockWait = saved })
	keysLockWait = 300 * time.Millisecond
	var out, errb bytes.Buffer
	args := []string{"revoke", "a", "--front-config", e.cfg, "--state-dir", e.state}
	if code := cmdKeys(context.Background(), []string{"list", "--front-config", e.cfg, "--state-dir", e.state}, &out, &errb); code != exitFail || !strings.Contains(errb.String(), "held") {
		t.Fatalf("with the lock held: exit %d, %q", code, errb.String())
	}
	keysLockWait = 10 * time.Second
	done := make(chan int, 1)
	go func() {
		var o, eb bytes.Buffer
		done <- cmdKeys(context.Background(), append([]string{"list"}, args[2:]...), &o, &eb)
	}()
	time.Sleep(200 * time.Millisecond)
	select {
	case code := <-done:
		t.Fatalf("list ran (exit %d) while another command held the lock", code)
	default:
	}
	_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
	select {
	case code := <-done:
		if code != exitOK {
			t.Fatalf("list after the lock was released: exit %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("list did not go on once the lock was released")
	}
}

// TestKeysCommandsRacingLoseNoEdit: commands that run at once never interleave their edits: after rounds of
// concurrent issues and revokes, the file holds exactly the ids that were issued and not revoked.
func TestKeysCommandsRacingLoseNoEdit(t *testing.T) {
	e := newKeysEnv(t, "")
	writeKeyFile(t, e.keys, `{"keys":[{"id":"seed","key":"k-seed-race"}]}`, 0o600)
	const racers, rounds = 12, 3
	want := map[string]bool{"seed": true}
	for round := 0; round < rounds; round++ {
		var wg sync.WaitGroup
		codes := make([]int, racers)
		for i := 0; i < racers; i++ {
			id := fmt.Sprintf("r%d-%d", round, i)
			args := []string{"issue", id, "--out", filepath.Join(e.work, id+".key"), "--front-config", e.cfg, "--state-dir", e.state}
			want[id] = true
			if round > 0 && i%3 == 0 {
				// Revoke one of the last round's issues beside this round's (racer i+1 issued in every round).
				prev := fmt.Sprintf("r%d-%d", round-1, i+1)
				args = []string{"revoke", prev, "--front-config", e.cfg, "--state-dir", e.state}
				delete(want, prev)
				delete(want, id)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				var o, eb bytes.Buffer
				codes[i] = cmdKeys(context.Background(), args, &o, &eb)
			}()
		}
		wg.Wait()
		for i, c := range codes {
			if c != exitStopped {
				t.Fatalf("round %d racer %d exited %d, want 3 (edited, no front)", round, i, c)
			}
		}
	}
	got := map[string]bool{}
	for _, id := range e.loaded().IDs() {
		got[id] = true
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after the races the file holds %d ids, want %d: an edit was lost\n got %v\nwant %v", len(got), len(want), got, want)
	}
}
