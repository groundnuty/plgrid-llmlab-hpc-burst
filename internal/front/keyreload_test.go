package front

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/enginetest"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The client keys' SIGHUP reload (HBEP-5, Request path step 1, amended 2026-12-29) and /healthz's keys
// member (HBEP-8, Usage records). Every test runs the front's real loader, LoadClientKeys, on real files:
// the keep-old-on-error rule lives in that path.

// The ids and keys of these tests are distinctive, so a grep for them in /healthz and in the logs finds a
// leak and nothing else.
const (
	rlIDA  = "reload-id-alpha-41c7"
	rlKeyA = "reload-key-alpha-9e2b6f0d1c"
	rlIDB  = "reload-id-bravo-52d8"
	rlKeyB = "reload-key-bravo-a3f17e5b20"
)

func rlFile(entries ...[2]string) string {
	f := ClientKeysFile{}
	for _, e := range entries {
		f.Keys = append(f.Keys, ClientKey{ID: e[0], Key: e[1]})
	}
	b, _ := json.Marshal(f)
	return string(b)
}

func rlSHA(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// reloadRig is a front started by Run, with its health listener, a SIGHUP channel of capacity 1 as the command
// subscribes it, and its log in a buffer.
type reloadRig struct {
	t        *testing.T
	keysPath string
	hup      chan os.Signal
	f        *Front
	logs     *syncBuffer
}

func startReloadRig(t *testing.T, initial string, before func(hup chan os.Signal), hook func(*clientKeySet)) *reloadRig {
	t.Helper()
	o := runOptions(t, "", agentapi.Host{StateDir: t.TempDir()}, "")
	r := &reloadRig{t: t, keysPath: o.Config.ClientKeysFile, hup: make(chan os.Signal, 1), logs: &syncBuffer{}}
	writeMode600(t, r.keysPath, initial)
	o.Log = slog.New(slog.NewJSONHandler(r.logs, nil))
	for _, l := range []*net.Listener{&o.DialHomeListener, &o.HealthListener} {
		ln, err := listenFree()
		if err != nil {
			t.Fatal(err)
		}
		*l = ln
	}
	o.KeysReload = r.hup
	o.keySetHook = hook
	if before != nil {
		before(r.hup)
	}
	ready := make(chan *Front, 1)
	o.Ready = func(f *Front) { ready <- f }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, o) }()
	select {
	case r.f = <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("Run returned early: %v", err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("the front did not start")
	}
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("Run did not return within 30 s of its stop")
		}
	})
	return r
}

// signal hands the front a SIGHUP as os/signal does: without blocking, so a full channel drops it.
func (r *reloadRig) signal() {
	select {
	case r.hup <- syscall.SIGHUP:
	default:
	}
}

// healthz is the front's whole /healthz body and its keys member.
func (r *reloadRig) healthz() (string, keysHealth) {
	r.t.Helper()
	resp, err := http.Get("http://" + r.f.Health.String() + "/healthz")
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var body struct {
		Keys *keysHealth `json:"keys"`
	}
	if err := json.Unmarshal(b, &body); err != nil || body.Keys == nil {
		r.t.Fatalf("/healthz has no keys member (%v): %s", err, b)
	}
	return string(b), *body.Keys
}

func (r *reloadRig) waitAttempts(n uint64) keysHealth {
	r.t.Helper()
	var h keysHealth
	errWaitFor(r.t, "the reload attempt", func() bool { _, h = r.healthz(); return h.Attempts >= n })
	if h.Attempts != n {
		r.t.Fatalf("attempts %d, want %d", h.Attempts, n)
	}
	return h
}

// models is the status of GET /v1/models with the bearer key.
func (r *reloadRig) models(key string) int {
	r.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://"+r.f.Client.String()+"/v1/models", nil)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := errClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

// noIDsOrKeys fails when the /healthz body holds any id or key of these tests.
func noIDsOrKeys(t *testing.T, what, body string) {
	t.Helper()
	for _, s := range []string{rlIDA, rlKeyA, rlIDB, rlKeyB} {
		if strings.Contains(body, s) {
			t.Errorf("%s holds %q: %s", what, s, body)
		}
	}
}

// TestFrontReloadsClientKeysOnSIGHUP: each SIGHUP re-reads the file whole and swaps the new set in; a file
// the loader refuses, for its content or before any byte is read, keeps the set in force with its
// generation, loadedAt, count and sha256, and sets lastError in fixed words. /healthz never holds an id or a
// key, though the refused file's loader error names an id; that error goes to the log, with each reload's
// generation, and no key is logged.
func TestFrontReloadsClientKeysOnSIGHUP(t *testing.T) {
	first := rlFile([2]string{rlIDA, rlKeyA})
	r := startReloadRig(t, first, nil, nil)
	body, h := r.healthz()
	noIDsOrKeys(t, "/healthz at the start", body)
	if h.Generation != 1 || h.Attempts != 0 || h.Count != 1 || h.SHA256 != rlSHA(first) || h.LastError != "" || h.LastAttemptSHA256 != "" || h.LoadedAt == "" {
		t.Fatalf("at the start keys = %+v, want generation 1, attempts 0, count 1, the file's sha256", h)
	}
	if a, b := r.models(rlKeyA), r.models(rlKeyB); a != 200 || b != 401 {
		t.Fatalf("before the reload: key A %d, key B %d; want 200 and 401", a, b)
	}

	// A good file: the new set in force, A revoked, B issued.
	second := rlFile([2]string{rlIDB, rlKeyB})
	writeMode600(t, r.keysPath, second)
	r.signal()
	h = r.waitAttempts(1)
	if h.Generation != 2 || h.Count != 1 || h.SHA256 != rlSHA(second) || h.LastAttemptSHA256 != rlSHA(second) || h.LastError != "" {
		t.Fatalf("after a good reload keys = %+v", h)
	}
	if a, b := r.models(rlKeyA), r.models(rlKeyB); a != 401 || b != 200 {
		t.Fatalf("after the reload: key A %d, key B %d; want 401 and 200", a, b)
	}
	took := h

	// Refused for its content: a repeated id, which the loader's full error names.
	bad := rlFile([2]string{rlIDA, rlKeyA}, [2]string{rlIDA, rlKeyB})
	writeMode600(t, r.keysPath, bad)
	r.signal()
	h = r.waitAttempts(2)
	body, _ = r.healthz()
	noIDsOrKeys(t, "/healthz after a refused file that names an id", body)
	if h.Generation != took.Generation || h.LoadedAt != took.LoadedAt || h.Count != took.Count || h.SHA256 != took.SHA256 {
		t.Errorf("a refused reload changed the set in force's record: %+v, was %+v", h, took)
	}
	if h.LastError != string(KeysRepeatedID) || h.LastAttemptSHA256 != rlSHA(bad) {
		t.Errorf("after a refused reload keys = %+v, want lastError %q and the refused bytes' sha256", h, KeysRepeatedID)
	}
	if a, b := r.models(rlKeyA), r.models(rlKeyB); a != 401 || b != 200 {
		t.Fatalf("a refused file changed the set in force: key A %d, key B %d; want 401 and 200", a, b)
	}

	// Refused before any byte is read: the attempt has no sha256.
	if err := os.Chmod(r.keysPath, 0o644); err != nil {
		t.Fatal(err)
	}
	r.signal()
	h = r.waitAttempts(3)
	if h.Generation != took.Generation || h.SHA256 != took.SHA256 || h.LastError != string(KeysNotMode600) || h.LastAttemptSHA256 != "" {
		t.Errorf("after a mode-644 file keys = %+v", h)
	}
	if b := r.models(rlKeyB); b != 200 {
		t.Fatalf("a refused file left key B at %d", b)
	}

	// Fixed: the next reload takes, and lastError is empty again.
	third := rlFile([2]string{rlIDA, rlKeyA}, [2]string{rlIDB, rlKeyB})
	writeMode600(t, r.keysPath, third)
	r.signal()
	h = r.waitAttempts(4)
	if h.Generation != 3 || h.Count != 2 || h.SHA256 != rlSHA(third) || h.LastError != "" {
		t.Errorf("after the fix keys = %+v", h)
	}
	if a, b := r.models(rlKeyA), r.models(rlKeyB); a != 200 || b != 200 {
		t.Fatalf("after the fix: key A %d, key B %d; want 200 and 200", a, b)
	}

	logs := r.logs.String()
	for _, k := range []string{rlKeyA, rlKeyB} {
		if strings.Contains(logs, k) {
			t.Errorf("the front's log holds a key: %s", logs)
		}
	}
	if !strings.Contains(logs, `id \"`+rlIDA+`\" appears twice`) {
		t.Errorf("the refused reload's full error, naming the id, is not in the log:\n%s", logs)
	}
	for _, want := range []string{`"msg":"client keys loaded","generation":1`, `"msg":"client keys reloaded","generation":2`, `"generation":2,"attempt":2`, `"msg":"client keys reloaded","generation":3`} {
		if !strings.Contains(logs, want) {
			t.Errorf("the log lacks %s:\n%s", want, logs)
		}
	}
}

// TestFrontFoldsASIGHUPBeforeTheFirstRead: a signal already waiting when the front first reads its keys is
// folded into that read: no reload is tried for it.
func TestFrontFoldsASIGHUPBeforeTheFirstRead(t *testing.T) {
	r := startReloadRig(t, rlFile([2]string{rlIDA, rlKeyA}), func(hup chan os.Signal) { hup <- syscall.SIGHUP }, nil)
	if _, h := r.healthz(); h.Generation != 1 || h.Attempts != 0 {
		t.Fatalf("keys = %+v, want generation 1 and attempts 0: the early signal was not folded into the first read", h)
	}
	if len(r.hup) != 0 {
		t.Fatalf("the early signal is still pending")
	}
	r.signal()
	if h := r.waitAttempts(1); h.Generation != 2 {
		t.Fatalf("a later signal: keys = %+v", h)
	}
}

// TestFrontReloadsOneAtATimeAndCoalesces: two SIGHUPs while a reload runs make exactly one reload more, which
// reads the file as it is then, and nothing after it. The first reload is held at its start by a hook; the
// loop says when it waits with nothing pending, so "nothing after" is a state, not a pause.
func TestFrontReloadsOneAtATimeAndCoalesces(t *testing.T) {
	held := make(chan uint64)
	release := make(chan struct{})
	idle := make(chan struct{}, 16)
	r := startReloadRig(t, rlFile([2]string{rlIDA, rlKeyA}), nil, func(s *clientKeySet) {
		s.beforeReload = func(attempt uint64) { held <- attempt; <-release }
		s.idle = func() { idle <- struct{}{} }
	})
	waitIdle := func(what string) {
		t.Helper()
		select {
		case <-idle:
		case <-time.After(10 * time.Second):
			t.Fatalf("the reload loop did not go idle %s", what)
		}
	}
	waitIdle("at the start")
	r.signal()
	if a := <-held; a != 1 {
		t.Fatalf("the first reload is attempt %d", a)
	}
	last := rlFile([2]string{rlIDB, rlKeyB})
	writeMode600(t, r.keysPath, last)
	r.signal()
	r.signal()
	if len(r.hup) != 1 {
		t.Fatalf("%d signals pending during the reload, want 1: the channel must hold one", len(r.hup))
	}
	release <- struct{}{}
	select {
	case a := <-held:
		if a != 2 {
			t.Fatalf("the reload after the two signals is attempt %d", a)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("two signals during a reload made no reload after it")
	}
	release <- struct{}{}
	waitIdle("after the second reload")
	select {
	case a := <-held:
		t.Fatalf("a third reload, attempt %d, followed two signals that arrived together", a)
	default:
	}
	_, h := r.healthz()
	if h.Attempts != 2 || h.Generation != 3 || h.SHA256 != rlSHA(last) {
		t.Fatalf("keys = %+v, want 2 attempts, generation 3 and the last file's sha256", h)
	}
}

// TestFrontKeysProblemsAreFixedWords: each refusal of the loader maps to its fixed words, which hold no id, no
// key and no path, and a content refusal still reports the sha256 of the bytes it read.
func TestFrontKeysProblemsAreFixedWords(t *testing.T) {
	dir := filepath.Join(t.TempDir(), rlIDA) // the path holds an id's text: fixed words never show it
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	good := filepath.Join(dir, "good.json")
	writeMode600(t, good, rlFile([2]string{rlIDA, rlKeyA}))
	for _, c := range []struct {
		name, body string
		edit       func(path string)
		want       KeysProblem
		read       bool
	}{
		{"missing", "", func(p string) { os.Remove(p) }, KeysUnreadable, false},
		{"directory", "", func(p string) { os.Remove(p); os.Mkdir(p, 0o700) }, KeysNotRegular, false},
		{"symlink", "", func(p string) { os.Remove(p); os.Symlink(good, p) }, KeysSymlink, false},
		{"mode 640", rlFile([2]string{rlIDA, rlKeyA}), func(p string) { os.Chmod(p, 0o640) }, KeysNotMode600, false},
		{"too large", `{"keys":[` + strings.Repeat(" ", MaxClientKeysBytes) + `]}`, nil, KeysTooLarge, false},
		{"not JSON", `{"keys": [`, nil, KeysNotJSON, true},
		{"keys not a list", `{"keys": "` + rlKeyA + `"}`, nil, KeysNotJSON, true},
		{"unknown field", `{"keys":[{"id":"` + rlIDA + `","key":"` + rlKeyA + `","note":"` + rlIDB + `"}]}`, nil, KeysUnknownField, true},
		{"no key", `{"keys":[]}`, nil, KeysNoKey, true},
		{"entry with no id", rlFile([2]string{" ", rlKeyA}), nil, KeysEntryNoID, true},
		{"entry with no key", rlFile([2]string{rlIDA, ""}), nil, KeysEntryNoKey, true},
		{"repeated id", rlFile([2]string{rlIDA, rlKeyA}, [2]string{rlIDA, rlKeyB}), nil, KeysRepeatedID, true},
		{"repeated key", rlFile([2]string{rlIDA, rlKeyA}, [2]string{rlIDB, rlKeyA}), nil, KeysRepeatedKey, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := filepath.Join(dir, strings.ReplaceAll(c.name, " ", "-")+".json")
			writeMode600(t, p, c.body)
			if c.edit != nil {
				c.edit(p)
			}
			_, read, err := LoadClientKeys(p)
			if err == nil {
				t.Fatal("accepted")
			}
			if got := ProblemOf(err); got != c.want {
				t.Errorf("problem %q, want %q (error %v)", got, c.want, err)
			}
			noIDsOrKeys(t, "the fixed words", string(ProblemOf(err)))
			if read.Read != c.read || (c.read && read.SHA256 != rlSHA(c.body)) || (!c.read && read.SHA256 != "") {
				t.Errorf("read %+v, want read=%v with the bytes' sha256", read, c.read)
			}
			if shown := secretsShownBy(err, p, rlKeyA, rlKeyB); len(shown) > 0 {
				t.Errorf("the full error shows a key: %v", err)
			}
		})
	}
	// The control: a good file reads with its sha256, and its IDs in order.
	k, read, err := LoadClientKeys(good)
	if err != nil || !read.Read || read.SHA256 != rlSHA(rlFile([2]string{rlIDA, rlKeyA})) || k.Count() != 1 || k.IDs()[0] != rlIDA {
		t.Fatalf("the good file: %v, %+v", err, read)
	}
}

// TestFrontRequestInFlightFinishesAfterItsKeyIsRevoked: a request is checked against the set in force when it
// arrives, so a request that passed the check finishes after a reload revokes its key, and the next request
// with that key is refused (HBEP-5, Request path step 1).
func TestFrontRequestInFlightFinishesAfterItsKeyIsRevoked(t *testing.T) {
	f := newScFix(t, scOpts{realClock: true})
	ks, err := loadClientKeySet(f.cfg.ClientKeysFile, discardLog(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	f.proxy.keySet = ks
	hold := make(chan struct{})
	f.setAll(enginetest.Behaviour{Hold: hold})
	running := scGo(f.harness, errChatBody(scModel, false, "hello there"), "x-session-id", "s1")
	errWaitFor(t, "the request to reach the engine", func() bool { return f.engines[0].Open() == 1 })
	writeMode600(t, f.cfg.ClientKeysFile, rlFile([2]string{rlIDB, rlKeyB}))
	ks.reload()
	if h := ks.health(); h.Generation != 2 || h.LastError != "" {
		t.Fatalf("the revoking reload did not take: %+v", h)
	}
	f.setAll(enginetest.Behaviour{})
	if resp, _ := scChatOnce(t, f.harness, "s2"); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("a new request with the revoked key answered %d, want 401", resp.StatusCode)
	}
	close(hold)
	if resp, body := running.wait(t); resp.StatusCode != http.StatusOK {
		t.Fatalf("the request in flight answered %d after its key was revoked, want 200: %s", resp.StatusCode, body)
	}
}
