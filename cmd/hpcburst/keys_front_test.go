package main

// hpcburst keys and hpcburst restart front against the real front (HBEP-10, Client keys and the front's
// restart; HBEP-5, Request path step 1; HBEP-8, Usage records; HBEP-11, the launcher; #834, amended
// 2026-12-29). The rig is a real supervisor ("hpcburst supervise", as up starts it) running the real
// hpcburst-front, beside the fake controller, against a real API server (internal/testenv). No k3s runs: the
// record's "k3s" is this test process, which is all the supervisor and these commands read of it. Every
// judgement comes from the front itself: its /healthz, a request with and without a key, its process, its log.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv/crdinstall"
)

// The rig's port base: the front's /healthz at base+4, the fake controller's at base+6, the front's dial-home
// listener at base+7; its client listener is frontClientPort. TestFrontSupervision's block, one test at a time.
const keysRigBase = 29220

// keysRigTestenvBase is the rig's API server's port block, 29208-29211 (internal/testenv: inside 29200-29219).
const keysRigTestenvBase = "29208"

type frontRig struct {
	t       *testing.T
	dir     string // the state directory
	work    string
	cfg     string // the front's configuration
	keys    string // its keys file, client-keys.json relative to the state directory
	usage   string
	health  string
	client  string
	outputs strings.Builder // every command's stdout and stderr, and every /healthz body
}

func bootID(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func procRecOf(t *testing.T, name string, pid int) launcher.ProcRec {
	t.Helper()
	return launcher.ProcRec{Name: name, PID: pid, StartTicks: startTicks(t, pid), BootID: bootID(t)}
}

func newFrontRig(t *testing.T, initial string) *frontRig {
	t.Helper()
	if testing.Short() {
		t.Skip("short mode: the tests that start an API server and the front are skipped")
	}
	ctx := context.Background()
	work := shortTmp(t, false)
	// The API server's block: 29208-29211, which no other package's tests take (api/v1alpha1/e2e has the default
	// 29200, internal/lifecycle 29204, providerctl/e2e 29212, managed/e2e 29216), so go test ./... can run them
	// side by side.
	if os.Getenv("HPCBURST_TESTENV_PORT_BASE") == "" {
		t.Setenv("HPCBURST_TESTENV_PORT_BASE", keysRigTestenvBase)
	}
	cp, err := testenv.Start(ctx, filepath.Join(work, "cp"), testenv.Options{WithoutControllerManager: true})
	if err != nil {
		t.Fatalf("the API server: %v", err)
	}
	t.Cleanup(func() { _ = cp.Stop() })
	crds, err := crdinstall.ReadCRDs(filepath.Join("..", "..", "config", "crd"))
	if err != nil {
		t.Fatal(err)
	}
	cl, err := crdinstall.NewClient(cp.Config)
	if err != nil {
		t.Fatal(err)
	}
	if err := crdinstall.InstallAndWait(ctx, cl, crds); err != nil {
		t.Fatal(err)
	}
	r := &frontRig{t: t, work: work, dir: filepath.Join(work, "st"), cfg: filepath.Join(work, "front.json"),
		health: fmt.Sprintf("127.0.0.1:%d", keysRigBase+4), client: fmt.Sprintf("127.0.0.1:%d", frontClientPort)}
	r.keys, r.usage = filepath.Join(r.dir, "client-keys.json"), filepath.Join(work, "usage")
	sys := filepath.Join(r.dir, "identities", "system")
	for _, d := range []string{r.dir, filepath.Join(r.dir, "identities"), sys, filepath.Join(r.dir, "logs"), filepath.Join(r.dir, "controller")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	admin, err := os.ReadFile(cp.Kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"hpcburst-lifecycle", "hpcburst-provider", "hpcburst-front"} {
		if err := os.WriteFile(filepath.Join(sys, name+".kubeconfig"), admin, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// A relative clientKeysFile: the supervisor runs the front in the state directory, and the commands
	// resolve it there too.
	cfgBody := fmt.Sprintf(`{"clientListen":%q,"clientKeysFile":"client-keys.json","usageDir":%q}`, r.client, r.usage)
	if err := os.WriteFile(r.cfg, []byte(cfgBody), 0o600); err != nil {
		t.Fatal(err)
	}
	writeKeyFile(t, r.keys, initial, 0o600)
	ctl, ctlDir := fakeController(t)
	ports := launcher.Ports{API: keysRigBase, HTTPS: keysRigBase + 1, KCM: keysRigBase + 2, Agent: keysRigBase + 3, FrontHealth: keysRigBase + 4,
		LB: keysRigBase + 5, Controller: keysRigBase + 6}
	st := launcher.State{Schema: 1, Version: "v1.36.5+k3s1", Ports: ports, StartedAt: time.Now().UTC(),
		Procs:       []launcher.ProcRec{procRecOf(t, "k3s", os.Getpid())},
		Controllers: &launcher.ControllerConfig{Binary: ctl}, FrontRun: &launcher.FrontRunConfig{Binary: frontBinary(t), Config: r.cfg}}
	r.saveState(st)
	// The supervisor, as up starts it: its record is written before the launcher confirms the handoff.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	logf, err := os.OpenFile(filepath.Join(r.dir, "logs", "supervisor.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer logf.Close()
	sup := exec.Command(self, "supervise", "--state-dir", r.dir, "--handoff-fd", "3")
	sup.Dir, sup.Stdout, sup.Stderr, sup.ExtraFiles = r.dir, logf, logf, []*os.File{pr}
	sup.Env = append(os.Environ(), asCLIEnv+"=1", "FAKECTRL_DIR="+ctlDir)
	done, err := testenv.StartDyingWithParent(sup)
	if err != nil {
		t.Fatal(err)
	}
	pr.Close()
	st.Procs = append(st.Procs, procRecOf(t, "supervisor", sup.Process.Pid))
	r.saveState(st)
	if _, err := pw.Write([]byte{'g'}); err != nil {
		t.Fatal(err)
	}
	pw.Close()
	t.Cleanup(func() {
		_ = sup.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(2 * launcher.SupervisorGraceWithFront):
			_ = sup.Process.Kill()
			t.Error("the supervisor did not stop on SIGTERM")
		}
	})
	waitFor(t, 90*time.Second, "the real front's /healthz with its keys", func() bool { k, ok := r.healthKeys(); return ok && k.Generation >= 1 })
	return r
}

func (r *frontRig) saveState(st launcher.State) {
	r.t.Helper()
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		r.t.Fatal(err)
	}
	tmp := filepath.Join(r.dir, ".state.json.tmp")
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		r.t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(r.dir, "state.json")); err != nil {
		r.t.Fatal(err)
	}
}

// healthKeys is the front's /healthz keys member, from a 200 answer.
func (r *frontRig) healthKeys() (launcher.FrontKeys, bool) {
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Get("http://" + r.health + "/healthz")
	if err != nil {
		return launcher.FrontKeys{}, false
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	r.outputs.Write(b)
	var body struct {
		Keys *launcher.FrontKeys `json:"keys"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(b, &body) != nil || body.Keys == nil {
		return launcher.FrontKeys{}, false
	}
	return *body.Keys, true
}

func (r *frontRig) mustKeys() launcher.FrontKeys {
	r.t.Helper()
	k, ok := r.healthKeys()
	if !ok {
		r.t.Fatal("the front's /healthz did not answer 200 with its keys")
	}
	return k
}

// models is the status of GET /v1/models with key ("" sends none).
func (r *frontRig) models(key string) int {
	r.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://"+r.client+"/v1/models", nil)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func (r *frontRig) cli(args ...string) cliResult {
	r.t.Helper()
	res := cli(r.t, args...)
	r.outputs.WriteString(res.out + res.err)
	return res
}

// frontProc is the supervisor's record of the front's current process.
func (r *frontRig) frontProc() (frontEntryRecord, bool) {
	return frontEntry(r.t, r.dir)
}

func fileSHA(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func newHexKey(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// TestKeysAndRestartAgainstTheRealFront: issue, list, revoke and reload change the keys the real front
// enforces without a restart, each reload judged by the front's own /healthz (generation and sha256); a hand
// edit the front refuses exits 1 with the front's lastError and leaves the set in force, which status shows as
// degraded, and restart front then refuses to stop the front; a command given another configuration signals
// nothing (3); a keys path changed without a restart is a reload with no matching attempt (3); restart front
// brings the front back on a new process that answers a keyless request with 401 (0), and names a front that
// crashes at start (1). No key appears in any output, log, /healthz body or command line, and no id in /healthz.
func TestKeysAndRestartAgainstTheRealFront(t *testing.T) {
	const idA, idC, idE = "ops-a1b2", "ops-c3d4", "ops-e5f6"
	keyA := newHexKey(t)
	r := newFrontRig(t, fmt.Sprintf(`{"keys":[{"id":%q,"key":%q}]}`, idA, keyA))
	st := "--state-dir"
	k := r.mustKeys()
	if k.Generation != 1 || k.Attempts != 0 || k.Count != 1 || k.SHA256 != fileSHA(t, r.keys) {
		t.Fatalf("at the start keys = %+v", k)
	}
	if none, a := r.models(""), r.models(keyA); none != 401 || a != 200 {
		t.Fatalf("at the start: no key %d, key A %d; want 401 and 200", none, a)
	}

	// ---- issue: the front loads the new file, by its generation and sha256 ----
	outC := filepath.Join(r.work, "c.key")
	if res := r.cli("keys", "issue", idC, "--out", outC, st, r.dir); res.code != exitOK || !strings.Contains(res.out, "loaded the file: generation 2") {
		t.Fatalf("issue: exit %d, %q %q", res.code, res.out, res.err)
	}
	keyC := keyOf(t, outC)
	k = r.mustKeys()
	if k.Generation != 2 || k.Attempts != 1 || k.Count != 2 || k.SHA256 != fileSHA(t, r.keys) || k.LastAttemptSHA256 != k.SHA256 || k.LastError != "" {
		t.Fatalf("after issue keys = %+v, the file's sha256 %s", k, fileSHA(t, r.keys))
	}
	if c := r.models(keyC); c != 200 {
		t.Fatalf("the issued key answers %d", c)
	}
	if res := r.cli("keys", "list", st, r.dir); res.code != exitOK || res.out != idA+"\n"+idC+"\n" {
		t.Fatalf("list: exit %d, %q", res.code, res.out)
	}

	// ---- revoke ----
	if res := r.cli("keys", "revoke", idA, st, r.dir); res.code != exitOK {
		t.Fatalf("revoke: exit %d, %q", res.code, res.err)
	}
	if k = r.mustKeys(); k.Generation != 3 || k.Count != 1 || k.SHA256 != fileSHA(t, r.keys) {
		t.Fatalf("after revoke keys = %+v", k)
	}
	if a, c := r.models(keyA), r.models(keyC); a != 401 || c != 200 {
		t.Fatalf("after revoke: key A %d, key C %d; want 401 and 200", a, c)
	}

	// ---- a hand edit the front refuses: exit 1 with that attempt's lastError; the set in force stays ----
	badKey := newHexKey(t)
	writeKeyFile(t, r.keys, fmt.Sprintf(`{"keys":[{"id":%q,"key":%q},{"id":%q,"key":%q}]}`, idC, keyC, idC, badKey), 0o600)
	badSHA := fileSHA(t, r.keys)
	res := r.cli("keys", "reload", st, r.dir)
	if res.code != exitFail || !strings.Contains(res.err, "the front refused the file (an id appears twice)") {
		t.Fatalf("reload of a refused file: exit %d, %q", res.code, res.err)
	}
	k = r.mustKeys()
	if k.Generation != 3 || k.Count != 1 || k.LastError != "an id appears twice" || k.LastAttemptSHA256 != badSHA || k.Attempts != 3 {
		t.Fatalf("after a refused reload keys = %+v", k)
	}
	if c := r.models(keyC); c != 200 {
		t.Fatalf("a refused file changed the set in force: key C answers %d", c)
	}
	// status: degraded, exit unaffected by it; the probe's 401.
	var srep struct {
		Controllers []launcher.EntryHealth `json:"controllers"`
	}
	res = r.cli("status", st, r.dir, "--no-api", "--json")
	parseJSON(t, res.out, &srep)
	var fe *launcher.EntryHealth
	for i := range srep.Controllers {
		if srep.Controllers[i].Name == "front" {
			fe = &srep.Controllers[i]
		}
	}
	if fe == nil || fe.Degraded != launcher.DegradedKeysRejected || fe.ClientProbe == nil || fe.ClientProbe.Status != 401 || fe.Keys == nil || fe.Keys.LastError == "" {
		t.Fatalf("status reports the front as %+v", fe)
	}
	if res := r.cli("status", st, r.dir, "--no-api"); !strings.Contains(res.out, "front client "+r.client+": keyless 401") ||
		!strings.Contains(res.out, "degraded: the keys file on disk was rejected, the front serves its last good set, and a restart would fail until it is fixed") {
		t.Errorf("status text:\n%s", res.out)
	}
	// restart front refuses to stop a front that serves its last good set.
	before, _ := r.frontProc()
	if res := r.cli("restart", "front", st, r.dir); res.code != exitFail || !strings.Contains(res.err, "id \""+idC+"\" appears twice") {
		t.Fatalf("restart with a refused file: exit %d, %q", res.code, res.err)
	}
	if after, _ := r.frontProc(); after.Proc == nil || after.Proc.PID != before.Proc.PID || after.Restarts != before.Restarts {
		t.Fatalf("a refused restart changed the front: %+v, was %+v", after.Proc, before.Proc)
	}

	// ---- fixed by hand and reloaded ----
	writeKeyFile(t, r.keys, fmt.Sprintf(`{"keys":[{"id":%q,"key":%q}]}`, idC, keyC), 0o600)
	if res := r.cli("keys", "reload", st, r.dir); res.code != exitOK {
		t.Fatalf("reload of the fixed file: exit %d, %q", res.code, res.err)
	}
	if k = r.mustKeys(); k.Generation != 4 || k.LastError != "" || k.SHA256 != fileSHA(t, r.keys) {
		t.Fatalf("after the fix keys = %+v", k)
	}

	// ---- another configuration: the edit stands, nothing is signalled (3) ----
	other := filepath.Join(r.work, "front-other.json")
	if b, err := os.ReadFile(r.cfg); err != nil || os.WriteFile(other, b, 0o600) != nil {
		t.Fatal("copy the configuration")
	}
	outE := filepath.Join(r.work, "e.key")
	res = r.cli("keys", "issue", idE, "--out", outE, "--front-config", other, st, r.dir)
	if res.code != exitStopped || !strings.Contains(res.out, "reads another configuration") {
		t.Fatalf("issue with another configuration: exit %d, %q %q", res.code, res.out, res.err)
	}
	keyE := keyOf(t, outE)
	if k2 := r.mustKeys(); k2.Attempts != k.Attempts {
		t.Fatalf("the front was signalled: attempts %d, was %d", k2.Attempts, k.Attempts)
	}
	if e := r.models(keyE); e != 401 {
		t.Fatalf("the unsignalled front took the new key: %d", e)
	}
	if res := r.cli("keys", "reload", st, r.dir); res.code != exitOK || r.models(keyE) != 200 {
		t.Fatalf("reload after the edit: exit %d, %q", res.code, res.err)
	}

	// ---- the keys path changed without a restart: no attempt reads the file the command holds (3) ----
	// The front still reads the old path, which now holds a file it refuses: its attempt, past the count
	// the command read, refuses other bytes than the command's, and is not the command's own.
	moved := filepath.Join(r.dir, "moved-keys.json")
	good, _ := os.ReadFile(r.keys)
	writeKeyFile(t, moved, string(good), 0o600)
	writeKeyFile(t, r.keys, fmt.Sprintf(`{"keys":[{"id":%q,"key":%q},{"id":%q,"key":%q}]}`, idC, keyC, idC, badKey), 0o600)
	cfgBody, _ := os.ReadFile(r.cfg)
	if err := os.WriteFile(r.cfg, []byte(strings.Replace(string(cfgBody), `"client-keys.json"`, `"moved-keys.json"`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	attempts := r.mustKeys().Attempts
	// The command holds the lock until its reload's result is known: once the front's attempt is in, while the
	// command still waits for one that read its file, another command cannot take the lock.
	pending := make(chan cliResult, 1)
	go func() { pending <- cli(t, "keys", "reload", st, r.dir) }()
	waitFor(t, 20*time.Second, "the front's reload attempt after the path change", func() bool { k, ok := r.healthKeys(); return ok && k.Attempts > attempts })
	lf, err := os.OpenFile(moved+".lock", os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("the reload's lock file: %v", err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != syscall.EWOULDBLOCK {
		t.Errorf("the lock was free (%v) while the reload still waited for its result", err)
	}
	lf.Close()
	res = <-pending
	r.outputs.WriteString(res.out + res.err)
	if res.code != exitStopped || !strings.Contains(res.out, "no reload attempt that read the file came within 30s") {
		t.Fatalf("reload after a path change: exit %d, %q %q", res.code, res.out, res.err)
	}
	if k = r.mustKeys(); k.Attempts != attempts+1 || k.LastError == "" || k.LastAttemptSHA256 != fileSHA(t, r.keys) {
		t.Fatalf("the front's attempt after the path change: %+v", k)
	}
	if err := os.WriteFile(r.cfg, cfgBody, 0o600); err != nil {
		t.Fatal(err)
	}
	writeKeyFile(t, r.keys, string(good), 0o600)
	if res := r.cli("keys", "reload", st, r.dir); res.code != exitOK {
		t.Fatalf("reload with the path back: exit %d, %q", res.code, res.err)
	}

	// ---- restart front: back on a new process, keyless 401 ----
	before, _ = r.frontProc()
	res = r.cli("restart", "front", st, r.dir, "--json")
	var rr launcher.RestartFrontReport
	parseJSON(t, res.out, &rr)
	if res.code != exitOK || rr.Outcome != launcher.RestartDone || rr.OldPID != before.Proc.PID || rr.NewPID == before.Proc.PID || rr.Probe != 401 {
		t.Fatalf("restart: exit %d, %+v, %q", res.code, rr, res.err)
	}
	after, _ := r.frontProc()
	if after.Proc == nil || after.Proc.PID != rr.NewPID || running(before.Proc.PID) && startTicks(t, before.Proc.PID) == before.Proc.StartTicks {
		t.Fatalf("after the restart the front is %+v, and the old one runs: %v", after.Proc, running(before.Proc.PID))
	}
	if k = r.mustKeys(); k.Generation != 1 || k.Attempts != 0 {
		t.Fatalf("the restarted front's keys = %+v, want a fresh start", k)
	}
	if none, c := r.models(""), r.models(keyC); none != 401 || c != 200 {
		t.Fatalf("after the restart: no key %d, key C %d", none, c)
	}
	frontPID := after.Proc.PID
	cmdline, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", frontPID))

	// ---- a front that crashes at start: its usage directory is a file now, which no start-time check reads ----
	aside := r.usage + ".aside"
	if err := os.Rename(r.usage, aside); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.usage, []byte("not a directory\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	res = r.cli("restart", "front", st, r.dir)
	if res.code != exitFail || !strings.Contains(res.err, "crashes at start") || !strings.Contains(res.err, "exit status 1") {
		t.Fatalf("restart into a crash: exit %d, %q", res.code, res.err)
	}
	if err := os.Remove(r.usage); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(aside, r.usage); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 90*time.Second, "the front to come back once its usage directory is back", func() bool { _, ok := r.healthKeys(); return ok })

	// ---- no key in any output, log, /healthz body or command line; no id in /healthz ----
	logs := ""
	for _, f := range []string{"front.log", "supervisor.log", "controller.log"} {
		b, _ := os.ReadFile(filepath.Join(r.dir, "logs", f))
		logs += string(b)
	}
	all := r.outputs.String() + logs + string(cmdline)
	for name, key := range map[string]string{"A": keyA, "C": keyC, "E": keyE, "the refused file's": badKey} {
		if strings.Contains(all, key) {
			t.Errorf("key %s appears in an output, a log or a command line", name)
		}
	}
	if !strings.Contains(logs, `id \"`+idC+`\" appears twice`) {
		t.Errorf("the front's log lacks the refused reload's full error")
	}
	healthOnly := ""
	for _, line := range strings.Split(r.outputs.String(), "\n") {
		if strings.Contains(line, `"keys":{"generation"`) {
			healthOnly += line
		}
	}
	if healthOnly == "" {
		t.Fatal("no /healthz body was kept for the id check")
	}
	for _, id := range []string{idA, idC, idE} {
		if strings.Contains(healthOnly, id) {
			t.Errorf("a /healthz body holds the id %s", id)
		}
	}
}
