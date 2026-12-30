package agent_test

// The list mode (HBEP-259, phase 1): a desired state that lists several Instances, each run in its own namespace
// under <runDir>/<UID>/, with its own devices, key, Hub token, checkpoint, logs, home, forwarder and tunnel. Every
// expected path here is built from the run directory and the UIDs of the test's own fixtures, by the layout the
// HBEP names, never by the agent's helpers; and every "never appears" check has its positive control beside it.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/enginedouble"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// Two Instances of one Allocation, as the test's fixtures give them.
const (
	lUIDA   = "a1a1a1a1-0000-4000-8000-00000000000a"
	lUIDB   = "b2b2b2b2-0000-4000-8000-00000000000b"
	lRepoA  = "org/model"   // the harness's Hub serves its file
	lRepoB  = "org/model-b" // listHub adds its file
	lTokenA = "hf_tokenAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	lTokenB = "hf_tokenBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
)

// listEntry is one listed Instance of a fixture.
type listEntry struct {
	uid, modes, devices, token, repo, template string
	workerGen                                  int64
}

func entryA(modes string) listEntry {
	return listEntry{uid: lUIDA, modes: modes, devices: "0", token: lTokenA, repo: lRepoA, template: "template of A"}
}

func entryB(modes string) listEntry {
	return listEntry{uid: lUIDB, modes: modes, devices: "1", token: lTokenB, repo: lRepoB, template: "template of B"}
}

// listHub is the Hub files beside the harness's default: the second checkpoint's.
func listHub() map[string]string {
	return map[string]string{"/" + lRepoB + "/resolve/" + strings.Repeat("c", 40) + "/" + defaultFile.Path: defaultContent}
}

// engLogOf is the engine double's own log of one listed Instance, so a request is seen in its engine only.
func (h *harness) engLogOf(uid string) string { return filepath.Join(h.root, "engine-"+uid+".jsonl") }

// listState is a desired state that lists the entries, in their order, each with its own launch: its devices
// (CUDA_VISIBLE_DEVICES), checkpoint, chat template, Hub token and engine log.
func (h *harness) listState(es ...listEntry) agentapi.DesiredState {
	d := agentapi.DesiredState{
		Action: agentapi.ActionRun,
		Settings: agentapi.AgentSettings{
			ProbeInterval: agentapi.Duration(100 * time.Millisecond),
			StopGrace:     agentapi.Duration(600 * time.Millisecond),
		},
	}
	for _, e := range es {
		l := launch(e.modes, h.engLogOf(e.uid))
		l.Env = append(l.Env, agentapi.EnvVar{Name: "CUDA_VISIBLE_DEVICES", Value: e.devices})
		l.Checkpoint.Repository = e.repo
		tmpl := e.template
		l.ChatTemplate = &tmpl
		d.Instances = append(d.Instances, agentapi.DesiredInstance{
			Name: "inst-" + e.uid[:8], UID: e.uid, DeploymentID: strings.Repeat("d", 64),
			Launch: l, Generation: 1, HubToken: e.token,
			Workers: []agentapi.DesiredWorker{{
				Name: agentapi.WorkerName(0), Generation: e.workerGen,
				EngineSocket: agentapi.ContainerEngineSocket(agentapi.WorkerName(0)),
			}},
			Checks: verifyChecks(1, nil),
		})
	}
	return d
}

// listInst is the listed Instance uid's report, or nil.
func listInst(r agentapi.Report, uid string) *agentapi.InstanceReport {
	for i := range r.Instances {
		if r.Instances[i].UID == uid {
			return &r.Instances[i]
		}
	}
	return nil
}

func listWorker0(in *agentapi.InstanceReport) *agentapi.WorkerReport {
	if in == nil {
		return nil
	}
	for i := range in.Workers {
		if in.Workers[i].Name == agentapi.WorkerName(0) {
			return &in.Workers[i]
		}
	}
	return nil
}

func listUIDs(r agentapi.Report) []string {
	var out []string
	for _, in := range r.Instances {
		out = append(out, in.UID)
	}
	return out
}

// listRunning: each uid's worker-0 runs.
func listRunning(uids ...string) func(agentapi.Report) bool {
	return func(r agentapi.Report) bool {
		for _, u := range uids {
			if w := listWorker0(listInst(r, u)); w == nil || w.Phase != agentapi.PartRunning {
				return false
			}
		}
		return true
	}
}

// listVerified: each uid's worker-0 runs, its verification is done and its path is served.
func listVerified(uids ...string) func(agentapi.Report) bool {
	return func(r agentapi.Report) bool {
		if !listRunning(uids...)(r) {
			return false
		}
		for _, u := range uids {
			in := listInst(r, u)
			if in.Checks == nil || in.Checks.Verify == nil || !in.Checks.Verify.Done || in.ServingEndpoint == "" {
				return false
			}
		}
		return true
	}
}

// listRecorder is a tunnel that serves several Instances: it records what it is told.
type listRecorder struct {
	mu     sync.Mutex
	serve  []string
	listed [][]agent.TunnelInstance
}

func (r *listRecorder) Serve(uid string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.serve = append(r.serve, uid)
}

func (r *listRecorder) ServeInstances(ts []agent.TunnelInstance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listed = append(r.listed, ts)
}

func (r *listRecorder) last() (serve []string, listed []agent.TunnelInstance, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.listed) > 0 {
		listed = r.listed[len(r.listed)-1]
	}
	return slices.Clone(r.serve), listed, len(r.listed)
}

// bindArg is one --bind of an exec: source, destination and options.
type bindArg struct{ src, dst, opts string }

func execBinds(ex appInvocation) []bindArg {
	var out []bindArg
	for i := 0; i+1 < len(ex.Argv); i++ {
		if ex.Argv[i] != "--bind" {
			continue
		}
		parts := strings.SplitN(ex.Argv[i+1], ":", 3)
		b := bindArg{src: parts[0]}
		if len(parts) > 1 {
			b.dst = parts[1]
		}
		if len(parts) > 2 {
			b.opts = parts[2]
		}
		out = append(out, b)
	}
	return out
}

func argAfter(argv []string, flag string) string {
	for i := 0; i+1 < len(argv); i++ {
		if argv[i] == flag {
			return argv[i+1]
		}
	}
	return ""
}

// execOf returns the one exec whose run directory bind has source run.
func execOf(t *testing.T, execs []appInvocation, run string) appInvocation {
	t.Helper()
	var found []appInvocation
	for _, ex := range execs {
		for _, b := range execBinds(ex) {
			if b.dst == agentapi.ContainerRunDir && b.src == run {
				found = append(found, ex)
			}
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d execs bind %s at %s, want 1; execs: %+v", len(found), run, agentapi.ContainerRunDir, execs)
	}
	return found[0]
}

// isWithin reports whether p is dir or under it.
func isWithin(p, dir string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, "../")
}

func hexSHA(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// reportsFrom returns the Backend's reports from the first one that satisfies ok on.
func reportsFrom(h *harness, ok func(agentapi.Report) bool) []agentapi.Report {
	rs := h.backend.Reports(hAllocUID)
	for i, r := range rs {
		if ok(r) {
			return rs[i:]
		}
	}
	return nil
}

// chatThrough sends one chat request with maxTokens through a serving socket with key, and returns the status.
func chatThrough(t *testing.T, sock, key string, maxTokens int) int {
	t.Helper()
	c := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}}}
	body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hello"}],"max_tokens":%d}`, hServed, maxTokens)
	req, _ := http.NewRequest(http.MethodPost, "http://instance/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("a chat request through %s: %v", sock, err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

// chatMaxTokens returns the max_tokens of every chat request an engine log recorded.
func chatMaxTokens(t *testing.T, log string) []int {
	t.Helper()
	var out []int
	for _, line := range readLines(t, log) {
		var ev enginedouble.LogEvent
		if json.Unmarshal([]byte(line), &ev) == nil && ev.Event == "request" && ev.Path == "/v1/chat/completions" {
			out = append(out, ev.MaxTokens)
		}
	}
	return out
}

// Two listed Instances, on disjoint devices with their own checkpoint, Hub token and chat template, run, verify
// and serve each in its own namespace: <runDir>/<UID>/run bound at the container's run directory (sockets, chat
// template), <runDir>/<UID>/home as HOME (a sibling of every read-write bind), <runDir>/<UID>/serve.sock served by
// the Instance's own forwarder and tunnel, and its engine logs in <logDir>/<UID>/. One Instance's key and Hub
// token reach neither the other's environment, argv nor logs. Wrong implementations this fails: one namespace for
// both (a shared home, socket, log or template), the flat layout in list mode, a key or token crossing over, one
// forwarder for both, and a tunnel told only one Instance.
func TestListModeRunsEachInstanceInItsOwnNamespace(t *testing.T) {
	rec := &listRecorder{}
	var authMu sync.Mutex
	auth := map[string][]string{} // Hub request path prefix -> Authorization headers
	h := newHarness(t, harnessOptions{tunnel: rec, hub: listHub(), hubIntercept: func(_ http.ResponseWriter, r *http.Request) bool {
		authMu.Lock()
		defer authMu.Unlock()
		for _, repo := range []string{lRepoB, lRepoA} {
			if strings.HasPrefix(r.URL.Path, "/"+repo+"/") {
				auth[repo] = append(auth[repo], r.Header.Get("Authorization"))
				break
			}
		}
		return false
	}})
	a, b := entryA("write-home,print-key"), entryB("write-home,print-key")
	h.set(h.listState(a, b))
	r := h.waitReport("both listed Instances verified and serving", 30*time.Second, listVerified(lUIDA, lUIDB))

	if r.Instance != nil {
		t.Errorf("a list-mode report carries the single Instance %+v", r.Instance)
	}
	if got := listUIDs(r); !slices.Equal(got, []string{lUIDA, lUIDB}) {
		t.Errorf("the report lists %v, want the desired order %v", got, []string{lUIDA, lUIDB})
	}
	keys := map[string]string{lUIDA: listInst(r, lUIDA).Key, lUIDB: listInst(r, lUIDB).Key}
	if keys[lUIDA] == "" || keys[lUIDB] == "" || keys[lUIDA] == keys[lUIDB] {
		t.Fatalf("the Instances' keys %q and %q: want two, apart", keys[lUIDA], keys[lUIDB])
	}
	execs := h.execs()
	if len(execs) != 2 {
		t.Fatalf("%d execs, want one per Instance", len(execs))
	}
	ckpts := map[string]string{}
	for _, e := range []listEntry{a, b} {
		other := lUIDB
		if e.uid == lUIDB {
			other = lUIDA
		}
		dir := filepath.Join(h.runDir, e.uid)
		run, home := filepath.Join(dir, "run"), filepath.Join(dir, "home")
		in := listInst(r, e.uid)
		if in.ServingEndpoint != "unix:"+filepath.Join(dir, "serve.sock") {
			t.Errorf("%s serves at %q, want its own socket in %s", e.uid, in.ServingEndpoint, dir)
		}
		if w := listWorker0(in); w.EngineSocket != filepath.Join(run, "worker-0.sock") {
			t.Errorf("%s's worker-0 listens on %q, want in %s", e.uid, w.EngineSocket, run)
		}
		if in.Staging == nil || in.Staging.Phase != agentapi.StagingDone {
			t.Errorf("%s's staging %+v, want done", e.uid, in.Staging)
		}
		ex := execOf(t, execs, run)
		if got, want := argAfter(ex.Argv, "--home"), home+":/hpcburst/home"; got != want {
			t.Errorf("%s's exec has --home %q, want %q", e.uid, got, want)
		}
		// The home the exec was given, wherever it is, is under no read-write bind's source (#828).
		gotHome, ok := strings.CutSuffix(argAfter(ex.Argv, "--home"), ":/hpcburst/home")
		if !ok || gotHome == "" {
			t.Errorf("%s's exec gives the engine no home of its own: %q", e.uid, ex.Argv)
		}
		for _, bd := range execBinds(ex) {
			if bd.opts != "ro" && isWithin(gotHome, bd.src) {
				t.Errorf("%s's home %s is inside the read-write bind %+v (#828)", e.uid, gotHome, bd)
			}
			if bd.dst == agentapi.ContainerModelDir {
				ckpts[e.uid] = bd.src
			}
		}
		if !slices.Contains(ex.Env, "CUDA_VISIBLE_DEVICES="+e.devices) {
			t.Errorf("%s's engine does not see its own devices %q: %q", e.uid, e.devices, ex.Env)
		}
		// The key: its own hash in its own environment (the control), never the other's; no Hub token at all.
		if !slices.Contains(ex.Env, "VLLM_API_KEY="+hexSHA(keys[e.uid])) {
			t.Errorf("%s's engine does not get its own key", e.uid)
		}
		all := strings.Join(append(slices.Clone(ex.Argv), ex.Env...), "\n")
		for _, secret := range []string{keys[other], hexSHA(keys[other]), lTokenA, lTokenB, hexSHA(lTokenA), hexSHA(lTokenB)} {
			if strings.Contains(all, secret) {
				t.Errorf("%s's exec carries another Instance's key or a Hub token", e.uid)
			}
		}
		// Its log: its own key printed by its engine (the control), never the other's, nor a Hub token.
		logb, err := os.ReadFile(filepath.Join(h.root, e.uid, "engine-worker-0.log"))
		if err != nil {
			t.Fatalf("%s's engine log: %v", e.uid, err)
		}
		if !strings.Contains(string(logb), keys[e.uid]) {
			t.Errorf("%s's engine log lacks the key its engine printed: the log is not its engine's", e.uid)
		}
		for _, secret := range []string{keys[other], lTokenA, lTokenB} {
			if strings.Contains(string(logb), secret) {
				t.Errorf("%s's engine log carries another Instance's key or a Hub token", e.uid)
			}
		}
		if _, err := os.Stat(filepath.Join(home, ".hb-double-ignores-variables")); err != nil {
			t.Errorf("%s's engine did not write under its own home: %v", e.uid, err)
		}
		if b, err := os.ReadFile(filepath.Join(run, strings.TrimPrefix(agentapi.ContainerChatTemplate, agentapi.ContainerRunDir+"/"))); err != nil || string(b) != e.template {
			t.Errorf("%s's chat template is %q (%v), want %q", e.uid, b, err, e.template)
		}
	}
	if ckpts[lUIDA] == "" || ckpts[lUIDA] == ckpts[lUIDB] || !strings.Contains(ckpts[lUIDB], "model-b") || strings.Contains(ckpts[lUIDA], "model-b") {
		t.Errorf("the Instances' checkpoints are bound from %q and %q, want each its own", ckpts[lUIDA], ckpts[lUIDB])
	}
	// The flat layout is untouched.
	for _, p := range []string{filepath.Join(h.homeDir, ".hb-double-ignores-variables"), filepath.Join(h.root, "engine-worker-0.log"), filepath.Join(h.runDir, "worker-0.sock")} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s exists: a listed Instance used the flat layout", p)
		}
	}
	// Each Instance's staging fetched its own checkpoint with its own token.
	authMu.Lock()
	for repo, tok := range map[string]string{lRepoA: lTokenA, lRepoB: lTokenB} {
		if len(auth[repo]) == 0 {
			t.Errorf("no Hub request for %s", repo)
		}
		for _, got := range auth[repo] {
			if got != "Bearer "+tok {
				t.Errorf("a Hub request for %s carried %q, want its own Instance's token", repo, got)
			}
		}
	}
	authMu.Unlock()
	// Each serves on its own socket to its own engine, with its own key only.
	for _, c := range []struct {
		uid  string
		max  int
		miss int
	}{{lUIDA, 37, 41}, {lUIDB, 41, 37}} {
		sock := filepath.Join(h.runDir, c.uid, "serve.sock")
		if s := chatThrough(t, sock, keys[c.uid], c.max); s != http.StatusOK {
			t.Errorf("a request through %s's socket: %d, want 200", c.uid, s)
		}
		other := lUIDB
		if c.uid == lUIDB {
			other = lUIDA
		}
		if s := chatThrough(t, sock, keys[other], c.max); s == http.StatusOK {
			t.Errorf("%s's engine served a request with the other Instance's key", c.uid)
		}
	}
	for _, c := range []struct {
		uid       string
		got, miss int
	}{{lUIDA, 37, 41}, {lUIDB, 41, 37}} {
		eventually(t, 10*time.Second, c.uid+"'s engine to record its request", func() bool {
			return slices.Contains(chatMaxTokens(t, h.engLogOf(c.uid)), c.got)
		})
		if slices.Contains(chatMaxTokens(t, h.engLogOf(c.uid)), c.miss) {
			t.Errorf("%s's engine got the request sent through the other Instance's socket", c.uid)
		}
	}
	// The tunnel serves both, each from its own socket and directory, and the single form is never named.
	serve, listed, _ := rec.last()
	want := []agent.TunnelInstance{
		{UID: lUIDA, Socket: filepath.Join(h.runDir, lUIDA, "serve.sock"), Dir: filepath.Join(h.runDir, lUIDA)},
		{UID: lUIDB, Socket: filepath.Join(h.runDir, lUIDB, "serve.sock"), Dir: filepath.Join(h.runDir, lUIDB)},
	}
	if !slices.Equal(listed, want) {
		t.Errorf("the tunnel was last told %+v, want %+v", listed, want)
	}
	if len(serve) != 0 {
		t.Errorf("the tunnel's single form was told %q in list mode", serve)
	}
}

// listRouterState is listState with a router in front of each Instance's worker, whose generation the controller
// has verified, so each router may route to it.
func (h *harness) listRouterState(es ...listEntry) agentapi.DesiredState {
	d := h.listState(es...)
	for i := range d.Instances {
		d.Instances[i].Router = &agentapi.DesiredRouter{Kind: agentapi.RouterEnvoy}
		verified := d.Instances[i].Workers[0].Generation
		d.Instances[i].Workers[0].VerifiedGeneration = &verified
	}
	return d
}

// Each listed Instance's router runs from its own files in its own run directory, health-checks its own worker on
// its own readiness endpoint and carries its own Instance's serving path: requests sent through one Instance's
// socket reach only that Instance's Envoy. A's worker is verified and B's is not, both named worker-0: A's router
// holds its worker healthy while B's fails its active check, which one readiness endpoint for both (B, converged
// after A, overwriting worker-0's answer) would not give. Fails one router directory, one readiness endpoint or one
// forwarder for both.
func TestListModeRoutersAreApart(t *testing.T) {
	h := newHarness(t, harnessOptions{envoy: testenv.EnvoyBinary(t), hub: listHub()})
	d := h.listRouterState(entryA(""), entryB(""))
	d.Instances[1].Workers[0].VerifiedGeneration = nil
	h.set(d)
	worker0Held := func(in *agentapi.InstanceReport) (read, healthy, failing bool) {
		w := listWorker0(in)
		if w == nil || w.Phase != agentapi.PartRunning || in.Router == nil || in.Router.Phase != agentapi.PartRunning ||
			in.Router.ClustersReadAt == nil || w.StartTime == nil || !in.Router.ClustersReadAt.After(*w.StartTime) {
			return false, false, false
		}
		for _, rw := range in.Router.Workers {
			if rw.Name == agentapi.WorkerName(0) {
				return true, rw.Healthy, rw.FailedActiveCheck
			}
		}
		return false, false, false
	}
	holds := func(r agentapi.Report) bool {
		readA, healthyA, _ := worker0Held(listInst(r, lUIDA))
		readB, _, failingB := worker0Held(listInst(r, lUIDB))
		return readA && healthyA && readB && failingB
	}
	r := h.waitReport("A's router holding its verified worker healthy and B's failing its unverified one", time.Minute, holds)
	for _, u := range []string{lUIDA, lUIDB} {
		run := filepath.Join(h.runDir, u, "run")
		in := listInst(r, u)
		if in.Router.Socket != filepath.Join(run, "router.sock") {
			t.Errorf("%s's router listens on %q, want in %s", u, in.Router.Socket, run)
		}
		for _, f := range []string{"envoy.json", "envoy-admin.sock", "router.sock"} {
			if _, err := os.Stat(filepath.Join(run, f)); err != nil {
				t.Errorf("%s's router file %s: %v", u, f, err)
			}
		}
		if in.ServingEndpoint != "unix:"+filepath.Join(h.runDir, u, "serve.sock") {
			t.Errorf("%s serves at %q", u, in.ServingEndpoint)
		}
	}
	if _, err := os.Stat(filepath.Join(h.runDir, "envoy.json")); err == nil {
		t.Error("a router ran from the flat run directory")
	}
	// Requests through A's socket reach A's Envoy, and B's Envoy only gets its own probes.
	const sent = 30
	beforeA, beforeB := envoyRequests(t, filepath.Join(h.runDir, lUIDA, "run")), envoyRequests(t, filepath.Join(h.runDir, lUIDB, "run"))
	c := unixClient(filepath.Join(h.runDir, lUIDA, "serve.sock"))
	defer c.Transport.(*http.Transport).CloseIdleConnections()
	for i := 0; i < sent; i++ {
		resp, err := c.Get("http://instance/health")
		if err != nil {
			t.Fatalf("GET /health through A's socket: %v", err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /health through A's socket: %d", resp.StatusCode)
		}
	}
	afterA, afterB := envoyRequests(t, filepath.Join(h.runDir, lUIDA, "run")), envoyRequests(t, filepath.Join(h.runDir, lUIDB, "run"))
	if afterA < beforeA+sent {
		t.Errorf("A's Envoy sent %d then %d requests for %d sent through A's socket", beforeA, afterA, sent)
	}
	if afterB-beforeB >= sent {
		t.Errorf("B's Envoy sent %d more requests while %d went through A's socket", afterB-beforeB, sent)
	}
}

// A restart of one listed Instance's worker (its generation raised) replaces that worker's process only: the other
// Instance's worker keeps its process, is never seen out of running, and is never started again. Fails a restart
// that restarts every Instance, or converges the list as one Instance.
func TestListModeRestartsOneInstanceAlone(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub()})
	a, b := entryA(""), entryB("")
	h.set(h.listState(a, b))
	r := h.waitReport("both listed Instances running", 30*time.Second, listRunning(lUIDA, lUIDB))
	wa, wb := *listWorker0(listInst(r, lUIDA)), *listWorker0(listInst(r, lUIDB))
	a.workerGen = 1
	h.set(h.listState(a, b))
	h.waitReport("A's worker restarted at generation 1", 30*time.Second, func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return w != nil && w.Phase == agentapi.PartRunning && w.Generation == 1 && w.PID != wa.PID
	})
	// From the first report of both running on, B's worker runs its first process in every report.
	for _, r := range reportsFrom(h, listRunning(lUIDA, lUIDB)) {
		if w := listWorker0(listInst(r, lUIDB)); w == nil || w.PID != wb.PID || w.Phase != agentapi.PartRunning {
			t.Fatalf("B's worker was touched by A's restart: %+v, was %+v", w, wb)
		}
	}
	execs := h.execs()
	execOf(t, execs, filepath.Join(h.runDir, lUIDB, "run"))
	if n := len(execs); n != 3 {
		t.Errorf("%d execs, want A's two and B's one", n)
	}
}

// A UID removed from the list is stopped, and only it: it stays in the reports, after the listed ones, until its
// processes are gone, and is then dropped; its forwarder closes and the tunnel stops serving it. The one that stays
// keeps its process. A's engine ignores TERM, so its stop takes the stop grace and the report shows it stopping.
// Fails a removal that stops every Instance, drops one before its processes are gone, or leaves it served.
func TestListModeStopsARemovedInstanceAndReportsItUntilGone(t *testing.T) {
	rec := &listRecorder{}
	h := newHarness(t, harnessOptions{tunnel: rec, hub: listHub()})
	a, b := entryA("ignore-term"), entryB("")
	d := h.listState(a, b)
	d.Settings.StopGrace = agentapi.Duration(2 * time.Second)
	h.set(d)
	r := h.waitReport("both listed Instances running", 30*time.Second, listRunning(lUIDA, lUIDB))
	wb := *listWorker0(listInst(r, lUIDB))
	d = h.listState(b)
	d.Settings.StopGrace = agentapi.Duration(2 * time.Second)
	h.set(d)
	h.waitReport("A stopping, listed after B", 10*time.Second, func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return slices.Equal(listUIDs(r), []string{lUIDB, lUIDA}) && w != nil && w.Phase == agentapi.PartStopping
	})
	h.waitReport("A dropped once gone", 20*time.Second, func(r agentapi.Report) bool {
		return slices.Equal(listUIDs(r), []string{lUIDB})
	})
	for _, r := range reportsFrom(h, listRunning(lUIDA, lUIDB)) {
		if w := listWorker0(listInst(r, lUIDB)); w == nil || w.PID != wb.PID || w.Phase != agentapi.PartRunning {
			t.Fatalf("B's worker was touched by A's removal: %+v", w)
		}
	}
	if _, err := os.Stat(filepath.Join(h.runDir, lUIDA, "serve.sock")); err == nil {
		t.Error("A's serving socket is still there after A was dropped")
	}
	_, listed, _ := rec.last()
	if want := []agent.TunnelInstance{{UID: lUIDB, Socket: filepath.Join(h.runDir, lUIDB, "serve.sock"), Dir: filepath.Join(h.runDir, lUIDB)}}; !slices.Equal(listed, want) {
		t.Errorf("the tunnel was last told %+v, want B alone", listed)
	}
	// Listed again, A runs again in the namespace this agent made for it, with a new process.
	d = h.listState(b, a)
	d.Settings.StopGrace = agentapi.Duration(2 * time.Second)
	h.set(d)
	r = h.waitReport("A running again", 20*time.Second, listRunning(lUIDA, lUIDB))
	if w := listWorker0(listInst(r, lUIDA)); w.EngineSocket != filepath.Join(h.runDir, lUIDA, "run", "worker-0.sock") {
		t.Errorf("A listed again listens on %q", w.EngineSocket)
	}
	if n := len(h.execs()); n != 3 {
		t.Errorf("%d execs, want A's two and B's one", n)
	}
}

// Idle applies to every listed Instance: each worker stops, each stays reported in its order, and the tunnel
// serves none. Fails an idle that stops the first Instance only.
func TestListModeIdleStopsEveryInstance(t *testing.T) {
	rec := &listRecorder{}
	h := newHarness(t, harnessOptions{tunnel: rec, hub: listHub()})
	h.set(h.listState(entryA(""), entryB("")))
	h.waitReport("both listed Instances running", 30*time.Second, listRunning(lUIDA, lUIDB))
	h.set(agentapi.DesiredState{Action: agentapi.ActionIdle})
	h.waitReport("both stopped, both still reported", 20*time.Second, func(r agentapi.Report) bool {
		for _, u := range []string{lUIDA, lUIDB} {
			if w := listWorker0(listInst(r, u)); w == nil || w.Phase != agentapi.PartStopped {
				return false
			}
		}
		return slices.Equal(listUIDs(r), []string{lUIDA, lUIDB})
	})
	if _, listed, n := rec.last(); n < 2 || len(listed) != 0 {
		t.Errorf("after idle the tunnel was last told %+v (%d calls), want none served", listed, n)
	}
}

// Stop applies to every listed Instance, and the agent's last report waits for all of them: B's engine, the second
// listed, ignores TERM, so it stops only at the grace's KILL, after A, and the last report still shows both stopped.
// Fails a stop whose end waits for the first Instance only, or for the single form's.
func TestListModeStopEndsTheAgentOnceEveryInstanceStopped(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub()})
	h.set(h.listState(entryA(""), entryB("ignore-term")))
	h.waitReport("both listed Instances running", 30*time.Second, listRunning(lUIDA, lUIDB))
	h.set(agentapi.DesiredState{Action: agentapi.ActionStop, Settings: agentapi.AgentSettings{StopGrace: agentapi.Duration(1500 * time.Millisecond)}})
	select {
	case err := <-h.done:
		if err != nil {
			t.Fatalf("Run returned %v after a stop", err)
		}
		h.done <- nil // for the cleanup's wait
	case <-time.After(30 * time.Second):
		t.Fatal("the agent did not exit after a stop")
	}
	r := mustLast(t, h)
	if got := listUIDs(r); !slices.Equal(got, []string{lUIDA, lUIDB}) {
		t.Fatalf("the last report lists %v", got)
	}
	for _, u := range []string{lUIDA, lUIDB} {
		if w := listWorker0(listInst(r, u)); w == nil || w.Phase != agentapi.PartStopped {
			t.Errorf("the last report's %s worker: %+v, want stopped", u, w)
		}
	}
}

// The reports list the Instances in the desired order, report after report, and follow a new order: never in an
// order a map's iteration gives. Fails a report built from a map, or one in the order the Instances were created.
func TestListModeReportsFollowTheDesiredOrder(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub()})
	a, b := entryA(""), entryB("")
	h.set(h.listState(b, a))
	h.waitReport("both listed Instances running", 30*time.Second, listRunning(lUIDA, lUIDB))
	both := func(rs []agentapi.Report) []agentapi.Report {
		var out []agentapi.Report
		for _, r := range rs {
			if len(r.Instances) == 2 {
				out = append(out, r)
			}
		}
		return out
	}
	// At least 5 reports of both, at the report interval, to tell an order from a map's.
	eventually(t, 20*time.Second, "5 reports of both Instances", func() bool { return len(both(h.backend.Reports(hAllocUID))) >= 5 })
	for _, r := range both(h.backend.Reports(hAllocUID)) {
		if got := listUIDs(r); !slices.Equal(got, []string{lUIDB, lUIDA}) {
			t.Fatalf("a report lists %v, want the desired order B, A", got)
		}
	}
	h.set(h.listState(a, b))
	h.waitReport("the new order", 10*time.Second, func(r agentapi.Report) bool {
		return slices.Equal(listUIDs(r), []string{lUIDA, lUIDB})
	})
	since := len(h.backend.Reports(hAllocUID))
	eventually(t, 20*time.Second, "5 reports after the new order", func() bool { return len(h.backend.Reports(hAllocUID))-since >= 5 })
	later := h.backend.Reports(hAllocUID)[since:]
	for _, r := range later {
		if got := listUIDs(r); !slices.Equal(got, []string{lUIDA, lUIDB}) {
			t.Fatalf("a report after the new order lists %v, want A, B", got)
		}
	}
}

// Single mode keeps today's behaviour and flat layout: a desired state with another UID replaces the Instance only
// once the old one's processes are gone (the old engine ignores TERM, so that takes the stop grace), the reports show
// the old one until then, and the new one runs flat in the run directory with the agent's own serving socket, home
// and log, and no namespace of its own. Fails a replacement that starts the new Instance beside the old one, and a
// single-mode Instance given the list mode's layout.
func TestSingleModeReplacesTheInstanceOnANewUIDOnceTheOldIsGone(t *testing.T) {
	const newUID = "cccccccc-dddd-4eee-8fff-000000000001"
	rec := &listRecorder{}
	h := newHarness(t, harnessOptions{tunnel: rec})
	d := h.runState("ignore-term", 1, 0, nil)
	d.Settings.StopGrace = agentapi.Duration(1500 * time.Millisecond)
	h.set(d)
	r := h.waitReport("the first Instance running", 20*time.Second, running)
	oldPID := worker0(r).PID
	d = h.runState("", 1, 0, nil)
	d.Instance.UID = newUID
	d.Settings.StopGrace = agentapi.Duration(1500 * time.Millisecond)
	h.set(d)
	h.waitReport("the old Instance stopping, still reported", 10*time.Second, func(r agentapi.Report) bool {
		w := worker0(r)
		return r.Instance != nil && r.Instance.UID == hInstUID && w != nil && w.Phase == agentapi.PartStopping
	})
	r = h.waitReport("the new Instance reported", 20*time.Second, func(r agentapi.Report) bool {
		return r.Instance != nil && r.Instance.UID == newUID
	})
	if err := syscall.Kill(oldPID, 0); err != syscall.ESRCH {
		t.Errorf("the new Instance is reported while the old engine %d may still run (kill 0: %v)", oldPID, err)
	}
	r = h.waitReport("the new Instance running", 20*time.Second, running)
	if r.Instance.UID != newUID || len(r.Instances) != 0 {
		t.Fatalf("the report: Instance %+v, Instances %v", r.Instance, listUIDs(r))
	}
	if w := worker0(r); w.EngineSocket != filepath.Join(h.runDir, "worker-0.sock") {
		t.Errorf("the new worker listens on %q, want the flat layout's", w.EngineSocket)
	}
	if r.Instance.ServingEndpoint != "unix:"+filepath.Join(h.runDir, "serve.sock") {
		t.Errorf("the new Instance serves at %q, want the agent's own socket", r.Instance.ServingEndpoint)
	}
	execs := h.execs()
	if len(execs) != 2 {
		t.Fatalf("%d execs, want 2", len(execs))
	}
	for _, ex := range execs {
		if got := argAfter(ex.Argv, "--home"); got != h.homeDir+":/hpcburst/home" {
			t.Errorf("an exec has --home %q, want the flat %s", got, h.homeDir)
		}
		execOf(t, []appInvocation{ex}, h.runDir)
	}
	for _, uid := range []string{hInstUID, newUID} {
		if _, err := os.Stat(filepath.Join(h.runDir, uid)); err == nil {
			t.Errorf("a namespace %s was made in single mode", uid)
		}
	}
	if _, err := os.Stat(filepath.Join(h.root, "engine-worker-0.log")); err != nil {
		t.Errorf("the flat engine log: %v", err)
	}
	serve, _, n := rec.last()
	if !slices.Equal(serve, []string{hInstUID, "", newUID}) || n != 0 {
		t.Errorf("the tunnel was told %q and %d lists, want %q and none", serve, n, []string{hInstUID, "", newUID})
	}
}

// runDirOf makes a run directory of exactly n bytes under /tmp, apart from the harness's root, whose length the
// test cannot choose.
func runDirOf(t *testing.T, n int) string {
	t.Helper()
	base, err := os.MkdirTemp("/tmp", "hbl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	pad := n - len(base) - 1
	if pad < 1 {
		t.Fatalf("the temporary directory %q leaves no room for a %d-byte run directory", base, n)
	}
	dir := filepath.Join(base, strings.Repeat("r", pad))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

// A listed Instance whose longest socket path is over 107 bytes (sockaddr_un's 108 less its NUL) is refused at its
// start, logged and reported with its staging failed, the report naming no path; at exactly 107 it runs. With a
// 36-byte UID the longest path, <runDir>/<UID>/run/envoy-admin.sock, is the run directory's length plus 58: 107
// with a 49-byte run directory, 108 with a 50-byte one. Fails a check that is off by one either way, or one of the
// flat layout's paths only (which fit both run directories).
func TestListModeRefusesAnInstanceWhoseSocketPathDoesNotFit(t *testing.T) {
	for _, tc := range []struct {
		runDir int
		fits   bool
	}{{49, true}, {50, false}} {
		t.Run(fmt.Sprintf("run directory of %d bytes", tc.runDir), func(t *testing.T) {
			runDir := runDirOf(t, tc.runDir)
			if n := len(runDir + "/" + lUIDA + "/run/envoy-admin.sock"); n != tc.runDir+58 {
				t.Fatalf("the fixture's longest path is %d bytes, want %d", n, tc.runDir+58)
			}
			h := newHarness(t, harnessOptions{runDir: runDir})
			h.set(h.listState(entryA("")))
			if tc.fits {
				r := h.waitReport("the Instance running", 30*time.Second, listRunning(lUIDA))
				if w := listWorker0(listInst(r, lUIDA)); w.EngineSocket != filepath.Join(runDir, lUIDA, "run", "worker-0.sock") {
					t.Errorf("its worker listens on %q", w.EngineSocket)
				}
				return
			}
			r := h.waitReport("the Instance refused", 30*time.Second, func(r agentapi.Report) bool {
				in := listInst(r, lUIDA)
				return in != nil && in.Staging != nil && in.Staging.Phase == agentapi.StagingFailed
			})
			in := listInst(r, lUIDA)
			if !strings.Contains(in.Staging.Message, "Unix socket") || strings.Contains(in.Staging.Message, runDir) {
				t.Errorf("the refusal's report %q: want the socket path's reason, naming no path", in.Staging.Message)
			}
			time.Sleep(500 * time.Millisecond) // several converge passes
			if len(listInst(mustLast(t, h), lUIDA).Workers) != 0 || len(h.execs()) != 0 {
				t.Errorf("the refused Instance was launched: %d execs", len(h.execs()))
			}
			if !strings.Contains(h.logs.String(), "Instance refused") {
				t.Error("the refusal is not in the agent's log")
			}
		})
	}
}

// A listed Instance whose namespace cannot be made fresh is refused alone: it is reported with its staging failed,
// the report naming no path, while the other runs. Its path taken by a file is one case; the others are what an
// engine of the single mode, whose run directory is the flat one bound read-write, could leave there for a later
// listed Instance (#828): a symlink to another directory, or a directory of its own whose run directory is a
// symlink. Nothing is made in, or bound from, what the symlinks point at. Fails a namespace made with MkdirAll (which
// takes over an existing directory or a symlink to one), and a refusal that stops the whole list or reports a path.
func TestListModeRefusesOnlyTheInstanceWhoseNamespaceCannotBeMade(t *testing.T) {
	for _, tc := range []struct {
		name  string
		plant func(t *testing.T, at, elsewhere string)
	}{
		{"a file at its path", func(t *testing.T, at, _ string) {
			if err := os.WriteFile(at, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"a symlink to another directory", func(t *testing.T, at, elsewhere string) {
			if err := os.Symlink(elsewhere, at); err != nil {
				t.Fatal(err)
			}
		}},
		{"a directory whose run directory is a symlink", func(t *testing.T, at, elsewhere string) {
			if err := os.Mkdir(at, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(elsewhere, filepath.Join(at, "run")); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{hub: listHub()})
			elsewhere := filepath.Join(h.root, "elsewhere")
			if err := os.Mkdir(elsewhere, 0o700); err != nil {
				t.Fatal(err)
			}
			tc.plant(t, filepath.Join(h.runDir, lUIDA), elsewhere)
			h.set(h.listState(entryA(""), entryB("")))
			r := h.waitReport("B running", 30*time.Second, listRunning(lUIDB))
			in := listInst(r, lUIDA)
			if in == nil || in.Staging == nil || in.Staging.Phase != agentapi.StagingFailed || !strings.HasPrefix(in.Staging.Message, "refused: ") {
				t.Fatalf("A's report %+v, want refused", in)
			}
			if strings.Contains(in.Staging.Message, h.root) {
				t.Errorf("A's refusal names a path: %q", in.Staging.Message)
			}
			if got := listUIDs(r); !slices.Equal(got, []string{lUIDA, lUIDB}) {
				t.Errorf("the report lists %v, want both in the desired order", got)
			}
			execOf(t, h.execs(), filepath.Join(h.runDir, lUIDB, "run"))
			if len(h.execs()) != 1 {
				t.Errorf("%d execs, want B's alone", len(h.execs()))
			}
			if entries, err := os.ReadDir(elsewhere); err != nil || len(entries) != 0 {
				t.Errorf("the agent made %v (%v) in the directory a symlink points at", entries, err)
			}
		})
	}
}
