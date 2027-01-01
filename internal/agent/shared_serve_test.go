package agent_test

// HBEP-259's CI row (Test plan, "CI: with the engine double, two Instances in one Allocation, each verified and serving;
// one killed and restarted while the other serves on"), at the agent: the shape of examples/modeldeployment-sano-shared-
// nanbeige-inkling.yaml, two listed Instances on one device at 24 GiB and 48 GiB of a registered 81,920 MiB, each engine
// the engine double. The restart is the controller's worker rung as the agent sees it, a raised worker generation with a
// settings-only verification (pkg/agentapi, VerifyRequest: no files after a worker restart); the controller's half of
// the ladder is internal/lifecycle's. Every wait is on a report, never on a timer, and every expected cap is written out.

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// togglableProbe fails the health probe of one Instance's engines, by UID, while hold is set: a restarted engine then
// stays starting until the test clears it.
type togglableProbe struct {
	uid  string
	hold atomic.Bool
}

func (p *togglableProbe) wrap(socket string, e agent.Engine) agent.Engine {
	if strings.Contains(socket, "/"+p.uid+"/") {
		return toggledProbe{Engine: e, p: p}
	}
	return e
}

type toggledProbe struct {
	agent.Engine
	p *togglableProbe
}

func (e toggledProbe) Probe(ctx context.Context) error {
	if e.p.hold.Load() {
		return fmt.Errorf("the test holds %s's health probe", e.p.uid)
	}
	return e.Engine.Probe(ctx)
}

// chatStatus sends one chat with maxTokens through a serving socket with key, and returns the status, or the error of a
// request that got no answer. Unlike chatThrough it never fails the test, so a caller can expect a socket that doesn't
// serve, and name the Instance whose request failed.
func chatStatus(sock, key string, maxTokens int) (int, error) {
	c := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}}}
	body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hello"}],"max_tokens":%d}`, hServed, maxTokens)
	req, err := http.NewRequest(http.MethodPost, "http://instance/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, nil
}

// execsBinding returns every exec whose run directory bind has source run, in order.
func execsBinding(execs []appInvocation, run string) []appInvocation {
	var out []appInvocation
	for _, ex := range execs {
		for _, b := range execBinds(ex) {
			if b.dst == agentapi.ContainerRunDir && b.src == run {
				out = append(out, ex)
			}
		}
	}
	return out
}

// Two Instances share one device, each verified and serving through its own socket; A's engine is killed, and while it
// is down, and again while its restart starts, B serves; A's worker, restarted at generation 1, runs again with its cap,
// verifies its settings again and serves. From the first report of both running to the end, B's worker keeps its first
// process and is never seen out of running, and B's engine is started once. Wrong implementations this fails: a kill or
// a restart that takes the co-tenant's engine or its forwarder down with it (a device-wide stop or restart), a restart
// started without its cap or beside the wrong device, and a restart that never comes back.
func TestTwoSharedInstancesServeAndOneKilledRestartsWhileTheOtherServes(t *testing.T) {
	probe := &togglableProbe{uid: lUIDA}
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}},
		engineWrapAt: probe.wrap})
	a := shEntry{entryA(""), shDev(0), 24 * shGiB, shDigestA}
	b := shEntry{entryB(""), shDev(0), 48 * shGiB, shDigestB}
	h.set(h.sharedState(a, b))
	r := h.waitReport("both Instances verified and serving", 30*time.Second, listVerified(lUIDA, lUIDB))
	wa, wb := *listWorker0(listInst(r, lUIDA)), *listWorker0(listInst(r, lUIDB))
	keyA, keyB := listInst(r, lUIDA).Key, listInst(r, lUIDB).Key
	sockA, sockB := filepath.Join(h.runDir, lUIDA, "serve.sock"), filepath.Join(h.runDir, lUIDB, "serve.sock")
	runA, runB := filepath.Join(h.runDir, lUIDA, "run"), filepath.Join(h.runDir, lUIDB, "run")
	if keyA == "" || keyB == "" || keyA == keyB {
		t.Fatalf("the Instances' keys %q and %q: want two, apart", keyA, keyB)
	}
	// Each engine on device 0 alone, capped at its share of 81,920 MiB: 24 GiB is 0.3, 48 GiB is 0.6.
	caps := map[string]string{lUIDA: "--gpu-memory-utilization=0.3", lUIDB: "--gpu-memory-utilization=0.6"}
	checkExec := func(uid string, ex appInvocation, what string) {
		t.Helper()
		if got := cudaDevices(ex); !slices.Equal(got, []string{"0"}) {
			t.Errorf("%s: %s's engine sees the devices %v, want 0 alone", what, uid, got)
		}
		if got := capArgs(ex); len(got) != 1 || ex.Argv[len(ex.Argv)-1] != caps[uid] {
			t.Errorf("%s: %s's engine has the caps %v and ends with %q, want %s last", what, uid, got, ex.Argv[len(ex.Argv)-1], caps[uid])
		}
	}
	eventually(t, 30*time.Second, "both execs recorded", func() bool { return len(h.execs()) == 2 })
	for _, c := range []struct{ uid, run string }{{lUIDA, runA}, {lUIDB, runB}} {
		if ex := execsBinding(h.execs(), c.run); len(ex) != 1 {
			t.Fatalf("%d execs of %s before the kill, want 1", len(ex), c.uid)
		} else {
			checkExec(c.uid, ex[0], "the first start")
		}
	}
	// Each serves through its own socket (the control for every later request).
	for _, c := range []struct {
		uid, sock, key string
		max            int
	}{{lUIDA, sockA, keyA, 31}, {lUIDB, sockB, keyB, 32}} {
		if s, err := chatStatus(c.sock, c.key, c.max); err != nil || s != http.StatusOK {
			t.Fatalf("before the kill, a request through %s's socket: %d, %v; want 200", c.uid, s, err)
		}
	}

	// A's engine killed, its whole process group, as a crash takes it.
	if err := syscall.Kill(-wa.PID, syscall.SIGKILL); err != nil {
		t.Fatalf("killing A's engine group %d: %v", wa.PID, err)
	}
	aExited := func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return w != nil && w.Phase == agentapi.PartExited && w.Generation == 0
	}
	r = h.waitReport("A's engine exited", 30*time.Second, aExited)
	if w := listWorker0(listInst(r, lUIDB)); w == nil || w.Phase != agentapi.PartRunning || w.PID != wb.PID {
		t.Fatalf("in the report that shows A's engine exited, B's worker is %+v, want running as %d", w, wb.PID)
	}
	probe.hold.Store(true) // A's restarted engine stays starting until the test clears it
	// While A is down: A's socket serves nothing (the control that the window is real), and B's serves.
	if s, err := chatStatus(sockA, keyA, 33); err == nil && s == http.StatusOK {
		t.Fatalf("with A's engine exited, a request through A's socket was answered 200: A was not down")
	}
	if s, err := chatStatus(sockB, keyB, 34); err != nil || s != http.StatusOK {
		t.Fatalf("with A's engine exited, a request through B's socket: %d, %v; want 200", s, err)
	}

	// The controller's worker rung: A's worker generation raised, with a settings-only verification.
	a.workerGen = 1
	restart := h.sharedState(a, b)
	restart.Instances[0].Checks = &agentapi.Checks{VerificationGeneration: 2, Verify: &agentapi.VerifyRequest{}}
	h.set(restart)
	aStarting := func(r agentapi.Report) bool {
		w := listWorker0(listInst(r, lUIDA))
		return w != nil && w.Generation == 1 && w.Phase == agentapi.PartStarting && w.PID > 0 && w.PID != wa.PID
	}
	h.waitReport("A's restarted engine starting", 30*time.Second, aStarting)
	if s, err := chatStatus(sockB, keyB, 35); err != nil || s != http.StatusOK {
		t.Fatalf("while A's restarted engine starts, a request through B's socket: %d, %v; want 200", s, err)
	}
	// The request above was served while A was still starting: its probe is held, so it can't have run yet.
	if last := h.backend.Reports(hAllocUID); len(last) == 0 || !aStarting(last[len(last)-1]) {
		t.Fatalf("A was no longer starting after B's request: the request was not made during A's restart")
	}

	probe.hold.Store(false)
	r = h.waitReport("A's restarted engine running and its settings verified again", 30*time.Second, func(r agentapi.Report) bool {
		in := listInst(r, lUIDA)
		w := listWorker0(in)
		return w != nil && w.Generation == 1 && w.Phase == agentapi.PartRunning && w.PID != wa.PID &&
			in.Checks != nil && in.Checks.VerificationGeneration == 2 && in.Checks.Verify != nil && in.Checks.Verify.Done
	})
	for _, c := range []struct {
		uid, sock, key string
		max            int
	}{{lUIDA, sockA, keyA, 36}, {lUIDB, sockB, keyB, 37}} {
		if s, err := chatStatus(c.sock, c.key, c.max); err != nil || s != http.StatusOK {
			t.Fatalf("after A's restart, a request through %s's socket: %d, %v; want 200", c.uid, s, err)
		}
	}
	// Each request reached its own engine: B's engine got every request sent through B's socket, A's the ones sent
	// while it ran, and neither got the other's.
	for _, c := range []struct {
		uid       string
		got, miss []int
	}{{lUIDA, []int{31, 36}, []int{32, 34, 35, 37}}, {lUIDB, []int{32, 34, 35, 37}, []int{31, 33, 36}}} {
		eventually(t, 10*time.Second, c.uid+"'s engine to record its requests", func() bool {
			seen := chatMaxTokens(t, h.engLogOf(c.uid))
			for _, m := range c.got {
				if !slices.Contains(seen, m) {
					return false
				}
			}
			return true
		})
		for _, m := range c.miss {
			if slices.Contains(chatMaxTokens(t, h.engLogOf(c.uid)), m) {
				t.Errorf("%s's engine got the request of max_tokens %d, which was not its own", c.uid, m)
			}
		}
	}

	// B, from the first report of both running on: its first process, running, in every report.
	for _, rep := range reportsFrom(h, listRunning(lUIDA, lUIDB)) {
		if w := listWorker0(listInst(rep, lUIDB)); w == nil || w.PID != wb.PID || w.Phase != agentapi.PartRunning || w.Generation != 0 {
			t.Fatalf("B's worker was touched by A's kill or restart: %+v, was %+v", w, wb)
		}
	}
	// A's engine was started twice, each time on device 0 with its cap; B's once.
	execs := h.execs()
	exA, exB := execsBinding(execs, runA), execsBinding(execs, runB)
	if len(exA) != 2 || len(exB) != 1 || len(execs) != 3 {
		t.Fatalf("%d execs of A and %d of B, %d in all; want A's two and B's one", len(exA), len(exB), len(execs))
	}
	checkExec(lUIDA, exA[1], "the restart")
}
