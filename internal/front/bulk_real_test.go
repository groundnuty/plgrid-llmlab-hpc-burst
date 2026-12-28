package front

// The bulk path's trap 4 on the real frp v0.71.1 (the plan of #448, part 6; HBEP-6, Test plan): the front
// with the bulk path over the launcher's two frps, a token frpc and a bulk frpc for one Instance,
// each serving an engine double of its own, through the production dial-home listener. The bulk frpc
// is killed through its pidfd after it carried a request, while frps-bulk's CloseProxy to the front's
// bulk plugin is HELD: the front has heard nothing of the loss, so the next non-streamed request can
// only reach the token frpc by falling back. M1 measured CloseProxy about 4 ms after a kill, so
// without the hold this would test the unregister, not the fallback.
//
// The tcpmux-double tests in bulk_test.go are the fast unit layer: routing, counting and the traps'
// rules, with a 404 standing in for a gone proxy. This one is the layer they can't be: that a dead
// bulk frpc's pooled connection, on real frp at the production upstreamIdleTimeout, is gone before
// the next request reuses it, so the request falls back rather than being written into it.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/clock"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/enginetest"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// closeProxyHold serves the front's bulk plugin path for frps-bulk and passes each call to the
// front's bulk plugin, except that, once armed, it holds every CloseProxy until released.
type closeProxyHold struct {
	plugin  http.Handler
	mu      sync.Mutex
	armed   bool
	held    chan string // the proxy name of each CloseProxy held
	release chan struct{}
	passed  chan struct{} // a value once each held call, released, has reached the front's plugin
}

func (h *closeProxyHold) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var call struct {
		Op      string `json:"op"`
		Content struct {
			ProxyName string `json:"proxy_name"`
		} `json:"content"`
	}
	_ = json.Unmarshal(b, &call)
	h.mu.Lock()
	hold := h.armed && call.Op == opCloseProxy
	release := h.release
	h.mu.Unlock()
	if hold {
		h.held <- call.Content.ProxyName
		<-release
	}
	r.Body = io.NopCloser(bytes.NewReader(b))
	h.plugin.ServeHTTP(w, r)
	if hold {
		h.passed <- struct{}{}
	}
}

func (h *closeProxyHold) arm() {
	h.mu.Lock()
	h.armed = true
	h.mu.Unlock()
}

// unixEngine serves an engine double on a Unix socket, which an frpc serves as the Instance.
func unixEngine(t *testing.T, path, key string) *enginetest.Engine {
	t.Helper()
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	return enginetest.Serve(t, ln, enginetest.Options{Key: key})
}

// realBulkFront is the front with the bulk path over the rig's two real frps, one Instance, and its
// token and bulk frpc through the production dial-home listener.
type realBulkFront struct {
	*bulkFront
	rig      *bulkRig
	uid      types.UID
	dir      string
	dialHome string
}

// newRealBulkFront starts it. pluginMux, when not nil, is served on a kernel port and given to the
// rig: the first frps posts to its FrontFrpsPluginPath when token is set, and the second to its
// FrontFrpsBulkPluginPath; the caller mounts the front's plugins on it once built (mount).
func newRealBulkFront(t *testing.T, pluginMux *http.ServeMux, token bool, mount func(f *bulkFront)) *realBulkFront {
	t.Helper()
	var frontToken, frontBulk string
	if pluginMux != nil {
		pln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		psrv := &http.Server{Handler: pluginMux, ReadHeaderTimeout: 10 * time.Second}
		go func() { _ = psrv.Serve(pln) }()
		t.Cleanup(func() { _ = psrv.Close() })
		frontBulk = pln.Addr().String()
		if token {
			frontToken = frontBulk
		}
	}
	rig := newBulkRigFronts(t, frontToken, frontBulk)
	h := newHarnessReal(t, nil)
	key := newKey(t)
	dir := shortDir(t)
	f := &bulkFront{harness: h, engToken: unixEngine(t, filepath.Join(dir, "token.sock"), key), engBulk: unixEngine(t, filepath.Join(dir, "bulk.sock"), key)}
	f.log = slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f.tun = NewTunnel(rig.host.FrpsTCPMuxAddr(), h.cfg.TunnelSetupTimeout.D())
	keys, err := ReadClientKeys(h.cfg.ClientKeysFile)
	if err != nil {
		t.Fatal(err)
	}
	h.router = NewRouter(h.cfg, clock.Real{}, f.tun, h.rec, f.log, h.metrics)
	h.proxy = NewProxy(ProxyOptions{Config: h.cfg, Host: h.host, Clock: clock.Real{}, Router: h.router, Transports: f.tun, Keys: keys, Sink: h.sink, Metrics: h.metrics, Log: f.log})
	source := func() []v1alpha1.Instance { return append([]v1alpha1.Instance(nil), h.snap.Instances...) }
	f.bulk = newBulkPath(h.cfg, rig.host.FrpsBulkTCPMuxAddr(), clock.Real{}, source, f.log)
	h.proxy.bulk = f.bulk
	h.metrics.enableBulk(f.bulk.tun.registeredCount)
	f.prober = NewProber(h.cfg, f.tun, clock.Real{}, source, nil, f.log)
	if mount != nil {
		mount(f)
	}
	cln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := clientServer(h.cfg, h.proxy, h.base)
	go func() { _ = srv.Serve(cln) }()
	t.Cleanup(func() { _ = srv.Close() })
	h.url = "http://" + cln.Addr().String()
	if h.cfg.UpstreamIdleTimeout.D() != DefaultUpstreamIdleTimeout {
		t.Fatalf("upstreamIdleTimeout is %s, not the production %s: the test is about the production pool", h.cfg.UpstreamIdleTimeout.D(), DefaultUpstreamIdleTimeout)
	}
	h.profile("helios-gh200", v1alpha1.PlatformBatch, "", "")
	h.batchProvider("helios-a", "helios-gh200")
	h.servedMD("md-0", "m-0", 1, "helios-a")
	uid := h.instance("md-0", "md-0-0", "helios-a", nil, key, instanceOpts{leaseEnd: time.Now().Add(48 * time.Hour)})
	h.inst(uid).Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionTunnelConnected, Status: metav1.ConditionTrue,
		Reason: v1alpha1.ReasonProxyOnline, LastTransitionTime: metav1.Now()}}
	h.apply()
	f.uids, f.keys = append(f.uids, uid), append(f.keys, "ns/md-0-0")
	return &realBulkFront{bulkFront: f, rig: rig, uid: uid, dir: dir,
		dialHome: serveSplit(t, ModeHostDialed, rig.host, rig.host.FrpsBindAddr(), rig.host.FrpsBulkBindAddr(), true)}
}

// startFrpc starts the token frpc, or the bulk frpc with bulk, for the Instance.
func (r *realBulkFront) startFrpc(bulk bool) (*os.Process, <-chan struct{}) {
	r.t.Helper()
	p, done, _ := r.startFrpcLogged(bulk)
	return p, done
}

// startFrpcLogged is startFrpc that also returns the frpc's log file.
func (r *realBulkFront) startFrpcLogged(bulk bool) (*os.Process, <-chan struct{}, string) {
	r.t.Helper()
	if bulk {
		log, p, done := r.rig.startFrpcProc(string(r.uid), filepath.Join(r.dir, "bulk.sock"), r.dialHome, bulkName, r.rig.bulkCert, true)
		return p, done, log
	}
	log, p, done := r.rig.startFrpcProc(string(r.uid), filepath.Join(r.dir, "token.sock"), r.dialHome, agentapi.DialHomeServerName, r.rig.first, false)
	return p, done, log
}

// register runs probe rounds until both transports count as registered.
func (r *realBulkFront) register(what string) {
	r.t.Helper()
	waitUntilFor(r.t, 60*time.Second, what, func() bool {
		r.prober.Round(context.Background())
		r.bulk.prober.Round(context.Background())
		return r.tun.Registered(r.uid) && r.bulk.tun.Registered(r.uid)
	})
}

// TestRealBulkFrpcKilledFallsBackOnce (trap 4, HBEP-6, Test plan, as amended on #448): after the bulk
// transport carried a request, the bulk frpc is killed through its pidfd with frps-bulk's CloseProxy
// held, so the front still has the bulk transport registered. frps deletes the proxy before it calls
// the plugin, so a new bulk dial fails and the request falls back: served by the SAME Instance's
// token frpc, one fallback, no pause, the bulk transport out of use. But a request written into the
// pooled bulk connection in the milliseconds before frp closes it gets 502 upstream_closed instead,
// never resent: also no pause, the bulk transport out of use, and the next request on the token
// tunnel. Each round checks its branch's invariants, then lets the CloseProxy through, restarts the
// bulk frpc and re-registers it; the test repeats until a round has shown the fallback on the real
// frp, up to fallbackRounds, and fails if none does.
func TestRealBulkFrpcKilledFallsBackOnce(t *testing.T) {
	const fallbackRounds = 5
	hold := &closeProxyHold{held: make(chan string, 8), release: make(chan struct{}), passed: make(chan struct{}, 8)}
	pmux := http.NewServeMux()
	pmux.Handle(agentapi.FrontFrpsBulkPluginPath, hold)
	r := newRealBulkFront(t, pmux, false, func(f *bulkFront) { hold.plugin = f.bulk.plugin(f.log) })
	f, uid := r.bulkFront, r.uid
	t.Cleanup(func() {
		hold.mu.Lock()
		defer hold.mu.Unlock()
		select {
		case <-hold.release:
		default:
			close(hold.release)
		}
	})
	r.startFrpc(false)
	bulkProc, bulkDone := r.startFrpc(true)
	r.register("both transports to register through the real frps")
	sawFallback := false
	for round := 1; round <= fallbackRounds && !sawFallback; round++ {
		b0, fb0, _ := f.bulkCounts()
		if code, by := f.send("/v1/chat/completions", chatPlain); code != http.StatusOK || by != "bulk" {
			t.Fatalf("round %d, before the loss: %d through %q; the round needs a bulk transport that carried a request", round, code, by)
		}
		hold.mu.Lock()
		hold.armed, hold.release = true, make(chan struct{})
		release := hold.release
		hold.mu.Unlock()
		if err := bulkProc.Kill(); err != nil {
			t.Fatalf("round %d: SIGKILL to the bulk frpc through its pidfd: %v", round, err)
		}
		<-bulkDone
		select {
		case name := <-hold.held:
			if name != string(uid) {
				t.Fatalf("round %d: frps-bulk's CloseProxy names %q, want %s", round, name, uid)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("round %d: frps-bulk never posted CloseProxy for the killed bulk frpc", round)
		}
		if !f.bulk.tun.Registered(uid) {
			t.Fatalf("round %d: the bulk transport is unregistered while its CloseProxy is held: this would test the unregister, not the fallback", round)
		}
		tokenBefore := len(f.engToken.Requests())
		resp := f.post("/v1/chat/completions", chatPlain)
		body := readAll(t, resp)
		_, fb, _ := f.bulkCounts()
		switch {
		case resp.StatusCode == http.StatusOK && len(f.engToken.Requests()) == tokenBefore+1 && fb == fb0+1:
			sawFallback = true // the fallback: the same Instance's token frpc served it
		case resp.StatusCode == http.StatusBadGateway && strings.Contains(body, "upstream_closed") && fb == fb0:
			// The pooled connection, written before frp closed it: never resent.
			if n := len(f.engToken.Requests()); n != tokenBefore {
				t.Errorf("round %d: the 502 request was sent again through the token transport (%d requests there)", round, n-tokenBefore)
			}
			if code, by := f.send("/v1/chat/completions", chatPlain); code != http.StatusOK || by != "token" {
				t.Errorf("round %d: the request after the 502: %d through %q, want the token tunnel", round, code, by)
			}
		default:
			t.Fatalf("round %d, after the kill: %d %.200s, token requests +%d, fallbacks +%v; want a fallback through the token frpc or a 502 upstream_closed", round, resp.StatusCode, body, len(f.engToken.Requests())-tokenBefore, fb-fb0)
		}
		if n := f.router.failures(f.keys[0]); n != 0 || f.router.Paused(f.keys[0]) {
			t.Errorf("round %d: the dead bulk frpc counted toward the pause: failures %d, paused %v", round, n, f.router.Paused(f.keys[0]))
		}
		if f.bulk.tun.Registered(uid) {
			t.Errorf("round %d: the bulk transport is still registered after the loss", round)
		}
		if b, _, _ := f.bulkCounts(); b < b0+1 {
			t.Errorf("round %d: bulk %v -> %v, want the first request counted", round, b0, b)
		}
		t.Logf("round %d: %s", round, map[bool]string{true: "the fallback, through the token frpc", false: "502 upstream_closed on the pooled connection"}[sawFallback])

		hold.mu.Lock()
		hold.armed = false
		hold.mu.Unlock()
		close(release)
		// The held CloseProxy reaches the front's plugin before the bulk frpc returns, so it can't
		// take the new registration away.
		select {
		case <-hold.passed:
		case <-time.After(30 * time.Second):
			t.Fatalf("round %d: the released CloseProxy never reached the front's plugin", round)
		}
		bulkProc, bulkDone = r.startFrpc(true)
		r.register("the restarted bulk frpc to register again")
	}
	if !sawFallback {
		t.Fatalf("no round of %d showed the fallback on the real frp: every request after the kill met the pooled connection", fallbackRounds)
	}
	if code, by := f.send("/v1/chat/completions", chatPlain); code != http.StatusOK || by != "bulk" {
		t.Errorf("after the bulk frpc came back: %d through %q, want the bulk transport", code, by)
	}
}

// TestRealBulkEpochsAreSeparate (HBEP-6, Test plan, on the real frp): both frps post to the front's plugins,
// the first to the token path and frps-bulk to the bulk path, as the launcher configures them. The
// bulk frpc's kill (frps-bulk's CloseProxy) and its return (NewProxy) move only the bulk epoch, and
// leave the token transport registered in its epoch; the token frpc's kill and return move only the
// token epoch, and leave the bulk transport registered in its epoch.
func TestRealBulkEpochsAreSeparate(t *testing.T) {
	pmux := http.NewServeMux()
	r := newRealBulkFront(t, pmux, true, func(f *bulkFront) {
		pmux.Handle(agentapi.FrontFrpsPluginPath, &frpsPlugin{tun: f.tun, prober: f.prober, log: f.log})
		pmux.Handle(agentapi.FrontFrpsBulkPluginPath, f.bulk.plugin(f.log))
	})
	f, uid := r.bulkFront, r.uid
	tokenProc, tokenDone := r.startFrpc(false)
	bulkProc, bulkDone := r.startFrpc(true)
	r.register("both transports to register through the real frps")

	for _, c := range []struct {
		name               string
		proc               *os.Process
		done               <-chan struct{}
		moved, kept        *Tunnel
		movedName, keptNam string
		bulk               bool
	}{
		{"the bulk frpc", bulkProc, bulkDone, f.bulk.tun, f.tun, "bulk", "token", true},
		{"the token frpc", tokenProc, tokenDone, f.tun, f.bulk.tun, "token", "bulk", false},
	} {
		before, keptBefore := c.moved.Epoch(uid), c.kept.Epoch(uid)
		if err := c.proc.Kill(); err != nil {
			t.Fatalf("SIGKILL to %s through its pidfd: %v", c.name, err)
		}
		<-c.done
		waitUntilFor(t, 30*time.Second, c.name+"'s CloseProxy to move the "+c.movedName+" epoch", func() bool { return c.moved.Epoch(uid) != before })
		if c.kept.Epoch(uid) != keptBefore || !c.kept.Registered(uid) {
			t.Errorf("%s's CloseProxy: the %s epoch %d -> %d, registered %v; want it untouched", c.name, c.keptNam, keptBefore, c.kept.Epoch(uid), c.kept.Registered(uid))
		}
		closed := c.moved.Epoch(uid)
		r.startFrpc(c.bulk)
		waitUntilFor(t, 30*time.Second, c.name+"'s NewProxy to move the "+c.movedName+" epoch", func() bool { return c.moved.Epoch(uid) != closed })
		if c.kept.Epoch(uid) != keptBefore || !c.kept.Registered(uid) {
			t.Errorf("%s's NewProxy: the %s epoch %d -> %d, registered %v; want it untouched", c.name, c.keptNam, keptBefore, c.kept.Epoch(uid), c.kept.Registered(uid))
		}
		r.register(c.name + " to register again")
	}
}

// curConns is the UID's current connections on the frps whose web server is web: the user
// connections frps has given a work connection (frp v0.71.1, server/proxy/proxy.go,
// handleUserTCPConnection), -1 when the proxy isn't listed or the list can't be read.
func curConns(web, pw, uid string) int64 {
	req, _ := http.NewRequest(http.MethodGet, "http://"+web+"/api/proxy/tcpmux", nil)
	req.SetBasicAuth(agentapi.FrpsWebUser, pw)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return -1
	}
	defer resp.Body.Close()
	var v struct {
		Proxies []struct {
			Name     string `json:"name"`
			CurConns int64  `json:"curConns"`
		} `json:"proxies"`
	}
	if json.NewDecoder(resp.Body).Decode(&v) != nil {
		return -1
	}
	for _, p := range v.Proxies {
		if p.Name == uid {
			return p.CurConns
		}
	}
	return -1
}

// frpsAPIMax bounds a reply frpsAPI reads.
const frpsAPIMax = 64 << 10

// frpsAPI GETs path from the frps web server at web, returning the body of a 200 reply, or "unreadable: " and why:
// no reply, another status, or a body over frpsAPIMax (never a truncated body).
func frpsAPI(web, pw, path string) string {
	req, _ := http.NewRequest(http.MethodGet, "http://"+web+path, nil)
	req.SetBasicAuth(agentapi.FrpsWebUser, pw)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return "unreadable: " + err.Error()
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Sprintf("unreadable: %s answered %s", path, resp.Status)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, frpsAPIMax+1))
	if err != nil {
		return "unreadable: " + err.Error()
	}
	if len(b) > frpsAPIMax {
		return fmt.Sprintf("unreadable: %s's reply is over %d bytes", path, frpsAPIMax)
	}
	return string(b)
}

// frpsOnline returns the run IDs of the clients the frps at web lists online (its /api/clients; frp v0.71.1 lists
// clients that went offline too, with online false).
func frpsOnline(web, pw string) ([]string, error) {
	raw := frpsAPI(web, pw, "/api/clients")
	if strings.HasPrefix(raw, "unreadable: ") {
		return nil, errors.New(raw)
	}
	var list []struct {
		RunID  string `json:"runID"`
		Online *bool  `json:"online"`
	}
	// The reply itself is never quoted: its entries carry each client's hostname.
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		return nil, fmt.Errorf("/api/clients is not a client list (%d bytes): %w", len(raw), err)
	}
	var out []string
	for i, c := range list {
		if c.Online == nil || c.RunID == "" {
			return nil, fmt.Errorf("/api/clients' entry %d of %d has no run ID or no online state", i+1, len(list))
		}
		if *c.Online {
			out = append(out, c.RunID)
		}
	}
	return out, nil
}

// frpcRunIDRE is frpc v0.71.1's login line, "login to server success, get run id [<id>]".
var frpcRunIDRE = regexp.MustCompile(`login to server success, get run id \[([0-9a-f]+)\]`)

// frpcRunID is the run ID frps gave the frpc whose log is log: its last login line (frpc keeps its run ID when it
// logs in again).
func frpcRunID(t *testing.T, log string) string {
	t.Helper()
	b, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("read the frpc's log: %v", err)
	}
	m := frpcRunIDRE.FindAllSubmatch(b, -1)
	if len(m) == 0 {
		t.Fatalf("the frpc's log %s names no run ID (no %q line)", filepath.Base(log), "login to server success")
	}
	return string(m[len(m)-1][1])
}

// frpsClientList is the frps at web's /api/clients, each client's hostname redacted (a test log is public; the rest of
// each entry, its IDs, address and times, is the test's own). A reply that is not a list is never printed, only its
// size, since its entries may carry hostnames.
func frpsClientList(web, pw string) string {
	raw := frpsAPI(web, pw, "/api/clients")
	if strings.HasPrefix(raw, "unreadable: ") {
		return raw
	}
	var list []map[string]any
	if json.Unmarshal([]byte(raw), &list) != nil {
		return fmt.Sprintf("(not a client list, %d bytes, not printed)", len(raw))
	}
	for _, c := range list {
		if _, ok := c["hostname"]; ok {
			c["hostname"] = "(redacted)"
		}
	}
	b, err := json.Marshal(list)
	if err != nil {
		return fmt.Sprintf("(a client list that would not re-encode, %d bytes, not printed)", len(raw))
	}
	return string(b)
}

// frpsLoginHostRE is frps v0.71.1's login line's hostname field, "client login info: ip [..] version [..] hostname [..]".
var frpsLoginHostRE = regexp.MustCompile(`hostname \[[^\]]*\]`)

// scrubLog makes a frp log's tail fit a public test log: the hostname frps logs at each client's login is redacted, as
// is this machine's own name wherever else it appears, and each of dirs (the test's own directories) is replaced by
// <dir>, so no path but the test's own relative names is printed.
func scrubLog(b []byte, dirs ...string) []byte {
	s := frpsLoginHostRE.ReplaceAllString(string(b), "hostname [(redacted)]")
	if h, err := os.Hostname(); err == nil && h != "" {
		s = strings.ReplaceAll(s, h, "(redacted)")
	}
	for _, d := range dirs {
		if d != "" {
			s = strings.ReplaceAll(s, d, "<dir>")
		}
	}
	return []byte(s)
}

// requireOnlyStopped fails the test when the frps at web lists online any client but the frpc the test stopped, known
// by its run ID: a second live client could serve the UID while the stopped one can't, so a cut through it proves
// nothing (#879's CI run of 28 Dec 2026 answered 200 from the test's engine with both of the test's frpc stopped; how a
// second client got there is unexplained). It counts no time: the stopped frpc's own control, online or closed by frps's
// heartbeat timeout by then, never fails it.
func requireOnlyStopped(t *testing.T, side, web, pw, stopped string) {
	t.Helper()
	online, err := frpsOnline(web, pw)
	if err != nil {
		t.Fatalf("the test proves nothing: the stopped side's frps (%s at %s) lists no readable clients: %v", side, web, err)
	}
	var others []string
	for _, id := range online {
		if id != stopped {
			others = append(others, id)
		}
	}
	if len(others) > 0 {
		t.Fatalf("the test proves nothing: %d clients logged in on the stopped side's frps (%s at %s) besides the frpc it stopped (run ID %s): %v\n/api/clients: %s",
			len(others), side, web, stopped, others, frpsClientList(web, pw))
	}
}

// TestRequireOnlyStoppedReadsTheClientList: the guard's reading of frps's /api/clients (online run IDs, with the web
// server's credentials; a reply that is not a client list, or an entry without a run ID or an online state, is an
// error, never "no other client"), the stopped frpc's run ID from its log (the last login line), and the hostname
// redaction of the list the failure prints.
func TestRequireOnlyStoppedReadsTheClientList(t *testing.T) {
	serve := func(body string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if u, p, ok := req.BasicAuth(); !ok || u != agentapi.FrpsWebUser || p != "pw" || req.URL.Path != "/api/clients" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(srv.Close)
		return strings.TrimPrefix(srv.URL, "http://")
	}
	for _, c := range []struct {
		name, body string
		want       []string
		err        bool
	}{
		{"the stopped one online", `[{"runID":"aa","online":true,"hostname":"h"}]`, []string{"aa"}, false},
		{"a second one online", `[{"runID":"aa","online":true},{"runID":"bb","online":true}]`, []string{"aa", "bb"}, false},
		{"an offline one", `[{"runID":"aa","online":true},{"runID":"bb","online":false}]`, []string{"aa"}, false},
		{"none online", `[{"runID":"aa","online":false}]`, nil, false},
		{"no online field", `[{"runID":"aa"}]`, nil, true},
		{"no run ID", `[{"online":true}]`, nil, true},
		{"not a list", `{"clients":[]}`, nil, true},
	} {
		got, err := frpsOnline(serve(c.body), "pw")
		if (err != nil) != c.err || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %v, %v; want %v, error %v", c.name, got, err, c.want, c.err)
		}
	}
	if _, err := frpsOnline(serve(`[]`), "wrong"); err == nil {
		t.Error("a refused login: no error")
	}
	// A reply that is not a 200 is never read, whatever its body.
	status := func(code int, body string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(srv.Close)
		return strings.TrimPrefix(srv.URL, "http://")
	}
	for _, code := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		if got, err := frpsOnline(status(code, `[{"runID":"aa","online":true}]`), "pw"); err == nil {
			t.Errorf("a %d with a client list: %v, no error", code, got)
		}
	}
	// Nor is one over frpsAPIMax, and no failure quotes a reply: its entries carry hostnames.
	big := `[{"runID":"aa","online":true,"hostname":"leak-host","pad":"` + strings.Repeat("x", frpsAPIMax) + `"}]`
	if _, err := frpsOnline(serve(big), "pw"); err == nil || strings.Contains(err.Error(), "leak-host") || !strings.Contains(err.Error(), "is over") {
		t.Errorf("a reply over the bound: %v; want it refused as over the bound, not read cut short, and nothing quoted", err)
	}
	for _, body := range []string{`[{"runID":"aa","hostname":"leak-host"}]`, `[{"hostname":"leak-host","online":true}`} {
		if _, err := frpsOnline(serve(body), "pw"); err == nil || strings.Contains(err.Error(), "leak-host") {
			t.Errorf("%s: %v; want an error that quotes nothing", body, err)
		}
		if got := frpsClientList(serve(body), "pw"); strings.Contains(got, "leak-host") {
			t.Errorf("the client list of %s printed a hostname: %s", body, got)
		}
	}
	if got := frpsClientList(serve(`[{"runID":"aa","hostname":"host-one","online":true},{"runID":"bb","hostname":"host-two","online":false}]`), "pw"); strings.Contains(got, "host-one") || strings.Contains(got, "host-two") || !strings.Contains(got, `"runID":"aa"`) || !strings.Contains(got, `"runID":"bb"`) {
		t.Errorf("the client list %s: want both hostnames redacted and the rest kept", got)
	}
	// A frp log's tail: frps's login line's hostname and the test's own directories are redacted.
	line := "2026-12-28 04:55:07.700 [I] [server/service.go:600] client login info: ip [127.0.0.1:40000] version [0.71.1] hostname [runner-x] os [linux] arch [amd64]\n" +
		"2026-12-28 04:55:07.701 [I] [frps] config /tmp/hbf123/frps.toml\n"
	if got := string(scrubLog([]byte(line), "/tmp/hbf123")); strings.Contains(got, "runner-x") || strings.Contains(got, "/tmp/hbf123") ||
		!strings.Contains(got, "hostname [(redacted)]") || !strings.Contains(got, "<dir>/frps.toml") {
		t.Errorf("scrubbed log:\n%s", got)
	}
	log := filepath.Join(t.TempDir(), "frpc.log")
	writeMode600(t, log, "2026-12-28 04:55:07.762 [I] [client/service.go:355] [aa] login to server success, get run id [aa]\n"+
		"2026-12-28 04:55:30.000 [I] [client/service.go:355] [bb] login to server success, get run id [bb]\n")
	if got := frpcRunID(t, log); got != "bb" {
		t.Errorf("run ID %q, want the last login's bb", got)
	}
}

// dumpRig logs what a cut that was not answered 502 upstream_closed needs to be explained: how many requests each of
// the test's engines saw, both frps's server info, clients and tcpmux proxies, and the tail of every frp log in the
// rig's own state directory (at most 16 KiB of each, the newest bytes, scrubbed by scrubLog). It reads nothing outside
// the test's directories.
func dumpRig(t *testing.T, r *realBulkFront) {
	t.Helper()
	t.Logf("engine requests: token %d, bulk %d", len(r.engToken.Requests()), len(r.engBulk.Requests()))
	for _, s := range []struct{ side, web, pw string }{
		{"the token side", r.rig.host.FrpsWebAddr(), r.rig.pwFirst},
		{"the bulk side", r.rig.host.FrpsBulkWebAddr(), r.rig.pwBulk},
	} {
		t.Logf("%s's frps /api/serverinfo: %s", s.side, frpsAPI(s.web, s.pw, "/api/serverinfo"))
		t.Logf("%s's frps /api/clients: %s", s.side, frpsClientList(s.web, s.pw))
		t.Logf("%s's frps /api/proxy/tcpmux: %s", s.side, frpsAPI(s.web, s.pw, "/api/proxy/tcpmux"))
	}
	const tail = 16 << 10
	_ = filepath.WalkDir(r.rig.host.StateDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".log") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		if len(b) > tail {
			b = b[len(b)-tail:]
		}
		rel, _ := filepath.Rel(r.rig.host.StateDir, path)
		t.Logf("frp log %s (last %d bytes, hostnames and the test's directories redacted):\n%s", rel, len(b), scrubLog(b, r.rig.host.StateDir, r.dir))
		return nil
	})
}

// drainSpare makes sure the frps at mux holds no spare work connection for uid once its frpc is
// stopped. frp keeps one (it reads poolCount = 0 as 1, HBEP-6's erratum of 11 Nov 2026), and a user
// connection given it would wait on the stopped frpc until the front's idleTimeout (HBEP-6's frozen
// work connection, a stated limit) instead of being closed at userConnTimeout. It first waits for frps
// to count no connection of uid's open, since the probes just before close theirs a moment before
// frps sees it. Then a dummy connection is opened straight to frps and either takes the spare, which
// frps's curConns then counts, or, with none, is closed by frps at userConnTimeout. Either way frps
// then has none, and the stopped frpc can't make another. The dummy stays open until the test ends.
func drainSpare(t *testing.T, mux, web, pw, uid string) {
	t.Helper()
	waitStart := time.Now()
	first := curConns(web, pw, uid)
	for n, end := first, waitStart.Add(30*time.Second); ; n = curConns(web, pw, uid) {
		if n == 0 {
			if first != 0 {
				t.Logf("frps at %s first counted %d connections of the UID open; 0 after %s", web, first, time.Since(waitStart).Round(time.Millisecond))
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
		if time.Now().After(end) {
			t.Fatalf("frps at %s still counts %d connections of %s open before the dummy (-1: not listed)", web, n, uid)
		}
	}
	c, err := net.DialTimeout("tcp", mux, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	fmt.Fprintf(c, "CONNECT %s:80 HTTP/1.1\r\nHost: %s:80\r\n\r\n", uid, uid)
	closed := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, c) // the 200, then EOF only if frps closes it
		close(closed)
	}()
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		select {
		case <-closed:
			t.Logf("%s had no spare work connection: frps closed the dummy at userConnTimeout", mux)
			return
		default:
		}
		if curConns(web, pw, uid) >= 1 {
			t.Logf("the dummy took %s's spare work connection", mux)
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the dummy connection to %s neither took a work connection nor was closed", mux)
		}
	}
}

// TestRealBulkCutBeforeHeadersRaisesNoPause (trap 3 on the real frp, HBEP-6, Test plan and The bulk path): the bulk
// frpc, the test's own child, is stopped through its handle (SIGSTOP), so frps-bulk answers a new
// CONNECT and then waits userConnTimeout (frp's default, 10 s; the launcher sets none) for a work
// connection that never comes, and closes the user connection after the front wrote the request.
// The front answers 502 upstream_closed, never sends it again, takes the bulk transport out of use
// and counts nothing toward the pause. The control is the same cut on the token transport, with the
// token frpc stopped: it counts one failure toward the pause, as HBEP-5 says.
//
// No request runs before the stops, so neither of the front's pools holds a connection whose work
// connection was made before the stop: each request opens a new one. And frp's spare work connection is
// taken by a dummy connection first (drainSpare), so frps's own wait is what cuts it, every time: with
// the spare left there, a request given it waits on the stopped frpc until the front's idleTimeout.
//
// Before each cut the stopped side's frps must list no client online but the frpc the test stopped, known
// by the run ID in its own log (requireOnlyStopped): only a second live client could answer through it. A cut answered otherwise than
// 502 upstream_closed logs the rig's state (dumpRig): #879's CI run of 28 Dec 2026 got a 200 from the
// test's own engine with both frpc stopped, and the cause is unexplained (100 runs since, local and
// under load on Sano, did not show it).
func TestRealBulkCutBeforeHeadersRaisesNoPause(t *testing.T) {
	r := newRealBulkFront(t, nil, false, nil)
	f, uid := r.bulkFront, r.uid
	tokenProc, _, tokenLog := r.startFrpcLogged(false)
	bulkProc, _, bulkLog := r.startFrpcLogged(true)
	r.register("both transports to register through the real frps")
	stop := func(name string, p *os.Process) {
		t.Helper()
		if err := p.Signal(syscall.SIGSTOP); err != nil {
			t.Fatalf("SIGSTOP to %s through its handle: %v", name, err)
		}
		t.Cleanup(func() { _ = p.Signal(syscall.SIGCONT) })
	}
	cut := func(want string) {
		t.Helper()
		start := time.Now()
		resp := f.post("/v1/chat/completions", chatPlain)
		body := readAll(t, resp)
		if resp.StatusCode != http.StatusBadGateway || !strings.Contains(body, "upstream_closed") {
			dumpRig(t, r)
			t.Fatalf("%s: %d %s after %s, want 502 upstream_closed", want, resp.StatusCode, body, time.Since(start))
		}
		// frps's own wait cut it, not the front's: it took about userConnTimeout.
		if took := time.Since(start); took < 9*time.Second {
			t.Fatalf("%s: answered after %s, before frps's 10 s userConnTimeout: something else cut it", want, took)
		}
	}

	stop("the bulk frpc", bulkProc)
	drainSpare(t, r.rig.host.FrpsBulkTCPMuxAddr(), r.rig.host.FrpsBulkWebAddr(), r.rig.pwBulk, string(uid))
	requireOnlyStopped(t, "the bulk side", r.rig.host.FrpsBulkWebAddr(), r.rig.pwBulk, frpcRunID(t, bulkLog))
	cut("the bulk request with the bulk frpc stopped")
	if f.bulk.tun.Registered(uid) {
		t.Error("the bulk transport is still registered after its request was cut before the headers")
	}
	if _, ok := f.bulk.prober.reprobeAt(); !ok {
		t.Error("the bulk transport is not on the re-probe schedule")
	}
	if n := f.router.failures(f.keys[0]); n != 0 || f.router.Paused(f.keys[0]) {
		t.Errorf("the bulk cut counted toward the pause: failures %d, paused %v", n, f.router.Paused(f.keys[0]))
	}
	if b, fb, _ := f.bulkCounts(); b != 1 || fb != 0 {
		t.Errorf("metrics: bulk %v, fallback %v; want 1 (written) and 0", b, fb)
	}
	if n := len(f.engToken.Requests()); n != 0 {
		t.Errorf("the cut bulk request was sent again through the token transport: %d requests there", n)
	}

	// The control: the same cut on the token transport counts toward the pause.
	stop("the token frpc", tokenProc)
	drainSpare(t, r.rig.host.FrpsTCPMuxAddr(), r.rig.host.FrpsWebAddr(), r.rig.pwFirst, string(uid))
	requireOnlyStopped(t, "the token side", r.rig.host.FrpsWebAddr(), r.rig.pwFirst, frpcRunID(t, tokenLog))
	cut("the token request with the token frpc stopped")
	if n := f.router.failures(f.keys[0]); n != 1 {
		t.Errorf("the token cut counted %d failures toward the pause, want 1: the control can't tell the bulk cut apart", n)
	}
}
