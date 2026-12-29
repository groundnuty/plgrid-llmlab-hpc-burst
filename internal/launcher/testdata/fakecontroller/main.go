// Command fakecontroller stands in for hpcburst-controller in the launcher's tests. It accepts
// exactly the flags of the controller's command line (--state-dir, --port-base, --health-addr,
// --kubeconfig and --provider-kubeconfig, all required, and optionally --front-mode with --front-addr,
// or --front-mode host-dialed alone, as the real controller takes them), so a launcher that passes
// another one, such as the earlier --credentials-dir or --agent-builds-dir, or leaves out an identity's
// kubeconfig (HBEP-10, Audit; #660), fails its start; records its argv and environment; serves GET /healthz on --health-addr; and exits on
// SIGTERM. Its behaviour is steered through files in the directory $FAKECTRL_DIR (default: the
// directory of this binary), so a test changes it while it runs:
//
//	exit          its content is an exit code: the process removes the file and exits with it
//	always-exit   the process exits with the code in the file at once, at every start
//	exit-once-recorded  like always-exit, but the process first waits (at most 10 s) until
//	              <state-dir>/controller/supervisor.json names its PID as a running entry: the
//	              supervisor writes that only after it has recorded the process's identity, so
//	              the exit cannot overtake that record (issue #130)
//	ignore-term   SIGTERM is ignored
//	slow-term     its content is milliseconds: SIGTERM is answered with exit 0 after that long
//	unhealthy     /healthz answers 503
//	caches-failing   the readiness check "caches" fails (the lifecycle controller's caches have
//	              not synced)
//	leading-failing  the readiness check "leading" fails (it does not hold its Lease)
//	readyz-before-split  the controller registers the one check "serving" of controllers before
//	              the split instead of "caches" and "leading": /readyz/caches and /readyz/leading
//	              answer 404, and "serving" fails while the file serving-failing exists
//	              Without these files every readiness check passes. /readyz is served by
//	              controller-runtime's own handler, mounted as its manager mounts it, so the
//	              statuses (200, 500, and 404 for an unknown check) and bodies are its.
//	no-health     the process serves nothing
//	listen-tcp    one host:port per line: the process also listens there (TCP), and serves
//	              /healthz there too; a GET /v1/models with no key there is answered with the code
//	              in models-code (default 401), as a front's client port answers it
//	listen-udp    one host:port per line: the process also binds a UDP socket there; after
//	              binding every extra socket it writes extra-bound-<pid>, holding their addresses
//
// It records argv-<pid>.json and env-<pid>.json, and appends "<pid> <unix nanoseconds>" to the file
// starts, before it serves anything.
//
// A file whose content is a number (exit, always-exit, exit-once-recorded, slow-term, keeper-delay)
// counts only once it holds one (issue #491): a writer that creates the file and then fills it leaves
// it empty for a moment, and an empty read once made the fake exit 0. While such a file is empty or not
// a number, exit waits for the next tick and the others are read again every 5 ms, for at most 10 s,
// after which the process exits 125 and says which file it was. The first time the process finds such
// a file, it writes steer-wait-<name> beside it, holding what it read, so a test can see the wait.
//
// Installed under the name hpcburst-front it stands in for the front instead (issue #64), and then
// accepts exactly the front's command line as the launcher writes it: --config, --state-dir,
// --port-base, --health-addr and --kubeconfig, all required, and optionally --mode. In that role a file usage in
// $FAKECTRL_DIR holds the usage state its /healthz reports in the front's usage member (HBEP-8:
// "ok" or "failing"); without the file it reports "ok". It also answers the front's frps plugin at
// agentapi.FrontFrpsPluginPath (POST, #371) with an acceptance, and with 503 while a file
// plugin-failing exists. Its /healthz states the front's keys member (HBEP-8; #834): a set of one key
// by default, the JSON in a file keys-health instead, and none while a file no-keys exists. It does not
// handle SIGHUP, which ends it. When its configuration names a clientListen, it serves that address,
// answering 401 to a request with no key (serveClientPort). A file bind-gate makes it bind its health
// port late, as the real front does after its first lists: it writes front-waiting (its PID) and
// waits, at most 30 s, for a file bind-now before it binds; a port taken by then makes it exit 1.
//
// The controller's role also takes --relay-keeper-socket under the real controller's rule (#343,
// PR 4): with --front-mode host-dialed only, an absolute path of at most agentapi.MaxRelaySocketPath
// bytes. It also takes --bulk-path (#448, part 3), as the real controller does: with --front-mode
// direct or host-dialed only. With --event-log-token-file (either role) it records what the durable log's
// /healthz answered at its own start, in eventlog-probe-<pid>.txt. With "eventlog" as its first argument
// the binary is the durable log, as hpcburst-controller's subcommand is: it runs the real log
// (node.Run) with the subcommand's flags and exit codes, and records eventlog-starts. A steering file
// eventlog-idle (a number) makes that role run no log at all: it records its start and waits for
// SIGTERM, so a test can stand its own listeners on the log's two ports. A steering file
// eventlog-hold-from (a number N) holds the Nth start and each later one before it runs the log: it
// writes eventlog-held-<pid> and waits for SIGTERM (exit 0) or for the steering file to be removed
// (the log then runs as configured), so a test reads status while a fresh attempt runs (#680). With "relaykeeper" as its first argument the binary is the relay keeper instead, as
// hpcburst-controller's subcommand is: it runs the real keeper (relaykeeper.Run) with the
// subcommand's flags, --state-dir and --port-base, so the launcher's tests supervise a real keeper,
// with its state file, process lock and socket. In that role it records argv-<pid>.json too, and
// two files in $FAKECTRL_DIR steer it, the positive controls of the launcher's keeper check:
//
//	keeper-listen-tcp  a host:port: the keeper also listens there (TCP), which no keeper does
//	keeper-no-answer   the keeper runs nothing that answers: it waits for SIGTERM, then exits 0
//	keeper-delay       milliseconds: the keeper waits that long before it starts, so it answers late
//	keeper-silent      the keeper holds a listening socket at its path and answers nothing on it
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventlog"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventlog/node"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/relaykeeper"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

func main() {
	// controller-runtime's healthz handler logs each failing check, and without a sink it prints a
	// notice and a goroutine dump to stderr.
	log.SetLogger(logr.Discard())
	if len(os.Args) > 1 && os.Args[1] == "relaykeeper" {
		os.Exit(keeperMain(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "eventlog" {
		os.Exit(eventlogMain(os.Args[2:]))
	}
	fs := flag.NewFlagSet("fakecontroller", flag.ContinueOnError)
	asFront := filepath.Base(os.Args[0]) == "hpcburst-front"
	var config *string
	if asFront {
		config = fs.String("config", "", "")
		fs.String("mode", "", "")
	} else {
		for _, name := range []string{"front-mode", "front-addr", "relay-keeper-socket", "instance-router"} {
			fs.String(name, "", "")
		}
		fs.Bool("bulk-path", false, "")
	}
	stateDir := fs.String("state-dir", "", "")
	portBase := fs.Int("port-base", 0, "")
	health := fs.String("health-addr", "", "")
	// The identities' kubeconfigs, by path (HBEP-10, Audit; #660): the controller takes the lifecycle's and
	// the Provider managers', the front its own. The fake never reads them; it fails a launcher that omits one.
	kubeconfig := fs.String("kubeconfig", "", "")
	providerKubeconfig := fs.String("provider-kubeconfig", "", "")
	eventLogToken := fs.String("event-log-token-file", "", "") // the durable log's token file, in either role
	if err := fs.Parse(os.Args[1:]); err != nil || fs.NArg() > 0 || *stateDir == "" || *portBase <= 0 || *health == "" || *kubeconfig == "" || (asFront && (*config == "" || *providerKubeconfig != "")) || (!asFront && *providerKubeconfig == "") || !frontFlagsOK(fs) {
		fmt.Fprintln(os.Stderr, "fakecontroller: bad command line:", os.Args[1:])
		os.Exit(2)
	}
	dir := os.Getenv("FAKECTRL_DIR")
	if dir == "" {
		exe, _ := os.Executable()
		dir = filepath.Dir(exe)
	}
	pid := os.Getpid()
	record(filepath.Join(dir, fmt.Sprintf("argv-%d.json", pid)), os.Args[1:])
	if *eventLogToken != "" {
		// The launcher passes the token file only with the durable log on. At its start, the process asks
		// the log's /healthz once and records the answer: the log is up before the controllers and the
		// front start (HBEP-11), which only the process itself can see at that moment.
		recordText(filepath.Join(dir, fmt.Sprintf("eventlog-probe-%d.txt", pid)), probeEventLog(*portBase))
	}
	record(filepath.Join(dir, fmt.Sprintf("env-%d.json", pid)), os.Environ())
	if f, err := os.OpenFile(filepath.Join(dir, "starts"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
		fmt.Fprintf(f, "%d %d\n", pid, time.Now().UnixNano())
		f.Close()
	}
	ctl := func(name string) (string, bool) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		return strings.TrimSpace(string(b)), err == nil
	}
	if asFront {
		serveClientPort(*config)
	}
	if n, ok := steeredInt(dir, "always-exit"); ok {
		os.Exit(n)
	}
	if n, ok := steeredInt(dir, "exit-once-recorded"); ok {
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline) && !recordedRunning(*stateDir, pid); {
			time.Sleep(5 * time.Millisecond)
		}
		os.Exit(n)
	}

	term := make(chan os.Signal, 1)
	if _, ignore := ctl("ignore-term"); ignore {
		signal.Ignore(syscall.SIGTERM)
	} else {
		signal.Notify(term, syscall.SIGTERM)
	}
	if _, gated := ctl("bind-gate"); asFront && gated {
		_ = os.WriteFile(filepath.Join(dir, "front-waiting"), []byte(strconv.Itoa(pid)), 0o644)
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if _, open := ctl("bind-now"); open {
				break
			}
		}
	}
	readyz := readyzHandler(ctl)
	if _, off := ctl("no-health"); !off {
		l, err := (&net.ListenConfig{Control: reusePort}).Listen(context.Background(), "tcp", *health)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fakecontroller:", err)
			os.Exit(1)
		}
		go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !asFront && (r.URL.Path == "/readyz" || strings.HasPrefix(r.URL.Path, "/readyz/")) {
				readyz.ServeHTTP(w, r)
				return
			}
			if asFront && r.URL.Path == agentapi.FrontFrpsPluginPath && r.Method == http.MethodPost {
				if _, bad := ctl("plugin-failing"); bad {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"reject":false,"unchange":true}`)
				return
			}
			if _, bad := ctl("unhealthy"); bad || r.URL.Path != "/healthz" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if !asFront {
				w.WriteHeader(http.StatusOK)
				return
			}
			state, ok := ctl("usage")
			if !ok {
				state = "ok"
			}
			body := map[string]any{"synced": true, "usage": map[string]any{"state": state, "lostRecords": 0}}
			// The front's keys member (HBEP-8): a fixed set in force by default, the JSON in keys-health
			// instead, none with no-keys. The fake never handles SIGHUP: a signal ends it, as it ends a
			// front built before the reload.
			switch raw, given := ctl("keys-health"); {
			case given:
				body["keys"] = json.RawMessage(raw)
			default:
				if _, none := ctl("no-keys"); !none {
					body["keys"] = map[string]any{"generation": 1, "loadedAt": "2026-12-29T00:00:00.000Z", "count": 1, "sha256": "fake", "attempts": 0,
						"lastAttemptAt": "", "lastAttemptSha256": "", "lastError": ""}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(body)
		}))
	}
	bindExtra(dir, pid, ctl)
	tick := time.NewTicker(10 * time.Millisecond)
	for {
		select {
		case <-term:
			if n, ok := steeredInt(dir, "slow-term"); ok {
				time.Sleep(time.Duration(n) * time.Millisecond)
			}
			os.Exit(0)
		case <-tick.C:
			// An exit file that does not hold a number yet is left for the next tick.
			if n, state := readInt(dir, "exit"); state == steerNumber {
				_ = os.Remove(filepath.Join(dir, "exit"))
				os.Exit(n)
			}
		}
	}
}

// reusePort sets SO_REUSEPORT on the health listener. The launcher's tests hold the port they chose
// for it with a socket of their own from that moment (controllers_test.go, reservePort), so that
// nothing else can take it before this process binds it, and between its restarts; SO_REUSEPORT lets
// this process bind and listen on it beside that holder (issue #384).
func reusePort(network, address string, c syscall.RawConn) error {
	var serr error
	if err := c.Control(func(fd uintptr) { serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1) }); err != nil {
		return err
	}
	return serr
}

// serveClientPort stands in for the front's client listener (HBEP-5) when the configuration names one
// (clientListen): every request without a key answers 401, as the front's does, which status's keyless
// probe reads (HBEP-11; #834). A configuration with no clientListen, such as "{}", binds nothing; a
// clientListen it cannot bind ends the process with 1, as it ends the front.
func serveClientPort(config string) {
	var c struct {
		ClientListen string `json:"clientListen"`
	}
	b, err := os.ReadFile(config)
	if err != nil || json.Unmarshal(b, &c) != nil || c.ClientListen == "" {
		return
	}
	l, err := net.Listen("tcp", c.ClientListen)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakecontroller: clientListen:", err)
		os.Exit(1)
	}
	go func() {
		_ = http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
	}()
}

// frontFlagsOK is the real controller's rule for its front flags (cmd/hpcburst-controller): none,
// or --front-mode direct|ssh with --front-addr, or --front-mode host-dialed alone, because the host
// dials the jobs and there is no address (HBEP-6, Dial-home modes). The front's role has neither flag.
func frontFlagsOK(fs *flag.FlagSet) bool {
	value := func(name string) string {
		if f := fs.Lookup(name); f != nil {
			return f.Value.String()
		}
		return ""
	}
	mode, addr := value("front-mode"), value("front-addr")
	// The real controller's rule for --bulk-path (#448, part 3): direct or host-dialed mode only.
	if value("bulk-path") == "true" && mode != "direct" && mode != "host-dialed" {
		return false
	}
	// The real controller's rule for the keeper's socket (#343, PR 4).
	if sock := value("relay-keeper-socket"); sock != "" && (mode != "host-dialed" || !filepath.IsAbs(sock) || len(sock) > agentapi.MaxRelaySocketPath) {
		return false
	}
	switch mode {
	case "":
		return addr == ""
	case "host-dialed":
		return addr == ""
	case "direct", "ssh":
		return addr != ""
	}
	return false
}

// readyzHandler is the lifecycle controller's /readyz: controller-runtime's own healthz.Handler
// with the checks the controller registers, mounted the way the manager mounts it (pkg/manager/
// internal.go:308-310: the prefix is stripped, for /readyz and /readyz/). Each check reads its
// steering file when it is asked, so a test changes the answer while the process runs.
func readyzHandler(ctl func(string) (string, bool)) http.Handler {
	failing := func(file, why string) healthz.Checker {
		return func(*http.Request) error {
			if _, bad := ctl(file); bad {
				return errors.New(why)
			}
			return nil
		}
	}
	split := http.StripPrefix("/readyz", &healthz.Handler{Checks: map[string]healthz.Checker{
		"caches":  failing("caches-failing", "caches not synced"),
		"leading": failing("leading-failing", "not leading its Lease"),
	}})
	beforeSplit := http.StripPrefix("/readyz", &healthz.Handler{Checks: map[string]healthz.Checker{
		"serving": failing("serving-failing", "not leading, or caches not synced"),
	}})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, old := ctl("readyz-before-split"); old {
			beforeSplit.ServeHTTP(w, r)
			return
		}
		split.ServeHTTP(w, r)
	})
}

// recordedRunning reports whether the supervisor's record in stateDir names pid as a running
// entry's process.
func recordedRunning(stateDir string, pid int) bool {
	b, err := os.ReadFile(filepath.Join(stateDir, "controller", "supervisor.json"))
	if err != nil {
		return false
	}
	var f struct {
		Entries []struct {
			State string `json:"state"`
			Proc  *struct {
				PID int `json:"pid"`
			} `json:"proc"`
		} `json:"entries"`
	}
	if json.Unmarshal(b, &f) != nil {
		return false
	}
	for _, e := range f.Entries {
		if e.State == "running" && e.Proc != nil && e.Proc.PID == pid {
			return true
		}
	}
	return false
}

// held keeps the extra UDP sockets referenced for the life of the process.
var held []net.PacketConn

// bindExtra opens the extra sockets that listen-tcp and listen-udp name and keeps them open for
// the life of the process; a socket that cannot be bound makes it exit 1.
func bindExtra(dir string, pid int, ctl func(string) (string, bool)) {
	var bound []string
	tcp, okT := ctl("listen-tcp")
	udp, okU := ctl("listen-udp")
	if !okT && !okU {
		return
	}
	models := http.StatusUnauthorized
	if c, ok := ctl("models-code"); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(c)); err == nil {
			models = n
		}
	}
	for _, a := range strings.Fields(tcp) {
		l, err := net.Listen("tcp", a)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fakecontroller:", err)
			os.Exit(1)
		}
		go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" && r.Header.Get("Authorization") == "" {
				w.WriteHeader(models)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		bound = append(bound, "tcp "+l.Addr().String())
	}
	for _, a := range strings.Fields(udp) {
		c, err := net.ListenPacket("udp", a)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fakecontroller:", err)
			os.Exit(1)
		}
		held = append(held, c) // a socket nothing refers to is closed by its finalizer
		bound = append(bound, "udp "+c.LocalAddr().String())
	}
	record(filepath.Join(dir, fmt.Sprintf("extra-bound-%d", pid)), bound)
}

// steerState is what a numeric steering file holds when it is read.
type steerState int

const (
	steerAbsent    steerState = iota // no such file: not steered
	steerNotNumber                   // the file is there, empty or not yet a number
	steerNumber                      // the file holds a number
)

// readInt reads the numeric steering file dir/name once. A file that is there but does not hold a
// number is never read as 0 (issue #491): the first time it is found so, steer-wait-<name> is written
// beside it, holding what was read.
func readInt(dir, name string) (int, steerState) {
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return 0, steerAbsent
	}
	content := strings.TrimSpace(string(b))
	n, err := strconv.Atoi(content)
	if err != nil {
		marker := filepath.Join(dir, "steer-wait-"+name)
		if _, statErr := os.Stat(marker); errors.Is(statErr, os.ErrNotExist) {
			record(marker, content)
		}
		return 0, steerNotNumber
	}
	return n, steerNumber
}

// steeredInt is the number in the steering file dir/name, and whether the file is there. A file that
// does not hold a number yet is read again every 5 ms until it does, or is removed; after 10 s the
// process exits 125, naming the file, rather than act on a value nobody wrote.
func steeredInt(dir, name string) (int, bool) {
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		n, state := readInt(dir, name)
		switch {
		case state == steerAbsent:
			return 0, false
		case state == steerNumber:
			return n, true
		case !time.Now().Before(deadline):
			b, _ := os.ReadFile(filepath.Join(dir, name))
			fmt.Fprintf(os.Stderr, "fakecontroller: the steering file %s has held %q, not a number, for 10 s\n", name, strings.TrimSpace(string(b)))
			os.Exit(125)
		}
	}
}

func record(path string, v any) {
	b, _ := json.Marshal(v)
	tmp := path + ".tmp"
	if os.WriteFile(tmp, b, 0o644) == nil {
		_ = os.Rename(tmp, path)
	}
}

// keeperMain is the relaykeeper role: hpcburst-controller relaykeeper's flags, the real keeper
// (relaykeeper.Run) until SIGTERM, and the subcommand's exit codes: 0 on a clean stop, 1 on a
// failure, 2 on a bad command line.
func keeperMain(args []string) int {
	fs := flag.NewFlagSet("relaykeeper", flag.ContinueOnError)
	stateDir := fs.String("state-dir", "", "")
	portBase := fs.Int("port-base", 0, "")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *stateDir == "" || *portBase <= 0 {
		fmt.Fprintln(os.Stderr, "fakecontroller relaykeeper: bad command line:", args)
		return 2
	}
	dir := os.Getenv("FAKECTRL_DIR")
	if dir == "" {
		exe, _ := os.Executable()
		dir = filepath.Dir(exe)
	}
	record(filepath.Join(dir, fmt.Sprintf("argv-%d.json", os.Getpid())), append([]string{"relaykeeper"}, args...))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if b, err := os.ReadFile(filepath.Join(dir, "keeper-listen-tcp")); err == nil {
		ln, err := net.Listen("tcp", strings.TrimSpace(string(b)))
		if err != nil {
			fmt.Fprintln(os.Stderr, "fakecontroller relaykeeper: keeper-listen-tcp:", err)
			return 1
		}
		defer ln.Close()
	}
	if _, err := os.Stat(filepath.Join(dir, "keeper-no-answer")); err == nil {
		<-ctx.Done()
		return 0
	}
	if _, err := os.Stat(filepath.Join(dir, "keeper-silent")); err == nil {
		ln, err := net.Listen("unix", agentapi.Host{StateDir: *stateDir}.RelayKeeperSocket())
		if err != nil {
			fmt.Fprintln(os.Stderr, "fakecontroller relaykeeper: keeper-silent:", err)
			return 1
		}
		defer ln.Close()
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close() // held open, never answered
			}
		}()
		<-ctx.Done()
		return 0
	}
	if ms, ok := steeredInt(dir, "keeper-delay"); ok {
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return 0
		}
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := relaykeeper.Run(ctx, relaykeeper.ProcessConfig{StateDir: *stateDir, Ports: agentapi.Host{StateDir: *stateDir, PortBase: *portBase}.RelayChannelPorts(), Logger: logger}); err != nil {
		fmt.Fprintln(os.Stderr, "fakecontroller relaykeeper:", err)
		return 1
	}
	return 0
}

// probeEventLog asks the durable log's monitoring port, base+17, for GET /healthz, and returns the
// status code, or the error's text.
func probeEventLog(portBase int) string {
	c := &http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://" + agentapi.Host{PortBase: portBase}.EventLogMonitorAddr() + "/healthz")
	if err != nil {
		return "error: " + err.Error()
	}
	resp.Body.Close()
	return strconv.Itoa(resp.StatusCode)
}

func recordText(path, text string) {
	_ = os.WriteFile(path, []byte(text+"\n"), 0o644)
}

// eventlogStarts is how many starts the eventlog role has recorded in eventlog-starts, this one
// included: the supervisor starts the log one process at a time, so the count is this start's number.
func eventlogStarts(dir string) int {
	b, err := os.ReadFile(filepath.Join(dir, "eventlog-starts"))
	if err != nil {
		return 0
	}
	return strings.Count(string(b), "\n")
}

// eventlogMain is the eventlog role: hpcburst-controller eventlog's flags, and the real log
// (node.Run) until SIGTERM, with the subcommand's exit codes (2 a bad command line, 3 a refusal, 1 any
// other failure). It records its start in eventlog-starts, as <pid> <nanoseconds>, and its argv.
func eventlogMain(args []string) int {
	fs := flag.NewFlagSet("eventlog", flag.ContinueOnError)
	conf := fs.String("config", "", "")
	caps := fs.String("caps-file", "", "")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *conf == "" || *caps == "" {
		fmt.Fprintln(os.Stderr, "fakecontroller eventlog: bad command line:", args)
		return 2
	}
	dir := os.Getenv("FAKECTRL_DIR")
	if dir == "" {
		exe, _ := os.Executable()
		dir = filepath.Dir(exe)
	}
	record(filepath.Join(dir, fmt.Sprintf("argv-%d.json", os.Getpid())), append([]string{"eventlog"}, args...))
	if f, err := os.OpenFile(filepath.Join(dir, "eventlog-starts"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
		fmt.Fprintf(f, "%d %d\n", os.Getpid(), time.Now().UnixNano())
		f.Close()
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if _, idle := steeredInt(dir, "eventlog-idle"); idle {
		<-ctx.Done() // no log: the test's own listeners stand in for it
		return 0
	}
	if from, hold := steeredInt(dir, "eventlog-hold-from"); hold && eventlogStarts(dir) >= from {
		// The Nth start and each later one is held before it runs the log: a fresh attempt that is
		// running and holds no health address yet, while the refusal of an earlier start is on disk (the
		// state #680's status read must name). The marker is the test's observable: it says this
		// process is held now. The hold ends when the steering file is removed (the log then runs as
		// configured) or on SIGTERM (a clean stop, exit 0).
		record(filepath.Join(dir, fmt.Sprintf("eventlog-held-%d", os.Getpid())), "held")
		for {
			select {
			case <-ctx.Done():
				return 0
			case <-time.After(5 * time.Millisecond):
			}
			if _, still := steeredInt(dir, "eventlog-hold-from"); !still {
				break
			}
		}
	}
	err := node.Run(ctx, node.Options{ConfigPath: *conf, CapsPath: *caps, Stdout: os.Stdout, Stderr: os.Stderr})
	var refused *node.RefusedError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &refused):
		fmt.Fprintln(os.Stderr, "fakecontroller eventlog:", err)
		return eventlog.ExitRefused
	}
	fmt.Fprintln(os.Stderr, "fakecontroller eventlog:", err)
	return 1
}
