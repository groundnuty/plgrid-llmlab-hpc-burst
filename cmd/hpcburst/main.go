// Command hpcburst starts, checks, upgrades and stops the single-user control-plane host of
// HBEP-11: a pinned k3s running as the invoking user, in its own state directory and on its
// own loopback ports.
//
//	hpcburst up      [flags]   start the host and wait until it is ready
//	hpcburst status  [flags]   report its health from the processes the launcher started
//	hpcburst upgrade [--to V] [--manifests DIR]   move it one step up (next minor, or a newer patch), onto a new build of the framework, or both, and verify every object is kept
//	hpcburst restore --backup DIR  put a backup's store back (the host stopped): the only way down
//	hpcburst down    [flags]   stop the recorded processes and confirm nothing listens
//	hpcburst identity add|renew NAME [flags]   make an agent's identity, or give it a new token
//	hpcburst accounting [flags] total the billed units of the accounting records and the live Allocations per grant
//	hpcburst can-submit [flags] say whether anything of the stack can still submit a job or still holds one (exit 0 safe, 1 unsafe, 3 unknown)
//	hpcburst staging list|prune [flags] what each cluster Provider's staging directory holds; prune what no given stack uses (a plan, then --confirm)
//	hpcburst logs prune --older-than D [--audit]   remove rotated process logs older than D; with --audit, rotated audit files past the grant's end, after the count is typed at a terminal
//	hpcburst scale|end|release   create an Operation that lowers capacity, show its plan, and ask to confirm it
//	hpcburst reopen <md>         name a recorded end in the reopen annotation, for a caller who may edit the ModelDeployment
//	hpcburst confirm|approve OPERATION --plan ID   confirm a plan as its owner, or approve it as an approver
//	hpcburst approvals|operation   list what the caller may approve, or show an Operation's plan and report
//	hpcburst inventory [-n NS | -A] [--owner USER]   one read-only query: every ModelDeployment, Allocation and Instance the caller can read
//	hpcburst check <md> --front URL --key-file FILE   run the model checks against a served deployment, read-only (exit 0 pass, 1 fail, 3 unknown)
//	hpcburst keys issue|revoke|list|reload   change the front's client keys and reload them, no restart (exit 0 loaded, 1 refused, 3 unknown)
//	hpcburst restart front     restart the supervised front alone, after its own checks (exit 0 back, 1 failed, 2 no front, 3 unknown)
//	hpcburst version           print the binary's release from its build information
//
// "hpcburst version" prints one line, "hpcburst <tag> <commit> <time>[ dirty]" (internal/version
// documents the format). It is a command, not a flag: up's --version is the k3s release to start
// and keeps that meaning, and hpcburst has no --version of its own.
//
// up also starts the controllers' supervisor, a hidden "hpcburst supervise" process that keeps
// hpcburst-controller running and restarts it when it exits.
//
// Exit codes: 0 success, 1 failure (status: unhealthy; check: a check failed; can-submit: unsafe; keys: refused), 2 usage error, 3 (status) stopped or (check, can-submit, keys, restart front) unknown,
// 4 (up, and upgrade with --manifests) the host is up and left running, but an agent build or frpc
// build that a PlatformProfile partition needs is missing or does not match its pin (or the check
// could not read the profiles): fix the builds (hack/build-agents.sh, hack/fetch-frp.sh
// --agent-builds) and run status.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/version"
)

const (
	exitOK        = 0
	exitFail      = 1
	exitUsage     = 2
	exitStopped   = 3
	exitBuilds    = 4
	envBinDir     = "HPCBURST_BIN_DIR"
	usageSummary  = "usage: hpcburst <up|status|upgrade|restore|down|guard|identity|keys|restart|accounting|can-submit|staging|logs|scale|end|reopen|release|confirm|approvals|approve|operation|inventory|check|version> [flags]  (hpcburst <command> -h lists a command's flags)"
	stateDirUsage = "state directory (default $XDG_STATE_HOME/hpcburst, or ~/.local/state/hpcburst)"
	binDirUsage   = "directory with the pinned k3s binaries, as hack/fetch-k3s.sh lays them out (default $" + envBinDir + ", or $XDG_CACHE_HOME/hpcburst/k3s, or ~/.cache/hpcburst/k3s)"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run executes one command line and returns the exit code.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usageSummary)
		return exitUsage
	}
	switch args[0] {
	case "up":
		return cmdUp(ctx, args[1:], stdout, stderr)
	case "status":
		return cmdStatus(ctx, args[1:], stdout, stderr)
	case "upgrade":
		return cmdUpgrade(ctx, args[1:], stdout, stderr)
	case "down":
		return cmdDown(ctx, args[1:], stdout, stderr)
	case "restore":
		return cmdRestore(args[1:], stdout, stderr)
	case "guard":
		return cmdGuard(ctx, args[1:], stdout, stderr)
	case "identity":
		return cmdIdentity(ctx, args[1:], stdout, stderr)
	case "keys":
		return cmdKeys(ctx, args[1:], stdout, stderr)
	case "restart":
		return cmdRestart(ctx, args[1:], stdout, stderr)
	case "accounting":
		return cmdAccounting(ctx, args[1:], stdout, stderr)
	case "can-submit":
		return cmdCanSubmit(ctx, args[1:], stdout, stderr)
	case "staging":
		return cmdStaging(ctx, args[1:], stdout, stderr)
	case "logs":
		return cmdLogs(ctx, args[1:], stdout, stderr)
	case "scale":
		return cmdAgent(ctx, args, stdout, stderr)
	case "end":
		return cmdAgent(ctx, args, stdout, stderr)
	case "reopen":
		return cmdAgent(ctx, args, stdout, stderr)
	case "release":
		return cmdAgent(ctx, args, stdout, stderr)
	case "confirm":
		return cmdAgent(ctx, args, stdout, stderr)
	case "approvals":
		return cmdAgent(ctx, args, stdout, stderr)
	case "approve":
		return cmdAgent(ctx, args, stdout, stderr)
	case "operation":
		return cmdAgent(ctx, args, stdout, stderr)
	case "inventory":
		return cmdAgent(ctx, args, stdout, stderr)
	case "check":
		return cmdAgent(ctx, args, stdout, stderr)
	case "version":
		return version.Command("hpcburst", args[1:], stdout, stderr)
	case "supervise": // hidden: started by up
		return cmdSupervise(ctx, args[1:], stdout, stderr)
	case "-h", "-help", "--help", "help":
		fmt.Fprintln(stdout, usageSummary)
		return exitOK
	}
	fmt.Fprintf(stderr, "hpcburst: unknown command %q\n%s\n", args[0], usageSummary)
	return exitUsage
}

// flags makes a flag set that reports errors on stderr and does not exit.
func flags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("hpcburst "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func parse(fs *flag.FlagSet, args []string) (code int, done bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK, true
		}
		return exitUsage, true
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(fs.Output(), "%s: unexpected argument %q\n", fs.Name(), fs.Arg(0))
		return exitUsage, true
	}
	return 0, false
}

func stateDir(given string) (string, error) {
	if given != "" {
		return given, nil
	}
	return launcher.DefaultStateDir()
}

func binDir(given string) (string, error) {
	if given != "" {
		return given, nil
	}
	if e := os.Getenv(envBinDir); e != "" {
		return e, nil
	}
	return launcher.DefaultBinDir()
}

func emitJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func fail(stderr io.Writer, err error) int {
	fmt.Fprintf(stderr, "hpcburst: %v\n", err)
	if errors.Is(err, launcher.ErrGraceTooShort) {
		return exitUsage // a flag the host cannot honour: nothing was stopped
	}
	if errors.Is(err, launcher.ErrIdentityName) {
		return exitUsage
	}
	return exitFail
}

func cmdUp(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flags("up", stderr)
	var o launcher.UpOptions
	var sd, bd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.StringVar(&bd, "bin-dir", "", binDirUsage)
	fs.StringVar(&o.Version, "version", "", "k3s release to start (must be pinned): default the release that last wrote the store, or "+launcher.DefaultVersion+" for a new one; another release than the store's is refused (use upgrade or restore)")
	fs.IntVar(&o.PortBase, "port-base", launcher.DefaultPortBase, "first of a block of 13 loopback ports, base to base+12 (base+13 to base+15 with --bulk-path, base+16 and base+17 with --event-log), shared with the controller, the front and frps, all of which must be free before a start: base (apiserver), +1 (https), +2 (controller manager), +3 (the agent endpoint, the controller's server), +4 (the front's /healthz), +5 (reserved, never bound), +6 (the lifecycle controller's /healthz), +7 (the front's dial-home listener in ssh and host-dialed modes), +8 (the frps server plugin, the controller's), +9 to +11 (frps's bind, tcpmux and web ports), +12 (the lifecycle controller's /metrics); the restricted VM keys forward to +3 and +7, so another base needs new keys")
	fs.StringVar(&o.Front.Mode, "front-mode", "", "how the jobs and this host reach each other: direct, ssh (restricted key), or host-dialed (this host dials the jobs through the login node, for a host that compute nodes cannot reach: it takes no --front-addr and no --front-key)")
	fs.StringVar(&o.Front.Addr, "front-addr", "", "the front's address, host:port (ssh: host or host:port; the port defaults to 22); required for direct and ssh, and refused for host-dialed, which has no address because the host dials the jobs")
	fs.StringVar(&o.Front.KeyPath, "front-key", "", "ssh mode: path of the restricted key (recorded, never read); refused for the other modes")
	fs.IntVar(&o.Nice, "nice", 0, "run k3s under nice(1) with this value (0: leave the priority alone)")
	fs.StringVar(&o.ManifestsDir, "manifests", "", "directory of YAML manifests to apply once the host is ready, CRDs first")
	fs.DurationVar(&o.ReadyTimeout, "ready-timeout", launcher.DefaultReadyTimeout, "how long to wait for readiness")
	fs.StringVar(&o.ControllerBin, "controller-bin", "", "the controllers' binary (default "+launcher.ControllerBinName+" in the directory of this executable; when that is absent, up starts the host with a warning and no controller runs)")
	fs.StringVar(&o.FrontConfig, "front-config", "", "the front's configuration file (HBEP-5); when given, the supervisor runs the front beside the controllers")
	fs.StringVar(&o.FrontBin, "front-bin", "", "the front's binary (default "+launcher.FrontBinName+" in the directory of this executable)")
	fs.StringVar(&o.FrpsBin, "frps-bin", "", "frps, the dial-home tunnel's server (HBEP-6), checked against the pinned frp "+launcher.DefaultFrpVersion+" (default frp-"+launcher.DefaultFrpVersion+"/frps in --bin-dir; when that is absent, no frps runs and up warns); it runs under the controllers' supervisor")
	fs.StringVar(&o.InstanceRouter, "instance-router", "", "beta, opt-in: the router each new Instance runs in front of its worker, envoy; passed to the controller, and the agent builds then include Envoy's (hack/fetch-envoy.sh --agent-builds), which every job is staged with (unset: none, alpha)")
	fs.BoolVar(&o.RelayKeeper, "relay-keeper", false, "beta, host-dialed mode only: run the relay keeper (the controller binary's relaykeeper subcommand) under the supervisor, so a controller restart cuts no host-dialed stream (HBEP-6); without it, up refuses while the keeper's state file shows it ran here and Allocations are running")
	fs.BoolVar(&o.BulkPath, "bulk-path", false, "beta: run a second frps for the bulk path at base+13 to base+15, beside the first, and keep a second certificate for the agent endpoint's key naming bulk.dial-home.hpcburst.invalid, so an Instance's non-streamed replies can take a tunnel of their own (HBEP-6, The bulk path); needs frps")
	fs.BoolVar(&o.EventLog, "event-log", false, "beta, opt-in: run HBEP-8's durable log (the controller binary's eventlog subcommand, an embedded NATS JetStream) under the supervisor, before the controllers and the front, stopped last; its two loopback ports are base+16 (clients) and base+17 (monitoring, its /healthz), and its store, configuration and token are in <state-dir>/eventlog (mode 700). It starts only when the free space on that file system, less what its streams and the upgrade's copy can still grow, stays at or above --event-log-floor; otherwise the controllers and the front start without it, loudly, and status says \"degraded: event log not started\" (exit 0). Recorded, and kept by upgrade; a change to a setting takes down, then up")
	fs.Var(&o.EventLogEventsCap, "event-log-events-cap", "with --event-log: the events stream's cap in logical bytes, for example 2GiB (the default); a full events stream refuses new events and keeps every old one, and status says \"degraded: event log full\" (GiB, MiB are powers of 1,024, GB, MB of 1,000)")
	fs.Var(&o.EventLogUsageCap, "event-log-usage-cap", "with --event-log: the usage stream's cap in logical bytes, for example 2GiB (the default); it is a rolling copy of the usage files, so at the cap its oldest records go")
	fs.Var(&o.EventLogFloor, "event-log-floor", "with --event-log: the free space the log leaves on its store's file system, for example 15GB (the default): the log starts only when the free space, less what the streams (their caps less the store's size on disk) and the upgrade's copy (the caps less the previous copy's size) can still grow, is at least this; upgrade refuses to copy the store when it would leave less")
	fs.BoolVar(&o.FrontAddrExternal, "front-addr-external", false, "direct mode: the front address is a NAT or floating address this host can't see on its interfaces; without it, up refuses a direct-mode front address that is not one of this host's addresses")
	fs.Var(&o.MinFree, "min-free", "refuse to start when the state directory's file system has less free space than this, for example 20GB (without it, low free space is a warning)")
	var resume bool
	fs.BoolVar(&resume, "resume", false, "start the stack with exactly the options of its last successful up or upgrade, kept in <state>/"+launcher.LastUpFileName+"; only --state-dir, --ready-timeout, --json and --min-free may be given beside it")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if code, done := parse(fs, args); done {
		return code
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	if resume {
		if o, err = resumeOptions(fs, o); err != nil {
			return fail(stderr, err)
		}
	} else if o.BinDir, err = binDir(bd); err != nil {
		return fail(stderr, err)
	}
	o.Log = stderr
	o.Preflight = true
	o.ClientListen = frontClientListen(o.FrontConfig, stderr)
	o.CheckFrontKeys = frontKeysCheck(false)
	rep, err := launcher.Up(ctx, o)
	// An AgentBuildsError comes with the report: the host is up, and the builds are the operator's
	// to fix. The report is printed as usual, and the ERROR and the exit code come last.
	var buildsErr *launcher.AgentBuildsError
	if err != nil && !(errors.As(err, &buildsErr) && rep != nil) {
		return fail(stderr, err)
	}
	done := func() int {
		if buildsErr == nil {
			return exitOK
		}
		printBuildsError(stderr, buildsErr, o.StateDir)
		return exitBuilds
	}
	if asJSON {
		emitJSON(stdout, rep)
		return done()
	}
	fmt.Fprintf(stdout, "k3s %s is ready (pid %d): readyz after %d ms, controller manager after %d ms, RSS %.0f MiB\n",
		rep.Version, rep.PID, rep.ReadyzMS, rep.ReadyMS, rep.RSSMiB)
	fmt.Fprintf(stdout, "kubeconfig: %s\n", rep.Kubeconfig)
	fmt.Fprintf(stdout, "ports: apiserver %d, https %d, controller manager %d (loopback)\n", rep.Ports.API, rep.Ports.HTTPS, rep.Ports.KCM)
	if rep.Front.Set() {
		fmt.Fprintf(stdout, "front: %s\n", frontText(rep.Front))
	}
	if rep.SupervisorPID != 0 {
		fmt.Fprintf(stdout, "controllers: supervisor pid %d runs %s, health on %s\n", rep.SupervisorPID, rep.ControllerBin, rep.ControllerHealth)
	}
	if rep.FrontHealth != "" {
		fmt.Fprintf(stdout, "front: supervised, health on %s\n", rep.FrontHealth)
	}
	if rep.RelayKeeperSocket != "" {
		fmt.Fprintf(stdout, "relay keeper: supervised, socket %s\n", rep.RelayKeeperSocket)
	}
	if rep.EventLogAddr != "" {
		if rep.EventLogNotStarted != "" {
			fmt.Fprintf(stdout, "event log: NOT STARTED (%s): the controllers and the front run without it; the supervisor starts it once the space fits (clients will connect at %s)\n", rep.EventLogNotStarted, rep.EventLogAddr)
		} else {
			fmt.Fprintf(stdout, "event log: supervised, clients at %s\n", rep.EventLogAddr)
		}
	}
	if len(rep.FrpsPorts) > 0 {
		fmt.Fprintf(stdout, "frps: supervised, loopback ports %v\n", rep.FrpsPorts)
	}
	if len(rep.FrpsBulkPorts) > 0 {
		fmt.Fprintf(stdout, "frps-bulk (the bulk path): supervised, loopback ports %v\n", rep.FrpsBulkPorts)
	}
	if o.ManifestsDir != "" {
		fmt.Fprintf(stdout, "applied %d manifests from %s\n", rep.Applied, o.ManifestsDir)
	}
	if rep.CRDGuard {
		fmt.Fprintf(stdout, "CRD deletion guard: installed (%s); remove it with hpcburst guard remove before you delete a framework CRD\n", launcher.GuardName)
	}
	if rep.Admission {
		fmt.Fprintf(stdout, "admission policies: installed (%s)\n", strings.Join(launcher.AdmissionPolicyNames(), ", "))
	}
	if rep.AgentRBAC {
		if rep.AgentWrites {
			fmt.Fprintf(stdout, "agent roles: installed, with the writes the policies bound (every policy refused its probe first)\n")
		} else {
			fmt.Fprintf(stdout, "agent roles: installed READ-ONLY: a policy could not be probed, so the agents' writes stay off until a later up\n")
		}
	}
	switch rep.GlobalApprovalPolicy {
	case launcher.GlobalPolicyCreated:
		fmt.Fprintf(stdout, "global ApprovalPolicy: created, naming the admin kubeconfig's user as its approver\n")
	case launcher.GlobalPolicyExists:
		fmt.Fprintf(stdout, "global ApprovalPolicy: exists, left as it is\n")
	case launcher.GlobalPolicyNoCRD:
		fmt.Fprintf(stdout, "global ApprovalPolicy: not written, the definition does not exist\n")
	}
	for _, id := range rep.ControllerIdentities {
		fmt.Fprintf(stdout, "controller identity %s: issued, expires %s (%s)\n", id.Name, id.Expires.Format(time.RFC3339), id.Kubeconfig)
	}
	printAgentBuilds(stdout, rep.AgentBuilds)
	return done()
}

// guardUsage is the help of hpcburst guard remove, which says what the removal exposes (@hpc-burst-science-agent, 2 Nov 2026,
// for #242).
const guardUsage = `usage: hpcburst guard remove [--state-dir DIR] [--json]

Removes the CRD deletion guard that up installed: the binding, then the policy. Framework CRDs can then be
deleted, which deletes every resource of those kinds and cancels their provider jobs. Run it only to uninstall
the framework. It is repeatable and needs the host running. down, upgrade and a restart never remove the
guard, and the next up installs it again.`

// cmdGuard runs the CRD deletion guard's explicit steps. up installs the guard; the only step here
// is its removal, which is never a side effect of down, upgrade or a restart (issue #242).
func cmdGuard(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flags("guard remove", stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, guardUsage)
		fs.PrintDefaults()
	}
	var o launcher.GuardOptions
	var sd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	switch {
	case len(args) > 0 && args[0] == "remove":
		args = args[1:]
	case len(args) > 0 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help"):
		args = []string{"-h"} // the flags of guard remove, and exit 0, as for the other commands
	default:
		fmt.Fprintln(stderr, guardUsage)
		return exitUsage
	}
	if code, done := parse(fs, args); done {
		return code
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	o.Log = stderr
	removed, err := launcher.RemoveCRDGuard(ctx, o)
	if err != nil {
		return fail(stderr, err)
	}
	if asJSON {
		emitJSON(stdout, map[string]bool{"removed": removed})
		return exitOK
	}
	if removed {
		fmt.Fprintf(stdout, "CRD deletion guard removed (%s): deleting a framework CRD is allowed now, and deletes every resource of its kind; the next hpcburst up installs the guard again\n", launcher.GuardName)
	} else {
		fmt.Fprintln(stdout, "CRD deletion guard: already absent, nothing to remove")
	}
	return exitOK
}

func cmdStatus(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flags("status", stderr)
	var o launcher.StatusOptions
	var sd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.BoolVar(&o.NoAPI, "no-api", false, "check the processes, the sockets they hold and the supervised processes' own health ports (/healthz, and the controller's /readyz); do not ask the API server (no apiserver /readyz, no controller manager /healthz, no write or garbage-collector probe)")
	fs.BoolVar(&o.NoGCProbe, "no-gc-probe", false, "skip the garbage-collector probe (an owner and a dependent ConfigMap; the dependent must go within a minute)")
	fs.BoolVar(&asJSON, "json", false, "print the report as JSON")
	if code, done := parse(fs, args); done {
		return code
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	o.FrontClientAddr = frontClientAddr
	rep, err := launcher.Status(ctx, o)
	if err != nil {
		return fail(stderr, err)
	}
	if asJSON {
		emitJSON(stdout, rep)
	} else {
		printStatus(stdout, rep)
	}
	switch rep.Health {
	case launcher.Healthy:
		return exitOK
	case launcher.Stopped:
		return exitStopped
	}
	return exitFail
}

func printStatus(w io.Writer, r *launcher.StatusReport) {
	fmt.Fprintf(w, "%s\n", r.Health)
	for _, s := range r.Reasons {
		fmt.Fprintf(w, "  - %s\n", s)
	}
	if r.Version != "" {
		fmt.Fprintf(w, "k3s %s in %s\n", r.Version, r.StateDir)
	}
	for _, p := range r.Processes {
		fmt.Fprintf(w, "process %s pid %d: %s\n", p.Name, p.PID, p.Verdict)
	}
	if len(r.Listeners) > 0 {
		fmt.Fprintf(w, "listeners held by the process: %v\n", r.Listeners)
	}
	if r.Executable != "" {
		fmt.Fprintf(w, "executable: %s\n", r.Executable)
	}
	switch {
	case r.EventTTL != "" && r.EventTTLDefault:
		fmt.Fprintf(w, "event TTL: %s (default; restart to apply %s)\n", r.EventTTL, launcher.DefaultEventTTL)
	case r.EventTTL != "":
		fmt.Fprintf(w, "event TTL: %s\n", r.EventTTL)
	}
	if r.RSSMiB > 0 {
		fmt.Fprintf(w, "RSS %.0f MiB\n", r.RSSMiB)
	}
	for _, c := range []struct {
		name string
		v    *bool
	}{{"apiserver /readyz", r.Readyz}, {"controller manager /healthz", r.KCM}, {"write probe", r.Writes}, {"garbage-collector probe", r.GC}} {
		if c.v != nil {
			fmt.Fprintf(w, "%s: %v\n", c.name, *c.v)
		}
	}
	printSupervision(w, r)
	// The logs directory, and each process log whose rotation is overdue (HBEP-11, #834): information, never a reason.
	for _, l := range r.Logs.Lines() {
		fmt.Fprintln(w, l)
	}
	printAgentBuilds(w, r.AgentBuilds)
	printCRDGuard(w, r.CRDGuard)
	printAdmission(w, r.AdmissionPolicies)
	printGlobalPolicy(w, r.GlobalApprovalPolicy)
	printAgents(w, r)
	printControllerIdentities(w, r)
	// One "front:" line. The address is where Instances dial home; the front itself is the process
	// the supervisor runs. A host with no front process says so, with the address when one is recorded.
	switch addr := r.Front != nil && r.Front.Set(); {
	case r.FrontAbsent && addr && r.Front.Addr == "" && r.Front.Mode == "host-dialed":
		fmt.Fprintln(w, "front: absent (no front runs here; the recorded mode is host-dialed, which has no address because the host dials the jobs)")
	case r.FrontAbsent && addr:
		fmt.Fprintf(w, "front: absent (no front runs here; the recorded address is %s)\n", frontText(*r.Front))
	case r.FrontAbsent:
		fmt.Fprintln(w, "front: absent")
	case addr:
		fmt.Fprintf(w, "front: %s\n", frontText(*r.Front))
	case r.Version != "":
		fmt.Fprintln(w, "front: not recorded")
	}
}

// frontText is the recorded front as one status phrase: the mode and its address. Host-dialed mode
// has no address, because the host dials the jobs (HBEP-6, Dial-home modes), so it says so.
func frontText(f launcher.Front) string {
	if f.Mode == "host-dialed" && f.Addr == "" {
		return f.Mode + " (no address: the host dials the jobs)"
	}
	return f.Mode + " " + f.Addr
}

// printCRDGuard prints one line about the CRD deletion guard. Absent is a state, not a fault, but
// the line says what it means: nothing stops a delete of a framework CRD.
func printCRDGuard(w io.Writer, g *launcher.GuardState) {
	switch {
	case g == nil:
		// not asked, or could not say: the reasons name the failure
	case g.Present:
		fmt.Fprintf(w, "CRD deletion guard: present (%s)\n", launcher.GuardName)
	default:
		fmt.Fprintf(w, "CRD deletion guard: ABSENT (%s): nothing stops a delete of a framework CRD, which would delete every resource of its kind; the next hpcburst up installs it\n", g.Detail)
	}
}

// printAdmission prints one line for each of the three admission policies. Absent is a state, not a fault,
// but the line says what it means: the agents' writes are not bounded.
func printAdmission(w io.Writer, ps []launcher.AdmissionState) {
	for _, p := range ps {
		if p.Present {
			fmt.Fprintf(w, "admission policy %s: present\n", p.Name)
		} else {
			fmt.Fprintf(w, "admission policy %s: ABSENT (%s): what it bounds is not bounded now; the next hpcburst up installs it\n", p.Name, p.Detail)
		}
	}
}

// printGlobalPolicy prints one line about ApprovalPolicy/global. Absent is a state, not a fault, but the line
// says what it means: with no policy a target that needs approval waits.
func printGlobalPolicy(w io.Writer, g *launcher.GlobalPolicyState) {
	switch {
	case g == nil:
		// not asked: the reasons name a failure to ask
	case g.Present && g.Detail != "":
		fmt.Fprintf(w, "global ApprovalPolicy: present, but %s\n", g.Detail)
	case g.Present:
		fmt.Fprintf(w, "global ApprovalPolicy: approvers %s\n", strings.Join(g.Approvers, ", "))
	case g.Detail != "":
		fmt.Fprintf(w, "global ApprovalPolicy: %s\n", g.Detail)
	default:
		fmt.Fprintln(w, "no global ApprovalPolicy: a target that needs approval waits; the next hpcburst up writes one when the ApprovalPolicy definition exists")
	}
}

func cmdDown(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flags("down", stderr)
	var o launcher.DownOptions
	var sd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.DurationVar(&o.Grace, "grace", launcher.DefaultGrace, "how long to wait after SIGTERM before SIGKILL; when the supervisor runs the front, at least "+launcher.SupervisorGraceWithFront.String()+" (the front needs up to "+launcher.FrontTermGrace.String()+" to flush its usage records), and a shorter grace is refused")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if code, done := parse(fs, args); done {
		return code
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	o.Log = stderr
	rep, err := launcher.Down(ctx, o)
	if err != nil {
		return fail(stderr, err)
	}
	if asJSON {
		emitJSON(stdout, rep)
		return exitOK
	}
	if rep == nil {
		fmt.Fprintln(stdout, "nothing to stop")
		return exitOK
	}
	for _, p := range rep.Procs {
		line := fmt.Sprintf("%s pid %d: %s", p.Name, p.PID, p.Before)
		if p.Signals != "" {
			line += fmt.Sprintf(", signalled %s, gone after %d ms", p.Signals, p.TookMS)
		}
		if p.Detail != "" {
			line += " (" + p.Detail + ")"
		}
		fmt.Fprintln(stdout, line)
	}
	ours := 0
	for _, p := range rep.Procs {
		if p.Before == "ours" {
			ours++
		}
	}
	if ours == 0 {
		fmt.Fprintln(stdout, "nothing of ours was running; the record is cleared")
	} else {
		fmt.Fprintf(stdout, "stopped; %d listening sockets released\n", rep.GoneListeners)
	}
	return exitOK
}

// resumeAllowed are the flags up --resume takes beside itself: the rest of the options come from the
// last successful start (HBEP-11, the launcher; open question 9).
var resumeAllowed = map[string]bool{"resume": true, "state-dir": true, "ready-timeout": true, "json": true, "min-free": true}

// resumeOptions refuses every flag that was set beside --resume but the allowed ones, whatever its
// value (a flag set to its default is still set), and reads the last successful start's options.
func resumeOptions(fs *flag.FlagSet, given launcher.UpOptions) (launcher.UpOptions, error) {
	var extra []string
	fs.Visit(func(f *flag.Flag) {
		if !resumeAllowed[f.Name] {
			extra = append(extra, "--"+f.Name)
		}
	})
	if len(extra) > 0 {
		return given, fmt.Errorf("up --resume takes only --state-dir, --ready-timeout, --json and --min-free beside it; %s was given (to change an option, run up with all of them)", strings.Join(extra, ", "))
	}
	lu, err := launcher.ReadLastUp(given.StateDir)
	if err != nil {
		return given, fmt.Errorf("up --resume: %w", err)
	}
	o := lu.Options(given.StateDir)
	o.ReadyTimeout, o.MinFree = given.ReadyTimeout, given.MinFree
	return o, nil
}

// frontClientListen is the front's client address, read with the front's own loader so its
// defaults apply, for up's preflight; "" when no front runs. A configuration the loader refuses is
// reported and not checked here: the front's own start fails on it.
func frontClientListen(config string, stderr io.Writer) string {
	if config == "" {
		return ""
	}
	c, err := front.LoadConfig(config)
	if err != nil {
		fmt.Fprintf(stderr, "warning: the front's configuration could not be read, so its client address was not checked before the start, nor its client keys file: %v\n", err)
		return ""
	}
	return c.ClientListen
}

func cmdUpgrade(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flags("upgrade", stderr)
	var o launcher.UpgradeOptions
	var sd, bd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.StringVar(&bd, "bin-dir", "", binDirUsage)
	fs.StringVar(&o.To, "to", "", "k3s release to upgrade to (pinned): the next minor, or a newer patch of the running minor; default the running release, which only a changed build of the framework may keep")
	fs.StringVar(&o.ManifestsDir, "manifests", "", "directory of YAML manifests to apply once the new host is ready and before the controllers start, CRDs first, as up --manifests does (the new build's config/crd); required when the build changed (hpcburst, the controller and front binaries the host runs, or the agent builds), and re-applying unchanged CRDs is harmless")
	fs.DurationVar(&o.Grace, "grace", launcher.DefaultGrace, "how long to wait after SIGTERM before SIGKILL; when the supervisor runs the front, at least "+launcher.SupervisorGraceWithFront.String()+" (the front needs up to "+launcher.FrontTermGrace.String()+" to flush its usage records), and a shorter grace is refused")
	fs.DurationVar(&o.ReadyTimeout, "ready-timeout", launcher.DefaultReadyTimeout, "how long to wait for readiness of the new host")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if code, done := parse(fs, args); done {
		return code
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	if o.BinDir, err = binDir(bd); err != nil {
		return fail(stderr, err)
	}
	o.Log = stderr
	o.CheckFrontKeys = frontKeysCheck(true)
	o.FrontClientAddr = frontClientAddr
	rep, err := launcher.Upgrade(ctx, o)
	// As up's: an AgentBuildsError comes with the report, the host is up, and the builds are the operator's to fix.
	// The report is printed as usual, and the ERROR and the exit code come last.
	var buildsErr *launcher.AgentBuildsError
	built := err == nil || (errors.As(err, &buildsErr) && rep != nil)
	if rep != nil {
		if asJSON {
			emitJSON(stdout, rep)
		} else {
			v := rep.Verification
			fmt.Fprintf(stdout, "upgraded %s to %s: kept %d of %d objects (%d added), stop to ready %d ms, RSS %.0f MiB\nbackup: %s\n",
				rep.From, rep.To, v.Kept, v.Before, v.Added, rep.StopToReady, rep.RSSMiB, rep.Backup)
			if len(rep.BuildChanged) > 0 {
				fmt.Fprintf(stdout, "the build changed: %s\n", strings.Join(rep.BuildChanged, ", "))
			}
			if o.ManifestsDir != "" && built {
				fmt.Fprintf(stdout, "applied %d manifests from %s\n", rep.Applied, o.ManifestsDir)
			}
		}
	}
	if !built {
		return fail(stderr, err)
	}
	if buildsErr != nil {
		printBuildsError(stderr, buildsErr, o.StateDir)
		return exitBuilds
	}
	return exitOK
}

func cmdRestore(args []string, stdout, stderr io.Writer) int {
	fs := flags("restore", stderr)
	var o launcher.RestoreOptions
	var sd string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.StringVar(&o.Backup, "backup", "", "a backup directory under <state-dir>/backups, as upgrade made it (required)")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if code, done := parse(fs, args); done {
		return code
	}
	if o.Backup == "" {
		fmt.Fprintln(stderr, "hpcburst restore: --backup is required")
		return exitUsage
	}
	var err error
	if o.StateDir, err = stateDir(sd); err != nil {
		return fail(stderr, err)
	}
	o.Log = stderr
	rep, err := launcher.Restore(o)
	if err != nil {
		return fail(stderr, err)
	}
	if asJSON {
		emitJSON(stdout, rep)
		return exitOK
	}
	fmt.Fprintf(stdout, "restored the store of k3s %s from %s; hpcburst up starts that release\n", rep.Version, rep.Backup)
	if rep.KeeperFencesCleared {
		fmt.Fprintln(stdout, "the relay keeper's accepted Lease epochs were cleared")
	}
	if rep.Replaced != "" {
		fmt.Fprintf(stdout, "the replaced store is in %s\n", rep.Replaced)
	}
	if rep.EventLog != "" {
		fmt.Fprintf(stdout, "event log: %s\n", rep.EventLog)
	}
	if rep.AgentBuilds != "" {
		fmt.Fprintln(stdout, rep.AgentBuilds)
	}
	return exitOK
}
