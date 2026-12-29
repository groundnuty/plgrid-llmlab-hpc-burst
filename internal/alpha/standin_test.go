package alpha

// The stand-in proof of the live steps (issue #245): the LIVE steps (liveRun),
// over the real stack on this host (hpcburst up: k3s, the controller, frps and
// the front, the real hb-agent in the job with the engine double as its
// engine), against a stand-in cluster: the fake Slurm in run mode behind the
// rehearsal's sshd, reached by the system ssh. Each row's own verdict judges
// what the steps saw, through Run, on a scaled clock (Row.Timing) so that a
// row ends within a 20-minute hold. It proves the wiring, not a cluster.
//
// It runs only with HPCBURST_ALPHA_STANDIN=1, so go test ./... skips it; with
// that set, a missing piece fails the test. It needs what the rehearsal needs
// (hack/rehearsal.sh): the four binaries in HPCBURST_REHEARSAL_BIN, k3s in
// HPCBURST_BIN_DIR, the pinned frp (HPCBURST_FRP_DIR), and OpenSSH. Run each
// test under launcher.lock and a memory cap (docs/development.md). Ports:
// issue #245's block, 29700-29719 (the launcher's 29700-29712, the client
// 29713, the dial-home listener 29714).

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/enginedouble"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/stage"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/linkemu"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/obscheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// envStandIn is the stand-in proof's gate.
const envStandIn = "HPCBURST_ALPHA_STANDIN"

// standInPorts are issue #245's block.
var standInPorts = stack.Ports{Base: 29700, ClientAddr: "127.0.0.1:29713", DialHomeListen: "127.0.0.1:29714"}

// The stand-in's clocks. The handover and the no-overlap rows: the
// rehearsal's 7-minute lease, a 90 s deadline and a 30 s drainMargin (a 2-minute
// drain window, the profile's 10-minute drainWindow being longer), a 30 s
// handoverMargin and a 4-minute health.startTimeout: a lead of 6 min 30 s. The
// no-overlap row's idle limit is 10 s, and up to a minute counts as short.
var standInPair = Timing{MaxRequestDuration: 90 * time.Second, DrainMargin: 30 * time.Second, HandoverMargin: 30 * time.Second,
	StartTimeout: 4 * time.Minute, IdleLimit: 10 * time.Second, MaxIdleLimit: time.Minute}

// The tunnel row: a 75 s deadline, a 5-minute hour (traffic for 5 min 5 s),
// requests of about a minute near it, a 30 s idle stretch, a look at least
// every 30 s, and a 12-minute lease, so that the hour ends before the drain
// start, which the one-job end puts a minute early (LatestReady: 12 min less
// 1 min 45 s less 5 min 5 s, over 5 minutes). The large requests (issue #224)
// are prompts of 128 KiB from one sender that pauses 250 ms after each reply,
// to keep the stand-in's load on this host light.
var standInTunnel = Timing{MaxRequestDuration: 75 * time.Second, DrainMargin: 30 * time.Second, HandoverMargin: 30 * time.Second,
	StartTimeout: 4 * time.Minute, TunnelHour: 5*time.Minute + 5*time.Second, Hour: 5 * time.Minute, NearDeadline: time.Minute, LongFloor: 33750 * time.Millisecond,
	MinIdleGap: 30 * time.Second, MaxSampleGap: 30 * time.Second,
	UploadBody: 128 << 10, UploadStreams: 1, UploadPause: 250 * time.Millisecond}

// Row A on plgrid-now (issue #376): the pair's scaled margins, a long stream of 3,000 tokens (a minute at the engine
// double's 50 tokens a second, under the 90 s deadline), and a 14-minute lease, so that the stream and the worker restart
// all come before the deployment's planned end, a minute before the drain start (12 minutes in: the drain window is 2
// minutes).
var standInNow = Timing{MaxRequestDuration: 90 * time.Second, DrainMargin: 30 * time.Second, HandoverMargin: 30 * time.Second,
	StartTimeout: 4 * time.Minute, ServeTokens: 3000}

// standInKeeper is the keeper row's stand-in clock: row A's, with the request deadline of the live 5 minutes, so that a stream of the window's length
// (two minutes and forty seconds and more) is under it.
var standInKeeper = Timing{MaxRequestDuration: 5 * time.Minute, DrainMargin: 30 * time.Second, HandoverMargin: 30 * time.Second,
	StartTimeout: 4 * time.Minute, ServeTokens: 3000}

// standInNowEngine is row A's engine double: the stand-in's token delay, and no prefix-cache counter lines, so that two
// engine gauges are not reported (HBEP-8, Unknown samples: not_reported) and the gauge check takes the double's set
// (obscheck.DoubleNotReported), as the rehearsal's part 3 does (part3EngineModes); a live row takes a real vLLM's, none.
const standInNowEngine = "token-delay=" + "20ms" + ",no-prefix-cache-metrics"

// standInFrontLabel says where the stand-in's front ran (issue #224): this
// development host, its note saying the run reached no cluster.
const standInFrontLabel = "the development host, outside Cyfronet's network (stand-in run, no cluster)"

// standInTokenDelay is the engine double's time per token: 50 tokens a second
// a stream, above the 20 the tunnel row's streams need.
const standInTokenDelay = 20 * time.Millisecond

// standInQOS is the no-overlap row's Provider QOS on the stand-in cluster, one
// GPU per user as Helios's now; partQOS is the partition's own, 2,000 jobs
// per user as Helios's plgrid (the shape of PR #247's rehearsal part 3).
const (
	standInQOS     = "example-now"
	standInPartQOS = "example-part"
	// standInOneJobQOS is row B's partition QOS on the stand-in: plgrid-now's one submitted job and one GPU per user.
	standInOneJobQOS = "example-onejob"
)

// standInRow is the row on the stand-in: the scaled clock and lease, and the
// stand-in cluster's partition and QOS in place of the real ones, which its
// verdict checks the cluster's record against.
func standInRow(t *testing.T, name string) Row {
	r, ok := RowByName(name)
	if !ok {
		t.Fatalf("no row %s", name)
	}
	// A row under a QOS (Helios's now) runs under the stand-in's one-GPU QOS.
	qos := r.QOS
	r.Partition, r.QOS = stack.Partition, ""
	if qos != "" {
		r.QOS = standInQOS
	}
	switch {
	case strings.HasPrefix(name, "tunnel-hour-"):
		r.Timing, r.Lease = standInTunnel, 12*time.Minute
	case name == "alpha-athena-now-serve", IsRouterRow(name):
		r.Timing, r.Lease = standInNow, 14*time.Minute
	case name == BetaKeeperName:
		// The keeper row holds a stream across a controller restart, whose outcome takes about 35 s: a request deadline of the live 5 minutes, and a
		// lease that holds the stream and the restart before the drain start.
		r.Timing, r.Lease = standInKeeper, 20*time.Minute
	case name == "alpha-athena-now-nooverlap":
		// Row B: the pair's clock and lease, and each job's start wait scaled to 2 minutes, so that a successor held past it
		// ends the stand-in in minutes (TestStandInNowNoOverlapSecondHeld).
		r.Timing, r.Lease, r.StartWait = standInPair, 7*time.Minute, 2*time.Minute
	default:
		r.Timing, r.Lease = standInPair, 7*time.Minute
	}
	return r
}

// standInBinaries are what the stand-in runs, as the rehearsal's harness finds them.
func standInBinaries(t *testing.T) stack.Binaries {
	t.Helper()
	dir := os.Getenv("HPCBURST_REHEARSAL_BIN")
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	b := stack.Binaries{HPCBurst: filepath.Join(dir, "hpcburst"), Controller: filepath.Join(dir, "hpcburst-controller"),
		Front: filepath.Join(dir, "hpcburst-front"), Agent: filepath.Join(dir, "hb-agent"), K3sDir: os.Getenv("HPCBURST_BIN_DIR"), Repo: repo}
	b.Frps, b.Frpc = testenv.FrpBinaries(t)
	if m := b.Missing(); len(m) > 0 {
		t.Fatalf("%s=1 but these binaries are missing (HPCBURST_REHEARSAL_BIN, HPCBURST_BIN_DIR, HPCBURST_FRP_DIR): %v", envStandIn, m)
	}
	return b
}

// standInWorld is the stand-in cluster and the stack's objects for a row.
func standInWorld(t *testing.T, row Row) world {
	t.Helper()
	w, _ := standInWorldShaped(t, row, nil)
	return w
}

// standInDirect is the stand-in's dial-home in direct mode: the front's
// dial-home listener on loopback, which the fake job reaches as a node would.
var standInDirect = stack.DialHome{Mode: "direct", Addr: standInPorts.DialHomeListen}

// standInHostDialed is the stand-in's dial-home in host-dialed mode (HBEP-6,
// Dial-home modes): no address, no key; the controller's relays reach the job
// through the stand-in's login node, over the fake Slurm's srun -u --overlap
// steps, as alpha's host reaches Helios and Athena.
var standInHostDialed = stack.DialHome{Mode: "host-dialed"}

// inMode is a stand-in world in another dial-home mode: host-dialed has no
// dial-home listener for the nodes, so the front's stays at its loopback
// default, base+7.
func inMode(w world, dh stack.DialHome) world {
	w.dh = dh
	if dh.Mode != "direct" {
		w.ports.DialHomeListen = ""
	}
	return w
}

// standInWorldShaped is standInWorld with a change to the cluster's shape, and the cluster.
func standInWorldShaped(t *testing.T, row Row, reshape func(*stack.ClusterShape)) (world, *stack.Cluster) {
	t.Helper()
	b := standInBinaries(t)
	rehearsal.RequireTools(t)
	dir := stack.ShortDir(t)
	tm := row.Clock()
	stm := stack.Timing{Lease: string(*minutes(row.Lease)), MaxRequest: tm.MaxRequestDuration.String(), DrainMargin: tm.DrainMargin.String(),
		DrainWindow: "10m", HandoverMargin: tm.HandoverMargin.String(), StopGrace: "5s", AgentTimeout: "20s", StartTimeout: tm.StartTimeout.String()}
	// Job IDs of this process's own: the worker fault finds the job's processes by
	// SLURM_JOB_ID, and other agents' fake clusters on this host number from 1001.
	shape := stack.ClusterShape{FirstJobID: 10_000_000 + 8*os.Getpid()}
	arch := stack.CPUArch(t)
	prof := stack.BatchProfile(arch, stm)
	prov := stack.BatchProvider("")
	if row.QOS != "" {
		shape.Partitions = []fakeslurm.Partition{{Name: stack.Partition, GPUOnly: true, QOS: standInPartQOS}}
		shape.QOS = []fakeslurm.QOS{{Name: standInPartQOS, MaxSubmitPerUser: fakeslurm.Cap(2000)},
			{Name: row.QOS, MaxSubmitPerUser: fakeslurm.Cap(1), MaxGPUsPerUser: fakeslurm.Cap(1)}}
		prof.Spec.Partitions[0].QOS = standInPartQOS
		prof.Spec.QOS = []v1alpha1.QOSProfile{{Name: standInPartQOS, MaxSubmitPerUser: stack.Ptr(int32(2000))},
			{Name: row.QOS, MaxSubmitPerUser: stack.Ptr(int32(1)), MaxGPUsPerUser: stack.Ptr(int32(1))}}
		prov.Spec.QOS = row.QOS
	}
	if row.Name == "alpha-athena-now-nooverlap" {
		// plgrid-now's one-job slot as athena-now.yaml types it (the plan's gap (e) on #376): a partition QOS of one
		// submitted job and one GPU per user, and no Provider QOS, so the controller takes the one-slot path from the
		// QOS's count. Part 3's one-slot fake is the model (internal/rehearsal/scenario, oneSlotDep).
		shape.Partitions = []fakeslurm.Partition{{Name: stack.Partition, GPUOnly: true, QOS: standInOneJobQOS}}
		shape.QOS = []fakeslurm.QOS{{Name: standInOneJobQOS, MaxSubmitPerUser: fakeslurm.Cap(1), MaxGPUsPerUser: fakeslurm.Cap(1)}}
		prof.Spec.Partitions[0].QOS = standInOneJobQOS
		prof.Spec.QOS = []v1alpha1.QOSProfile{{Name: standInOneJobQOS, MaxSubmitPerUser: stack.Ptr(int32(1)), MaxGPUsPerUser: stack.Ptr(int32(1))}}
	}
	if reshape != nil {
		reshape(&shape)
	}
	cl := stack.StartCluster(t, dir, shape, enginedouble.Install, nil)
	creds := filepath.Join(dir, "provider-ssh")
	var link *linkemu.Link
	if row.Name == BetaBulkName {
		// The bulk row reads a stall on the path: S17's link in its fair mode (48 MB/s each way, a 2.3 ms round trip) sits where S17 put it in host-dialed
		// mode, on the relays' ssh to the login node, as the rehearsal's rig puts it (bulk_test.go). Without it the loopback would show no stall.
		var addr string
		addr, link = stack.StartLink(t, cl.Login.Addr())
		if err := cl.Login.WriteCredentialsVia(creds, addr); err != nil {
			t.Fatal(err)
		}
	} else if err := cl.Login.WriteCredentials(creds); err != nil {
		t.Fatal(err)
	}
	prov.Spec.CredentialsRef = &v1alpha1.CredentialsReference{File: creds}
	ctl := filepath.Join(dir, "ctl")
	if err := os.Mkdir(ctl, 0o700); err != nil {
		t.Fatal(err)
	}
	if (row.Name == "alpha-athena-now-serve" || row.Name == BetaRouterName || row.Name == BetaKeeperName || row.Name == BetaBulkName) && reshape == nil {
		// plgrid-now's one job per user: a replacement's job could only pend behind the run's.
		shape.Partitions = []fakeslurm.Partition{{Name: stack.Partition, GPUOnly: true, Slots: 1}}
	}
	if row.Name == "alpha-athena-now-serve" || row.Name == "alpha-athena-now-nooverlap" || row.Name == BetaRouterName || row.Name == BetaKeeperName || row.Name == BetaBulkName {
		// athena-now.yaml sends plgrid-now a sandbox, which the pre-staging row's helper stages.
		prof.Spec.Partitions[0].ImageFormat = v1alpha1.ImageFormatSandbox
	}
	hub := stack.StartHub(t)
	engine, notReported := "token-delay="+standInTokenDelay.String(), map[string]bool(nil)
	if row.Name == "alpha-athena-now-serve" || IsRouterRow(row.Name) || row.Name == BetaKeeperName {
		engine, notReported = standInNowEngine, obscheck.DoubleNotReported
	}
	if row.Name == BetaBulkName {
		// The bulk row's engine: 20 tokens a second (S17's streams), and a reply padded to 64 MiB for a request that asks for it, streamed or not.
		engine = "token-delay=" + BulkTokenDelay.String() + ",reply-bytes=" + strconv.Itoa(BulkReplyBytes)
	}
	md := stack.ServedDeployment(stm, v1alpha1.EnvVar{Name: "HB_ENGINE_DOUBLE", Value: engine})
	// As the live deployment's (steps_live_test.go, liveWorld): no over-allocation extra, which would add a job to the rows' counts.
	noExtra := int32(0)
	md.Spec.OverAllocation = &noExtra
	if strings.HasPrefix(row.Name, "tunnel-hour-") || row.Name == "alpha-athena-now-serve" || IsRouterRow(row.Name) || row.Name == BetaKeeperName {
		// The live deployment's context (steps_live_test.go), so that a large body (MinLargeBody) fits under it.
		for i, f := range md.Spec.Source.Served.Flags {
			if f.Name == "max-model-len" {
				md.Spec.Source.Served.Flags[i].Value = "32768"
			}
		}
	}
	// The router row runs the real Envoy of the pin, placed as an operator does with hack/fetch-envoy.sh --agent-builds, behind the
	// stack's --instance-router envoy.
	hostOpts := hostOptionsFor(row.Name)
	envoyBin := ""
	if IsRouterRow(row.Name) {
		envoyBin = testenv.EnvoyBinary(t)
	}
	double, match := DoubleObs{}, standInEngineMatch(t)
	place := func(h *stack.Host) {
		h.PlaceAgentBuild(arch)
		if envoyBin != "" {
			h.PlaceEnvoyBuild(arch, envoyBin)
		}
	}
	var shim *testShim
	if row.Name == BetaBulkName {
		// The bulk row runs as live does (issue #521, option (A)): the test shim in hb-agent's place in the stack's copy of an operator's agent
		// builds, the shipped agent staged by the harness, and the engine the shim's double. The fake Apptainer the cluster's PATH has is never
		// run: the shim names its own.
		shim = standInShim(t, b, arch)
		place = func(h *stack.Host) {
			copyBuilds(h, shim.builds)
			shim.place(h, arch)
		}
		double = DoubleObs{Name: "the engine double, run by the bulk row's test shim (internal/agent/enginedouble/shim)", Digest: shim.shimDigest}
		match = MatchesShimEngine(shim.shimDigest)
	}
	return world{
		name: "stand-in", bins: b, hostOpts: hostOpts, cpuArch: arch, double: double, link: link, shim: shim,
		place: place,
		dh:    standInDirect, ports: portsFor(row.Name, standInPorts),
		// The controller lists the checkpoint from the Hub double through HF_ENDPOINT, which up passes on to it.
		env:     stack.CleanEnv("HF_ENDPOINT=" + hub.URL),
		objects: []client.Object{prof, prov}, provider: stack.ProviderName, cluster: row.Cluster, qos: row.QOS, md: md, profile: prof.Spec,
		controlDir: ctl, hostLock: filepath.Join(dir, "host.lock"), matchEngine: match,
		gpuModel: prof.Spec.Partitions[0].GPUModel, notReported: notReported,
	}, cl
}

// standInEngineMatch tells the stand-in's engine among the job's processes: the fake Apptainer runs the engine
// double as itself, this test binary (os.Executable, through the symlink enginedouble.Install made), with the
// launch's arguments, each bound path rewritten to the host's. Only here may an argument differ from the launch's,
// and only a path for a path with the same text before its first "/" (a flag's name); the program must be this
// binary, and the count of arguments the launch's. A cluster's engine is matched by MatchesCommand alone.
func standInEngineMatch(t *testing.T) func(argv, command []string) bool {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		t.Fatal(err)
	}
	return func(argv, command []string) bool {
		if len(command) < 2 || len(argv) != len(command) || argv[0] != exe {
			return false
		}
		for i := 1; i < len(command); i++ {
			got, want := argv[i], command[i]
			if got == want {
				continue
			}
			gi, wi := strings.Index(got, "/"), strings.Index(want, "/")
			if gi < 0 || wi < 0 || got[:gi] != want[:wi] {
				return false
			}
		}
		return true
	}
}

// runStandIn runs one row's LIVE steps over the stand-in, through Run, and
// requires its verdict to pass.
func runStandIn(t *testing.T, name string) { runStandInIn(t, name, standInDirect) }

// runStandInIn is runStandIn in the dial-home mode dh.
func runStandInIn(t *testing.T, name string, dh stack.DialHome) {
	if os.Getenv(envStandIn) != "1" {
		t.Skipf("the stand-in proof of the live steps runs only with %s=1 (internal/alpha, standin_test.go)", envStandIn)
	}
	row := standInRow(t, name)
	id, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Row: row, StandIn: true, Out: filepath.Join(t.TempDir(), "out"), PendingMax: 2 * time.Minute, RunID: id, FrontLabel: standInFrontLabel,
		DialHomeMode: dh.Mode, DialHomeAddr: dh.Addr}
	t.Logf("%s: %s, dial-home mode %s", row.Name, cfg.Mode(), dh.Mode)
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	var st Steps = newLiveRun(t, cfg, inMode(standInWorld(t, row), dh))
	ctx, cancel := context.WithTimeout(context.Background(), cfg.PendingMax+20*time.Minute)
	defer cancel()
	failures, err := Run(ctx, cfg, st, rec, t.Logf)
	if err != nil {
		t.Fatalf("%s did not finish: %v", row.Name, err)
	}
	post, _ := os.ReadFile(filepath.Join(cfg.Out, PostsFile))
	t.Logf("%s's text to post:\n%s", row.Name, post)
	if want := watchResetsLine(st.WatchResets()); !strings.Contains(string(post), want) {
		t.Errorf("the text to post lacks %q", want)
	}
	if len(failures) > 0 {
		t.Fatalf("%s failed its verdict over the stand-in: %s", row.Name, Summary(failures))
	}
	record, err := os.ReadFile(filepath.Join(cfg.Out, RecordFile))
	if err != nil || !strings.Contains(string(record), "STAND-IN RUN") || strings.Contains(string(record), "LIVE RUN") {
		t.Errorf("the record does not say the run was a stand-in one (%v)", err)
	}
}

// holdSecondJob puts the run's second job on an admin hold as soon as the cluster shows it pending, until stop closes, so that it never
// starts: not when its predecessor's job ends either. The hold is what the scheduler can do to a job any day, and it is the one thing
// faked: everything else is the live steps over the real stack.
func holdSecondJob(t *testing.T, plat *fakeslurm.Platform, prefix string, stop <-chan struct{}) {
	t.Helper()
	done := make(chan struct{})
	t.Cleanup(func() { <-done })
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
			}
			var ours []fakeslurm.Job
			for _, j := range plat.Jobs() {
				if strings.HasPrefix(j.Name, prefix) {
					ours = append(ours, j)
				}
			}
			if len(ours) >= 2 && ours[1].State == fakeslurm.Pending {
				if err := plat.HoldAdmin(ours[1].ID); err != nil {
					t.Errorf("holding the second job: %v", err)
				}
				return
			}
		}
	}()
}

// secondHeldRun is what one run of a two-job row's LIVE steps over the stand-in, its second job held in the queue, ended with.
type secondHeldRun struct {
	row      Row
	cfg      Config
	cl       *stack.Cluster
	prefix   string
	failures []string
	err      error
	// stop is what the run's Close saw of the stack's own stop (standin_stop_test.go), apart from err.
	stop stackStop
}

// standInSecondHeld runs a two-job row's LIVE steps over the stand-in with its second job held in the queue: the first job runs through
// the real stack, the second never starts. wrapAPI, when not nil, wraps the run's API client (liveRun.wrapAPI). The run's Close keeps
// the stack's own stop apart from the run's error, for the caller to check before anything the scenario said (PR #317's review).
func standInSecondHeld(t *testing.T, name, what string, reshape func(*stack.ClusterShape), wrapAPI func(client.Client) client.Client, scenarioEnd func()) secondHeldRun {
	t.Helper()
	if os.Getenv(envStandIn) != "1" {
		t.Skipf("the stand-in proof of the live steps runs only with %s=1 (internal/alpha, standin_test.go)", envStandIn)
	}
	row := standInRow(t, name)
	id, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Row: row, StandIn: true, Out: filepath.Join(t.TempDir(), "out"), PendingMax: 2 * time.Minute, RunID: id, FrontLabel: standInFrontLabel}
	t.Logf("%s: %s, its second job held in the queue%s", row.Name, cfg.Mode(), what)
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	w, cl := standInWorldShaped(t, row, reshape)
	stop := make(chan struct{})
	holdSecondJob(t, cl.Plat, TagPrefix(id), stop)
	defer close(stop)
	lr := newLiveRun(t, cfg, w)
	lr.wrapAPI, lr.stop = wrapAPI, &stackStop{}
	var st Steps = lr
	if scenarioEnd != nil {
		st = scenarioThen{liveRun: lr, then: scenarioEnd}
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.PendingMax+20*time.Minute)
	defer cancel()
	failures, err := Run(ctx, cfg, st, rec, t.Logf)
	return secondHeldRun{row: row, cfg: cfg, cl: cl, prefix: TagPrefix(id), failures: failures, err: err, stop: *lr.stop}
}

// oneRanOneNever checks that one job of the run ran and one never started.
func (s secondHeldRun) oneRanOneNever(t *testing.T) {
	t.Helper()
	var ran, never int
	for _, j := range s.cl.Plat.Jobs() {
		if !strings.HasPrefix(j.Name, s.prefix) {
			continue
		}
		if j.Start.IsZero() {
			never++
		} else {
			ran++
		}
	}
	if ran != 1 || never != 1 {
		t.Errorf("%d jobs of the run ran and %d never started, want one of each", ran, never)
	}
}

// wroteNothing checks that the run wrote no record and no text to post.
func (s secondHeldRun) wroteNothing(t *testing.T, why string) {
	t.Helper()
	for _, f := range []string{PostsFile, RecordFile} {
		if _, err := os.Stat(filepath.Join(s.cfg.Out, f)); err == nil {
			t.Errorf("%s wrote %s", why, f)
		}
	}
}

// runStandInSecondHeld runs a two-job row's LIVE steps over the stand-in with its second job held in the queue (the delta review of
// PR 284, L1, L2 and L3): the first job runs through the real stack, the second never starts, and the row must end NOT RUN, with
// its line saying what was read of ReplacementLate, no record and no text to post. The stack's own stop is checked first: a failed
// close already turns this run's error into no NOT RUN (Run), and a stack left running must fail it too.
func runStandInSecondHeld(t *testing.T, name, wantLate string, reshape func(*stack.ClusterShape)) {
	s := standInSecondHeld(t, name, "", reshape, nil, nil)
	if err := s.stop.problem(); err != nil {
		t.Fatalf("the stack did not stop cleanly, whatever the run ended with: %v", err)
	}
	if len(s.failures) != 0 || !errors.Is(s.err, ErrSecondNotStarted) || !NotRun(s.row, s.err) {
		t.Fatalf("failures %v, err %v; want the NOT RUN of a second job that never started", s.failures, s.err)
	}
	note := NotRunNote(s.row, s.cfg.PendingMax, s.err)
	t.Logf("the marker would say: %s", strings.TrimSpace(note))
	if want := "ReplacementLate for its deployment: " + wantLate + ";"; !strings.Contains(note, want) {
		t.Errorf("note %q lacks %q", note, want)
	}
	s.wroteNothing(t, "a NOT RUN")
	s.oneRanOneNever(t)
}

// errAllocationList is the failure allocationListFails gives every LIST of Allocations.
var errAllocationList = errors.New("the API server is unavailable (the stand-in's injected failure of a LIST of Allocations)")

// allocationListFails is the run's API client with every LIST of Allocations failing, as a call to the API can fail, until done is set
// (never, when it is nil). On the two-job rows' path only their result catch-ups list Allocations (stack.Recorder.CatchUp): the watch has a
// client of its own, the worker restart's catch-up covers the Instances alone, and the rest are reads of one object, of Instances or of
// events. Everything else passes through. The scenario sets done as it ends (scenarioThen), so that Close's wait for the run's leaving
// Allocations (liveRun.allocationsGone), which lists them too, reads the API as it is: the catch-up is the read under test.
type allocationListFails struct {
	client.Client
	failed *atomic.Int32
	done   *atomic.Bool
}

func (c allocationListFails) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1alpha1.AllocationList); ok && (c.done == nil || !c.done.Load()) {
		c.failed.Add(1)
		return errAllocationList
	}
	return c.Client.List(ctx, list, opts...)
}

// scenarioThen is a two-job row's run whose scenario calls then as it ends, before Run closes the steps: the end of allocationListFails'
// failures.
type scenarioThen struct {
	*liveRun
	then func()
}

func (s scenarioThen) Handover(ctx context.Context, p Plan) (HandoverObs, error) {
	defer s.then()
	return s.liveRun.Handover(ctx, p)
}

func (s scenarioThen) NoOverlap(ctx context.Context, p Plan) (NoOverlapObs, error) {
	defer s.then()
	return s.liveRun.NoOverlap(ctx, p)
}

// runStandInSecondHeldCatchUpFails is runStandInSecondHeld with the row's result catch-up failing, on demand, in the real waiter
// (issue #303): its LIST of Allocations fails, so it cannot tell whether the watch caught up. A run whose second job never started still
// judges its first job's part from the watch, so that is a failure of the run naming the catch-up, with what was read of the second job
// beside it, and never NOT RUN (the science agent, on PR 284). Run ends it before any record or text to post. The verdict
// (catchUpFailed) checks the stack's own stop first, so that a failed stop cannot pass inside the error the run is meant to give.
func runStandInSecondHeldCatchUpFails(t *testing.T, name string, reshape func(*stack.ClusterShape)) {
	failed, done := new(atomic.Int32), new(atomic.Bool)
	s := standInSecondHeld(t, name, ", and its result catch-up's LIST of Allocations failing", reshape, func(c client.Client) client.Client {
		return allocationListFails{Client: c, failed: failed, done: done}
	}, func() { done.Store(true) })
	if err := s.catchUpFailed(failed.Load()); err != nil {
		t.Fatal(err)
	}
	s.wroteNothing(t, "a run that failed its catch-up")
	s.oneRanOneNever(t)
}

// TestStandInHandoverSecondHeld is alpha-athena-handover's live steps with its successor held in the queue, behind the one slot its
// predecessor takes: the predecessor's streams still open, across its drain start, and the controller raises ReplacementLate.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInHandoverSecondHeld(t *testing.T) {
	runStandInSecondHeld(t, "alpha-athena-handover", LateRaised, func(s *stack.ClusterShape) {
		s.Partitions = []fakeslurm.Partition{{Name: stack.Partition, GPUOnly: true, Slots: 1}}
	})
}

// TestStandInNoOverlapSecondHeld is alpha-helios-nooverlap's live steps with its successor held in the queue, past its bound from the
// predecessor's lease end. In no-overlap mode the gap is planned, so the controller does not raise ReplacementLate.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInNoOverlapSecondHeld(t *testing.T) {
	runStandInSecondHeld(t, "alpha-helios-nooverlap", LateNotRaised, nil)
}

// TestStandInHandoverSecondHeldCatchUpFails is TestStandInHandoverSecondHeld with the handover's result catch-up failing: a FAIL of the
// run, where the same run with the catch-up working is NOT RUN (issue #303).
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInHandoverSecondHeldCatchUpFails(t *testing.T) {
	runStandInSecondHeldCatchUpFails(t, "alpha-athena-handover", func(s *stack.ClusterShape) {
		s.Partitions = []fakeslurm.Partition{{Name: stack.Partition, GPUOnly: true, Slots: 1}}
	})
}

// TestStandInNoOverlapSecondHeldCatchUpFails is TestStandInNoOverlapSecondHeld with the no-overlap row's result catch-up failing: a FAIL
// of the run, where the same run with the catch-up working is NOT RUN (issue #303).
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInNoOverlapSecondHeldCatchUpFails(t *testing.T) {
	runStandInSecondHeldCatchUpFails(t, "alpha-helios-nooverlap", nil)
}

// TestStandInHandover is alpha-athena-handover's live steps over the stand-in.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInHandover(t *testing.T) { runStandIn(t, "alpha-athena-handover") }

// TestStandInNoOverlap is alpha-helios-nooverlap's live steps over the stand-in.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInNoOverlap(t *testing.T) { runStandIn(t, "alpha-helios-nooverlap") }

// TestStandInTunnelHour is tunnel-hour-athena's live steps over the stand-in.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInTunnelHour(t *testing.T) { runStandIn(t, "tunnel-hour-athena") }

// TestStandInTunnelHourHelios is tunnel-hour-helios's live steps over the
// stand-in, under its one-GPU QOS: one job in the slot, no replacement.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInTunnelHourHelios(t *testing.T) { runStandIn(t, "tunnel-hour-helios") }

// TestStandInHandoverHostDialed is alpha-athena-handover's live steps over the
// stand-in in host-dialed mode (HBEP-6, Dial-home modes): both jobs' agents
// reach this host only over the controller's relays, so the handover's
// streams and the successor's start cross them.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInHandoverHostDialed(t *testing.T) {
	runStandInIn(t, "alpha-athena-handover", standInHostDialed)
}

// TestStandInNoOverlapHostDialed is alpha-helios-nooverlap's live steps over
// the stand-in in host-dialed mode.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInNoOverlapHostDialed(t *testing.T) {
	runStandInIn(t, "alpha-helios-nooverlap", standInHostDialed)
}

// TestStandInTunnelHourHostDialed is tunnel-hour-athena's live steps over the
// stand-in in host-dialed mode: S1's hour, its path rate measured over the
// serving relay.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInTunnelHourHostDialed(t *testing.T) {
	runStandInIn(t, "tunnel-hour-athena", standInHostDialed)
}

// standInNowServe runs row A's LIVE steps over the stand-in, through Run, with the stand-in cluster's one-job partition. Row A sends
// no requeue (#503): the run ends with the deployment's deletion and its job's end.
func standInNowServe(t *testing.T) (secondHeldRun, *stack.Cluster) {
	t.Helper()
	return standInNowServeAfter(t, nil)
}

// standInNowServeAfter is standInNowServe with before, when set, run once the stand-in cluster and the stack's world are
// made and before row A's run: the warm stand-in's pre-staging (preStage).
func standInNowServeAfter(t *testing.T, before func(cl *stack.Cluster, w world)) (secondHeldRun, *stack.Cluster) {
	t.Helper()
	if os.Getenv(envStandIn) != "1" {
		t.Skipf("the stand-in proof of the live steps runs only with %s=1 (internal/alpha, standin_test.go)", envStandIn)
	}
	row := standInRow(t, "alpha-athena-now-serve")
	id, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Row: row, StandIn: true, Out: filepath.Join(t.TempDir(), "out"), PendingMax: 2 * time.Minute, RunID: id, FrontLabel: standInFrontLabel}
	t.Logf("%s: %s", row.Name, cfg.Mode())
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	w, cl := standInWorldShaped(t, row, nil)
	if before != nil {
		before(cl, w)
	}
	lr := newLiveRun(t, cfg, w)
	lr.stop = &stackStop{}
	// The fake login's shell reads a file's last bytes, and no more; a stand-in run's log is short.
	lr.agentLogFn = func(path string) string { return "tail -c 65536 " + path }
	var st Steps = lr
	ctx, cancel := context.WithTimeout(context.Background(), cfg.PendingMax+25*time.Minute)
	defer cancel()
	failures, err := Run(ctx, cfg, st, rec, t.Logf)
	return secondHeldRun{row: row, cfg: cfg, cl: cl, prefix: TagPrefix(id), failures: failures, err: err, stop: *lr.stop}, cl
}

// TestStandInNowServe is alpha-athena-now-serve's live steps over the stand-in, through Run: the Instance ready, the stream, the
// identity, the gauges, the worker-rung restart, the events, then the deployment deleted and its job ended (no requeue: #503). The
// verdict judges what the steps saw; this test then reads the fake cluster's own record of the run's jobs. The job must have ended
// by the stack's own release of its Allocation, before the run's cleanup could: it ended before Close began to stop the stack (the
// cleanup's cancel of what is left comes after), and before its time limit (so it was not the scheduler's). "Finished" alone would
// pass on either of those, and the time limit is the case #503 was. How the release ends a job is not a cancel here: the controller
// tells the agent to stop once its Allocation is deleted (lifecycle, Desired), the agent exits 0 and the job is COMPLETED before the
// Provider's finalizer has anything to scancel, so the fake never sends it a TERM. Either end is the release's; a TERM after Close
// began, or an end after it, is the cleanup's.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInNowServe(t *testing.T) {
	s, cl := standInNowServe(t)
	if err := s.stop.problem(); err != nil {
		t.Fatalf("the stack did not stop cleanly, whatever the run ended with: %v", err)
	}
	post, _ := os.ReadFile(filepath.Join(s.cfg.Out, PostsFile))
	t.Logf("%s's text to post:\n%s", s.row.Name, post)
	if len(s.failures) > 0 {
		t.Fatalf("%s failed its verdict over the stand-in: %s", s.row.Name, Summary(s.failures))
	}
	// Every check passed. The stand-in starts cold (its image is built and its checkpoint downloaded in this run, by the real agent and
	// stager), so its agent's own log must not show a warm start: the run is NOT RUN on that alone, and on nothing else. A pass here
	// would be a warm start read off a cold log.
	if !errors.Is(s.err, ErrWarmUnshown) {
		t.Fatalf("%s ended with %v; want the NOT RUN of a warm start its cold agent log does not show, and nothing else", s.row.Name, s.err)
	}
	// The real agent's rehash line, read by the live flow (issue #575): a cold start rehashed nothing, and the post says so in words.
	if rb, err := os.ReadFile(filepath.Join(s.cfg.Out, RecordFile)); err != nil {
		t.Errorf("no record: %v", err)
	} else {
		var rec struct {
			Observation NowServeObs `json:"observation"`
		}
		if err := json.Unmarshal(rb, &rec); err != nil {
			t.Fatal(err)
		}
		if r := rec.Observation.Warm.Rehash; !r.Read || r.Files != 0 || r.Listed == 0 {
			t.Errorf("the cold run's rehash read as %+v, want the agent's line with no file present", r)
		}
	}
	if !strings.Contains(string(post), "rehash of the job, from its agent's own log (HBEP-9's rehash time; information, not a check): none: a cold start") {
		t.Errorf("the cold run's text to post does not say its rehash found nothing to rehash")
	}
	var ours []fakeslurm.Job
	for _, j := range cl.Plat.Jobs() {
		if strings.HasPrefix(j.Name, s.prefix) {
			ours = append(ours, j)
		}
	}
	if len(ours) != 1 {
		t.Fatalf("the fake cluster holds %d jobs of the run, want the one", len(ours))
	}
	j := ours[0]
	if j.RestartCount != 0 || !j.Finished || (j.State != fakeslurm.Completed && j.State != fakeslurm.Cancelled) {
		t.Errorf("the run's job has restart count %d, state %s and finished %t, want no requeue, an end by the agent's exit or a cancel, and finished", j.RestartCount, j.State, j.Finished)
	}
	if j.End.IsZero() || !j.End.Before(s.stop.began) {
		t.Errorf("the job ended at %s and Close began to stop the stack at %s: the stack's release did not end it before the cleanup could",
			j.End.Format(time.TimeOnly), s.stop.began.Format(time.TimeOnly))
	}
	if !j.TermAt.IsZero() && !j.TermAt.Before(s.stop.began) {
		t.Errorf("the job was sent TERM at %s, after Close began to stop the stack at %s: the cleanup's cancel ended it", j.TermAt.Format(time.TimeOnly), s.stop.began.Format(time.TimeOnly))
	}
	if limit := j.Start.Add(time.Duration(j.TimeLimit) * time.Minute); !j.End.Before(limit) {
		t.Errorf("the job ended at %s, not before its time limit at %s: the scheduler's limit ended it, not the release", j.End.Format(time.TimeOnly), limit.Format(time.TimeOnly))
	}
	record, err := os.ReadFile(filepath.Join(s.cfg.Out, RecordFile))
	if err != nil || !strings.Contains(string(record), "STAND-IN RUN") || strings.Contains(string(record), "LIVE RUN") {
		t.Errorf("the record does not say the run was a stand-in one (%v)", err)
	}
}

// standInHelperFlags are the link flags that compile the stand-in deployment's values into the stage helper: its image and digest, its checkpoint, its load
// format and the image format of the stand-in's profile, which is a sandbox (standInWorldShaped sets it on every Athena row). The helper refuses to
// run with any of the six empty, so a stand-in that leaves one out fails in its pre-staging, before it exercises anything (the review of PR 770, point 4).
func standInHelperFlags() string {
	return "-X main.image=docker.io/vllm/vllm-openai -X main.imageDigest=" + stack.EngineDigest + " -X main.checkpointRepo=" + stack.CheckpointRepo +
		" -X main.checkpointRev=" + stack.CheckpointRev + " -X main.loadFormat=auto -X main.imageFormat=" + string(agentapi.ImageFormatSandbox)
}

// The stand-ins that pre-stage (Athena's warm serve, its no-overlap rows and the lead row) build the stage helper with its six compiled-in values, and the
// helper refuses to run when one is empty: a flag left out fails them in the pre-staging, which only a stand-in run sees, and that takes the launcher lock.
// The six are the helper's own list (stagehelper's inputs, pinned by its drift test), written out here, and the image format is the stand-in profile's:
// a sandbox, as standInWorldShaped makes it on every Athena row.
//
//livecheck:none a unit test over the stand-ins' stage helper build flags on this host, no cluster
func TestTheStandInsStageHelperGetsEveryCompiledInValue(t *testing.T) {
	flags := standInHelperFlags()
	for _, name := range []string{"image", "imageDigest", "checkpointRepo", "checkpointRev", "loadFormat", "imageFormat"} {
		prefix := " -X main." + name + "="
		i := strings.Index(" "+flags, prefix)
		if i < 0 {
			t.Errorf("the flags do not set main.%s: %s", name, flags)
			continue
		}
		if v, _, _ := strings.Cut((" " + flags)[i+len(prefix):], " "); v == "" {
			t.Errorf("main.%s is set to nothing", name)
		}
	}
	if !strings.HasSuffix(flags, " -X main.imageFormat="+string(v1alpha1.ImageFormatSandbox)) {
		t.Errorf("the image format is not the stand-in profile's sandbox: %s", flags)
	}
}

// preStage is the pre-staging row's staging on the stand-in cluster, before row A: the real stage helper
// (internal/providerctl/conformance/stagehelper), built here with the stand-in deployment's image and checkpoint
// compiled in, run as a job of the stand-in's fake Slurm with the environment every job of that cluster has (the engine
// double's Apptainer), from an Allocation directory of its own whose agent.json names the Provider's staging directory as
// the profile does ($SCRATCH/stage on the stand-in's login) and the stand-in's Hub. The pre-staging row's own path, a
// conformance Allocation of the Provider's controller, needs a Provider whose agent build is the helper, which the
// stand-in's stack (one Provider, the real agent) does not have; the helper, its inputs and the staging directory are the
// row's. The job must leave its ok line with the image built, before row A's job may take the one-job slot.
func preStage(t *testing.T, cl *stack.Cluster, w world) {
	t.Helper()
	hubURL := ""
	for _, e := range w.env {
		if v, ok := strings.CutPrefix(e, "HF_ENDPOINT="); ok {
			hubURL = v
		}
	}
	if hubURL == "" {
		t.Fatal("the stand-in world names no Hub")
	}
	bin := stack.ShortDir(t)
	helper := filepath.Join(bin, "stagehelper")
	build := exec.Command("go", "build", "-ldflags", standInHelperFlags(), "-o", helper, "./internal/providerctl/conformance/stagehelper")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build the stage helper: %v\n%s", err, out)
	}
	staging := filepath.Join(cl.Scratch, "stage")
	alloc := filepath.Join(staging, "alloc", "hb-prestage-000000000000")
	if err := os.MkdirAll(alloc, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := agentapi.AgentConfig{ProtocolVersion: agentapi.ProtocolVersion, Tag: "hb-prestage-000000000000", Mode: agentapi.DialHomeDirect,
		Endpoint: standInPorts.DialHomeListen, CertSPKISHA256: strings.Repeat("a", 64), FrpcDigest: strings.Repeat("b", 64),
		StagingDir: staging, DialHomeDir: filepath.Join(cl.Home, ".hpcburst", "dial-home"), HubEndpoint: hubURL}
	b, err := cfg.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(alloc, agentapi.ConfigFileName), b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := agentapi.WriteKeyFile(filepath.Join(alloc, agent.CredentialFileName), strings.Repeat("0123456789abcdef", 4)); err != nil {
		t.Fatal(err)
	}
	sess := cl.Plat.Login(fakeslurm.Login{User: stack.ClusterUser, Env: map[string]string{"HOME": cl.Home, "SCRATCH": cl.Scratch}})
	res, err := sess.Run(context.Background(), slurm.Command{Line: "sbatch --parsable --no-requeue --job-name=prestage --partition=" + stack.Partition +
		" --time=00:10:00 --gres=gpu:1 --cpus-per-task=1 --mem=1024 '--wrap=" + helper + " " + alloc + "'"})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("the pre-staging job was not accepted: %v exit %d %s", err, res.ExitCode, res.Stderr)
	}
	id, err := strconv.Atoi(strings.TrimSpace(strings.SplitN(string(res.Stdout), ";", 2)[0]))
	if err != nil {
		t.Fatalf("sbatch printed %q", res.Stdout)
	}
	stack.WaitFor(t, stack.WaitDeadline, "the pre-staging job to finish", func() bool {
		j, ok := cl.Plat.Job(id)
		return ok && j.Finished
	})
	line, err := os.ReadFile(filepath.Join(alloc, "stage-result"))
	if err != nil {
		t.Fatalf("the pre-staging job left no result: %v", err)
	}
	// Read by the pre-staging row's own parser (ParseStageResult), so this reading cannot keep an old form of the line.
	r, err := ParseStageResult(line)
	if err != nil || !r.OK || !r.ImageBuilt || r.Mismatched != 0 || !r.Rehash.Read || r.Rehash.Files != 0 {
		t.Fatalf("the pre-staging job left %q (%+v, %v), want a cold staging that ended ok, nothing rehashed", line, r, err)
	}
	t.Logf("pre-staged on the stand-in, as the pre-staging row stages: %s", strings.TrimSpace(string(line)))
}

// standInHubFiles is the stand-in Hub's checkpoint as its identity record lists it, read over plain net/http, less what
// the stage package's own rule skips (stage.SkippedFiles; the launch names no --load-format): the files whose
// "present and matching" lines a warm start must show, from outside the run.
func standInHubFiles(t *testing.T, hubURL string) []string {
	t.Helper()
	get := func(url string) []byte {
		resp, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: %d %v", url, resp.StatusCode, err)
		}
		return b
	}
	var listing []struct{ Path, Type string }
	if err := json.Unmarshal(get(hubURL+"/api/models/"+stack.CheckpointRepo+"/tree/"+stack.CheckpointRev), &listing); err != nil {
		t.Fatal(err)
	}
	var files []agentapi.FileDigest
	for _, e := range listing {
		if e.Type == "file" {
			files = append(files, agentapi.FileDigest{Path: e.Path})
		}
	}
	skip := stage.SkippedFiles(files, "")
	var out []string
	for i, f := range files {
		if !skip[i] {
			out = append(out, f.Path)
		}
	}
	sort.Strings(out)
	if len(out) < 2 {
		t.Fatalf("the stand-in's Hub lists %d files the stager stages", len(out))
	}
	return out
}

// TestStandInNowServeWarm is alpha-athena-now-serve's live steps over the stand-in, warm: the pre-staging row's helper
// stages first (preStage), and then row A's real agent must find its cache warm, by its own lines, and the row PASSES
// with every check, the warm start among them. The record's reading of the agent's log is
// held to the stand-in Hub's file list less the stager's skips, read here from outside the run.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInNowServeWarm(t *testing.T) {
	var hubURL string
	s, _ := standInNowServeAfter(t, func(cl *stack.Cluster, w world) {
		preStage(t, cl, w)
		for _, e := range w.env {
			if v, ok := strings.CutPrefix(e, "HF_ENDPOINT="); ok {
				hubURL = v
			}
		}
	})
	if err := s.stop.problem(); err != nil {
		t.Fatalf("the stack did not stop cleanly, whatever the run ended with: %v", err)
	}
	post, _ := os.ReadFile(filepath.Join(s.cfg.Out, PostsFile))
	t.Logf("%s's text to post:\n%s", s.row.Name, post)
	if s.err != nil || len(s.failures) > 0 {
		t.Fatalf("%s ended with %v and failures %v; want a PASS, warm", s.row.Name, s.err, s.failures)
	}
	if !strings.Contains(string(post), s.row.Name+": PASS") {
		t.Errorf("the text to post does not say PASS")
	}
	b, err := os.ReadFile(filepath.Join(s.cfg.Out, RecordFile))
	if err != nil {
		t.Fatal(err)
	}
	var rec struct {
		Observation NowServeObs `json:"observation"`
	}
	if err := json.Unmarshal(b, &rec); err != nil {
		t.Fatal(err)
	}
	o := rec.Observation
	// The real agent's rehash line, read by the live flow (issue #575): every file the warm start found, with its bytes.
	if r := o.Warm.Rehash; !r.Read || r.Files == 0 || r.Files != len(o.Warm.Files) || r.Bytes <= 0 || r.Listed < r.Files {
		t.Errorf("the warm run's rehash read as %+v, want the agent's line with the %d files the warm start found and their bytes", r, len(o.Warm.Files))
	}
	if !strings.Contains(string(post), "rehash of the job, from its agent's own log (HBEP-9's rehash time; information, not a check): ") || !strings.Contains(string(post), " listed files, ") {
		t.Errorf("the warm run's text to post does not carry its rehash's numbers")
	}
	want := standInHubFiles(t, hubURL)
	got := append([]string(nil), o.Warm.Files...)
	sort.Strings(got)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("the run expected the files %q, the Hub less the stager's skips is %q", got, want)
	}
	// The agent's own lines, in its first staging: the image's digest already staged and verified, each file present and
	// matching, and no build, before the first worker's start.
	image, files, build, worker := false, map[string]bool{}, false, false
	for _, l := range o.Warm.Log {
		if worker {
			break
		}
		switch l.Kind {
		case LineWorker:
			worker = true
		case LineBuild:
			build = true
		case LineImage:
			image = image || (l.Reason == StagedAlreadyVerified && slices.Contains(l.Tokens, stack.EngineDigest))
		case LineFile:
			for _, tok := range l.Tokens {
				files[tok] = true
			}
		}
	}
	if !worker || build || !image {
		t.Errorf("the agent's log, to its first worker's start (seen %t): a build %t; the image's digest already staged and verified %t", worker, build, image)
	}
	for _, f := range want {
		if !files[f] {
			t.Errorf("the agent's log has no %q line for %s", StagedPresentMatching, f)
		}
	}
}

// routerStandIn is one stand-in run of the router row through Run, with tweak applied to the live steps before it starts.
type routerStandIn struct {
	row      Row
	cfg      Config
	cl       *stack.Cluster
	lr       *liveRun
	prefix   string
	failures []string
	err      error
}

func runRouterStandIn(t *testing.T, tweak func(lr *liveRun, cl *stack.Cluster)) routerStandIn {
	t.Helper()
	return runRouterStandInRow(t, BetaRouterName, tweak)
}

// runRouterStandInRow is a router row's stand-in run, Athena's or Helios's (issue #566): the same steps, on the row's shape and slot.
func runRouterStandInRow(t *testing.T, name string, tweak func(lr *liveRun, cl *stack.Cluster)) routerStandIn {
	t.Helper()
	if os.Getenv(envStandIn) != "1" {
		t.Skipf("the stand-in proof of the live steps runs only with %s=1 (internal/alpha, standin_test.go)", envStandIn)
	}
	row := standInRow(t, name)
	id, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Row: row, StandIn: true, Out: filepath.Join(t.TempDir(), "out"), PendingMax: 2 * time.Minute, RunID: id, FrontLabel: standInFrontLabel}
	t.Logf("%s: %s", row.Name, cfg.Mode())
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	w, cl := standInWorldShaped(t, row, nil)
	lr := newLiveRun(t, cfg, w)
	lr.stop = &stackStop{}
	// The fake login's shell reads a file's last bytes, and no more; a stand-in run's log is short.
	lr.agentLogFn = func(path string) string { return "tail -c 65536 " + path }
	if tweak != nil {
		tweak(lr, cl)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.PendingMax+25*time.Minute)
	defer cancel()
	failures, err := Run(ctx, cfg, lr, rec, t.Logf)
	if perr := lr.stop.problem(); perr != nil {
		t.Fatalf("the stack did not stop cleanly, whatever the run ended with: %v", perr)
	}
	return routerStandIn{row: row, cfg: cfg, cl: cl, lr: lr, prefix: TagPrefix(id), failures: failures, err: err}
}

// jobsOf are the fake cluster's jobs of the run.
func (s routerStandIn) jobs() []fakeslurm.Job {
	var ours []fakeslurm.Job
	for _, j := range s.cl.Plat.Jobs() {
		if strings.HasPrefix(j.Name, s.prefix) {
			ours = append(ours, j)
		}
	}
	return ours
}

// TestStandInBetaRouter is the router row's live steps over the stand-in, through Run: the real stack with --instance-router envoy and the
// real Envoy of the pin on this host, behind it the engine double; the glibc read on this host, Envoy's process and executable digest read
// through the fake cluster's srun, S13's 440 variants through the front against the double and again straight to its socket (the
// direct-to-engine control, by the fake cluster's srun and this host's curl), one worker restart with the router in front. This host's glibc
// is above 2.30, so the run is a pass and not NOT RUN; what the stand-in cannot show is Athena's node (the row's own reading of it), and the
// double's answers are the double's, not vLLM's (TestThroughTheDoubleTwoSendsOfEveryVariantAreAlike compares two sends of each variant to it
// without a stack). The cluster's own record of the job must show it ended by the stack's
// release before the cleanup could, as row A's does.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaRouter(t *testing.T) {
	s := runRouterStandIn(t, nil)
	post, _ := os.ReadFile(filepath.Join(s.cfg.Out, PostsFile))
	t.Logf("%s's text to post:\n%s", s.row.Name, post)
	if s.err != nil {
		t.Fatalf("%s did not finish: %v", s.row.Name, s.err)
	}
	if len(s.failures) > 0 {
		t.Fatalf("%s failed its verdict over the stand-in: %s", s.row.Name, Summary(s.failures))
	}
	if !strings.Contains(string(post), "RESPONSE-LEVEL reading on vLLM, not bytes") {
		t.Errorf("the text to post does not name the Bytes as a response-level reading:\n%s", post)
	}
	ours := s.jobs()
	if len(ours) != 1 {
		t.Fatalf("the fake cluster holds %d jobs of the run, want the one", len(ours))
	}
	j, began := ours[0], s.lr.stop.began
	if j.RestartCount != 0 || !j.Finished || (j.State != fakeslurm.Completed && j.State != fakeslurm.Cancelled) {
		t.Errorf("the run's job has restart count %d, state %s and finished %t, want no requeue, an end by the agent's exit or a cancel, and finished", j.RestartCount, j.State, j.Finished)
	}
	if j.End.IsZero() || !j.End.Before(began) {
		t.Errorf("the job ended at %s and Close began to stop the stack at %s: the stack's release did not end it before the cleanup could", j.End.Format(time.TimeOnly), began.Format(time.TimeOnly))
	}
	record, err := os.ReadFile(filepath.Join(s.cfg.Out, RecordFile))
	if err != nil || !strings.Contains(string(record), "STAND-IN RUN") || strings.Contains(string(record), "LIVE RUN") {
		t.Errorf("the record does not say the run was a stand-in one (%v)", err)
	}
}

// TestStandInBetaHeliosRouter is the Helios router row's live steps over the stand-in, through Run (issue #566): the router row's, on the
// Helios row's shape and its slot under the stand-in's one-GPU QOS, the real Envoy of the pin behind --instance-router envoy. The stand-in
// runs on this host's architecture, so it proves the row's wiring, not the GH200 node or its arm64 builds; its glibc is this host's, above
// 2.30, so the run is a pass, and its text to post names it.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaHeliosRouter(t *testing.T) {
	s := runRouterStandInRow(t, BetaHeliosRouterName, nil)
	post, _ := os.ReadFile(filepath.Join(s.cfg.Out, PostsFile))
	t.Logf("%s's text to post:\n%s", s.row.Name, post)
	if s.err != nil {
		t.Fatalf("%s did not finish: %v", s.row.Name, s.err)
	}
	if len(s.failures) > 0 {
		t.Fatalf("%s failed its verdict over the stand-in: %s", s.row.Name, Summary(s.failures))
	}
	if !strings.HasPrefix(string(post), BetaHeliosRouterName+": PASS (posts to #522)\n") || !strings.Contains(string(post), "- the compute node's glibc: ") {
		t.Errorf("the text to post is not the Helios row's pass with its glibc:\n%s", post)
	}
	if ours := s.jobs(); len(ours) != 1 {
		t.Errorf("the fake cluster holds %d jobs of the run, want the one", len(ours))
	}
}

// TestStandInBetaHeliosRouterOldGlibc is the Helios router row's NOT RUN over the stand-in, a node whose glibc the probe reads as 2.28:
// NOT RUN as on Athena, its job ended by a cancel, no record; and, unlike Athena's, its text to post written, naming the version (issue
// #566: the glibc is posted on any outcome).
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaHeliosRouterOldGlibc(t *testing.T) {
	s := runRouterStandInRow(t, BetaHeliosRouterName, func(lr *liveRun, _ *stack.Cluster) { lr.glibcScript = "echo 'glibc 2.28'\n" })
	var g *GlibcTooOldError
	if !errors.Is(s.err, ErrGlibcTooOld) || !errors.As(s.err, &g) || g.Version != (GlibcVersion{2, 28}) || g.FromAgent || len(s.failures) != 0 {
		t.Fatalf("failures %v, err %v; want the NOT RUN of a node whose glibc is 2.28, read on the node", s.failures, s.err)
	}
	if _, err := os.Stat(filepath.Join(s.cfg.Out, RecordFile)); err == nil {
		t.Errorf("a record was written for a run that sent nothing")
	}
	post, err := os.ReadFile(filepath.Join(s.cfg.Out, PostsFile))
	if err != nil || !strings.HasPrefix(string(post), BetaHeliosRouterName+": NOT RUN (posts to #522): ") ||
		!strings.Contains(string(post), "- the compute node's glibc: 2.28 (Envoy needs 2.30); read on the node: true, from the agent's log: false") {
		t.Errorf("the text to post (%v) does not name the node's glibc of 2.28:\n%s", err, post)
	}
	ours := s.jobs()
	if len(ours) != 1 {
		t.Fatalf("the fake cluster holds %d jobs of the run, want the one", len(ours))
	}
	if j := ours[0]; !j.Finished || j.End.IsZero() || j.TermAt.IsZero() {
		t.Errorf("the run's job did not end by a cancel (finished %t, ended %s, TERM at %s): the NOT RUN left it", j.Finished, j.End.Format(time.TimeOnly), j.TermAt.Format(time.TimeOnly))
	}
}

// TestStandInBetaRouterOldGlibc is the router row's NOT RUN over the stand-in: the node's glibc, read by the probe, is 2.28 (the probe's
// script is replaced, as a node with an older glibc would answer), and the run must end NOT RUN naming 2.28, at once, before the Instance is
// ready, with no request sent through the front and the run's job cancelled by its tag (it never ended on its own: the cleanup's cancel did).
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaRouterOldGlibc(t *testing.T) {
	s := runRouterStandIn(t, func(lr *liveRun, _ *stack.Cluster) { lr.glibcScript = "echo 'glibc 2.28'\n" })
	var g *GlibcTooOldError
	if !errors.Is(s.err, ErrGlibcTooOld) || !errors.As(s.err, &g) || g.Version != (GlibcVersion{2, 28}) || g.FromAgent || len(s.failures) != 0 {
		t.Fatalf("failures %v, err %v; want the NOT RUN of a node whose glibc is 2.28, read on the node", s.failures, s.err)
	}
	for _, f := range []string{RecordFile, PostsFile} {
		if _, err := os.Stat(filepath.Join(s.cfg.Out, f)); err == nil {
			t.Errorf("%s was written for a run that sent nothing", f)
		}
	}
	ours := s.jobs()
	if len(ours) != 1 {
		t.Fatalf("the fake cluster holds %d jobs of the run, want the one", len(ours))
	}
	if j := ours[0]; !j.Finished || j.End.IsZero() || j.TermAt.IsZero() {
		t.Errorf("the run's job did not end by a cancel (finished %t, ended %s, TERM at %s): the NOT RUN left it", j.Finished, j.End.Format(time.TimeOnly), j.TermAt.Format(time.TimeOnly))
	}
}

// TestStandInBetaRouterOldGlibcInTheAgentsLog is the same NOT RUN from the other side: the probe reads this host's glibc, above 2.30, and the
// agent's own log of the job, which the steps read while the Instance is not yet ready, holds a refused router start naming 2.28. The older
// reading counts, so the run ends NOT RUN naming 2.28 from the agent's log.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaRouterOldGlibcInTheAgentsLog(t *testing.T) {
	refusal := `time=2026-11-14T10:00:01Z level=ERROR msg="router did not start" router=envoy err="envoy refused: Envoy needs glibc 2.30 or later, and this node's glibc is 2.28: Envoy cannot run bare here"`
	s := runRouterStandIn(t, func(lr *liveRun, cl *stack.Cluster) {
		// The fake login's shell has tail and no echo: the agent's log it reads is a file of the cluster's own file system.
		log := filepath.Join(cl.Scratch, "refused-start.log")
		if err := os.WriteFile(log, []byte(refusal+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		lr.agentLogFn = func(string) string { return "tail -c 65536 " + log }
	})
	var g *GlibcTooOldError
	if !errors.Is(s.err, ErrGlibcTooOld) || !errors.As(s.err, &g) || g.Version != (GlibcVersion{2, 28}) || !g.FromAgent || len(s.failures) != 0 {
		t.Fatalf("failures %v, err %v; want the NOT RUN of a node whose glibc is 2.28, read from the agent's log", s.failures, s.err)
	}
}

// A router row whose agent's log does not say what the row reads there fails its verdict: the flow reads the log and the verdict judges it.
// The stack runs as in the passing stand-in and Envoy runs, but the agent's log the steps read is another file's. Without the line that says
// the router serves the row fails with that; with a line that says the router did not start, and no clause naming a glibc (which would be the
// NOT RUN), it fails with that. Neither is NOT RUN, and neither is a pass.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaRouterFailsOnWhatTheAgentsLogSays(t *testing.T) {
	for _, c := range []struct{ name, log, want string }{
		{"no serving line", `time=2026-11-14T10:00:01Z level=INFO msg="allocation agent starting"`, "the agent's log does not say the router is serving"},
		{"a start that failed for another reason", `time=2026-11-14T10:00:01Z level=ERROR msg="router did not start" router=envoy err="envoy refused: the bootstrap is refused"`,
			"the agent's log says the router did not start"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := runRouterStandIn(t, func(lr *liveRun, cl *stack.Cluster) {
				log := filepath.Join(cl.Scratch, "other-agent.log")
				if err := os.WriteFile(log, []byte(c.log+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				lr.agentLogFn = func(string) string { return "tail -c 65536 " + log }
			})
			if s.err != nil {
				t.Fatalf("the run ended with %v; want a failed verdict naming %q", s.err, c.want)
			}
			if !slices.Contains(s.failures, c.want) {
				t.Errorf("failed checks %q do not hold %q", s.failures, c.want)
			}
		})
	}
}

// routerLostAfterARestart is the run's API client reading an Instance that has a restart recorded as one whose router holds no worker
// healthy: status.healthyWorkers 0, whatever the controller wrote. The row reads healthyWorkers when the Instance is ready, before any restart,
// where this changes nothing, and again once it serves after the worker restart, where it is what the row must find. Everything else passes
// through.
type routerLostAfterARestart struct{ client.Client }

func (c routerLostAfterARestart) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if in, ok := obj.(*v1alpha1.Instance); ok && len(in.Status.Restarts) > 0 {
		zero := int32(0)
		in.Status.HealthyWorkers = &zero
	}
	return nil
}

// TestStandInBetaRouterFailsWhenTheRouterHoldsNoWorkerAfterTheRestart: the router row reads status.healthyWorkers again once the Instance
// serves after the worker restart, and a router that then holds no worker healthy fails it, naming that read. It is the read the flow makes
// itself (healthyWithin), not the verdict's check alone: the same run with the healthy count read as 1 in the flow passes.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaRouterFailsWhenTheRouterHoldsNoWorkerAfterTheRestart(t *testing.T) {
	s := runRouterStandIn(t, func(lr *liveRun, _ *stack.Cluster) {
		lr.wrapAPI = func(c client.Client) client.Client { return routerLostAfterARestart{c} }
	})
	if s.err != nil {
		t.Fatalf("the run ended with %v; want a failed verdict", s.err)
	}
	const want = "status.healthyWorkers was not 1 once the Instance served again after the worker restart"
	if !slices.Contains(s.failures, want) {
		t.Errorf("failed checks %q do not hold %q", s.failures, want)
	}
	if slices.Contains(s.failures, "status.healthyWorkers was not 1 when the Instance was first ready") {
		t.Errorf("the read at ready, before any restart, was changed too: %q", s.failures)
	}
}

// TestStandInBetaKeeper is the keeper row's live steps over the stand-in, through Run: the real stack in host-dialed mode with the relay keeper, the
// engine double behind a fake Slurm reached through real ssh, the controller killed through its pinned pidfd while a stream of the window's length runs,
// the next copy leading the Lease, the keeper accepting its epoch, the relays the same processes, the stream whole. The stand-in's controller is the
// real one, and its Lease and the supervisor's restart are the real ones; the cluster, the engine and the login node are fakes.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaKeeper(t *testing.T) {
	runStandInIn(t, BetaKeeperName, standInHostDialed)
}

// standInShim builds the bulk row's test shim for the stand-in, as hack/live-checks.sh does for a live run: the shipped agent the stand-in runs is
// built into it by its digest (-ldflags -X main.wantAgentDigest), CGO off, trimmed, for this host. The stand-in's operator agent builds are a
// directory of the shipped agent and frpc under their build names, which the run must leave as it found them.
func standInShim(t *testing.T, b stack.Binaries, arch string) *testShim {
	t.Helper()
	agent, err := os.ReadFile(b.Agent)
	if err != nil {
		t.Fatal(err)
	}
	dir := stack.ShortDir(t)
	builds := filepath.Join(dir, "agent-builds")
	if err := os.Mkdir(builds, 0o700); err != nil {
		t.Fatal(err)
	}
	for src, name := range map[string]string{b.Agent: agentapi.AgentBuildName(arch), b.Frpc: agentapi.FrpcBuildName(arch)} {
		bs, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(builds, name), bs, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	shimFile := filepath.Join(dir, "shim")
	build := exec.Command("go", "build", "-trimpath", "-ldflags", "-X main.wantAgentDigest="+digestOf(agent), "-o", shimFile, "./internal/agent/enginedouble/shim")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build the test shim: %v\n%s", err, out)
	}
	s, err := loadTestShim(shimFile, filepath.Join(builds, agentapi.AgentBuildName(arch)), builds)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// bulkStandIn is one stand-in run of the bulk row through Run, with tweak applied to the world before it starts.
type bulkStandIn struct {
	row Row
	w   world
	// staged is the shipped agent's directory the run staged under the stand-in's staging root, a real path: "" when it staged none.
	staged string
	// cl is the stand-in cluster, and imagesBefore and imagesAfter its staged images' cache before and after the run (imagesOf).
	cl                        *stack.Cluster
	imagesBefore, imagesAfter map[string]string
	failures                  []string
	err                       error
	post                      []byte
}

func runBulkStandIn(t *testing.T, tweak func(w *world)) bulkStandIn {
	t.Helper()
	return runBulkStandInStaged(t, true, tweak)
}

// runBulkStandInStaged is runBulkStandIn, with the Provider's image pre-staged first as the stage row stages it (preStage) when stage is set: the
// test shim's double stages no image (the science agent's rulings on #579), so a run without it is NOT RUN.
func runBulkStandInStaged(t *testing.T, stage bool, tweak func(w *world)) bulkStandIn {
	t.Helper()
	if os.Getenv(envStandIn) != "1" {
		t.Skipf("the stand-in proof of the live steps runs only with %s=1 (internal/alpha, standin_test.go)", envStandIn)
	}
	row := standInRow(t, BetaBulkName)
	id, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Row: row, StandIn: true, Out: filepath.Join(t.TempDir(), "out"), PendingMax: 2 * time.Minute, RunID: id, FrontLabel: standInFrontLabel,
		DialHomeMode: standInHostDialed.Mode}
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	w, cl := standInWorldShaped(t, row, nil)
	if stage {
		preStage(t, cl, w)
	}
	images := imagesOf(t, cl)
	if tweak != nil {
		tweak(&w)
	}
	lr := newLiveRun(t, cfg, inMode(w, standInHostDialed))
	lr.stop = &stackStop{}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.PendingMax+25*time.Minute)
	defer cancel()
	failures, err := Run(ctx, cfg, lr, rec, t.Logf)
	if perr := lr.stop.problem(); perr != nil {
		t.Fatalf("the stack did not stop cleanly, whatever the run ended with: %v", perr)
	}
	post, _ := os.ReadFile(filepath.Join(cfg.Out, PostsFile))
	t.Logf("%s's text to post:\n%s", row.Name, post)
	return bulkStandIn{row: row, w: w, staged: lr.testAgentDir, failures: failures, err: err, post: post, cl: cl, imagesBefore: images, imagesAfter: imagesOf(t, cl)}
}

// TestStandInBetaBulk is the bulk row's live steps over the stand-in, through Run: the real stack in host-dialed mode with the bulk path, the engine
// double behind a fake Slurm reached through real ssh and S17's shaped link in fair mode on the relays' ssh, eight streams beside a 64 MiB reply, once
// as the control (a streamed reply down the token transport) and once down the bulk path. The link must have carried both replies, and the verdict
// must pass. This host's link is S17's shaped one, and the engine the stand-in's double, so the figures are the stand-in's, not Athena's.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaBulk(t *testing.T) {
	s := runBulkStandIn(t, nil)
	if s.err != nil {
		t.Fatalf("%s did not finish: %v", s.row.Name, s.err)
	}
	if len(s.failures) > 0 {
		t.Fatalf("%s failed its verdict over the stand-in: %s", s.row.Name, Summary(s.failures))
	}
	if carried := s.w.link.Up.Load() + s.w.link.Down.Load(); carried < 2*BulkReplyBytes {
		t.Errorf("the shaped link carried %d bytes, under the two replies' %d: a reply did not take the link", carried, 2*BulkReplyBytes)
	}
	// Through the test shim (issue #521, option (A)): the shipped agent was staged, and is gone after the run; the operator's builds are as they
	// were (Close's checks, which fail the run otherwise); the post names both digests as ruled.
	if s.staged == "" {
		t.Error("the run staged no shipped agent for the test shim")
	} else if _, err := os.Stat(s.staged); !os.IsNotExist(err) {
		t.Errorf("the shipped agent's staging directory remains after the run (%v)", err)
	}
	if want := "the Provider staged the test shim, digest " + s.w.shim.shimDigest + ", in hb-agent's place, and the harness staged the shipped agent, digest " + s.w.shim.agentDigest; !strings.Contains(string(s.post), want) {
		t.Errorf("the text to post does not say %q", want)
	}
	if !strings.Contains(string(s.post), "THE ENGINE WAS A DOUBLE, not vLLM") || !strings.Contains(string(s.post), s.w.double.Digest) {
		t.Errorf("the text to post does not name the double and its digest:\n%s", s.post)
	}
}

// TestStandInBetaBulkWithoutTheBulkPathFails: the same run on a stack started without --bulk-path fails its verdict, naming that no Instance's bulk
// transport was registered at the front and that the front's bulk counter could not be read. It is the row's check that the bulk path engaged, run
// against a stack where it did not, and what a front without the path would say.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaBulkWithoutTheBulkPathFails(t *testing.T) {
	s := runBulkStandIn(t, func(w *world) { w.hostOpts = nil })
	if s.err != nil {
		t.Fatalf("the run ended with %v; want a failed verdict", s.err)
	}
	for _, want := range []string{"no Instance's bulk transport was registered at the front", "the front's bulk counter could not be read"} {
		if !slices.Contains(s.failures, want) {
			t.Errorf("failed checks %q do not hold %q", s.failures, want)
		}
	}
}

// imagesOf is the stand-in's staged images' cache, images/ under its staging root, every entry by its relative path, a file with its SHA-256, a
// directory as "dir": what a run must leave as it found it.
func imagesOf(t *testing.T, cl *stack.Cluster) map[string]string {
	t.Helper()
	root := filepath.Join(cl.Scratch, "stage", "images")
	out := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return filepath.SkipDir
			}
			return err
		}
		rel, _ := filepath.Rel(root, p)
		switch {
		case d.IsDir():
			out[rel] = "dir"
		case d.Type().IsRegular():
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			out[rel] = digestOf(b)
		default:
			out[rel] = "other"
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestStandInBetaBulkWithoutTheStagedImageIsNotRun is the bulk row over the stand-in with the Provider's image never staged: the run is NOT RUN
// before any job, as ruled (the science agent's rulings on #579), and the cache is as it was: nothing submitted, nothing staged.
//
//livecheck:none a stand-in on this host, no cluster: run by hand with HPCBURST_ALPHA_STANDIN=1
func TestStandInBetaBulkWithoutTheStagedImageIsNotRun(t *testing.T) {
	s := runBulkStandInStaged(t, false, nil)
	if !errors.Is(s.err, ErrNoStagedImage) || !NotRun(s.row, s.err) {
		t.Fatalf("the run ended with %v; want NOT RUN for an image not staged (ErrNoStagedImage)", s.err)
	}
	if n := len(s.cl.Plat.Jobs()); n != 0 {
		t.Errorf("%d job(s) were submitted; want none", n)
	}
	if !maps.Equal(s.imagesBefore, s.imagesAfter) {
		t.Errorf("the images' cache changed: before %v, after %v", s.imagesBefore, s.imagesAfter)
	}
	if s.staged != "" {
		t.Errorf("the shipped agent was staged for a run that never submitted a job")
	}
}
