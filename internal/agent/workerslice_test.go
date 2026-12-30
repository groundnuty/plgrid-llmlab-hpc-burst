package agent

// Each worker of an Instance of several workers runs the Instance's launch on its own socket and its own
// slice of the job's devices (HBEP-7, Several workers; the science agent's ruling on #439, Q1). Expected
// values are written out. A test where every worker sees every device proves nothing about the slices
// (HBEP-7, Test plan), so each check here names the one device each worker gets, and that they differ.

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

func TestWorkerDevicesSliceTheJobsDevicesInOrder(t *testing.T) {
	for _, c := range []struct {
		name    string
		env     string
		n, k    int
		want    [][]string
		refused string
	}{
		{"two workers of one GPU", "CUDA_VISIBLE_DEVICES=0,1", 2, 1, [][]string{{"0"}, {"1"}}, ""},
		{"two workers of two GPUs", "CUDA_VISIBLE_DEVICES=4,5,6,7", 2, 2, [][]string{{"4", "5"}, {"6", "7"}}, ""},
		{"UUIDs kept as Slurm gives them", "CUDA_VISIBLE_DEVICES=GPU-aaaa,GPU-bbbb", 2, 1, [][]string{{"GPU-aaaa"}, {"GPU-bbbb"}}, ""},
		{"more devices than needed: the first n*k", "CUDA_VISIBLE_DEVICES=0,1,2", 2, 1, [][]string{{"0"}, {"1"}}, ""},
		{"too few devices", "CUDA_VISIBLE_DEVICES=0", 2, 1, nil, "names 1 devices (\"0\"), and 2 workers of 1 GPUs need 2"},
		{"no devices named", "PATH=/usr/bin", 2, 1, nil, "names 0 devices"},
	} {
		t.Run(c.name, func(t *testing.T) {
			for i := 0; i < c.n; i++ {
				got, err := workerDevices([]string{"PATH=/usr/bin", c.env}, i, c.n, c.k)
				if c.refused != "" {
					if err == nil || !strings.Contains(err.Error(), c.refused) || !strings.Contains(err.Error(), "never share a device") {
						t.Fatalf("worker %d: %v, %v; want a refusal naming %q", i, got, err, c.refused)
					}
					continue
				}
				if err != nil || !slices.Equal(got, c.want[i]) {
					t.Errorf("worker %d: %q, %v; want %q", i, got, err, c.want[i])
				}
			}
		})
	}
}

func TestWorkerLaunchNamesTheWorkersOwnSocket(t *testing.T) {
	l := testLaunch() // "--uds=/hpcburst/run/worker-0.sock"
	got, err := workerLaunch(l, "worker-1")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"vllm", "serve", "/hpcburst/model", "--uds=/hpcburst/run/worker-1.sock", "--max-num-seqs=256"}
	if !slices.Equal(got.Command, want) {
		t.Errorf("worker-1's command\n got %q\nwant %q", got.Command, want)
	}
	if l.Command[3] != "--uds=/hpcburst/run/worker-0.sock" {
		t.Errorf("the Instance's launch was changed: %q", l.Command[3])
	}
	// The controller's own form: --uds and the socket as two arguments.
	l.Command = []string{"vllm", "serve", "/hpcburst/model", "--uds", "/hpcburst/run/worker-0.sock", "--max-num-seqs=256"}
	if got, err := workerLaunch(l, "worker-2"); err != nil || got.Command[4] != "/hpcburst/run/worker-2.sock" {
		t.Errorf("two-argument form: %q, %v; want worker-2's socket", got.Command, err)
	}
	for _, bad := range [][]string{
		{"vllm", "serve", "/hpcburst/model"},
		{"vllm", "serve", "--uds=/hpcburst/run/worker-0.sock", "--other=/hpcburst/run/worker-0.sock"},
	} {
		l.Command = bad
		if _, err := workerLaunch(l, "worker-1"); err == nil {
			t.Errorf("command %q was accepted, want refused: the socket must be named in exactly one argument", bad)
		}
	}
}

func TestWorkerIndex(t *testing.T) {
	for name, want := range map[string]int{"worker-0": 0, "worker-7": 7} {
		if got, err := workerIndex(name); err != nil || got != want {
			t.Errorf("%s: %d, %v; want %d", name, got, err, want)
		}
	}
	for _, bad := range []string{"router", "worker-", "worker-x", "worker-01", "worker--1"} {
		if _, err := workerIndex(bad); err == nil {
			t.Errorf("%q was taken as a worker", bad)
		}
	}
}

// With a slice, the container's CUDA_VISIBLE_DEVICES is the slice alone, whatever the launch or the job
// set: the launch's value is replaced, and the job's whole list is not forwarded.
func TestWorkerExecSetsTheSliceReplacingTheLaunchsValue(t *testing.T) {
	l := testLaunch()
	l.Env = append(l.Env, agentapi.EnvVar{Name: "CUDA_VISIBLE_DEVICES", Value: "7"})
	w := WorkerExec{Launch: l, Key: testKey, BaseEnv: []string{"PATH=/usr/bin", "CUDA_VISIBLE_DEVICES=0,1"}, Devices: []string{"1"}}
	env, err := w.Env()
	if err != nil {
		t.Fatal(err)
	}
	var cvd []string
	for _, kv := range env {
		if strings.HasPrefix(kv, "APPTAINERENV_CUDA_VISIBLE_DEVICES=") {
			cvd = append(cvd, kv)
		}
	}
	if !slices.Equal(cvd, []string{"APPTAINERENV_CUDA_VISIBLE_DEVICES=1"}) {
		t.Errorf("the container's CUDA_VISIBLE_DEVICES: %q, want exactly the slice, 1", cvd)
	}
	// Without a slice, alpha's precedence: the launch's value wins.
	w.Devices = nil
	env, err = w.Env()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(env, "APPTAINERENV_CUDA_VISIBLE_DEVICES=7") || slices.Contains(env, "APPTAINERENV_CUDA_VISIBLE_DEVICES=0,1") {
		t.Errorf("one worker: %q, want the launch's 7, as alpha", env)
	}
}

// The controller's own shape: a launch with no CUDA_VISIBLE_DEVICES. The container gets the slice, once,
// and never the job's whole list after it, which, last in the environment, would win (#495's review).
func TestWorkerExecSetsTheSliceWhenTheLaunchSetsNone(t *testing.T) {
	w := WorkerExec{Launch: testLaunch(), Key: testKey, BaseEnv: []string{"PATH=/usr/bin", "CUDA_VISIBLE_DEVICES=0,1"}, Devices: []string{"1"}}
	env, err := w.Env()
	if err != nil {
		t.Fatal(err)
	}
	var cvd []string
	for _, kv := range env {
		if strings.HasPrefix(kv, "APPTAINERENV_CUDA_VISIBLE_DEVICES=") {
			cvd = append(cvd, kv)
		}
	}
	if !slices.Equal(cvd, []string{"APPTAINERENV_CUDA_VISIBLE_DEVICES=1"}) {
		t.Errorf("the container's CUDA_VISIBLE_DEVICES: %q, want exactly the slice, 1", cvd)
	}
	// One worker, the same launch: alpha forwards the job's list.
	w.Devices = nil
	if env, err = w.Env(); err != nil || !slices.Contains(env, "APPTAINERENV_CUDA_VISIBLE_DEVICES=0,1") {
		t.Errorf("one worker: %q, %v; want the job's 0,1 forwarded, as alpha", env, err)
	}
}

func TestWorkerDevicesRefusesAnIndexBeyondTheWorkers(t *testing.T) {
	if got, err := workerDevices([]string{"CUDA_VISIBLE_DEVICES=0,1"}, 5, 2, 1); err == nil {
		t.Errorf("worker 5 of 2: %q, want an error, never a panic", got)
	}
}

// The agent refuses a desired state whose workers are not worker-0 to worker-<N-1>, each named once, or
// whose worker asks a warm-up above its share of MaxTargetSessions, ceil(1024 / N) (#495's review).
func TestCheckDesiredRefusesBadWorkers(t *testing.T) {
	const noWarmUp = -1
	worker := func(name string, sessions int32) agentapi.DesiredWorker {
		dw := agentapi.DesiredWorker{Name: name, EngineSocket: agentapi.ContainerEngineSocket(name)}
		if sessions != noWarmUp {
			dw.Checks = &agentapi.Checks{VerificationGeneration: 1, WarmUp: &agentapi.WarmUpRequest{TargetSessions: sessions}}
		}
		return dw
	}
	state := func(ws ...agentapi.DesiredWorker) agentapi.DesiredState {
		return agentapi.DesiredState{Action: agentapi.ActionRun, Instance: &agentapi.DesiredInstance{Workers: ws}}
	}
	eight := func(sessions int32) agentapi.DesiredState {
		var ws []agentapi.DesiredWorker
		for i := 0; i < 8; i++ {
			ws = append(ws, worker(agentapi.WorkerName(i), sessions))
		}
		return state(ws...)
	}
	for _, c := range []struct {
		name string
		d    agentapi.DesiredState
		ok   bool
	}{
		{"worker-0 and worker-1", state(worker("worker-0", noWarmUp), worker("worker-1", noWarmUp)), true},
		{"worker-0 and worker-5", state(worker("worker-0", noWarmUp), worker("worker-5", noWarmUp)), false},
		{"worker-0 twice", state(worker("worker-0", noWarmUp), worker("worker-0", noWarmUp)), false},
		{"a router as a worker", state(worker("router", noWarmUp)), false},
		{"8 workers at 128 sessions, the share", eight(128), true},
		{"8 workers at 129 sessions", eight(129), false},
		{"one worker at 1024 sessions", state(worker("worker-0", 1024)), true},
		{"one worker at 1025 sessions", state(worker("worker-0", 1025)), false},
		{"a worker at 0 sessions", state(worker("worker-0", noWarmUp), worker("worker-1", 0)), false},
	} {
		if err := checkDesired(c.d); (err == nil) != c.ok {
			t.Errorf("%s: %v, want accepted %v", c.name, err, c.ok)
		}
	}
}

// The list mode's desired state (HBEP-259, phase 1) is checked as a whole: a list of valid Instances passes, and
// one is malformed when it also sets the single form, lists Instances with another Action, lists a UID twice or one
// that cannot name a directory, lists an Instance with several workers (phase 1 excludes them, and each worker's
// device slice is the job's by its index, so two Instances' worker-0 would meet on one device) or with no worker,
// or asks a warm-up above its share of agentapi.MaxTargetSessions among the listed Instances. The single form is
// checked as before: all of MaxTargetSessions for its one Instance.
func TestCheckDesiredChecksTheListMode(t *testing.T) {
	inst := func(uid string, workers int, sessions int32) agentapi.DesiredInstance {
		i := agentapi.DesiredInstance{UID: uid}
		for n := 0; n < workers; n++ {
			name := agentapi.WorkerName(n)
			i.Workers = append(i.Workers, agentapi.DesiredWorker{Name: name, EngineSocket: agentapi.ContainerEngineSocket(name)})
		}
		if sessions > 0 {
			i.Checks = &agentapi.Checks{WarmUp: &agentapi.WarmUpRequest{TargetSessions: sessions}}
		}
		return i
	}
	const a, b = "a1a1a1a1-0000-4000-8000-00000000000a", "b2b2b2b2-0000-4000-8000-00000000000b"
	run := func(is ...agentapi.DesiredInstance) agentapi.DesiredState {
		return agentapi.DesiredState{Action: agentapi.ActionRun, Instances: is}
	}
	one := inst(a, 1, 0)
	for _, tc := range []struct {
		name string
		d    agentapi.DesiredState
		want string // "" passes; else a part of the refusal
	}{
		{"two Instances", run(inst(a, 1, 0), inst(b, 1, 0)), ""},
		{"one listed Instance", run(one), ""},
		{"both forms", agentapi.DesiredState{Action: agentapi.ActionRun, Instance: &one, Instances: []agentapi.DesiredInstance{one}}, "both"},
		{"a list with idle", agentapi.DesiredState{Action: agentapi.ActionIdle, Instances: []agentapi.DesiredInstance{one}}, "action"},
		{"a list with stop", agentapi.DesiredState{Action: agentapi.ActionStop, Instances: []agentapi.DesiredInstance{one}}, "action"},
		{"a UID twice", run(inst(a, 1, 0), inst(a, 1, 0)), "twice"},
		{"a UID that climbs out of the run directory", run(inst("../x", 1, 0)), "not a Kubernetes UID"},
		{"an empty UID", run(inst("", 1, 0)), "not a Kubernetes UID"},
		{"a UID that names another entry of the Allocation's directory", run(inst(agentapi.AllocationCacheDirName, 1, 0)), "not a Kubernetes UID"},
		{"an upper-case UID", run(inst(strings.ToUpper(a), 1, 0)), "not a Kubernetes UID"},
		{"two workers", run(inst(a, 2, 0), inst(b, 1, 0)), "2 workers"},
		{"no worker", run(inst(a, 0, 0)), "no worker"},
		{"a warm-up at the share of two", run(inst(a, 1, 512), inst(b, 1, 512)), ""},
		{"a warm-up above the share of two", run(inst(a, 1, 513), inst(b, 1, 1)), "share of 1024 among 2 Instances"},
		{"a warm-up at the whole for one listed", run(inst(a, 1, agentapi.MaxTargetSessions)), ""},
	} {
		err := checkDesired(tc.d)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: refused: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: %v, want a refusal naming %q", tc.name, err, tc.want)
		}
	}
	// The single form, as before: its one Instance gets all of MaxTargetSessions, and no more.
	single := inst(a, 1, agentapi.MaxTargetSessions)
	if err := checkDesired(agentapi.DesiredState{Action: agentapi.ActionRun, Instance: &single}); err != nil {
		t.Errorf("a single Instance at MaxTargetSessions: %v", err)
	}
	single = inst(a, 1, agentapi.MaxTargetSessions+1)
	if err := checkDesired(agentapi.DesiredState{Action: agentapi.ActionRun, Instance: &single}); err == nil || err.Error() != fmt.Sprintf("warm-up targetSessions %d is outside 1..%d", agentapi.MaxTargetSessions+1, agentapi.MaxTargetSessions) {
		t.Errorf("a single Instance above MaxTargetSessions: %v", err)
	}
}
