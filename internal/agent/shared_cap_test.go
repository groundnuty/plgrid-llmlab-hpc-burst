package agent

import (
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The cap (HBEP-259, phase 1, The cap): the share ÷ the device's memory as the agent registered it, rounded DOWN to
// four decimals, written with no trailing zero. Every expected value is written out, worked by hand from the share
// and the registered MiB, never computed by the code under test. 81,920 MiB is an 80 GB A100 as nvidia-smi reports
// it (spike 0); 81,559 MiB is a device whose registered total is not a whole number of GiB, so the quotients do not
// end within four decimals and rounding shows: 48 GiB of it is 0.602655..., which is 0.6026 rounded down and 0.6027
// rounded up or to the nearest. Fails a cap rounded up or to the nearest, one with trailing zeros, one divided by
// another figure than the registered MiB, and one that lets a share larger than the device, or one that rounds to
// 0, through.
func TestTheCapIsTheShareOverTheRegisteredDeviceRoundedDown(t *testing.T) {
	const GiB, MiB = int64(1) << 30, int64(1) << 20
	for _, c := range []struct {
		name             string
		share, deviceMiB int64
		want             string
	}{
		{"40 GiB of 81920 MiB", 40 * GiB, 81920, "0.5"},
		{"30 GiB of 81920 MiB", 30 * GiB, 81920, "0.375"},
		{"24 GiB of 81920 MiB, spike 0's A", 24 * GiB, 81920, "0.3"},
		{"48 GiB of 81920 MiB, spike 0's B", 48 * GiB, 81920, "0.6"},
		{"48 GiB of 81559 MiB is 0.602655...", 48 * GiB, 81559, "0.6026"},
		{"40 GiB of 81559 MiB is 0.502213...", 40 * GiB, 81559, "0.5022"},
		{"30 GiB of 81559 MiB is 0.376659...", 30 * GiB, 81559, "0.3766"},
		{"the whole device", 81920 * MiB, 81920, "1"},
		{"one byte less than the whole device is 0.99999999...", 81920*MiB - 1, 81920, "0.9999"},
		{"8589935 bytes of 81920 MiB is 0.000100000005...", 8589935, 81920, "0.0001"},
	} {
		got, err := gpuMemoryUtilization(c.share, c.deviceMiB)
		if err != nil || got != c.want {
			t.Errorf("%s: the cap is %q (%v), want %q", c.name, got, err, c.want)
		}
	}
	for _, c := range []struct {
		name             string
		share, deviceMiB int64
		why              string
	}{
		{"one byte more than the device", 81920*MiB + 1, 81920, "more than the device"},
		{"8589934 bytes of 81920 MiB is 0.0000999...", 8589934, 81920, "rounds down to a cap of 0"},
		{"no registered memory", 40 * GiB, 0, "no memory"},
		{"no share", 0, 81920, "not positive"},
	} {
		if got, err := gpuMemoryUtilization(c.share, c.deviceMiB); err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("%s: the cap is %q, %v; want a refusal saying %q", c.name, got, err, c.why)
		}
	}
}

// A desired Instance's device and share are checked with the rest of the desired state (checkDesired; HBEP-259,
// phase 1, The agent: Two kinds of failure): a share needs a named device, and a named device a share (shareBytes 0,
// absent, is malformed beside a device; amended 2026-12-30); a device or a share is one worker's one GPU; a launch
// with a share does not cap its engine itself, in either spelling of either flag; a negative index or share is
// refused. Each refusal names its reason, and the control beside them, a share on a named device, is accepted, as is
// device 0; neither a device nor a share, an unshared Instance, is accepted too. Fails a share run on no device (the
// whole job's devices, the cap divided by nothing it names), a named device run uncapped, and an engine given two
// caps.
func TestADesiredShareNeedsItsDeviceAndNoCapOfItsOwn(t *testing.T) {
	const share = int64(30) << 30
	dev := func(i int32) *int32 { return &i }
	inst := func(mut func(*agentapi.DesiredInstance)) agentapi.DesiredState {
		i := agentapi.DesiredInstance{
			Name: "i", UID: "aaaaaaaa-0000-4000-8000-00000000000a",
			Launch: agentapi.Launch{
				Command: []string{"vllm", "serve", agentapi.ContainerModelDir, "--uds=" + agentapi.ContainerEngineSocket(agentapi.WorkerName(0))},
				GPUs:    1, ShareBytes: share,
			},
			GPUIndex: dev(0),
			Workers:  []agentapi.DesiredWorker{{Name: agentapi.WorkerName(0), EngineSocket: agentapi.ContainerEngineSocket(agentapi.WorkerName(0))}},
		}
		mut(&i)
		return agentapi.DesiredState{Action: agentapi.ActionRun, Instances: []agentapi.DesiredInstance{i}}
	}
	if err := checkDesired(inst(func(*agentapi.DesiredInstance) {})); err != nil {
		t.Fatalf("a share on device 0 is refused: %v", err)
	}
	if err := checkDesired(inst(func(i *agentapi.DesiredInstance) { i.Launch.ShareBytes = 0; i.GPUIndex = nil })); err != nil {
		t.Errorf("an Instance with neither a device nor a share is refused: %v", err)
	}
	for _, c := range []struct {
		name string
		mut  func(*agentapi.DesiredInstance)
		why  string
	}{
		{"a share on no device", func(i *agentapi.DesiredInstance) { i.GPUIndex = nil }, "names no device"},
		{"device 3 with no share", func(i *agentapi.DesiredInstance) { i.Launch.ShareBytes = 0; i.GPUIndex = dev(3) }, "it names device 3 and has no share"},
		{"device 0 with no share", func(i *agentapi.DesiredInstance) { i.Launch.ShareBytes = 0 }, "it names device 0 and has no share"},
		{"its own gpu-memory-utilization", func(i *agentapi.DesiredInstance) {
			i.Launch.Command = append(i.Launch.Command, "--gpu-memory-utilization=0.9")
		}, "caps its engine itself"},
		{"its own gpu_memory_utilization", func(i *agentapi.DesiredInstance) {
			i.Launch.Command = append(i.Launch.Command, "--gpu_memory_utilization=0.9")
		}, "caps its engine itself"},
		{"its own kv-cache-memory-bytes", func(i *agentapi.DesiredInstance) {
			i.Launch.Command = append(i.Launch.Command, "--kv-cache-memory-bytes=1000000000")
		}, "caps its engine itself"},
		{"its own kv_cache_memory_bytes", func(i *agentapi.DesiredInstance) {
			i.Launch.Command = append(i.Launch.Command, "--kv_cache_memory_bytes")
		}, "caps its engine itself"},
		{"a share on two GPUs", func(i *agentapi.DesiredInstance) { i.Launch.GPUs = 2 }, "one worker's one GPU"},
		{"a negative device", func(i *agentapi.DesiredInstance) { i.GPUIndex = dev(-1) }, "negative"},
		{"a negative share", func(i *agentapi.DesiredInstance) { i.Launch.ShareBytes = -1 }, "negative"},
	} {
		if err := checkDesired(inst(c.mut)); err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("%s: checkDesired says %v, want a refusal saying %q", c.name, err, c.why)
		}
	}
	// A flag whose name only starts like a cap's is no cap.
	if err := checkDesired(inst(func(i *agentapi.DesiredInstance) {
		i.Launch.Command = append(i.Launch.Command, "--gpu-memory-utilization-extra=1")
	})); err != nil {
		t.Errorf("a flag named like a cap's but longer is refused: %v", err)
	}
}
