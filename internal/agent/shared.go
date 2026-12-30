package agent

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A shared device (HBEP-259, phase 1, The cap; Start order and builds; The agent: Devices).
//
// A desired Instance may name its device (DesiredInstance.GPUIndex), and its launch may carry its share of it
// (Launch.ShareBytes). The engine then sees that device alone, and an engine with a share is capped at it: vLLM's
// --gpu-memory-utilization, the share ÷ the device's memory as this agent registered it, rounded down to four
// decimals (gpuMemoryUtilization). With neither, an Instance runs exactly as before.
//
// In list mode the engines start in turn, because concurrent starts corrupt vLLM's memory profiling, which reads
// the device's free memory (spike 0, case (b)), and a build's peak in the RAM-disk TMPDIR must never meet a loaded
// engine:
//   - the images are built one at a time: a listed Instance starts its staging only while no image build of any
//     Instance runs (Agent.buildsRunning), and reports itself queued until then (msgBuildQueued);
//   - no engine starts while a listed Instance the desired state runs still has its image to stage (buildPending);
//   - on one device the engines start one at a time: an engine starts only while no other Instance's engine on
//     that device is starting, that is, has not yet answered its health probe (engineWait).
//
// Each wait is a predicate over the loop's state, evaluated again at every converge, so nothing holds a place that
// a cancelled staging, a removed Instance or a switch of mode could leak: a wait ends when what it waits for has
// run, failed, been refused, been stopped or is no longer desired.

// msgBuildQueued is a listed Instance's staging message while it waits for another image build to end.
const msgBuildQueued = "image build queued: another Instance's image build runs, and builds run one at a time"

// capFlag is vLLM's per-process budget of a device's total memory (HBEP-259, open question 2 as ruled): it bounds the
// whole engine, weights, activations and cache.
const capFlag = "--gpu-memory-utilization"

// ownCapFlags are the flags with which a launch would cap its engine itself, each in vLLM's two spellings. A launch
// with a share must set none (HBEP-259, phase 1, Validation at admission): the framework sets the cap.
var ownCapFlags = []string{
	"--gpu-memory-utilization", "--gpu_memory_utilization",
	"--kv-cache-memory-bytes", "--kv_cache_memory_bytes",
}

// setsOwnCap returns the first argument of command that sets one of ownCapFlags, as "--name" or "--name=value", or
// "" when none does.
func setsOwnCap(command []string) string {
	for _, a := range command {
		for _, f := range ownCapFlags {
			if rest, ok := strings.CutPrefix(a, f); ok && (rest == "" || rest[0] == '=') {
				return a
			}
		}
	}
	return ""
}

// maxDeviceMiB bounds the device memory the agent divides by, so that its bytes fit an int64 with room: a reading
// above it is no GPU's.
const maxDeviceMiB = 1 << 40

// gpuMemoryUtilization returns the cap of an engine whose share of a device of deviceMiB MiB is shareBytes bytes:
// shareBytes ÷ (deviceMiB × 2^20), rounded down to four decimals (HBEP-259, phase 1, The cap), written with no
// trailing zero ("0.5", "0.375", "1"). It is computed in integers, exactly. A cap that rounds to 0, or is above 1
// (a share larger than the device), is refused: vLLM takes a budget above 0 and at most 1.
func gpuMemoryUtilization(shareBytes, deviceMiB int64) (string, error) {
	switch {
	case shareBytes <= 0:
		return "", fmt.Errorf("the share %d bytes is not positive", shareBytes)
	case deviceMiB <= 0:
		return "", errors.New("the agent registered no memory for the device")
	case deviceMiB > maxDeviceMiB:
		return "", fmt.Errorf("the device's registered memory %d MiB is no GPU's", deviceMiB)
	}
	total := uint64(deviceMiB) << 20
	if uint64(shareBytes) > total {
		return "", fmt.Errorf("the share %d bytes is more than the device's registered %d MiB", shareBytes, deviceMiB)
	}
	// floor(share × 10000 ÷ total), in 128 bits: share ≤ total, so the quotient is at most 10000 and fits.
	hi, lo := bits.Mul64(uint64(shareBytes), 10000)
	q, _ := bits.Div64(hi, lo, total)
	if q == 0 {
		return "", fmt.Errorf("the share %d bytes of the device's registered %d MiB rounds down to a cap of 0", shareBytes, deviceMiB)
	}
	if q == 10000 {
		return "1", nil
	}
	return "0." + strings.TrimRight(fmt.Sprintf("%04d", q), "0"), nil
}

// registeredGPU returns the GPU of index idx in the agent's registration.
func (a *Agent) registeredGPU(idx int32) (agentapi.GPU, bool) {
	for _, g := range a.o.Registration.GPUs {
		if g.Index == int(idx) {
			return g, true
		}
	}
	return agentapi.GPU{}, false
}

// deviceLaunch returns what an Instance with a named device runs: its device alone, as the engine's
// CUDA_VISIBLE_DEVICES (the registered index itself, nvidia-smi's, which the share record names too), and its launch,
// with the cap added to its command when it has a share. A device the agent did not register, or a cap that cannot
// be computed, is an error: the engine never starts on another device, or uncapped.
func (a *Agent) deviceLaunch(in *instance) ([]string, agentapi.Launch, error) {
	idx := *in.gpuIndex
	g, ok := a.registeredGPU(idx)
	if !ok {
		return nil, agentapi.Launch{}, fmt.Errorf("its device %d is not a GPU this agent registered", idx)
	}
	l := in.launch
	if l.ShareBytes > 0 {
		c, err := gpuMemoryUtilization(l.ShareBytes, g.MemoryMiB)
		if err != nil {
			return nil, agentapi.Launch{}, fmt.Errorf("its cap on device %d: %w", idx, err)
		}
		l.Command = append(slices.Clone(l.Command), capFlag+"="+c)
	}
	return []string{strconv.Itoa(int(idx))}, l, nil
}

// buildPending reports whether x is a listed Instance the desired state runs whose image is still to be staged for
// its current generation: not refused, not staged, its staging not failed, and its image step not over (imageDone).
// One waiting for its file list, or queued behind another build, is pending.
func (x *instance) buildPending() bool {
	return x.own != nil && x.desiredNow && !x.refused && !x.staged && !x.imageDone && x.staging.Phase != agentapi.StagingFailed
}

// engineStarting reports whether a worker of x has started and not yet answered its health probe.
func (x *instance) engineStarting() bool {
	for _, w := range x.workers {
		if w.phase == agentapi.PartStarting {
			return true
		}
	}
	return false
}

// engineWait returns why a worker of in may not start now, or "" when it may. A single-mode Instance, the only one,
// never waits. A listed one waits while any other listed Instance the desired state runs has its image to stage,
// and, when it names a device, while another Instance's engine on that device is starting.
func (a *Agent) engineWait(in *instance) string {
	if in.own == nil {
		return ""
	}
	for _, x := range a.listed {
		if x != in && x.buildPending() {
			return "Instance " + x.uid + "'s image is still to be staged: every image is staged before any engine starts"
		}
	}
	if in.gpuIndex == nil {
		return ""
	}
	for _, x := range a.listed {
		if x != in && x.gpuIndex != nil && *x.gpuIndex == *in.gpuIndex && x.engineStarting() {
			return fmt.Sprintf("Instance %s's engine on device %d has not yet answered its health check: engines on one device start one at a time", x.uid, *in.gpuIndex)
		}
	}
	return ""
}

// mayStartEngine reports whether a worker of in may start now (engineWait), and logs a wait when it begins and
// when it ends.
func (a *Agent) mayStartEngine(in *instance) bool {
	why := a.engineWait(in)
	if why != in.engineWaitWhy {
		if why != "" {
			a.log.Info("engine start waits", "uid", in.uid, "for", why)
		} else {
			a.log.Info("engine start no longer waits", "uid", in.uid)
		}
		in.engineWaitWhy = why
	}
	return why == ""
}
