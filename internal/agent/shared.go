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
//   - the images are built one at a time: a listed Instance starts its staging only while no image step of any
//     Instance runs (Agent.building), and reports itself queued until then (msgBuildQueued);
//   - no engine starts while a listed Instance the desired state runs still has its image to stage (buildPending);
//   - on one device the engines start one at a time: an engine starts only while no other Instance's engine on
//     that device is starting, that is, has not yet answered its health probe, and none is ending: told to stop,
//     crashed or failed at its start, with its process group not yet ended (engineWait);
//   - no image is built beside a loaded engine: a whole-Instance restart (rung 2) whose image must be built again
//     while another Instance's engine in the job is loaded is refused, and its staging fails and says why
//     (refuseBuild). A restage whose image is cached builds nothing, and restages in place.
//
// Each wait is a predicate over the loop's state, evaluated again at every converge, so nothing holds a place that
// a cancelled staging, a removed Instance or a switch of mode could leak: a wait ends when what it waits for has
// run, failed, been refused, been stopped or is no longer desired. While a wait holds a listed Instance back, its
// report says what for and on which Instance (instance.wait, InstanceReport.Waiting; amended 2026-12-30).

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

// buildWait is the wait of a listed Instance whose staging is queued behind the image step of Instance uid.
func buildWait(uid string) agentapi.Wait {
	return agentapi.Wait{Reason: agentapi.WaitImageBuild, Instance: uid,
		Message: "Instance " + uid + "'s image step runs, and images are built one at a time"}
}

// otherBuilder returns the UID of the first Instance other than uid whose image step runs (Agent.building), "" when
// none does.
func (a *Agent) otherBuilder(uid string) string {
	for _, b := range a.building {
		if b != uid {
			return b
		}
	}
	return ""
}

// buildEnded records that the image step of a staging of Instance uid has returned (Agent.building).
func (a *Agent) buildEnded(uid string) {
	if n := slices.Index(a.building, uid); n >= 0 {
		a.building = slices.Delete(a.building, n, n+1)
	}
}

// refuseBuild returns why the image build of in's staging may not run, or "" when it may (HBEP-259, phase 1,
// Failures and release: A restage that needs a build; amended 2026-12-30). It is asked only when Stager.Image is
// about to build (WithImageBuild: a pull or a sandbox build, on a cache miss or a failed check), so a restage whose
// image is cached, or that stages checkpoint files only, is never refused. A build is refused for a whole-Instance
// restart (restage, rung 2) of a listed Instance while another Instance's engine in the job is loaded: started and
// its process group not yet ended, whether it starts, serves or is being stopped (engineLoaded), on any device,
// since a build's peak in the RAM-disk TMPDIR counts against the job's memory, which that engine shares. The agent
// only refuses and reports it (Staging.Reason); taking the Instance to rung 3 is the controller's.
func (a *Agent) refuseBuild(in *instance, restage bool) string {
	if !restage || in.own == nil {
		return ""
	}
	for _, x := range a.instances() {
		if x != in && x.engineLoaded() {
			return fmt.Sprintf("image build refused: this whole-Instance restart needs its image built again, and Instance %s's engine is loaded in the job; no image is built beside a loaded co-tenant", x.uid)
		}
	}
	return ""
}

// engineLoaded reports whether a worker of x has started and its process group has not ended: starting, running,
// being stopped, or exited with the rest of its group still being stopped (worker.live).
func (x *instance) engineLoaded() bool {
	for _, w := range x.workers {
		if w.live() {
			return true
		}
	}
	return false
}

// buildPending reports whether x is a listed Instance the desired state runs whose image is still to be staged for
// the generation it is desired at: not refused, and either a whole-Instance restart (rung 2) not yet applied (its
// desired generation above the one it staged for: its old engine may still be stopping, or its turn in this pass not
// yet come), or, for its current generation, not staged, its staging not failed, and its image step not over
// (imageDone). One waiting for its file list, or queued behind another build, is pending. So a co-tenant's engine
// waits for a restaged Instance's image from the start of the pass that raises its generation, and its rebuild, if it
// needs one, never meets that co-tenant's engine loaded (refuseBuild; HBEP-259, phase 1, What the gates cover: "A
// listed Instance's engine waits for every listed Instance's image").
func (x *instance) buildPending() bool {
	if x.own == nil || !x.desiredNow || x.refused {
		return false
	}
	return x.desiredGen > x.stageGen || !x.staged && !x.imageDone && x.staging.Phase != agentapi.StagingFailed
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

// engineEnding reports whether a worker of x is ending: told to stop, or exited by itself (a crash, a failed start),
// and its process group not yet ended (worker.live, and not starting or running).
func (x *instance) engineEnding() bool {
	for _, w := range x.workers {
		if w.live() && !w.alive() {
			return true
		}
	}
	return false
}

// engineWait returns what a worker of in waits for before it may start, the zero Wait when it may. A single-mode
// Instance, the only one, never waits. A listed one waits while any other listed Instance the desired state runs has
// its image to stage (or, before that, its file list), and, when it names a device, while another Instance's engine
// on that device is starting or ending.
//
// An ending engine holds the wait until its process group has ended (amended 2026-12-30), so the next engine never
// profiles the device's free memory beside one being torn down. That end is the signal the agent has: the GPU driver
// frees a process's memory when the process exits, and the agent checks no more than that the process group has
// ended (procgroup's Done), never that the device's memory is free.
func (a *Agent) engineWait(in *instance) agentapi.Wait {
	if in.own == nil {
		return agentapi.Wait{}
	}
	for _, x := range a.listed {
		if x == in || !x.buildPending() {
			continue
		}
		// The generation its image is to be staged for: a pending restart's, else its current one. Until its own turn in
		// the pass has taken the restart's file list this can say FileList; restateWaits says the wait at the pass's end.
		if gen := max(x.stageGen, x.desiredGen); !x.haveFiles || x.filesGen != gen {
			return agentapi.Wait{Reason: agentapi.WaitFileList, Instance: x.uid,
				Message: "Instance " + x.uid + "'s image is still to be staged, and its staging waits for its file list: every image is staged before any engine starts"}
		}
		return agentapi.Wait{Reason: agentapi.WaitImage, Instance: x.uid,
			Message: "Instance " + x.uid + "'s image is still to be staged: every image is staged before any engine starts"}
	}
	if in.gpuIndex == nil {
		return agentapi.Wait{}
	}
	for _, x := range a.listed {
		if x == in || x.gpuIndex == nil || *x.gpuIndex != *in.gpuIndex {
			continue
		}
		if x.engineStarting() {
			return agentapi.Wait{Reason: agentapi.WaitEngineStarting, Instance: x.uid,
				Message: fmt.Sprintf("Instance %s's engine on device %d has not yet answered its health check: engines on one device start one at a time", x.uid, *in.gpuIndex)}
		}
		if x.engineEnding() {
			return agentapi.Wait{Reason: agentapi.WaitEngineEnding, Instance: x.uid,
				Message: fmt.Sprintf("Instance %s's engine on device %d is ending, and its process group has not yet ended", x.uid, *in.gpuIndex)}
		}
	}
	return agentapi.Wait{}
}

// stopReplaced tells every worker of the listed Instance in to stop that the desired Instance i replaces or no longer
// lists: one started for an older Instance or worker generation, or not among i's workers. runInstance and
// convergeWorkers stop the same workers later in the pass; applyList calls this first for every listed Instance, so
// that no engine of the pass starts beside one that the same pass begins to stop.
func (a *Agent) stopReplaced(in *instance, i agentapi.DesiredInstance) {
	for _, w := range in.workers {
		var dw *agentapi.DesiredWorker
		for n := range i.Workers {
			if i.Workers[n].Name == w.name {
				dw = &i.Workers[n]
			}
		}
		if dw == nil || i.Generation > w.instGen || dw.Generation > w.generation {
			a.terminate(w)
		}
	}
}

// restateWaits says, at the end of a list-mode pass, what each listed Instance whose engine waited in it waits for as
// the pass leaves things: a co-tenant listed after it may have changed in the same pass (its file list came, its
// image step started), and the report says the wait that holds. A later co-tenant's pass only ever starts something
// (its staging, its engine) or stops it (stopReplaced, before every start), so a wait found in the pass still holds
// at its end; only its reason, or the Instance it names, can have changed.
func (a *Agent) restateWaits() {
	for _, in := range a.listed {
		switch in.wait.Reason {
		case agentapi.WaitImage, agentapi.WaitFileList, agentapi.WaitEngineStarting, agentapi.WaitEngineEnding:
			if w := a.engineWait(in); w.Reason != "" {
				in.wait = w
			}
		}
	}
}

// mayStartEngine reports whether a worker of in may start now (engineWait), keeps what it waits for for its report,
// and logs a wait when it begins and when it ends.
func (a *Agent) mayStartEngine(in *instance) bool {
	w := a.engineWait(in)
	in.wait = w
	if w.Message != in.engineWaitWhy {
		if w.Reason != "" {
			a.log.Info("engine start waits", "uid", in.uid, "for", w.Message)
		} else {
			a.log.Info("engine start no longer waits", "uid", in.uid)
		}
		in.engineWaitWhy = w.Message
	}
	return w.Reason == ""
}
