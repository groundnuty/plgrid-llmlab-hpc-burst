package lifecycle

import (
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A shared Instance's verification and gate key (HBEP-259, phase 1, The cap: Verification; The throughput gate;
// Signals and accounting).
//
// An Instance is shared when its Allocation's share record holds its claim: every Instance of a deployment with a share
// is created under one (The share record: a claim is written before its Instance is created). The claim is the one
// source of what it runs with: its share (gpuMemory), its device (gpuIndex, a position among the GPUs the agent
// registers, which the controller maps to the registered index through the registration's GPUs in index order:
// HBEP-259, phase 1, The agent: Devices, amended 2026-12-30; registeredGPU) and its device's co-tenancy (the claims on that device, itself included). From them:
//   - its verification record carries its share and the cap the agent injected for it, which the controller computes
//     as the agent does (agentapi.GPUMemoryUtilization), from the share and the memory the agent registered for the
//     device; the engine's reported gpu-memory-utilization is compared with that cap as a number, and a mismatch fails
//     that Instance's verification with causeCap, which restarts it on its own ladder and is never the class-wide
//     stop: the cap is no deployment-ID input, and a stop keyed on the ID would hold every Instance of the class;
//   - its gate key carries its share and co-tenancy, so it matches only an entry of that share and co-tenancy, and an
//     Instance without a claim keeps today's key, matching only a whole-GPU entry.
//
// An Instance without a claim, of a deployment without a share, reads, verifies and is keyed exactly as before: none of
// this runs for it. One of a deployment with a share but without a claim (a state placement never makes) is never
// treated as unshared: its verification fails as a cap that can't be verified, and its gate records only.

// causeCap is the cause of a failed verification whose engine runs another cap than its share implies, or whose cap
// can't be verified.
const causeCap = "capMismatch"

// signalCapMismatch is the restart signal of a cap mismatch.
const signalCapMismatch = "CapMismatch"

// capSetting is the engine's reported cap, by flag name: vLLM's cache_config_info label gpu_memory_utilization, as
// the agent reports it (VerifyResult.Settings).
const capSetting = "gpu-memory-utilization"

// instanceShare is a shared Instance's claim: its device, its share of it, and the number of claims on that device in
// the record, its own included, but for a dead one (shareOf).
type instanceShare struct {
	gpuIndex  int32
	gpuMemory resource.Quantity
	coTenancy int32
}

// shareOf returns the Instance's claim in its Allocation's share record; found is false when the Allocation is nil,
// carries no record, or its record holds no claim of the Instance's deployment for it. A record that doesn't decode is
// an error, never an unshared Instance (v1alpha1.DecodeShares).
func shareOf(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) (s instanceShare, found bool, err error) {
	if !hasShareRecord(alloc) {
		return instanceShare{}, false, nil
	}
	entries, err := v1alpha1.DecodeShares(alloc.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return instanceShare{}, false, fmt.Errorf("Allocation %s: %w", alloc.Name, err)
	}
	md, _ := controllerDeployment(in)
	own := -1
	for i, e := range entries {
		if e.Instance == in.Name && e.Deployment == md {
			own = i
			break
		}
	}
	if own < 0 {
		return instanceShare{}, false, nil
	}
	s = instanceShare{gpuIndex: entries[own].GPUIndex, gpuMemory: entries[own].GPUMemory}
	// An unconfirmed claim on an Allocation whose job has started is dead: no confirm lands once the job has started (The
	// confirm), so its Instance never runs there, and it is not counted (HBEP-259, phase 1, The throughput gate, as
	// amended 2026-12-31). The Instance's own claim always counts.
	started := !notYetRunning(alloc)
	for i, e := range entries {
		if e.GPUIndex == s.gpuIndex && (i == own || e.UID != "" || !started) {
			s.coTenancy++
		}
	}
	return s, true, nil
}

// declaresShare reports whether the pass's deployment declares a share.
func (p *pass) declaresShare() bool { return p.md != nil && p.md.Spec.Share != nil }

// errNotRegistered: the Allocation's agent has no registration in this controller, so the cap it injected is not known
// yet; verification waits for a later pass.
var errNotRegistered = errors.New("its agent is not registered")

// injectedCap is the cap the agent injected for a shared Instance (HBEP-259, phase 1, The cap): its share ÷ the memory
// the agent registered for its device, rounded down to four decimals, from the Allocation's latest registration. Its
// device is the registered GPU at the claim's position (registeredGPU; The agent: Devices), the one the desired state
// names. A position with no registered GPU, or a cap out of range, is an error: the agent would not have started the
// engine.
func (p *pass) injectedCap(alloc *v1alpha1.Allocation, s instanceShare) (string, error) {
	regs := p.r.Backend.registrations(alloc.UID)
	if len(regs) == 0 {
		return "", errNotRegistered
	}
	g, ok := registeredGPU(regs[len(regs)-1].gpus, s.gpuIndex)
	if !ok {
		return "", fmt.Errorf("its agent registered no GPU at position %d", s.gpuIndex)
	}
	return agentapi.GPUMemoryUtilization(s.gpuMemory.Value(), g.MemoryMiB)
}

// shareVerification adds a shared Instance's share and cap to its verification and judges its cap (judgeCap). wait is
// true when the cap isn't known yet (errNotRegistered): nothing is recorded in this pass. An unshared Instance's data
// is returned as it is.
func (p *pass) shareVerification(in *v1alpha1.Instance, alloc *v1alpha1.Allocation, data verificationData, v *agentapi.VerifyResult) (out verificationData, wait bool, err error) {
	s, shared, err := shareOf(in, alloc)
	switch {
	case err != nil:
		return data, false, err
	case shared:
		c, capErr := p.injectedCap(alloc, s)
		if errors.Is(capErr, errNotRegistered) {
			return data, true, nil
		}
		return judgeCap(data, v, s.gpuMemory.String(), c, capErr), false, nil
	case p.declaresShare():
		return judgeCap(data, v, p.md.Spec.Share.GPUMemory.String(), "", errors.New("its deployment declares a share, and its Allocation's share record holds no claim for it")), false, nil
	}
	return data, false, nil
}

// judgeCap records a shared Instance's share and injected cap in its verification (HBEP-259, phase 1, Signals and
// accounting) and compares the engine's reported gpu-memory-utilization with the cap, as numbers, by the one rule of
// settings (sameSetting), so 0.30 is 0.3 (The cap: Verification). A mismatch, an engine that reports no cap, and a cap
// the controller can't compute (capErr) fail the verification with causeCap. A verification that has already failed
// keeps its verdict and cause: a failed rehash still restages, a failed read still retries, and a settings
// contradiction or a shape misfit, which no cap causes, still stops the class.
func judgeCap(data verificationData, v *agentapi.VerifyResult, share, injected string, capErr error) verificationData {
	data.Share, data.Cap = share, injected
	if data.Verdict != v1alpha1.VerdictPass {
		return data
	}
	fail := func(msg string) verificationData {
		data.Verdict, data.Cause, data.Message = v1alpha1.VerdictFail, causeCap, msg
		return data
	}
	got, reported := v.Settings[capSetting]
	switch {
	case capErr != nil:
		return fail(fmt.Sprintf("the cap of its share %s can't be verified: %v", share, capErr))
	case !reported:
		return fail(fmt.Sprintf("the engine did not report %s, so its cap can't be verified against the cap %s injected for its share %s", capSetting, injected, share))
	case !sameSetting(capSetting, got, injected):
		return fail(fmt.Sprintf("the engine reports %s %q, not the cap %s injected for its share %s", capSetting, got, injected, share))
	}
	return data
}

// keyShare adds a shared Instance's share and co-tenancy to its gate key (HBEP-259, phase 1, The throughput gate):
// its claim's gpuMemory, and its device's co-tenancy when its warm-up ran: the one its verification record keeps
// (verificationData.CoTenancy, written with the warm-up share the warm-up ran at), else the claims on its device as
// the pass that judges its settled warm-up reads them (shareOf). record, when given, names the verification record the
// warm-up ran under. An Instance without a claim keeps its key as it is, unless its deployment declares a share: then
// why says so, and the gate records only, since a shared Instance is never judged against a whole-GPU entry.
func (p *pass) keyShare(in *v1alpha1.Instance, key *v1alpha1.ReferenceKey, records ...string) (why string, err error) {
	record := ""
	if len(records) > 0 {
		record = records[0]
	}
	alloc := p.allocFor(in)
	s, shared, err := shareOf(in, alloc)
	switch {
	case err != nil:
		return "", err
	case shared:
		q := v1alpha1.ShareQuantity(s.gpuMemory.String())
		n := s.coTenancy
		if record != "" && shareable(alloc) {
			d, found, err := p.r.readVerification(p.ctx, in.Namespace, record)
			if err != nil {
				return "", err
			}
			if found && d.CoTenancy > 0 {
				n = d.CoTenancy
			}
		}
		key.Share, key.CoTenancy = &q, &n
	case p.declaresShare():
		return "its deployment declares a share, and its Allocation's share record holds no claim for it, so its share and co-tenancy are not known", nil
	}
	return "", nil
}
