package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// When the job doesn't fit what was claimed, and the device a claim names (HBEP-259, phase 1, The agent: Devices,
// Shareable, and mixed versions, When the job doesn't fit what was claimed; amended 2026-12-30).
//
// A claim's gpuIndex is a position: the GPU at that position among the GPUs the agent registers, in index order, from 0
// (registeredGPU). The desired state's gpuIndex and the cap verification checks (injectedCap) take the registered GPU at
// that position, so a claim never changes once written.
//
// When the agent registers, the claims are judged against its registration (judgeShares): an agent without the
// instances capability holds none of them, the first included; a position it registered no GPU at holds none; and
// where the shares on a device exceed its registered memory, every claim there but the first is not held. That last
// judgement stays as it was made: a claim ended so leaves the record, and the claims left could fit, so a device that
// has overflowed (its refusal record names the Allocation, by UID, and the position) keeps every claim but the first
// not held, and no Instance is listed after the first list began. The Backend
// lists only the claims held (Desired), and each deployment's own pass ends its own Instance whose claim isn't held
// with ShareDoesNotFit (endIfShareDoesNotFit), a failed end that counts toward the loop pause and triggers no hold,
// after writing the refusal record (shareRefusal), which refuses further sharing on that partition (memory) or Provider
// (agent build) with SpecUnsupported until the profile's gpuMemory or the Provider's agent build differs (refusedOn).
// A device's record is also written by any pass before it removes a confirmed claim from the record (recordOverflow),
// so the judgement survives the first claim leaving before a misfit's own pass has run.
// All of it is gated on the shareable mark, which only the placement of a deployment with a share writes.

// recordShareRefused is the value of v1alpha1.LabelRecord on a share refusal record (shareRefusal).
const recordShareRefused = "share-refused"

// shareRefusal kinds.
const (
	refusedMemory     = "memory"
	refusedCapability = "capability"
)

// shareRefusal is a share refusal record's data: the Provider and, for a device that couldn't hold the shares, its
// partition with the partition's gpuMemory as the profile gave it and the memory the agent registered for the device
// (0 when it registered none at the claim's position); or, for an agent without the instances capability, the agent
// build's digest the Allocation was submitted with.
type shareRefusal struct {
	Kind          string `json:"kind"`
	Provider      string `json:"provider"`
	Partition     string `json:"partition,omitempty"`
	GPUMemory     string `json:"gpuMemory,omitempty"`
	RegisteredMiB int64  `json:"registeredMiB,omitempty"`
	AgentDigest   string `json:"agentDigest,omitempty"`
	// Allocation and Instance name where it was found, for the message; for a device, the Allocation's UID and the
	// claims' position, which keep the judgement on that device as it was made (overflowedOn).
	Allocation    string    `json:"allocation"`
	AllocationUID types.UID `json:"allocationUID,omitempty"`
	Position      int32     `json:"position,omitempty"`
	// KeptUID is, for a device, the UID of the claim held there when it overflowed: the first, the one claim it holds
	// from then on, whichever claims leave the record later.
	KeptUID  types.UID `json:"keptUID,omitempty"`
	Instance string    `json:"instance"`
}

// shareable reports whether the Allocation is a shareable one with a share record: the shareable mark, which only the
// placement of a deployment with a share writes (markShareable), and a record.
func shareable(a *v1alpha1.Allocation) bool {
	return a != nil && a.Annotations[v1alpha1.AnnotationShareable] == "true" && hasShareRecord(a)
}

// registeredGPU is the GPU at position pos among the GPUs a registration names, in index order (HBEP-259, phase 1, The
// agent: Devices); false when there is none at that position.
func registeredGPU(gpus []agentapi.GPU, pos int32) (agentapi.GPU, bool) {
	sorted := slices.Clone(gpus)
	slices.SortStableFunc(sorted, func(a, b agentapi.GPU) int { return a.Index - b.Index })
	if pos < 0 || int(pos) >= len(sorted) {
		return agentapi.GPU{}, false
	}
	return sorted[pos], true
}

// claimKey names a claim: its deployment and its Instance.
type claimKey struct{ deployment, instance string }

// confirmedClaims are a record's confirmed claims (those with a uid), in the record's order: only a confirmed Instance
// is ever listed in a desired state (The confirm), and a claim unconfirmed once the job has started never will be.
func confirmedClaims(entries []v1alpha1.ShareEntry) []v1alpha1.ShareEntry {
	var out []v1alpha1.ShareEntry
	for _, e := range entries {
		if e.UID != "" {
			out = append(out, e)
		}
	}
	return out
}

// shareMisfit is why a claim is not held, with the refusal it records.
type shareMisfit struct {
	why     string
	refusal shareRefusal
}

// judgeShares judges the confirmed claims of a record against a registration (HBEP-259, phase 1, When the job doesn't
// fit what was claimed): it returns, by claim, why each claim the job can't hold is not held; a claim it doesn't name is
// held. Without the instances capability no claim is held, the first included. A claim on a position the agent
// registered no GPU at is not held, and records no refusal (a reading: the text names a device's memory and the
// capability; one node's registration is no reason to refuse a partition). Where the shares on a device sum to more
// than its registered memory (MiB × 2^20 bytes), every claim on it but the first, in the record's order, is not held;
// and once the device has overflowed (its refusal record), only the claim then first is held there (overflowed gives
// its UID), so no claim is held later that the first judgement did not hold.
func judgeShares(claims []v1alpha1.ShareEntry, reg registration, overflowed func(pos int32) (types.UID, bool)) map[claimKey]shareMisfit {
	out := map[claimKey]shareMisfit{}
	if !reg.instances {
		for _, e := range claims {
			out[claimKey{e.Deployment, e.Instance}] = shareMisfit{
				why:     "its Allocation's agent registered without the instances capability, so it runs no Instance of a shared Allocation",
				refusal: shareRefusal{Kind: refusedCapability},
			}
		}
		return out
	}
	byDevice := map[int32][]v1alpha1.ShareEntry{}
	var positions []int32
	for _, e := range claims {
		if _, ok := byDevice[e.GPUIndex]; !ok {
			positions = append(positions, e.GPUIndex)
		}
		byDevice[e.GPUIndex] = append(byDevice[e.GPUIndex], e)
	}
	for _, pos := range positions {
		on := byDevice[pos]
		g, ok := registeredGPU(reg.gpus, pos)
		if !ok {
			for _, e := range on {
				out[claimKey{e.Deployment, e.Instance}] = shareMisfit{
					why: fmt.Sprintf("its Allocation's agent registered no GPU at the claim's device position %d (%d registered)", pos, len(reg.gpus)),
				}
			}
			continue
		}
		var sum int64
		for _, e := range on {
			sum += e.GPUMemory.Value()
		}
		kept, was := overflowed(pos)
		if sum <= g.MemoryMiB<<20 && !was {
			continue
		}
		if !was {
			kept = on[0].UID
		}
		for _, e := range on {
			if e.UID == kept {
				continue
			}
			out[claimKey{e.Deployment, e.Instance}] = shareMisfit{
				why: fmt.Sprintf("the shares on its device, GPU %d, sum to %d bytes, above the %d MiB its Allocation's agent registered for it; the first claim there keeps it",
					g.Index, sum, g.MemoryMiB),
				refusal: shareRefusal{Kind: refusedMemory, RegisteredMiB: g.MemoryMiB, Position: pos, KeptUID: kept},
			}
		}
	}
	return out
}

// shareRefusalName is a refusal record's name: share-refused-<hash>, the hash of what it refuses on, so the same refusal
// found twice (two deployments' Instances ended for one agent build) is one record.
func shareRefusalName(r shareRefusal) string {
	h := sha256.Sum256([]byte(strings.Join([]string{r.Kind, r.Provider, r.Partition, r.GPUMemory, strconv.FormatInt(r.RegisteredMiB, 10), r.AgentDigest,
		string(r.AllocationUID), strconv.Itoa(int(r.Position))}, "\x00")))
	return "share-refused-" + hex.EncodeToString(h[:8])
}

// writeShareRefusal creates the refusal record in the namespace; one that exists already is the same refusal.
func (p *pass) writeShareRefusal(r shareRefusal) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	rec := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: shareRefusalName(r), Namespace: p.key.Namespace,
			Labels: map[string]string{v1alpha1.LabelRecord: recordShareRefused, v1alpha1.LabelProvider: r.Provider}},
		Data:     runtime.RawExtension{Raw: raw},
		Revision: 1,
	}
	if err := p.r.Client.Create(p.ctx, rec, owner); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create share refusal record %s: %w", rec.Name, err)
	}
	// The pass that writes it places nothing it refuses either: the records were read at its start, and placement runs
	// later in the same pass (as a crash-loop hold's record, hold.go).
	p.shareRefusals = append(p.shareRefusals, r)
	return nil
}

// loadShareRefusals reads the namespace's share refusal records, for a deployment that places as a share group's
// member (sharesPlacement): nothing is read for any other deployment (recordOverflow reads them itself where it finds an
// overflow).
func (p *pass) loadShareRefusals() error {
	if !p.sharesPlacement() {
		return nil
	}
	rs, err := readShareRefusals(p.ctx, p.r.Reader, p.key.Namespace)
	p.shareRefusals = rs
	return err
}

// overflowedOn is, for an Allocation, whether the device at a position has overflowed, and the claim then held there: a
// memory refusal record names the Allocation by UID and that position (judgeShares).
func overflowedOn(refusals []shareRefusal, a *v1alpha1.Allocation) func(pos int32) (types.UID, bool) {
	return func(pos int32) (types.UID, bool) {
		for _, r := range refusals {
			if r.Kind == refusedMemory && r.AllocationUID == a.UID && r.Position == pos {
				return r.KeptUID, true
			}
		}
		return "", false
	}
}

// readShareRefusals reads the namespace's share refusal records' data with the reader.
func readShareRefusals(ctx context.Context, rd client.Reader, namespace string) ([]shareRefusal, error) {
	var list appsv1.ControllerRevisionList
	if err := rd.List(ctx, &list, client.InNamespace(namespace), client.MatchingLabels{v1alpha1.LabelRecord: recordShareRefused}); err != nil {
		return nil, fmt.Errorf("list share refusal records: %w", err)
	}
	var out []shareRefusal
	for _, rec := range list.Items {
		var r shareRefusal
		if json.Unmarshal(rec.Data.Raw, &r) != nil || r.Provider == "" {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// partitionGPUMemory is a Provider's partition's gpuMemory as a refusal records it, "" when the profile gives none.
func partitionGPUMemory(pv *providerView) string {
	if pv == nil || pv.partition.GPUMemory == nil {
		return ""
	}
	return pv.partition.GPUMemory.String()
}

// refusedOn is why sharing on the Provider is refused by a refusal record whose values still hold, "" for none
// (HBEP-259, phase 1, When the job doesn't fit what was claimed): a device that couldn't hold the shares refuses its
// partition while the partition's gpuMemory is the one recorded, and an agent without the capability refuses the
// Provider while its agent build is the one recorded.
func (p *pass) refusedOn(pv *providerView) string {
	for _, r := range p.shareRefusals {
		if r.Provider != pv.name {
			continue
		}
		switch r.Kind {
		case refusedMemory:
			if r.Partition == pv.partition.Name && r.GPUMemory == partitionGPUMemory(pv) {
				return fmt.Sprintf("sharing on partition %s of Provider %s is refused: the agent of Allocation %s registered %d MiB for the device of claim %s, which can't hold the shares its gpuMemory %s allows; it is refused until the partition's gpuMemory changes (HBEP-259, phase 1, When the job doesn't fit what was claimed)",
					pv.partition.Name, pv.name, r.Allocation, r.RegisteredMiB, r.Instance, r.GPUMemory)
			}
		case refusedCapability:
			if r.AgentDigest == pv.agentDigest {
				return fmt.Sprintf("sharing on Provider %s is refused: the agent of Allocation %s, build %s, registered without the instances capability; it is refused until the Provider's agent build changes (HBEP-259, phase 1, When the job doesn't fit what was claimed)",
					pv.name, r.Allocation, r.AgentDigest)
			}
		}
	}
	return ""
}

// endIfShareDoesNotFit ends an Instance of this deployment with ShareDoesNotFit when its Allocation's agent has
// registered and the registration can't hold its claim (judgeShares), after writing the refusal record (HBEP-259,
// phase 1, When the job doesn't fit what was claimed). It reports whether it ended it. The end is a failed one (a
// failing event; never back while a co-tenant lives, by the ended-alone mark; counted toward the loop pause; no hold
// trigger), and releases the Allocation once nothing else on it lives. Only on a shareable Allocation, and only for an
// Instance whose confirmed claim is in the record.
func (p *pass) endIfShareDoesNotFit(in *v1alpha1.Instance, alloc *v1alpha1.Allocation) (bool, error) {
	if !shareable(alloc) {
		return false, nil
	}
	regs := p.r.Backend.registrations(alloc.UID)
	if len(regs) == 0 {
		return false, nil
	}
	entries, err := v1alpha1.DecodeShares(alloc.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return false, fmt.Errorf("Allocation %s: %w", alloc.Name, err)
	}
	claims := confirmedClaims(entries)
	if i := slices.IndexFunc(claims, func(e v1alpha1.ShareEntry) bool {
		return e.Deployment == p.key.Name && e.Instance == in.Name && e.UID == in.UID
	}); i < 0 {
		return false, nil
	}
	m, misfit := judgeShares(claims, regs[len(regs)-1], overflowedOn(p.shareRefusals, alloc))[claimKey{p.key.Name, in.Name}]
	if !misfit {
		return false, nil
	}
	if m.refusal.Kind != "" {
		if err := p.writeShareRefusal(p.refusalOn(m.refusal, alloc, in.Name)); err != nil {
			return true, err
		}
	}
	msg := fmt.Sprintf("Allocation %s can't hold its claim: %s", alloc.Name, m.why)
	return true, p.failNoted(in, alloc, v1alpha1.ReasonShareDoesNotFit, msg,
		fmt.Sprintf("the job of Allocation %s can't hold the Instance's claim in its share record; the Instance's end message says why", alloc.Name))
}

// refusalOn is a misfit's refusal (judgeShares) as its record holds it, for the misfit claim of the Instance named
// instance on the Allocation: the Provider, the Allocation's name and the Instance's for the message; for a device, the
// partition, its gpuMemory as the pass's view of the Provider gives it, and the Allocation's UID; for an agent build, the
// build's digest. One function for every writer, so the same refusal found by two passes is one record (shareRefusalName).
func (p *pass) refusalOn(r shareRefusal, alloc *v1alpha1.Allocation, instance string) shareRefusal {
	r.Provider, r.Allocation, r.Instance = alloc.Labels[v1alpha1.LabelProvider], alloc.Name, instance
	if b := alloc.Spec.ForProvider.Batch; b != nil {
		if r.Kind == refusedMemory {
			r.Partition = b.Partition
		} else {
			r.AgentDigest = b.AgentDigest
		}
	}
	if r.Kind == refusedMemory {
		r.GPUMemory, r.AllocationUID = partitionGPUMemory(p.pvOf(alloc.Labels)), alloc.UID
	}
	return r
}

// dropsConfirmed reports whether a record's next value leaves out a confirmed claim of its current one.
func dropsConfirmed(entries, next []v1alpha1.ShareEntry) bool {
	for _, e := range entries {
		if e.UID != "" && claimIndex(next, e.Deployment, e.Instance) < 0 {
			return true
		}
	}
	return false
}

// recordOverflow writes the refusal record of each device of a shareable Allocation whose confirmed claims its agent's
// latest registration can't hold (judgeShares) and that has no record yet, before a confirmed claim leaves the
// Allocation's share record (HBEP-259, phase 1, When the job doesn't fit what was claimed; the science agent's ruling on
// PR D2, #259 comment 8262305682: "the refusal record written before the first claim leaves"). Without it a device that
// overflowed loses its judgement once the claim held there, the first, leaves before a misfit's own pass has written the
// record (endIfShareDoesNotFit): the claims left could fit, and the next one, never held, would be listed after the
// first list began, its image built beside a loaded engine. The record names the claim held when it overflowed, the
// first (keptUID), and the misfit it found first; the record's name doesn't depend on which, so a misfit's own pass
// finds the same record. A device with a record already keeps it (overflowedOn): once a device overflows with no record
// the pass knows of, the pass reads the namespace's records again, so neither a pass that never reads them for placement
// (one of a deployment without a share, or gone) nor one that read them before another pass wrote the device's writes a
// second record of it, which could name another claim as held. Nothing is read or written for an Allocation that isn't
// shareable, or whose registered devices hold its claims.
//
// It reports whether the claims may leave (removable). While a shareable Allocation's job runs and its agent has no
// registration with this controller (registrations are in memory: after a controller restart, until the agent registers
// again), whether a device overflowed can't be judged, so a confirmed claim leaves the record only when no confirmed
// claim that stays in next, the record without the claims leaving, names a live Instance on the Allocation (onA, the
// Instances on it): otherwise the claim held when the device overflowed could leave unrecorded, and the agent,
// registering again, would be sent the next claim, never held, whose image it would build while the leaving Instance's
// engine is still loaded (HBEP-259, phase 1, A restage that needs a build: "loaded" includes an engine being stopped).
// The agent's registration enqueues every deployment on the Allocation (Backend.Register), whose passes then judge,
// record and remove. Nothing waits before the job runs or once it has ended (nothing is listed then), nor when every
// claim that stays names an ended Instance or none (the Backend lists only live Instances).
func (p *pass) recordOverflow(a *v1alpha1.Allocation, entries, next []v1alpha1.ShareEntry, onA []*v1alpha1.Instance) (removable bool, err error) {
	if !shareable(a) {
		return true, nil
	}
	regs := p.r.Backend.registrations(a.UID)
	if len(regs) == 0 {
		if a.Status.AtProvider.Phase != v1alpha1.AllocationRunning {
			return true, nil
		}
		for _, e := range confirmedClaims(next) {
			if slices.ContainsFunc(onA, func(in *v1alpha1.Instance) bool { return claimsInstance(in, e, a) && !ended(in) }) {
				return false, nil
			}
		}
		return true, nil
	}
	claims := confirmedClaims(entries)
	misfits := judgeShares(claims, regs[len(regs)-1], overflowedOn(p.shareRefusals, a))
	unrecorded := func() bool {
		return slices.ContainsFunc(claims, func(e v1alpha1.ShareEntry) bool {
			m := misfits[claimKey{e.Deployment, e.Instance}]
			if m.refusal.Kind != refusedMemory {
				return false
			}
			_, was := overflowedOn(p.shareRefusals, a)(m.refusal.Position)
			return !was
		})
	}
	if !unrecorded() {
		return true, nil // no device overflows as judged now, or each one that did has its record
	}
	// A device that overflows with no record the pass knows of: the records are read again, since another pass may have
	// written it since this one read them (or this one never did), and the device judged with them.
	rs, err := readShareRefusals(p.ctx, p.r.Reader, p.key.Namespace)
	if err != nil {
		return false, err
	}
	p.shareRefusals = rs
	misfits = judgeShares(claims, regs[len(regs)-1], overflowedOn(p.shareRefusals, a))
	for _, e := range claims {
		m, ok := misfits[claimKey{e.Deployment, e.Instance}]
		if !ok || m.refusal.Kind != refusedMemory {
			continue
		}
		if _, was := overflowedOn(p.shareRefusals, a)(m.refusal.Position); was {
			continue
		}
		if err := p.writeShareRefusal(p.refusalOn(m.refusal, a, e.Instance)); err != nil {
			return false, err
		}
	}
	return true, nil
}

// warmUpShare is the most concurrent sessions a listed Instance's warm-up asks, and is judged at (HBEP-259, phase 1, The
// agent: Several Instances, as ruled on PR D2: "each listed Instance's warm-up asks at most its share, ceil(1024/n) for
// n listed Instances, and is judged at it"): target, at most agentapi.MaxWorkerTargetSessions(n), n the confirmed claims
// in its shareable Allocation's record. Those are every Instance its list can hold, never fewer than are listed, so the
// agent never refuses a list for a warm-up above its share. Without a shareable Allocation it is target, as before.
func warmUpShare(target int32, a *v1alpha1.Allocation) int32 {
	if !shareable(a) {
		return target
	}
	entries, err := v1alpha1.DecodeShares(a.Annotations[v1alpha1.AnnotationShares])
	if err != nil {
		return target
	}
	n := len(confirmedClaims(entries))
	if n < 1 {
		return target
	}
	return min(target, agentapi.MaxWorkerTargetSessions(n))
}

// warmUpSessions is the warm-up a listed Instance asks and is judged at: the share its verification record keeps
// (verificationData.WarmUpSessions), written when its claims were read for the verification, so the Backend that sends
// it and the pass that judges it read one number whatever claims leave between them (the science agent's ruling on PR
// D2, #259 comment 8262305682); a record without one (written before it was kept) reads the share from the record as
// it is now (warmUpShare).
func warmUpSessions(d verificationData, target int32, a *v1alpha1.Allocation) int32 {
	if d.WarmUpSessions > 0 {
		return d.WarmUpSessions
	}
	return warmUpShare(target, a)
}
