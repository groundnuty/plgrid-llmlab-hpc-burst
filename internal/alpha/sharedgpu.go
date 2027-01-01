package alpha

// The shared-GPU row (HBEP-259, phase 1, Test plan, "Live, Sano", and Graduation criteria, "Phase 1, beta"): the two deployments of
// examples/modeldeployment-sano-shared-nanbeige-inkling.yaml, Nanbeige4.3-3B at 24Gi and Inkling-2-Mini at 48Gi, applied together on a throwaway stack,
// share ONE Allocation of one Sano A100. The row judges, as the API, the front and the cluster show it:
//
//  1. both Instances ready, on one Allocation, marked shareable, whose share record holds exactly the two claims, each confirmed with its Instance's
//     UID, at GPU position 0, with its deployment's gpuMemory;
//  2. each engine capped: its verification record carries its share, the cap the controller computed (24Gi -> 0.3, 48Gi -> 0.6 of the registered
//     81,920 MiB, written out here), the engine's reported gpu-memory-utilization equal to it as a number, and a pass;
//  3. each passes the model rows' modelserve checks through the front (internal/modelcheck, as alpha-sano-model-*), the image check on Inkling;
//  4. the victim's engine (Nanbeige's) found as exactly one process of the job running its launch's command with its cap as the last argument, and
//     killed through a pidfd, as the serve row's worker fault kills; from the kill until the victim is back, every chat sent to the survivor through
//     the front is answered 200 by the survivor's Instance, at least one while the victim was down, and the survivor is never restarted nor seen out
//     of ready;
//  5. the victim back: the same Instance on the same Allocation, exactly one more restart, at the worker rung, ready, answering through the front
//     under its own UID, and its verification record written for that restart with its cap and a pass;
//  6. exactly one Allocation, one Instance per member and one job across the run, and the job ended once both deployments are deleted.
//
// The verifications that would prove nothing, and are not the row's (each has a dry fault that fails it):
//   - the annotation shareable alone: a member that runs alone, capped, on an Allocation of its own is marked too; the row wants one Allocation, both
//     Instances on it and both confirmed claims in its record;
//   - the cap in the record alone: it is the controller's own figure; the row wants the engine's reported value equal to it, and the figure equal to
//     the share over the registered memory written out here;
//   - a chat to the survivor before the kill or after the victim is back: it proves nothing of the window; the row counts only chats the victim was
//     down for, and wants at least one;
//   - an answer alone: the front may answer a member's model from the other Instance only if the routing is wrong; the row wants each answer's
//     Instance header to be the survivor's UID;
//   - the victim ready alone: a new Instance, or one on a second Allocation (a move), would be ready too; the row wants the same UID on the same
//     Allocation, one more worker-rung restart, and no second Allocation or Instance in the watch;
//   - an Instance or Allocation count at the end: one created and gone between two reads would be missed; the row counts every UID the watch saw.

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// SanoSharedGPUName is the row's name, and SanoSharedDeployment the example it applies whole.
const (
	SanoSharedGPUName    = "alpha-sano-shared-gpu"
	SanoSharedDeployment = "modeldeployment-sano-shared-nanbeige-inkling.yaml"
)

// SharedMember is one member of the row's group as the row expects it: its deployment's name and model in the example, its share as written, and the
// cap the agent injects for it on a Sano A100, written out (the share over the 81,920 MiB the agent registers, rounded down to four decimals; HBEP-259,
// phase 1, The cap), never computed by the code under test.
type SharedMember struct {
	Name, Model, Share, Cap string
	// Images says the member's model takes images, so its modelserve flow sends the two images.
	Images bool
}

// SanoSharedMembers are the example's two deployments, in its order.
func SanoSharedMembers() []SharedMember {
	return []SharedMember{
		{Name: "sano-shared-nanbeige43-3b", Model: "Nanbeige/Nanbeige4.3-3B", Share: "24Gi", Cap: "0.3"},
		{Name: "sano-shared-inkling-2-mini", Model: "thinkingmachines/Inkling-2-Mini", Share: "48Gi", Cap: "0.6", Images: true},
	}
}

// The member whose engine the row kills, and the one that serves on. Nanbeige's restart is the case the design guards: a new engine profiling the
// device's memory beside a loaded co-tenant (HBEP-259, phase 1, Start order and builds).
const (
	SharedVictim   = 0
	SharedSurvivor = 1
)

// SanoSharedGPURow is the row: one job of one A100 on Sano's gpu partition, the shortest lease the profile's clock allows (the run ends well before it,
// by deleting both deployments), the model rows' budget, posted to #259, and the Provider's own staging directory. Its two deployments keep the
// example's names, share.with, shares, host shares and max-model-len (32768, the rows' own); the run gives each the row's Provider, lease and request
// deadline, and the end that keeps the row to one job (liveWorld reads the example whole, groupOf).
func SanoSharedGPURow() Row {
	return Row{Name: SanoSharedGPUName, Cluster: "sano", Partition: "gpu", GPUs: 1, Lease: MinLease(), Budget: 150 * time.Minute, MostJobs: 1,
		PostsTo: "#259", Deployment: SanoSharedDeployment, ProviderStaging: true}
}

// IsSanoSharedGPU says whether a row is the shared-GPU row.
func IsSanoSharedGPU(name string) bool { return name == SanoSharedGPUName }

// CapRecordObs is what a verification record says of a shared engine's cap: its name, the restart it was written for ("start", "worker", ...),
// the share and the cap the controller recorded, the engine's reported gpu-memory-utilization, and the verdict.
type CapRecordObs struct {
	Read     bool   `json:"read"`
	Name     string `json:"name"`
	Restart  string `json:"restart"`
	Share    string `json:"share"`
	Cap      string `json:"cap"`
	Reported string `json:"reported"`
	Verdict  string `json:"verdict"`
}

// ShareClaimObs is one claim of the Allocation's share record, as the row read it.
type ShareClaimObs struct {
	Deployment string `json:"deployment"`
	Instance   string `json:"instance"`
	UID        string `json:"uid"`
	GPUIndex   int32  `json:"gpuIndex"`
	GPUMemory  string `json:"gpuMemory"`
}

// SharedMemberObs is one member as the run saw it: its first Instance, its deployment as the API held it, its verification record's cap once
// ready, its modelserve flow's observation and its deployment ID under its tag.
type SharedMemberObs struct {
	Name         string         `json:"name"`
	Model        string         `json:"model"`
	InstanceUID  string         `json:"instanceUID"`
	InstanceName string         `json:"instanceName"`
	Allocation   string         `json:"allocation"`
	ReadyAt      time.Time      `json:"readyAt"`
	Deployment   DeploymentSpec `json:"deployment"`
	Record       CapRecordObs   `json:"record"`
	Checks       modelcheck.Obs `json:"checks"`
	Identity     IdentityObs    `json:"identity"`
}

// SurvivorChat is one chat sent to the survivor through the front while the run waited for the victim: when, its status (0 when no answer came), the
// Instance its reply named, and whether the victim was down when it was sent (not ready again with its restart recorded).
type SurvivorChat struct {
	At          time.Time `json:"at"`
	Status      int       `json:"status"`
	InstanceUID string    `json:"instanceUID"`
	VictimDown  bool      `json:"victimDown"`
}

// SharedKillObs is the kill of the victim's engine and what followed it.
type SharedKillObs struct {
	// Found says exactly one process of the job ran the victim's launch command with its cap as the last argument, and Killed when it was killed.
	Found  bool      `json:"found"`
	Killed time.Time `json:"killed"`
	// Chats are the survivor's chats from the kill until the victim was back.
	Chats []SurvivorChat `json:"chats"`
	// SurvivorRestarts are the survivor's status.restarts before the kill and once the victim was back; SurvivorNotReady says a version of the
	// survivor's Instance the watch saw between the kill and the victim's return was not ready.
	SurvivorRestartsBefore int  `json:"survivorRestartsBefore"`
	SurvivorRestartsAfter  int  `json:"survivorRestartsAfter"`
	SurvivorNotReady       bool `json:"survivorNotReady"`
	// Ended says the victim's Instance ended (or was gone) after the kill instead of restarting at its worker rung, with the reason it ended with:
	// a move places it on another Allocation, a second GPU job, which the row must not make.
	Ended     bool   `json:"ended"`
	EndReason string `json:"endReason,omitempty"`
	// The victim once back: its Instance's UID and Allocation, its status.restarts before and after, the parts of the restarts the kill added,
	// when it answered through the front again under its own UID, and its verification record then.
	Back           bool         `json:"back"`
	BackUID        string       `json:"backUID"`
	BackAllocation string       `json:"backAllocation"`
	RestartsBefore int          `json:"restartsBefore"`
	RestartsAfter  int          `json:"restartsAfter"`
	NewParts       []string     `json:"newParts"`
	ServedAgainAt  time.Time    `json:"servedAgainAt"`
	Record         CapRecordObs `json:"record"`
}

// SharedGPUObs is a run of the row.
type SharedGPUObs struct {
	Members []SharedMemberObs `json:"members"`
	// Allocation is the Allocation the first member's Instance was on once both were ready, with its shareable mark and its share record.
	Allocation string          `json:"allocation"`
	Shareable  bool            `json:"shareable"`
	ClaimsRead bool            `json:"claimsRead"`
	Claims     []ShareClaimObs `json:"claims"`
	Kill       SharedKillObs   `json:"kill"`
	// Allocations and Instances count every UID the watch and the API showed across the run, once the watch caught up at its end, and InstancesOf
	// those of each member's deployment, by its name.
	Allocations int            `json:"allocations"`
	Instances   int            `json:"instances"`
	InstancesOf map[string]int `json:"instancesOf"`
	// JobEnded says the cluster's record showed the run's job ended once both deployments were deleted.
	JobEnded              bool     `json:"jobEnded"`
	Tags                  []string `json:"tags"`
	Responses, Attributed int
}

// sameCap says two caps are one number (the controller's rule: 0.30 is 0.3); false when either is not a number.
func sameCap(a, b string) bool {
	x, errA := strconv.ParseFloat(strings.TrimSpace(a), 64)
	y, errB := strconv.ParseFloat(strings.TrimSpace(b), 64)
	return errA == nil && errB == nil && x == y
}

// capChecks judges one verification record of a member's engine against the member's share and cap; restart, when not empty, is the restart the
// record must have been written for.
func capChecks(who string, m SharedMember, r CapRecordObs, restart string) []string {
	if !r.Read {
		return []string{who + ": its verification record was not read"}
	}
	var f []string
	if r.Share != m.Share {
		f = append(f, fmt.Sprintf("%s: its verification record's share is %q, want %s", who, r.Share, m.Share))
	}
	if r.Cap != m.Cap {
		f = append(f, fmt.Sprintf("%s: its verification record's cap is %q, want %s (%s of the registered 81,920 MiB)", who, r.Cap, m.Cap, m.Share))
	}
	if !sameCap(r.Reported, m.Cap) {
		f = append(f, fmt.Sprintf("%s: its engine reported gpu-memory-utilization %q, want the cap %s", who, r.Reported, m.Cap))
	}
	if r.Verdict != string(v1alpha1.VerdictPass) {
		f = append(f, fmt.Sprintf("%s: its verification's verdict is %q, want %s", who, r.Verdict, v1alpha1.VerdictPass))
	}
	if restart != "" && r.Restart != restart {
		f = append(f, fmt.Sprintf("%s: its latest verification record was written for %q, want %q", who, r.Restart, restart))
	}
	return f
}

// memberChecks are a member's modelserve checks, each problem named with its model: the model rows' own (modelChecks), its identity under the tag
// included, and the image check on a member that takes images.
func memberChecks(row Row, m SharedMember, o SharedMemberObs) []string {
	var f []string
	r := Row{Name: row.Name, ImageCheck: m.Images}
	for _, c := range modelChecks(r, ModelServeObs{Obs: o.Checks, Identity: o.Identity}) {
		for _, p := range c.Problems() {
			f = append(f, m.Model+": "+p)
		}
	}
	return f
}

// claimChecks judges the Allocation's share record: exactly the two members' claims, each for its member's Instance, confirmed with its UID, at GPU
// position 0, with its deployment's gpuMemory.
func claimChecks(members []SharedMember, o SharedGPUObs) []string {
	if !o.ClaimsRead {
		return []string{"the Allocation's share record was not read"}
	}
	var f []string
	if len(o.Claims) != len(members) {
		f = append(f, fmt.Sprintf("the Allocation's share record holds %d claims, want %d, one per member", len(o.Claims), len(members)))
	}
	for i, m := range members {
		var mine []ShareClaimObs
		for _, c := range o.Claims {
			if c.Deployment == m.Name {
				mine = append(mine, c)
			}
		}
		if len(mine) != 1 {
			f = append(f, fmt.Sprintf("%s: the share record holds %d claims of its deployment, want 1", m.Model, len(mine)))
			continue
		}
		c := mine[0]
		if i < len(o.Members) && (c.Instance != o.Members[i].InstanceName || c.UID == "" || c.UID != o.Members[i].InstanceUID) {
			f = append(f, fmt.Sprintf("%s: its claim is not confirmed for its Instance (claim for %q, UID %q)", m.Model, c.Instance, c.UID))
		}
		if c.GPUIndex != 0 {
			f = append(f, fmt.Sprintf("%s: its claim is at GPU position %d, want 0", m.Model, c.GPUIndex))
		}
		if c.GPUMemory != m.Share {
			f = append(f, fmt.Sprintf("%s: its claim's gpuMemory is %q, want %s", m.Model, c.GPUMemory, m.Share))
		}
	}
	return f
}

// killChecks judges the kill of the victim's engine, the survivor while the victim was down, and the victim's return.
func killChecks(members []SharedMember, o SharedGPUObs) []string {
	k := o.Kill
	victim, survivor := members[SharedVictim], members[SharedSurvivor]
	if !k.Found || k.Killed.IsZero() {
		return []string{victim.Model + ": its engine was not found as exactly one process of the job running its launch's command with its cap, so nothing was killed"}
	}
	var f []string
	survivorUID, victimUID := "", ""
	if len(o.Members) == len(members) {
		survivorUID, victimUID = o.Members[SharedSurvivor].InstanceUID, o.Members[SharedVictim].InstanceUID
	}
	down := 0
	for _, c := range k.Chats {
		switch {
		case c.Status != 200:
			f = append(f, fmt.Sprintf("%s: a chat sent while waiting for the victim was answered %d, want 200", survivor.Model, c.Status))
		case survivorUID == "" || c.InstanceUID != survivorUID:
			f = append(f, fmt.Sprintf("%s: a chat sent while waiting for the victim was answered by another Instance than the survivor's", survivor.Model))
		}
		if c.VictimDown {
			down++
		}
	}
	if down == 0 {
		f = append(f, fmt.Sprintf("%s: no chat was sent while the victim was down, so its serving on is not shown", survivor.Model))
	}
	if k.SurvivorRestartsAfter != k.SurvivorRestartsBefore {
		f = append(f, fmt.Sprintf("%s: restarted %d time(s) across the victim's kill, want none", survivor.Model, k.SurvivorRestartsAfter-k.SurvivorRestartsBefore))
	}
	if k.SurvivorNotReady {
		f = append(f, fmt.Sprintf("%s: its Instance was seen not ready between the victim's kill and its return", survivor.Model))
	}
	if k.Ended {
		return append(f, fmt.Sprintf("%s: its Instance ended after its kill (reason %q) instead of restarting at the worker rung: a move to another Allocation is a second GPU job, which this one-job row must not make", victim.Model, k.EndReason))
	}
	if !k.Back || k.ServedAgainAt.IsZero() {
		return append(f, victim.Model+": did not come back ready and answering through the front after its kill")
	}
	if victimUID == "" || k.BackUID != victimUID {
		f = append(f, victim.Model+": came back as another Instance than the one killed")
	}
	if k.BackAllocation == "" || k.BackAllocation != o.Allocation {
		f = append(f, victim.Model+": came back on another Allocation than the shared one (a move): a second GPU job, which this one-job row must not make")
	}
	if n := k.RestartsAfter - k.RestartsBefore; n != 1 || len(k.NewParts) != 1 || !strings.HasPrefix(k.NewParts[0], "worker-") {
		f = append(f, fmt.Sprintf("%s: %d restart(s) after its kill, of parts %v; want one, at the worker rung", victim.Model, n, k.NewParts))
	}
	return append(f, capChecks(victim.Model+" after its restart", victim, k.Record, "worker")...)
}

// VerifySharedGPU judges the shared-GPU row.
//
//	HBEP-259, Test plan, "Live, Sano": "Nanbeige4.3-3B and Inkling-2-Mini in one 1-GPU Allocation. Each passes its modelserve checks (#822) through the
//	front, and killing one engine leaves the other serving."
//	HBEP-259, Graduation criteria, "Phase 1, beta": "the two engines on one A100, each verified, serving its modelserve checks through the front, and
//	one engine killed while the other serves on."
//	HBEP-259, phase 1, The cap: Verification: "compares the engine's reported gpu_memory_utilization with the injected cap, as numbers."
func VerifySharedGPU(row Row, o SharedGPUObs, jobs []provider.Job) []string {
	members := SanoSharedMembers()
	var f []string
	lf, _ := ledgerChecks(row, o.Tags, jobs)
	f = append(f, lf...)
	f = append(f, tagCountChecks(row, o.Tags, "the row makes exactly one Allocation")...)
	if len(o.Members) != len(members) {
		return dedupe(append(f, fmt.Sprintf("the run observed %d members, want %d", len(o.Members), len(members))))
	}
	for i, m := range members {
		mo := o.Members[i]
		if mo.Name != m.Name {
			f = append(f, fmt.Sprintf("member %d is %q, want %s", i, mo.Name, m.Name))
		}
		for _, p := range deploymentChecks(row, mo.Deployment) {
			f = append(f, m.Model+": "+p)
		}
		if mo.ReadyAt.IsZero() {
			f = append(f, m.Model+": its Instance was not seen ready")
		}
		if mo.Allocation == "" || mo.Allocation != o.Allocation {
			f = append(f, m.Model+": its Instance is not on the shared Allocation: the two are not on one Allocation")
		}
		f = append(f, capChecks(m.Model, m, mo.Record, "")...)
		f = append(f, memberChecks(row, m, mo)...)
	}
	if !o.Shareable {
		f = append(f, "the shared Allocation is not marked shareable")
	}
	f = append(f, claimChecks(members, o)...)
	f = append(f, killChecks(members, o)...)
	if o.Allocations != 1 {
		f = append(f, fmt.Sprintf("%d Allocations were seen across the run, want exactly one", o.Allocations))
	}
	if o.Instances != len(members) {
		f = append(f, fmt.Sprintf("%d Instances were seen across the run, want %d, one per member", o.Instances, len(members)))
	}
	for _, m := range members {
		if n := o.InstancesOf[m.Name]; n != 1 {
			f = append(f, fmt.Sprintf("%s: %d Instances of its deployment were seen across the run, want 1", m.Model, n))
		}
	}
	if !o.JobEnded {
		f = append(f, "the run's job was not seen ended once both deployments were deleted")
	}
	return dedupe(f)
}

// sharedGPUPost is the row's text to post: the verdict, each member's deployment and cap, the Allocation and its share record, each member's
// modelserve lines, and the kill and the return. No text the engine or the model wrote goes into it (postable).
func sharedGPUPost(row Row, o SharedGPUObs, failures []string) string {
	members := SanoSharedMembers()
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n", verdictLine(row, failures))
	fmt.Fprintf(&b, "- the example %s applied whole: %d member(s) observed; one Allocation, marked shareable: %t; Allocations across the run: %d, Instances: %d\n",
		SanoSharedDeployment, len(o.Members), o.Shareable, o.Allocations, o.Instances)
	for i, mo := range o.Members {
		want := SharedMember{}
		if i < len(members) {
			want = members[i]
		}
		fmt.Fprintf(&b, "- %s: %s; on the shared Allocation: %t\n", postable(mo.Model, modelcheck.ModelNameRE), strings.TrimPrefix(deploymentLine(mo.Deployment), "- "),
			mo.Allocation != "" && mo.Allocation == o.Allocation)
		fmt.Fprintf(&b, "  - the cap: share %s (want %s), the controller's cap %s (want %s), the engine's reported gpu-memory-utilization %s; verdict %s\n",
			postable(mo.Record.Share, capWordRE), want.Share, postable(mo.Record.Cap, capWordRE), want.Cap, postable(mo.Record.Reported, capWordRE), postable(mo.Record.Verdict, capWordRE))
		mrow := Row{Name: row.Name, ImageCheck: want.Images}
		so := ModelServeObs{Obs: mo.Checks, Identity: mo.Identity}
		b.WriteString("  " + modelEngineLine("the example", so))
		fp := modelcheck.FingerprintOf(so.Text)
		for _, c := range modelChecks(mrow, so) {
			b.WriteString("  " + modelCheckLine(c, so, fp))
		}
	}
	claims := "not read"
	if o.ClaimsRead {
		var parts []string
		for _, c := range o.Claims {
			parts = append(parts, fmt.Sprintf("%s at GPU position %d, %s, confirmed %t", postable(c.Deployment, capWordRE), c.GPUIndex, postable(c.GPUMemory, capWordRE), c.UID != ""))
		}
		claims = fmt.Sprintf("%d claim(s): %s", len(o.Claims), strings.Join(parts, "; "))
	}
	fmt.Fprintf(&b, "- the share record: %s\n", claims)
	k := o.Kill
	if !k.Found {
		b.WriteString("- the kill: the victim's engine was not found as exactly one process of the job; nothing was killed\n")
		return b.String()
	}
	down, ok := 0, 0
	for _, c := range k.Chats {
		if c.VictimDown {
			down++
			if c.Status == 200 {
				ok++
			}
		}
	}
	fmt.Fprintf(&b, "- the kill: the victim's engine killed by its PID; %d chat(s) to the survivor until the victim was back, %d of them while it was down, %d of those answered 200; the survivor's restarts %d -> %d, seen not ready: %t\n",
		len(k.Chats), down, ok, k.SurvivorRestartsBefore, k.SurvivorRestartsAfter, k.SurvivorNotReady)
	switch {
	case k.Ended:
		fmt.Fprintf(&b, "- the victim's return: none; its Instance ended after the kill (reason %s) instead of restarting at the worker rung. A move to another Allocation is a second GPU job, which this one-job row must not make, so the row fails\n",
			postable(k.EndReason, capWordRE))
	case k.Back && !k.ServedAgainAt.IsZero():
		fmt.Fprintf(&b, "- the victim's return: answering through the front again %s after the kill; the same Instance %t, on the shared Allocation %t; restarts %d -> %d, parts %v; its record for the %s restart: cap %s, reported %s, verdict %s\n",
			k.ServedAgainAt.Sub(k.Killed).Round(time.Second), len(o.Members) > SharedVictim && k.BackUID == o.Members[SharedVictim].InstanceUID, k.BackAllocation == o.Allocation,
			k.RestartsBefore, k.RestartsAfter, k.NewParts, postable(k.Record.Restart, capWordRE), postable(k.Record.Cap, capWordRE), postable(k.Record.Reported, capWordRE), postable(k.Record.Verdict, capWordRE))
	default:
		b.WriteString("- the victim's return: not seen\n")
	}
	fmt.Fprintf(&b, "- the job ended once both deployments were deleted: %t\n", o.JobEnded)
	return b.String()
}

// capWordRE is the shape of a short posted word the row reads from the API: a share, a cap, a verdict, a restart kind or a deployment name.
var capWordRE = modelFingerprintRE
