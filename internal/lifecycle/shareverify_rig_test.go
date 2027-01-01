package lifecycle

// A shared Instance's verification and gate key through the pass (HBEP-259, phase 1, The cap: Verification; The
// throughput gate; Signals and accounting; Test plan: "verification failing an engine that reports another cap, at that
// Instance's ladder only" and "a shared Instance's gate recording only, and an unshared Instance never matching an entry
// with a share"). Nothing in this build writes a claim, so each row seeds its Allocation's share record by hand, as JSON
// written here with every field under the annotation's literal key (shKey), once its Instance exists and before its
// agent first reports (rig.onAgent): never through the codec or the code under test. The claims of the co-tenants name
// deployments that exist and want an Instance, but are never placed (their one Provider doesn't exist), and Instances
// that are never created: the every-pass cleanup keeps a claim whose deployment wants its Instance (HBEP-259, phase 1,
// An entry goes).
//
// Every expected value is written out. The rig's agent registers one GPU, index 0, of 97,871 MiB (afake.NewAgent). The
// fixture's share is 24 GiB, 24,576 MiB, so its cap is 24,576 ÷ 97,871 = 0.251106..., which is 0.2511 rounded down to
// four decimals and 0.2512 rounded up. The gate's fixture is gate_rig_test.go's (8 sessions, contexts of 1,024, outputs
// of 128 tokens, max-num-seqs 16; 20 ms per output token and 400 ms to first token, so a limit of 40 ms per output
// token), each entry a separate literal with its own date, so the matched entry is named by status.gate.referenceDate.

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
)

// svClaim is one claim of a share record as its JSON, every field written out.
func svClaim(md, inst string, gpu int, gpuMemory string) string {
	return `{"deployment":"` + md + `","instance":"` + inst + `","gpuIndex":` + strconv.Itoa(gpu) +
		`,"gpuMemory":"` + gpuMemory + `","cpusPerGpu":4,"memPerGpu":"32Gi"}`
}

// svCoTenants is the fixture's record for the Instance named inst of deployment "md": its own claim of 24Gi on GPU 0,
// a co-tenant's of 24Gi on GPU 0, and a third deployment's of 40Gi on GPU 1, the co-tenants' claims confirmed (an
// unconfirmed claim on a started job is dead, and no co-tenant: HBEP-259, phase 1, The throughput gate, as amended
// 2026-12-31). Its device's co-tenancy is 2; the record holds 3 claims.
func svCoTenants(inst string) string {
	confirmed := func(claim, uid string) string { return strings.TrimSuffix(claim, "}") + `,"uid":"` + uid + `"}` }
	return shRecord(svClaim("md", inst, 0, "24Gi"), confirmed(svClaim("md-b", "md-b-0001", 0, "24Gi"), "uid-md-b-0001"),
		confirmed(svClaim("md-c", "md-c-0001", 1, "40Gi"), "uid-md-c-0001"))
}

// svSeed seeds the share record record(inst) on the Allocation of each new agent, inst being the deployment's Instance
// on it, before the agent's first Step: before it registers, so before any verification.
func svSeed(rg *rig, record func(inst string) string) {
	rg.onAgent = func(ra *rigAgent) {
		rg.t.Helper()
		var inst string
		for _, in := range rg.instances("md") {
			if in.Spec.AllocationRef.Name == ra.alloc {
				inst = in.Name
			}
		}
		if inst == "" {
			rg.t.Fatalf("no Instance of md on Allocation %s when its agent starts: the claim can't name it", ra.alloc)
		}
		svCoTenantDeployments(rg)
		var a v1alpha1.Allocation
		if err := rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: ra.alloc}, &a); err != nil {
			rg.t.Fatal(err)
		}
		if a.Annotations == nil {
			a.Annotations = map[string]string{}
		}
		a.Annotations[shKey] = record(inst)
		if err := rg.c.Update(rg.ctx, &a); err != nil {
			rg.t.Fatal(err)
		}
	}
}

// svCoTenantDeployments creates md-b and md-c, the deployments the co-tenants' claims name (svCoTenants), once: each
// wants an Instance, and its one Provider doesn't exist, so it is never placed.
func svCoTenantDeployments(rg *rig) {
	rg.t.Helper()
	for _, name := range []string{"md-b", "md-c"} {
		var md v1alpha1.ModelDeployment
		if err := rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: name}, &md); err == nil {
			continue
		}
		co := mdSpec(name)
		co.Spec.Providers.Names = []string{"example-absent-provider"}
		rg.create(co)
	}
}

// svRecord reads a verification record's data as JSON fields.
func svRecord(rg *rig, name string) map[string]any {
	rg.t.Helper()
	var rec appsv1.ControllerRevision
	if err := rg.c.Get(rg.ctx, client.ObjectKey{Namespace: rigNS, Name: name}, &rec); err != nil {
		rg.t.Fatalf("verification record %s: %v", name, err)
	}
	var d map[string]any
	if err := json.Unmarshal(rec.Data.Raw, &d); err != nil {
		rg.t.Fatalf("record %s: %v", name, err)
	}
	return d
}

// svEngine is the engine double of a row: its warm-up's time per output token, and the cap it reports at each
// verification, in order, the last one repeated ("" reports none).
func svEngine(tpot time.Duration, caps ...string) func(string) afake.Engine {
	calls := 0
	return func(string) afake.Engine {
		return afake.Engine{
			WarmUpRound: gateRound(tpot, 300*time.Millisecond),
			Verify: func(i agentapi.DesiredInstance, r agentapi.VerifyRequest) agentapi.VerifyResult {
				c := caps[min(calls, len(caps)-1)]
				calls++
				if c == "" {
					return afake.DefaultVerify(i, r)
				}
				return afake.VerifySettings(map[string]string{"gpu-memory-utilization": c})(i, r)
			},
		}
	}
}

// svShared is the fixture's entry for an Instance of ID id with a share and a co-tenancy, dated date.
func svShared(id, share string, coTenancy int32, date string) v1alpha1.ExpectedPerformance {
	return gateEntryFor(id, func(e *v1alpha1.ExpectedPerformance) {
		s := v1alpha1.ShareQuantity(share)
		e.Share, e.CoTenancy, e.Date = &s, &coTenancy, date
	})
}

// A shared Instance is gated by the one entry of its share and its device's co-tenancy, and an unshared one, in the
// same profile, by the one whole-GPU entry: the profile holds the whole-GPU entry (2026-10-23), one of 24Gi and
// co-tenancy 2 (2026-10-24), one of 24Gi and co-tenancy 3 (2026-10-25) and one of 32Gi and co-tenancy 2 (2026-10-26),
// all for the Instance's ID and shape. The shared Instance's claim is 24Gi on GPU 0, beside one co-tenant there and a
// third claim on GPU 1, so its co-tenancy is 2, not the record's 3 claims. Each passes at 30 ms per output token, under
// every entry's 40 ms. Fails a key without the share or the co-tenancy (no entry matches), one that counts every claim
// (it matches 2026-10-25), one that matches across shared and unshared (two entries match, so none gates), and a
// match on the co-tenancy alone (2026-10-24 and 2026-10-26 both match).
func TestTheGateMatchesASharedInstanceOnlyToItsShareAndCoTenancy(t *testing.T) {
	entries := func(id string) []v1alpha1.ExpectedPerformance {
		return []v1alpha1.ExpectedPerformance{
			gateEntryFor(id),
			svShared(id, "24Gi", 2, "2026-10-24"),
			svShared(id, "24Gi", 3, "2026-10-25"),
			svShared(id, "32Gi", 2, "2026-10-26"),
		}
	}
	for _, tc := range []struct {
		name   string
		shared bool
		date   string
	}{
		{"a shared Instance, 24Gi beside one co-tenant", true, "2026-10-24"},
		{"an unshared Instance", false, "2026-10-23"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRig(t)
			rg.engine = svEngine(30*time.Millisecond, "0.2511")
			if tc.shared {
				svSeed(rg, svCoTenants)
			}
			gateEntries(rg, gateMD(), entries)
			startUntil(rg, "md", 10*time.Minute, "the Instance ready", func() bool { return rg.readyCount("md") == 1 })
			in := rg.instances("md")[0]
			if g := in.Status.Gate; g == nil || g.Verdict != v1alpha1.GatePassed || g.ReferenceDate != tc.date {
				t.Errorf("status.gate %+v (Qualified: %q), want Passed against the entry dated %s", g, conditionMessage(&in, v1alpha1.ConditionQualified), tc.date)
			}
			gateRecordsOnly(t, in, rg)
		})
	}
}

// A shared Instance with no entry of its share and co-tenancy records only, saying what its key is, and is never judged
// against the whole-GPU entry or another share's: the profile holds the whole-GPU entry and the entries of 24Gi and
// co-tenancy 3 and of 32Gi and co-tenancy 2, and the Instance, 24Gi beside one co-tenant, runs 41 ms per output token,
// which misses all three (40 ms). A match against any of them would restart its worker.
func TestASharedInstanceRecordsOnlyWithoutAnEntryOfItsShareAndCoTenancy(t *testing.T) {
	rg := newRig(t)
	rg.engine = svEngine(41*time.Millisecond, "0.2511")
	svSeed(rg, svCoTenants)
	gateEntries(rg, gateMD(), func(id string) []v1alpha1.ExpectedPerformance {
		return []v1alpha1.ExpectedPerformance{gateEntryFor(id), svShared(id, "24Gi", 3, "2026-10-25"), svShared(id, "32Gi", 2, "2026-10-26")}
	})
	startUntil(rg, "md", 10*time.Minute, "the Instance ready", func() bool { return rg.readyCount("md") == 1 })
	in := rg.instances("md")[0]
	if g := in.Status.Gate; g == nil || g.Verdict != v1alpha1.GateRecordOnly || g.ReferenceDate != "" {
		t.Errorf("status.gate %+v, want RecordOnly with no reference date", g)
	}
	if msg := conditionMessage(&in, v1alpha1.ConditionQualified); !strings.Contains(msg, "records only: no entry matches") || !strings.Contains(msg, "128 output tokens, share 24Gi, co-tenancy 2") {
		t.Errorf("Qualified's message %q, want records only: no entry matches the key of share 24Gi and co-tenancy 2", msg)
	}
	gateRecordsOnly(t, in, rg)
}

// An unshared Instance is never judged against an entry with a share: the profile holds only the entry of 24Gi and
// co-tenancy 2 for its ID and shape, which its 41 ms per output token misses (40 ms), and it records only, saying its
// key, which names no share.
func TestAnUnsharedInstanceNeverMatchesAnEntryWithAShare(t *testing.T) {
	rg := newRig(t)
	rg.engine = svEngine(41*time.Millisecond, "0.9")
	gateEntries(rg, gateMD(), func(id string) []v1alpha1.ExpectedPerformance {
		return []v1alpha1.ExpectedPerformance{svShared(id, "24Gi", 2, "2026-10-24")}
	})
	startUntil(rg, "md", 10*time.Minute, "the Instance ready", func() bool { return rg.readyCount("md") == 1 })
	in := rg.instances("md")[0]
	if g := in.Status.Gate; g == nil || g.Verdict != v1alpha1.GateRecordOnly || g.ReferenceDate != "" {
		t.Errorf("status.gate %+v, want RecordOnly with no reference date", g)
	}
	msg := conditionMessage(&in, v1alpha1.ConditionQualified)
	if !strings.Contains(msg, "records only: no entry matches") || !strings.Contains(msg, "128 output tokens") || strings.Contains(msg, "share") {
		t.Errorf("Qualified's message %q, want records only: no entry matches a key with no share", msg)
	}
	gateRecordsOnly(t, in, rg)
}

// A shared Instance's engine that reports another cap than its share's fails that verification and restarts the
// Instance at its ladder's first rung, the worker, with the signal CapMismatch; the class is never stopped, neither
// in that pass (no Degraded VerificationFailed, no event of a stopped class) nor from the record in a later one
// (classBlocked); and the restarted engine, now at the cap, verifies and the Instance becomes ready. Both records carry
// the share, 24Gi, and the injected cap, 0.2511. The engine reports 0.2512 first, the cap rounded up.
func TestACapMismatchRestartsTheInstanceAndNeverStopsTheClass(t *testing.T) {
	rg := newRig(t)
	rg.engine = svEngine(30*time.Millisecond, "0.2512", "0.2511")
	svSeed(rg, svCoTenants)
	rg.create(gateMD())
	startUntil(rg, "md", 2*time.Minute, "an Instance", func() bool { return len(rg.instances("md")) == 1 })
	name := rg.instances("md")[0].Name
	startUntil(rg, "md", 10*time.Minute, "a restart or an end", func() bool {
		in := rg.instance(name)
		return len(in.Status.Restarts) > 0 || in.Status.Phase == v1alpha1.InstanceEnded
	})
	in := rg.instance(name)
	if sig := gateRestartSignals(in); len(sig) != 1 || sig[0] != "worker-0/CapMismatch" || in.Status.Phase == v1alpha1.InstanceEnded {
		t.Fatalf("restarts %v, phase %s, end reason %q; want one restart worker-0/CapMismatch and the Instance not ended", sig, in.Status.Phase, in.Status.EndReason)
	}
	first := svRecord(rg, "ver-"+string(in.UID)+"-1")
	if msg, _ := first["message"].(string); first["verdict"] != "fail" || first["cause"] != "capMismatch" || first["share"] != "24Gi" || first["cap"] != "0.2511" ||
		!strings.Contains(msg, `reports gpu-memory-utilization "0.2512", not the cap 0.2511 injected for its share 24Gi`) {
		t.Errorf("record 1 %v, want a fail by capMismatch with share 24Gi and cap 0.2511, saying the engine reports 0.2512", first)
	}
	svClassNotStopped(t, rg, in)
	startUntil(rg, "md", 10*time.Minute, "the Instance ready", func() bool { return rg.readyCount("md") == 1 })
	in = rg.instance(name)
	second := svRecord(rg, "ver-"+string(in.UID)+"-2")
	if second["verdict"] != "pass" || second["share"] != "24Gi" || second["cap"] != "0.2511" || second["cause"] != nil {
		t.Errorf("record 2 %v, want a pass with share 24Gi and cap 0.2511", second)
	}
	if n := len(rg.rec.Find("failing", "WorkerRestart")); n != 1 || len(in.Status.Restarts) != 1 {
		t.Errorf("%d WorkerRestart events, restarts %v; want the one restart", n, gateRestartSignals(in))
	}
	svClassNotStopped(t, rg, in)
}

// svClassNotStopped asserts that no class-wide verification stop is raised for the Instance's class: the deployment is
// not Degraded with VerificationFailed, no event says provisioning in the class stops, and its verification records stop
// nothing (classBlocked, which every later pass reads).
func svClassNotStopped(t *testing.T, rg *rig, in *v1alpha1.Instance) {
	t.Helper()
	if c := rg.condition("md", v1alpha1.ConditionDegraded); c.Status == metav1.ConditionTrue && c.Reason == v1alpha1.ReasonVerificationFailed {
		t.Errorf("Degraded True/VerificationFailed (%s): a cap mismatch stopped the class", c.Message)
	}
	for _, e := range rg.rec.Find("degraded", v1alpha1.ReasonVerificationFailed) {
		t.Errorf("event %q: a cap mismatch stopped the class", e.Message)
	}
	md := rg.md("md")
	if blocked, _, err := rg.r.classBlocked(rg.ctx, md, in.Spec.DeploymentID, resolveShapes(md)); err != nil || blocked != "" {
		t.Errorf("classBlocked %q (%v): a cap mismatch's record stops the class", blocked, err)
	}
}

// An engine that reports no cap at all is not verified: that verification fails with capMismatch, saying so, and the
// Instance restarts at its first rung, not the class's stop.
func TestASharedInstanceWhoseEngineReportsNoCapIsNotVerified(t *testing.T) {
	rg := newRig(t)
	rg.engine = svEngine(30*time.Millisecond, "", "0.2511")
	svSeed(rg, svCoTenants)
	rg.create(gateMD())
	startUntil(rg, "md", 2*time.Minute, "an Instance", func() bool { return len(rg.instances("md")) == 1 })
	name := rg.instances("md")[0].Name
	startUntil(rg, "md", 10*time.Minute, "a restart or an end", func() bool {
		in := rg.instance(name)
		return len(in.Status.Restarts) > 0 || in.Status.Phase == v1alpha1.InstanceEnded
	})
	in := rg.instance(name)
	if sig := gateRestartSignals(in); len(sig) != 1 || sig[0] != "worker-0/CapMismatch" {
		t.Fatalf("restarts %v, phase %s, end reason %q; want one restart worker-0/CapMismatch", sig, in.Status.Phase, in.Status.EndReason)
	}
	first := svRecord(rg, "ver-"+string(in.UID)+"-1")
	if msg, _ := first["message"].(string); first["cause"] != "capMismatch" || first["cap"] != "0.2511" || !strings.Contains(msg, "the engine did not report gpu-memory-utilization") {
		t.Errorf("record 1 %v, want a fail by capMismatch saying the engine reported no cap", first)
	}
	svClassNotStopped(t, rg, in)
}

// An unshared Instance's verification is as before: its engine's gpu-memory-utilization, here 0.9, is a setting the
// spec does not declare, recorded under undeclared and never compared, and its record carries no share and no cap.
func TestAnUnsharedInstancesVerificationIsAsBefore(t *testing.T) {
	rg := newRig(t)
	rg.engine = svEngine(30*time.Millisecond, "0.9")
	rg.create(gateMD())
	startUntil(rg, "md", 10*time.Minute, "the Instance ready", func() bool { return rg.readyCount("md") == 1 })
	in := rg.instances("md")[0]
	d := svRecord(rg, "ver-"+string(in.UID)+"-1")
	_, hasShare := d["share"]
	_, hasCap := d["cap"]
	undeclared, _ := d["undeclared"].(map[string]any)
	if d["verdict"] != "pass" || hasShare || hasCap || undeclared["gpu-memory-utilization"] != "0.9" {
		t.Errorf("record %v, want a pass with no share and no cap, and gpu-memory-utilization 0.9 under undeclared", d)
	}
	if len(in.Status.Restarts) != 0 {
		t.Errorf("restarts %v, want none", gateRestartSignals(&in))
	}
}
