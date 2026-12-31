package lifecycle

// A confirmed claim waits for the agent's registration after a controller restart (HBEP-259, phase 1, When the job
// doesn't fit what was claimed; the science agent's ruling on PR D3, #259 comment 8266329701). Every record is literal
// JSON; every expected value is written out.

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// TestAClaimWaitsForTheAgentAfterAControllerRestart (HBEP-259, phase 1, When the job doesn't fit what was claimed; the
// science agent's ruling on PR D2: "the refusal record written before the first claim leaves"): alloc-a's job runs, and
// x1's and z1's confirmed claims, 24Gi each, overflow the 40,960 MiB its agent registered; the controller restarts, so it
// holds no registration until the agent registers again. x1's claim would leave now, by x1's end (endAlone) or as a
// spent claim (removeUnusable): it stays, since whether the device overflowed can't be judged. Once the agent registers,
// md-x's next pass writes the refusal record, x1 held, and only then removes the claim: the Backend lists nothing for
// z1, never held, and md-z's pass ends z1 with ShareDoesNotFit; no image is built for z1 beside x1's engine.
func TestAClaimWaitsForTheAgentAfterAControllerRestart(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(o *sfObjs)
		leave func(t *testing.T, f *shFix)
	}{
		{"x1 ends (endAlone)",
			func(o *sfObjs) {
				et := metav1.NewTime(shT0.Add(-30 * time.Second))
				o.x1.Status.Phase, o.x1.Status.EndReason, o.x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
			},
			func(t *testing.T, f *shFix) {
				if err := f.pass("md-x", shT0).instances(); err != nil {
					t.Fatal(err)
				}
			}},
		{"x1 is gone, its claim spent (removeUnusable)",
			func(o *sfObjs) { o.x1 = nil },
			func(t *testing.T, f *shFix) {
				if err := f.pass("md-x", shT0).cleanRecords(); err != nil {
					t.Fatal(err)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := sfObjects(0, 0)
			o.mdz.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"md-x"}}
			o.mdz.Spec.Resources = memShare(i32(4), "32Gi")
			sfInstructed(o.x1, sfAgent)
			sfInstructed(o.z1, sfAgent)
			tc.edit(o)
			objs := []client.Object{o.mdx, o.mdz, o.a, o.z1, o.id}
			if o.x1 != nil {
				objs = append(objs, o.x1)
			}
			f := soFix(t, &soWrites{}, objs...)
			tc.leave(t, f) // no registration: the controller has just restarted
			if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-x/x1,md-z/z1" {
				t.Fatalf("the record holds %q before the agent registers again, want md-x/x1,md-z/z1: x1's claim waits", got)
			}
			c := o.caller(sfAgent)
			sfRegister(t, f, c, true, agentapi.GPU{Index: 0, Name: "NVIDIA A100-PCIE-40GB", MemoryMiB: 40960})
			tc.leave(t, f)
			if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-z/z1" {
				t.Fatalf("the record holds %q once the agent registered, want md-z/z1", got)
			}
			if rs := soRefusals(t, f); len(rs) != 1 || rs[0].Kind != "memory" || rs[0].Instance != "z1" {
				t.Errorf("refusal records %+v; want one, for z1's device", rs)
			}
			if d := sfDesired(t, f, c); len(d.Instances) != 0 {
				t.Errorf("the desired state lists %d Instances, want none: z1 was never held", len(d.Instances))
			}
			if err := f.pass("md-z", shT0).instances(); err != nil {
				t.Fatal(err)
			}
			if got := f.inst("z1"); got.Status.EndReason != v1alpha1.ReasonShareDoesNotFit {
				t.Errorf("z1 ended %q (%s), want ShareDoesNotFit", got.Status.EndReason, got.Status.Phase)
			}
		})
	}
}

// TestAClaimLeavesAtOnceWhenNothingCanBeListedLate: with no registration (a controller just restarted), x1's claim
// waits only while alloc-a's job runs and a confirmed claim that stays names a live Instance, since only then could the
// agent be sent that claim later. Once the job has ended, or with z1, the claim that stays, ended too, x1's end removes
// its claim at once: nothing is held waiting for an agent that may never register again.
func TestAClaimLeavesAtOnceWhenNothingCanBeListedLate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase v1alpha1.AllocationPhase
		z1    v1alpha1.InstancePhase
	}{
		{"the job has ended", v1alpha1.AllocationEnded, v1alpha1.InstanceStarting},
		{"the claim that stays names an ended Instance", v1alpha1.AllocationRunning, v1alpha1.InstanceEnded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := sfObjects(0, 0)
			o.mdz.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi"), With: []string{"md-x"}}
			o.mdz.Spec.Resources = memShare(i32(4), "32Gi")
			sfInstructed(o.x1, sfAgent)
			sfInstructed(o.z1, sfAgent)
			et := metav1.NewTime(shT0.Add(-30 * time.Second))
			o.x1.Status.Phase, o.x1.Status.EndReason, o.x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
			if tc.z1 == v1alpha1.InstanceEnded {
				o.z1.Status.Phase, o.z1.Status.EndReason, o.z1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
			}
			o.a.Status.AtProvider.Phase = tc.phase
			f := soFix(t, &soWrites{}, o.mdx, o.mdz, o.a, o.x1, o.z1, o.id)
			if err := f.pass("md-x", shT0).instances(); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(psClaims(t, f.alloc("alloc-a")), ","); got != "md-z/z1" {
				t.Errorf("the record holds %q, want md-z/z1: x1's claim leaves at once, nothing could be listed late", got)
			}
		})
	}
}
