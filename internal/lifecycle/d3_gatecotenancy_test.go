package lifecycle

// The gate is keyed at the co-tenancy its warm-up ran with (HBEP-259, phase 1, The throughput gate; the science agent's
// ruling on PR D3, #259 comment 8266329701). Every record is literal JSON; every expected value is written out.

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// TestTheGateIsKeyedAtTheCoTenancyItsWarmUpRanWith (HBEP-259, phase 1, The throughput gate: "the co-tenancy is the
// number of entries on the Instance's device in the share record when its warm-up ran"): z1's verification is recorded
// while x1's and z1's confirmed claims share GPU 0, so its record keeps co-tenancy 2 beside its warm-up share 512. Then
// x1's claim leaves, during the warm-up, so the record alone gives co-tenancy 1: the gate still keys z1 at 2, the
// co-tenancy its warm-up ran with, and passes it against the one entry of 24Gi, co-tenancy 2 and 512 sessions.
func TestTheGateIsKeyedAtTheCoTenancyItsWarmUpRanWith(t *testing.T) {
	t.Run("the record keeps the co-tenancy", func(t *testing.T) {
		c := newCtFix(t, func(o *sfObjs) {
			o.mdz.Spec.Workload.TargetSessions = 1024
			o.z1.Spec.DeploymentID = ctID
		})
		c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)}, agentapi.InstanceReport{UID: string(c.o.z1.UID),
			Checks: &agentapi.CheckResults{VerificationGeneration: 1, Verify: &agentapi.VerifyResult{Done: true,
				Settings: map[string]string{"gpu-memory-utilization": "0.3"}}}})
		c.passOf("md-z", nil)
		name, err := v1alpha1.VerificationRecordName(c.o.z1.UID, 1)
		if err != nil {
			t.Fatal(err)
		}
		if got := wcRecordField(t, c.c, name, "coTenancy"); got != float64(2) {
			t.Errorf("z1's verification record keeps coTenancy %v, want 2", got)
		}
	})
	t.Run("a co-tenant leaving during the warm-up doesn't change the key", func(t *testing.T) {
		c := newCtFix(t, func(o *sfObjs) {
			sfWarmingUp(o)
			o.z1.Spec.DeploymentID = ctID
			o.z1.Spec.Launch.MaxNumSeqs = 16
			et := metav1.NewTime(shT0.Add(-time.Minute))
			o.x1.Status.Phase, o.x1.Status.EndReason, o.x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
			o.a.Annotations[shKey] = `[` + sfClaim("md-z", "z1", 0, o.z1.UID) + `]`
		})
		vr := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "vr-z1", Namespace: rigNS}, Revision: 1,
			Data: runtime.RawExtension{Raw: []byte(`{"instance":"z1","verdict":"Pass","rehash":{},"share":"24Gi","cap":"0.3","warmUpSessions":512,"coTenancy":2,` +
				`"shapes":{"contextShort":512,"contextTypical":4096,"contextLongest":32768,"outputTypical":512,"outputLongest":4096}}`)}}
		if err := c.c.Create(context.Background(), vr); err != nil {
			t.Fatal(err)
		}
		c.report(agentapi.InstanceReport{UID: string(c.o.z1.UID), Checks: &agentapi.CheckResults{VerificationGeneration: 1,
			WarmUp: &agentapi.WarmUpResult{Rounds: []agentapi.WarmUpRound{wcRound(1, 512), wcRound(2, 512)}, Done: true}}})
		share, coTenancy := v1alpha1.ShareQuantity("24Gi"), int32(2)
		pv := ctPV(2)
		pv.profile = gateProfile(gateFixtureEntry(v1alpha1.ReferenceKey{DeploymentID: ctID[:12], CapacityFlags: gateFlags("max-num-seqs", "16"),
			Sessions: 512, ContextTokens: 4096, OutputTokens: 512, Share: &share, CoTenancy: &coTenancy}))
		c.passOf("md-z", pv)
		if g := c.inst("z1").Status.Gate; g == nil || g.Verdict != v1alpha1.GatePassed {
			t.Errorf("z1's gate is %+v; want Passed against the entry of co-tenancy 2, the one its warm-up ran with", g)
		}
	})
}
