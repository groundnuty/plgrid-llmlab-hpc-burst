package lifecycle

// The warm-up share a listed Instance is sent is the share it is judged at, whatever claims leave between the two
// (HBEP-259, phase 1, The agent: Several Instances, as ruled on PR D2: "each listed Instance's warm-up asks at most its
// share, ceil(1024/n) for n listed Instances, and is judged at it"; the science agent's ruling on PR D2, #259 comment
// 8262305682: "the cap kept in the verification record"). Every verification record is literal JSON or decoded here by
// encoding/json; every expected value is written out: md-z's workload asks 1024 sessions, so two confirmed claims give
// ceil(1024/2) = 512, and one gives 1024.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// wcRecordField reads one field of a verification record's data, nil when it is absent.
func wcRecordField(t *testing.T, c client.Client, name, field string) any {
	t.Helper()
	var rec appsv1.ControllerRevision
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: rigNS, Name: name}, &rec); err != nil {
		t.Fatalf("verification record %s: %v", name, err)
	}
	var d map[string]any
	if err := json.Unmarshal(rec.Data.Raw, &d); err != nil {
		t.Fatalf("verification record %s: %v", name, err)
	}
	return d[field]
}

// wcRound is a settled warm-up round of n concurrent requests, 512 output tokens each, at 3.7 ms per output token.
func wcRound(round, n int32) agentapi.WarmUpRound {
	r := agentapi.WarmUpRound{Round: round}
	for range n {
		r.Requests = append(r.Requests, agentapi.RequestTiming{Shape: agentapi.ShapeConcurrent,
			TimeToFirstToken: agentapi.Duration(100 * time.Millisecond), Total: agentapi.Duration(2 * time.Second), OutputTokens: 512})
	}
	return r
}

// TestTheWarmUpShareSentIsTheShareJudged: z1's verification is recorded while alloc-a's record holds x1's and z1's
// confirmed claims, so the record keeps the warm-up share 512; an Instance on an Allocation not marked shareable keeps
// none. Then x1's claim leaves, so the record alone would give z1 1024: the Backend still asks z1's warm-up at 512, the
// share its record keeps, and md-z's pass judges its settled 512-session round at 512: its throughput is recorded at
// 512 sessions and the gate, keyed at 512 sessions, its share 24Gi and its device's co-tenancy as the record now holds
// it, 1, passes it against the one entry of that key, at 3.7 ms per output token.
func TestTheWarmUpShareSentIsTheShareJudged(t *testing.T) {
	t.Run("the record keeps the share its warm-up is sent", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			shareable bool
			want      any
		}{
			{"a shareable Allocation with two confirmed claims: 512", true, float64(512)},
			{"an Allocation not marked shareable: none", false, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := newCtFix(t, func(o *sfObjs) {
					o.mdz.Spec.Workload.TargetSessions = 1024
					o.z1.Spec.DeploymentID = ctID
					if !tc.shareable {
						delete(o.a.Annotations, apsShareable)
					}
				})
				c.report(agentapi.InstanceReport{UID: string(c.o.x1.UID)}, agentapi.InstanceReport{UID: string(c.o.z1.UID),
					Checks: &agentapi.CheckResults{VerificationGeneration: 1, Verify: &agentapi.VerifyResult{Done: true,
						Settings: map[string]string{"gpu-memory-utilization": "0.3"}}}})
				c.passOf("md-z", nil)
				name, err := v1alpha1.VerificationRecordName(c.o.z1.UID, 1)
				if err != nil {
					t.Fatal(err)
				}
				if got := wcRecordField(t, c.c, name, "warmUpSessions"); got != tc.want {
					t.Errorf("z1's verification record keeps warmUpSessions %v, want %v", got, tc.want)
				}
			})
		}
	})
	t.Run("the share kept is the share asked and judged after a co-tenant's claim left", func(t *testing.T) {
		c := newCtFix(t, func(o *sfObjs) {
			sfWarmingUp(o)
			o.z1.Spec.DeploymentID = ctID
			o.z1.Spec.Launch.MaxNumSeqs = 16
			et := metav1.NewTime(shT0.Add(-time.Minute))
			o.x1.Status.Phase, o.x1.Status.EndReason, o.x1.Status.EndTime = v1alpha1.InstanceEnded, v1alpha1.ReasonDrained, &et
			o.a.Annotations[shKey] = `[` + sfClaim("md-z", "z1", 0, o.z1.UID) + `]`
		})
		vr := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "vr-z1", Namespace: rigNS}, Revision: 1,
			Data: runtime.RawExtension{Raw: []byte(`{"instance":"z1","verdict":"Pass","rehash":{},"share":"24Gi","cap":"0.3","warmUpSessions":512,` +
				`"shapes":{"contextShort":512,"contextTypical":4096,"contextLongest":32768,"outputTypical":512,"outputLongest":4096}}`)}}
		if err := c.c.Create(context.Background(), vr); err != nil {
			t.Fatal(err)
		}
		d := sfDesired(t, c.shFix, c.o.caller(sfAgent))
		var asked int32 = -1
		for _, i := range d.Instances {
			if i.UID == string(c.o.z1.UID) && i.Checks != nil && i.Checks.WarmUp != nil {
				asked = i.Checks.WarmUp.TargetSessions
			}
		}
		if asked != 512 {
			t.Errorf("the desired state asks z1's warm-up at %d sessions, want 512, the share its record keeps (the record alone now gives 1024)", asked)
		}
		c.report(agentapi.InstanceReport{UID: string(c.o.z1.UID), Checks: &agentapi.CheckResults{VerificationGeneration: 1,
			WarmUp: &agentapi.WarmUpResult{Rounds: []agentapi.WarmUpRound{wcRound(1, 512), wcRound(2, 512)}, Done: true}}})
		share, coTenancy := v1alpha1.ShareQuantity("24Gi"), int32(1)
		pv := ctPV(2)
		pv.profile = gateProfile(gateFixtureEntry(v1alpha1.ReferenceKey{DeploymentID: ctID[:12], CapacityFlags: gateFlags("max-num-seqs", "16"),
			Sessions: 512, ContextTokens: 4096, OutputTokens: 512, Share: &share, CoTenancy: &coTenancy}))
		c.passOf("md-z", pv)
		z1 := c.inst("z1")
		if z1.Status.Throughput == nil || z1.Status.Throughput.TargetSessions != 512 {
			t.Errorf("z1's recorded throughput is %+v; want it at 512 sessions, the share it was sent", z1.Status.Throughput)
		}
		if g := z1.Status.Gate; g == nil || g.Verdict != v1alpha1.GatePassed {
			t.Errorf("z1's gate is %+v; want Passed against the entry of 512 sessions, the share its warm-up ran", g)
		}
	})
}
