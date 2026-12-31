package providerctl

// The joined mark honoured by the Provider controller's readers of an Instance's Allocation (HBEP-259, phase 1, The
// joined mark; #259 comment 8248992477): an Instance whose joined mark names an earlier Allocation of its Allocation's
// name is not on today's Allocation of that name. Every value is written out.

import (
	"context"
	"testing"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// joinedFixture: today's alloc-a (uid-today, Provider prov-j, a share record) and Instance z0 named for it, draining,
// joined to uid-earlier.
func joinedFixture(t *testing.T) (*clientfake.ClientBuilder, *v1alpha1.Allocation, *v1alpha1.Instance) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "alloc-a", UID: types.UID("uid-today"),
		Annotations: map[string]string{"hpcburst.groundnuty.github.io/shares": "[]"}}}
	a.Spec.ProviderConfigReference = &xpv2.ProviderConfigReference{Kind: "Provider", Name: "prov-j"}
	z0 := &v1alpha1.Instance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "z0", UID: types.UID("uid-z0"),
		Annotations: map[string]string{"hpcburst.groundnuty.github.io/joined": "uid-earlier"}}}
	z0.Spec.AllocationRef.Name = "alloc-a"
	z0.Status.Phase = v1alpha1.InstanceDraining
	return clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(a, z0).WithStatusSubresource(&v1alpha1.Instance{}), a, z0
}

func TestAJoinedInstanceIsOnlyOnTheAllocationItJoinedInTheProvider(t *testing.T) {
	ctx := context.Background()
	t.Run("an Allocation's draining Instance (drainingIn, planned.go)", func(t *testing.T) {
		b, a, _ := joinedFixture(t)
		draining, err := drainingIn(b.Build(), false)(ctx, a)
		if err != nil || draining {
			t.Errorf("today's alloc-a has a draining Instance (%v, %v); z0 drains on the alloc-a it joined", draining, err)
		}
	})
	t.Run("an Instance target's Allocation (allocationOf, estimate.go)", func(t *testing.T) {
		b, _, z0 := joinedFixture(t)
		c := b.Build()
		e := &estimator{provider: "prov-j", cache: c, api: c}
		got, err := e.allocationOf(ctx, "ns", v1alpha1.PlanTarget{Kind: v1alpha1.TargetKindInstance, Name: z0.Name, UID: z0.UID})
		if err != nil || got != nil {
			t.Errorf("z0's Allocation is %v (%v); z0 joined uid-earlier, gone", got, err)
		}
	})
}
