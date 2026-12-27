package fake

import (
	"context"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The fake Provider's controller writes contention as the real one does: counts and the oldest wait after a good
// read; ContentionUnknown with JobsHidden when privateData lists jobs, and no read; nothing without fairShare.
func TestFakeControllerWritesContention(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	prov := &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Spec: v1alpha1.ProviderSpec{
		FairShare: &v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "60m"}}}
	cl := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(prov).WithStatusSubresource(prov).Build()
	clock := NewClock(t0)
	b := NewBatch(clock, Config{})
	b.SetPending(PendingSince("other-a", 1, "Priority", t0.Add(-61*time.Minute)))
	c := &Controller{Client: cl, Provider: "p", Batch: b, Clock: clock, PrivateData: []string{"none"}}
	get := func() v1alpha1.ProviderStatus {
		var p v1alpha1.Provider
		if err := cl.Get(context.Background(), client.ObjectKey{Name: "p"}, &p); err != nil {
			t.Fatal(err)
		}
		return p.Status
	}
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := get()
	if st.Contention == nil || st.Contention.OthersWaiting != 1 || !st.Contention.OldestWaitingSince.Time.Equal(t0.Add(-61*time.Minute)) {
		t.Fatalf("contention %+v, want 1 waiting since 11:59... (61 min)", st.Contention)
	}
	if apimeta.FindStatusCondition(st.Conditions, v1alpha1.ConditionContentionUnknown) != nil {
		t.Error("ContentionUnknown present after a good read")
	}
	c.PrivateData = []string{"jobs"}
	clock.Advance(30 * time.Second)
	reads := b.Count("squeue-pending")
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	st = get()
	if cond := apimeta.FindStatusCondition(st.Conditions, v1alpha1.ConditionContentionUnknown); cond == nil || cond.Reason != v1alpha1.ReasonJobsHidden || st.Contention != nil {
		t.Errorf("with jobs private: condition %+v, contention %+v; want JobsHidden and none", cond, st.Contention)
	}
	if b.Count("squeue-pending") != reads {
		t.Error("a read was made with jobs private")
	}
}
