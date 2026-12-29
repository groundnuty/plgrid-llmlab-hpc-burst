package e2e

// status.provenIDs through the API server (beta; HBEP-7, Health and restarts, The crash-loop hold, Triggers): the
// lifecycle controller writes an entry, a retry mark and its drop, and the CRD refuses a second entry of one class and
// ID, a mark whose trigger is not a failed first start's, and an ID that is not a full deployment ID.

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

func TestModelDeploymentProvenIDs(t *testing.T) {
	ns := newNamespace(t)
	md := newModelDeployment(ns, "proven-ids")
	must(t, c.Create(bg(), md), "create")
	got := &v1alpha1.ModelDeployment{}
	must(t, c.Get(bg(), objKey(md), got), "get")
	at := metav1.NewTime(time.Date(2026, 12, 29, 4, 0, 0, 0, time.UTC))
	later := metav1.NewTime(at.Add(time.Second))
	gh200 := v1alpha1.AcceleratorClass{GPUModel: "GH200", CPUArch: "aarch64"}
	a100 := v1alpha1.AcceleratorClass{GPUModel: "A100", CPUArch: "x86_64"}
	idA := v1alpha1.FullDeploymentID(strings.Repeat("a", 64))
	idB := v1alpha1.FullDeploymentID(strings.Repeat("b", 64))
	mark := &v1alpha1.ProvenRetry{Instance: "proven-ids-x1", InstanceUID: types.UID("11111111-2222-4333-8444-555555555555"),
		Reason: v1alpha1.ReasonQualificationFailed, RecordedTime: later}
	got.Status.ProvenIDs = []v1alpha1.ProvenID{
		{AcceleratorClass: gh200, ID: idA, Instance: "proven-ids-r0", ReadyTime: at, LastCurrentTime: at, Retry: mark},
		{AcceleratorClass: gh200, ID: idB, Instance: "proven-ids-r1", ReadyTime: at, LastCurrentTime: later},
		{AcceleratorClass: a100, ID: idA, Instance: "proven-ids-r2", ReadyTime: at, LastCurrentTime: at},
	}
	must(t, c.Status().Update(bg(), got), "write two entries of a class, one with a mark, and another class's")
	must(t, c.Get(bg(), objKey(md), got), "get")
	if len(got.Status.ProvenIDs) != 3 || got.Status.ProvenIDs[0].Retry == nil || got.Status.ProvenIDs[0].Retry.Reason != v1alpha1.ReasonQualificationFailed {
		t.Fatalf("provenIDs = %+v", got.Status.ProvenIDs)
	}

	dup := got.DeepCopy()
	dup.Status.ProvenIDs = append(dup.Status.ProvenIDs, v1alpha1.ProvenID{AcceleratorClass: gh200, ID: idA, Instance: "proven-ids-r9", ReadyTime: at, LastCurrentTime: at})
	requireRefused(t, c.Status().Update(bg(), dup), "Duplicate value")

	bad := got.DeepCopy()
	bad.Status.ProvenIDs[0].Retry.Reason = v1alpha1.ReasonRestartLoop
	requireRefused(t, c.Status().Update(bg(), bad), "Unsupported value")

	short := got.DeepCopy()
	short.Status.ProvenIDs[1].ID = "bbbb"
	requireRefused(t, c.Status().Update(bg(), short))

	got.Status.ProvenIDs[0].Retry = nil
	must(t, c.Status().Update(bg(), got), "drop the mark")
	must(t, c.Get(bg(), objKey(md), got), "get")
	if got.Status.ProvenIDs[0].Retry != nil || got.Status.ProvenIDs[0].Instance != "proven-ids-r0" {
		t.Fatalf("after the drop provenIDs[0] = %+v", got.Status.ProvenIDs[0])
	}
}
