package launcher

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

func allocObj(ns, name string, deleting bool) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(allocationsGVR.Group + "/" + allocationsGVR.Version)
	u.SetKind("Allocation")
	u.SetNamespace(ns)
	u.SetName(name)
	if deleting {
		now := metav1.Now()
		u.SetDeletionTimestamp(&now)
		u.SetFinalizers([]string{"hpcburst.groundnuty.github.io/release"})
	}
	return u
}

// Allocations whose deletion is pending are counted in every namespace; a live one is not.
func TestCountPendingDeletions(t *testing.T) {
	f := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{allocationsGVR: "AllocationList"},
		allocObj("team-a", "md-1", true), allocObj("team-b", "md-2", true), allocObj("team-a", "md-3", false))
	n, err := countPendingDeletions(context.Background(), f)
	if err != nil || n != 2 {
		t.Fatalf("countPendingDeletions = %d, %v; want 2 (the two deleting, in two namespaces; not the live one)", n, err)
	}
	none := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{allocationsGVR: "AllocationList"},
		allocObj("team-a", "md-3", false))
	if n, err := countPendingDeletions(context.Background(), none); err != nil || n != 0 {
		t.Fatalf("with no deletion pending: %d, %v; want 0", n, err)
	}
	broken := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{allocationsGVR: "AllocationList"})
	broken.PrependReactor("list", "allocations", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("connection refused")
	})
	if _, err := countPendingDeletions(context.Background(), broken); err == nil {
		t.Error("a failed list was not reported")
	}
}

// The warning names the count and says what a later up does and what discarding the state directory leaves.
func TestPendingDeletionsWarning(t *testing.T) {
	for n, want := range map[int]string{
		1:  "warning: 1 Allocation deletion is pending: ",
		18: "warning: 18 Allocation deletions are pending: ",
	} {
		got := pendingDeletionsWarning(n)
		if !strings.HasPrefix(got, want) ||
			!strings.Contains(got, "a later `hpcburst up` finishes them") ||
			!strings.Contains(got, "discarding this state directory leaves their files, credentials included, at the provider") {
			t.Errorf("pendingDeletionsWarning(%d) = %q", n, got)
		}
	}
}
