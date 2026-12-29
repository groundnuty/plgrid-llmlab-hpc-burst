package launcher

// hpcburst down warns when Allocation deletions are pending (beta; #834; HBEP-11, The launcher). The Provider's
// controller removes an Allocation's files at the provider, credentials included, only at the end of its delete path
// (internal/providerctl/delete.go, RemoveAllocationFiles), so a down that stops the controllers while deletions are
// pending leaves those files there until a later up finishes them. down still stops everything; it says so first, while
// the API server still runs.

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// allocationsGVR is the Allocations' resource.
var allocationsGVR = schema.GroupVersionResource{Group: v1alpha1.Group, Version: "v1alpha1", Resource: "allocations"}

// pendingDeletionsTimeout bounds the read: down never waits long on an API server that may already be gone.
const pendingDeletionsTimeout = 10 * time.Second

// countPendingDeletions counts the Allocations, in every namespace, whose deletion is pending: a deletionTimestamp
// set, the Provider's controller not yet done.
func countPendingDeletions(ctx context.Context, dyn dynamic.Interface) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, pendingDeletionsTimeout)
	defer cancel()
	list, err := dyn.Resource(allocationsGVR).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	n := 0
	for i := range list.Items {
		if list.Items[i].GetDeletionTimestamp() != nil {
			n++
		}
	}
	return n, nil
}

// pendingDeletionsWarning is what down says before it stops anything, with n pending deletions.
func pendingDeletionsWarning(n int) string {
	what := fmt.Sprintf("%d Allocation deletions are pending", n)
	if n == 1 {
		what = "1 Allocation deletion is pending"
	}
	return "warning: " + what + ": a later `hpcburst up` finishes them; discarding this state directory leaves their files, credentials included, at the provider"
}

// pendingDeletions reads the pending deletions through the host's admin kubeconfig.
func (l layout) pendingDeletions(ctx context.Context, st *State) (int, error) {
	cfg, err := restConfig(l.adminKubeconfig(), st.Ports, pendingDeletionsTimeout)
	if err != nil {
		return 0, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return 0, err
	}
	return countPendingDeletions(ctx, dyn)
}
