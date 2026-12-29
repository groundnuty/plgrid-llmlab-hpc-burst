package lifecycle

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The host share, lower only (beta; HBEP-4, open question 11; HBEP-7, Provisioning; #834). A deployment's
// spec.resources may only lower its Allocations' CPUs and memory per GPU below the partition's. The sizing refuses a
// Provider whose partition doesn't fit it (partitionSizingShare), as a GPU count that doesn't fit is refused, so
// placement goes on to the next allowed Provider. checkHostShare runs on every pass while the deployment wants
// Instances, not only when one is placed: with no allowed Provider's partition fitting, the deployment is Degraded
// with SpecUnsupported at once, while its running Allocations keep serving and every placement is refused by the
// sizing; a hosting Provider that stops fitting while another still fits raises HostShareNarrowed.

// narrowedSet is the hosting Providers whose partitions stopped fitting a deployment's host share, per deployment,
// keyed by its namespace and name with its UID, so a deployment recreated under the same name starts afresh. An
// entry goes when its Providers all fit again or stop hosting, when the deployment no longer has a host share or
// isn't served, and when it is gone (forget), so the set holds at most the deployments narrowed now.
type narrowedSet struct {
	mu sync.Mutex
	m  map[types.NamespacedName]narrowedEntry
}

type narrowedEntry struct {
	uid       types.UID
	providers map[string]bool
}

// mark records provider as narrowed for the deployment and reports whether it was new.
func (n *narrowedSet) mark(key types.NamespacedName, uid types.UID, provider string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.m == nil {
		n.m = map[types.NamespacedName]narrowedEntry{}
	}
	e, ok := n.m[key]
	if !ok || e.uid != uid {
		e = narrowedEntry{uid: uid, providers: map[string]bool{}}
	}
	if e.providers[provider] {
		return false
	}
	e.providers[provider] = true
	n.m[key] = e
	return true
}

// keepOnly forgets every Provider of the deployment not in still: one that fits again, or no longer hosts, is
// raised anew the next time it stops fitting. An empty still forgets the deployment.
func (n *narrowedSet) keepOnly(key types.NamespacedName, uid types.UID, still map[string]bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	e, ok := n.m[key]
	if !ok {
		return
	}
	if e.uid != uid {
		delete(n.m, key)
		return
	}
	for p := range e.providers {
		if !still[p] {
			delete(e.providers, p)
		}
	}
	if len(e.providers) == 0 {
		delete(n.m, key)
	}
}

// forget drops the deployment's entry: it is gone, managed, or not served this pass.
func (n *narrowedSet) forget(key types.NamespacedName) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.m, key)
}

// size is how many deployments the set holds, for tests.
func (n *narrowedSet) size() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.m)
}

// hostShareView is which allowed Providers' partitions fit a host share: fits and fitsNot by name, with why for each
// that doesn't. A Provider whose partition isn't known (its profile can't be read) is in neither: whether it can be
// used is ProviderUnavailable's, not this check's.
type hostShareView struct {
	fits, fitsNot []string
	why           map[string]string
}

func hostShareOf(pvs []*providerView, share *v1alpha1.HostShare) hostShareView {
	v := hostShareView{why: map[string]string{}}
	for _, pv := range pvs {
		if pv.partition.Name == "" {
			continue
		}
		if ok, why := v1alpha1.HostShareFits(pv.partition, share); ok {
			v.fits = append(v.fits, pv.name)
		} else {
			v.fitsNot = append(v.fitsNot, pv.name)
			v.why[pv.name] = why
		}
	}
	return v
}

// forgetNarrowedIfUnjudged drops the deployment's narrowed entry when the pass judges no host share: the deployment
// is gone, or managed. The reconcile pass calls it first.
func (p *pass) forgetNarrowedIfUnjudged() {
	if p.md == nil || p.md.Spec.Source.Managed != nil {
		p.r.narrowed.forget(p.key)
	}
}

// judgeHostShare is the served pass's step: the every-pass check while the spec passes checkServed, else the
// deployment's narrowed entry is dropped (a spec that fails has its own SpecUnsupported, and judges no host share).
func (p *pass) judgeHostShare() {
	if p.specErr == "" {
		p.checkHostShare()
		return
	}
	p.r.narrowed.forget(p.key)
}

// checkHostShare is the every-pass check of the deployment's host share against its allowed Providers' partitions.
func (p *pass) checkHostShare() {
	share := p.md.Spec.Resources
	if share == nil || p.shutdown || p.md.Spec.Instances == 0 {
		p.r.narrowed.forget(p.key)
		return
	}
	v := hostShareOf(p.providers, share)
	if len(v.fits) == 0 && len(v.fitsNot) > 0 {
		var whys []string
		for _, n := range v.fitsNot {
			whys = append(whys, v.why[n])
		}
		// Only the condition: no specErr, which would end the pass's later steps (the current IDs, the holds, a pending
		// Instance's own end) for a deployment that still serves. No Allocation can be made anyway: every Provider's
		// sizing refuses the share (partitionSizingShare), so placement reaches noProvider, and a pending Instance's
		// Allocation ends it with SpecUnsupported, as for a GPU count that no longer fits.
		p.degrade(v1alpha1.ReasonSpecUnsupported, "no allowed Provider's partition fits the host share: %s (HBEP-4, open question 11: lower spec.resources, or raise the profile)", strings.Join(whys, "; "))
	}
	// The hosting Providers: those of the deployment's own live Instances.
	hosting := map[string]bool{}
	for _, in := range p.insts {
		if !ended(in) && !p.stale[in.UID] && in.Labels[v1alpha1.LabelProvider] != "" {
			hosting[in.Labels[v1alpha1.LabelProvider]] = true
		}
	}
	still := map[string]bool{}
	for _, n := range v.fitsNot {
		if !hosting[n] || len(v.fits) == 0 {
			continue
		}
		still[n] = true
		if p.r.narrowed.mark(p.key, p.md.UID, n) {
			p.r.Recorder.Event(p.md, nil, eventDegraded, v1alpha1.EventReasonHostShareNarrowed, fmt.Sprintf(
				"Provider %s, which hosts an Instance of this deployment, no longer fits its host share: %s; its Instances serve on, and new Allocations go to %s",
				n, v.why[n], strings.Join(sortedCopy(v.fits), ", ")))
		}
	}
	p.r.narrowed.keepOnly(p.key, p.md.UID, still)
}

func sortedCopy(s []string) []string {
	out := slices.Clone(s)
	slices.Sort(out)
	return out
}
