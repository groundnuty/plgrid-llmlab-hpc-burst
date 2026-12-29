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
// with SpecUnsupported at once and gets no new Allocation, replacements included, while its running Allocations
// keep serving; a hosting Provider that stops fitting while another still fits raises HostShareNarrowed.

// narrowedSet is the hosting Providers whose partitions stopped fitting a deployment's host share, per deployment.
type narrowedSet struct {
	mu sync.Mutex
	m  map[types.UID]map[string]bool
}

// mark records provider as narrowed for uid and reports whether it was new.
func (n *narrowedSet) mark(uid types.UID, provider string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.m == nil {
		n.m = map[types.UID]map[string]bool{}
	}
	if n.m[uid] == nil {
		n.m[uid] = map[string]bool{}
	}
	if n.m[uid][provider] {
		return false
	}
	n.m[uid][provider] = true
	return true
}

// keepOnly forgets every Provider of uid not in still: one that fits again, or no longer hosts, is raised anew the
// next time it stops fitting. An empty still forgets the deployment.
func (n *narrowedSet) keepOnly(uid types.UID, still map[string]bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for p := range n.m[uid] {
		if !still[p] {
			delete(n.m[uid], p)
		}
	}
	if len(n.m[uid]) == 0 {
		delete(n.m, uid)
	}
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

// checkHostShare is the every-pass check of the deployment's host share against its allowed Providers' partitions.
func (p *pass) checkHostShare() {
	share := p.md.Spec.Resources
	if share == nil || p.shutdown || p.md.Spec.Instances == 0 {
		p.r.narrowed.keepOnly(p.md.UID, nil)
		return
	}
	v := hostShareOf(p.providers, share)
	if len(v.fits) == 0 && len(v.fitsNot) > 0 {
		var whys []string
		for _, n := range v.fitsNot {
			whys = append(whys, v.why[n])
		}
		p.specErr = "no allowed Provider's partition fits the host share: " + strings.Join(whys, "; ") + " (HBEP-4, open question 11: lower spec.resources, or raise the profile)"
		p.degrade(v1alpha1.ReasonSpecUnsupported, "%s", p.specErr)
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
		if p.r.narrowed.mark(p.md.UID, n) {
			p.r.Recorder.Event(p.md, nil, eventDegraded, v1alpha1.EventReasonHostShareNarrowed, fmt.Sprintf(
				"Provider %s, which hosts an Instance of this deployment, no longer fits its host share: %s; its Instances serve on, and new Allocations go to %s",
				n, v.why[n], strings.Join(sortedCopy(v.fits), ", ")))
		}
	}
	p.r.narrowed.keepOnly(p.md.UID, still)
}

func sortedCopy(s []string) []string {
	out := slices.Clone(s)
	slices.Sort(out)
	return out
}
