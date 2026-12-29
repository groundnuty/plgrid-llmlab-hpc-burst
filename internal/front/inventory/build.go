package inventory

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
)

// The load bounds' defaults, the schema defaults of spec.routing.loadBound
// (HBEP-5, Parameters). An object built without the API server may lack them.
const (
	DefaultTight = "1.25"
	DefaultLoose = "2.0"
)

// Build computes the routing view of a snapshot at in.Now.
func Build(s Snapshot, in Inputs) *View {
	v := &View{Models: map[string]*Model{}, Providers: map[string]*ProviderInfo{}, Joined: map[types.UID]bool{}, Workloads: map[string]map[string][]*Workload{}}
	if in.HasTransport == nil {
		in.HasTransport = func(types.UID) bool { return false }
	}
	profiles := map[string]*v1alpha1.PlatformProfile{}
	for i := range s.Profiles {
		profiles[s.Profiles[i].Name] = &s.Profiles[i]
	}
	for i := range s.Providers {
		p := &s.Providers[i]
		info := &ProviderInfo{Name: p.Name, Platform: p.Labels[v1alpha1.LabelPlatform], Labels: p.Labels, Profile: profiles[p.Spec.PlatformProfileRef.Name]}
		if info.Profile != nil {
			info.Kind = info.Profile.Spec.ProviderKind
		} else {
			v.problemf("Provider %s names PlatformProfile %q, which does not exist", p.Name, p.Spec.PlatformProfileRef.Name)
		}
		v.Providers[p.Name] = info
	}
	for i := range s.Workloads {
		o := &s.Workloads[i]
		w := &Workload{Key: o.Namespace + "/" + o.Name, Namespace: o.Namespace, Name: o.Name, UID: o.UID, Model: o.Spec.Model,
			Charge:       int64(o.Spec.Shape.ContextTokens.Typical) + int64(o.Spec.Shape.OutputTokens.Typical),
			ManagedFirst: o.Spec.RouteOrder == v1alpha1.RouteManagedFirst}
		if o.Spec.ManagedSessions != nil {
			w.ManagedSessions = int(*o.Spec.ManagedSessions)
		}
		w.Sticky, w.PinTTL, w.MaxPins = o.Spec.SessionAffinity == v1alpha1.SessionAffinityRoute, DefaultPinTTL, DefaultMaxPins
		if o.Spec.PinTTL != nil {
			if d, err := o.Spec.PinTTL.AsDuration(); err == nil && d > 0 {
				w.PinTTL = d
			}
		}
		if o.Spec.MaxPins != nil && *o.Spec.MaxPins > 0 {
			w.MaxPins = int(*o.Spec.MaxPins)
		}
		if v.Workloads[w.Model] == nil {
			v.Workloads[w.Model] = map[string][]*Workload{}
		}
		v.Workloads[w.Model][w.Name] = append(v.Workloads[w.Model][w.Name], w)
	}
	for _, byName := range v.Workloads {
		for _, ws := range byName {
			sort.Slice(ws, func(i, j int) bool { return ws[i].Key < ws[j].Key })
		}
	}
	byOwner := instancesByOwner(s.Instances)
	providers := map[string]*v1alpha1.Provider{}
	for i := range s.Providers {
		providers[s.Providers[i].Name] = &s.Providers[i]
	}
	routed := map[types.UID]bool{} // the Instances a served deployment of the snapshot has visited
	for i := range s.Deployments {
		md := &s.Deployments[i]
		switch {
		case md.Spec.Source.Served != nil:
			v.addServed(md, byOwner[md.UID], providers, in)
			for _, inst := range byOwner[md.UID] {
				routed[inst.UID] = true
			}
		case md.Spec.Source.Managed != nil:
			v.addManaged(md, providers, in)
		}
	}
	// Every other Instance: no served ModelDeployment of the snapshot controls it (its own was deleted, or switched to
	// managed), so it is never visited above and never routed.
	for i := range s.Instances {
		if inst := &s.Instances[i]; !routed[inst.UID] {
			v.addRoute(inst, false, false, v.reasonOf(inst, nil, nil, nil, in, in.HasTransport(inst.UID)))
		}
	}
	sort.Slice(v.Routes, func(i, j int) bool { return v.Routes[i].Key < v.Routes[j].Key })
	for _, m := range v.Models {
		sort.Slice(m.Served, func(i, j int) bool { return m.Served[i].Key < m.Served[j].Key })
		sort.Slice(m.Managed, func(i, j int) bool { return m.Managed[i].Key < m.Managed[j].Key })
		sort.Slice(m.ManagedSources, func(i, j int) bool { return m.ManagedSources[i].Key < m.ManagedSources[j].Key })
	}
	v.checkDrainWindows(s.Providers, profiles, in.MaxRequestDuration)
	return v
}

func (v *View) problemf(format string, args ...any) {
	v.Problems = append(v.Problems, fmt.Sprintf(format, args...))
}

func (v *View) model(name string) *Model {
	m := v.Models[name]
	if m == nil {
		m = &Model{Name: name}
		v.Models[name] = m
	}
	return m
}

// instancesByOwner groups Instances by the UID of their controlling
// ModelDeployment. The model-deployment label is shortened for long names
// (v1alpha1.LabelValue), so the owner reference is the link.
func instancesByOwner(insts []v1alpha1.Instance) map[types.UID][]*v1alpha1.Instance {
	out := map[types.UID][]*v1alpha1.Instance{}
	for i := range insts {
		in := &insts[i]
		if ref := metav1.GetControllerOf(in); ref != nil && ref.Kind == "ModelDeployment" {
			out[ref.UID] = append(out[ref.UID], in)
		}
	}
	return out
}

func (v *View) addServed(md *v1alpha1.ModelDeployment, insts []*v1alpha1.Instance, providers map[string]*v1alpha1.Provider, in Inputs) {
	d := &Deployment{
		Key: md.Namespace + "/" + md.Name, Namespace: md.Namespace, Name: md.Name, UID: md.UID,
		ServedName: md.Spec.Model, Desired: int(md.Spec.Instances),
		MaxRequestDuration: in.MaxRequestDuration, Workloads: slices.Clone(md.Spec.Workloads),
	}
	for _, c := range md.Status.CurrentIDs {
		d.CurrentIDs = append(d.CurrentIDs, string(c.ID))
	}
	var err error
	if d.TightPercent, d.LoosePercent, err = bounds(md.Spec.Routing); err != nil {
		v.problemf("ModelDeployment %s: %v; it is not routed", d.Key, err)
		// None of its Instances is routed; each one's reason is still the first of the list that holds, which may come
		// before the invalid bound. The selection is read without a second problem for the log.
		sel, _ := selectedProviders(md, providers)
		for _, inst := range insts {
			v.addRoute(inst, false, false, v.reasonOf(inst, md, sel, err, in, in.HasTransport(inst.UID)))
		}
		return
	}
	if r := md.Spec.Routing; r != nil && r.MaxRequestDuration != nil {
		if mrd, err := r.MaxRequestDuration.AsDuration(); err == nil && mrd > 0 && mrd < d.MaxRequestDuration {
			d.MaxRequestDuration = mrd
		}
	}
	attached := v.attachedProviders(md, providers)
	for _, inst := range insts {
		// The registration is read ONCE per Instance per build, and the same answer decides membership, eligibility and
		// the reason: the prober and Tunnel.Bump change it outside the router's lock, and two reads could disagree.
		transport := in.HasTransport(inst.UID)
		m := v.routable(md, d, inst, attached, in, transport)
		if m != nil {
			// Behind a router, an Instance whose router holds no worker healthy is not eligible
			// (HBEP-5, Inside an Instance, Worker health).
			if h := inst.Status.HealthyWorkers; h != nil && *h == 0 {
				m.Eligible = false
			}
			d.Members = append(d.Members, m)
			v.Joined[inst.UID] = true
		}
		v.addRoute(inst, m != nil, m != nil && m.Eligible, v.reasonOf(inst, md, attached, nil, in, transport))
	}
	sort.Slice(d.Members, func(i, j int) bool { return d.Members[i].Key < d.Members[j].Key })
	mm := v.model(md.Spec.Model)
	mm.Served = append(mm.Served, d)
}

// attachedProviders is the set of Providers the deployment's current provider
// selection allows (HBEP-5, Notes, Routing policy). An unreadable selector
// attaches none and is logged once.
func (v *View) attachedProviders(md *v1alpha1.ModelDeployment, providers map[string]*v1alpha1.Provider) map[string]bool {
	out, err := selectedProviders(md, providers)
	if err != nil {
		v.problemf("ModelDeployment %s: provider selector: %v; none of its Instances takes a new request", md.Namespace+"/"+md.Name, err)
	}
	return out
}

// selectedProviders is attachedProviders without the log: an unreadable selector
// selects none, and its error is returned.
func selectedProviders(md *v1alpha1.ModelDeployment, providers map[string]*v1alpha1.Provider) (map[string]bool, error) {
	out := map[string]bool{}
	for _, name := range sortedNames(providers) {
		ok, err := selected(md.Spec.Providers, providers[name])
		if err != nil {
			return map[string]bool{}, err
		}
		out[name] = ok
	}
	return out, nil
}

// addRoute records an Instance's place in routing (View.Routes).
func (v *View) addRoute(inst *v1alpha1.Instance, member, eligible bool, reason routingrecord.Reason) {
	r := &Route{Key: inst.Namespace + "/" + inst.Name, Namespace: inst.Namespace, Name: inst.Name, UID: inst.UID, Member: member, Eligible: eligible, Reason: reason}
	if ref := metav1.GetControllerOf(inst); ref != nil && ref.Kind == "ModelDeployment" {
		r.Deployment = ref.Name
	}
	v.Routes = append(v.Routes, r)
}

// reasonOf is why the Instance is not an eligible member: the first reason of
// HBEP-5's fixed list that holds (routingrecord.Reasons), the router's pause
// aside, or "" when none does. Each condition is its own test, made in the
// list's order, and none is read off which of routable's returns fired: the code
// that decides membership tests them in another order, and several share one
// branch there. md is the served ModelDeployment that controls the Instance, nil
// when none does; attached is the set of Providers it selects; boundErr is its
// load bound's error, when the bound is invalid; transport is the Instance's registration as this build read it, once.
func (v *View) reasonOf(inst *v1alpha1.Instance, md *v1alpha1.ModelDeployment, attached map[string]bool, boundErr error, in Inputs, transport bool) routingrecord.Reason {
	phase := inst.Status.Phase
	switch {
	case inst.DeletionTimestamp != nil:
		return routingrecord.Deleting
	case phase == v1alpha1.InstanceEnded:
		return routingrecord.Ended
	case phase == v1alpha1.InstanceDraining:
		return routingrecord.Draining
	case md == nil:
		return routingrecord.NoServedDeployment
	case inst.Status.LeaseEnd == nil:
		return routingrecord.NoLeaseEnd
	}
	prov := v.Providers[inst.Labels[v1alpha1.LabelProvider]]
	switch {
	case prov == nil, prov.Profile != nil && prov.Kind == v1alpha1.PlatformManaged:
		return routingrecord.ProviderUnknownOrManaged
	case prov.Profile == nil:
		return routingrecord.ProfileMissing
	case !attached[prov.Name]:
		return routingrecord.ProviderNotSelected
	}
	drain, err := v1alpha1.DrainStart(inst.Status.LeaseEnd.Time, prov.Profile.Spec, md.Spec.Routing)
	switch {
	case err != nil:
		return routingrecord.DrainStartNotComputable
	case !in.Now.Before(drain):
		return routingrecord.PastDrainStart
	case boundErr != nil:
		return routingrecord.InvalidLoadBound
	case phase != v1alpha1.InstanceReady:
		return routingrecord.NotReady
	case !transport:
		return routingrecord.NotRegistered
	case conditionTrue(inst.Status.Conditions, v1alpha1.ConditionAgentUnreachable):
		return routingrecord.AgentUnreachable
	case inst.Status.HealthyWorkers != nil && *inst.Status.HealthyWorkers == 0:
		return routingrecord.NoHealthyWorker
	}
	return ""
}

// routable returns the Instance's routing entry when it is routable at
// in.Now (HBEP-5, Request path, Routable), or nil. attached is the set of
// Providers the deployment selects now. An Instance whose Provider is not in it
// never joins; one that joined earlier stays a member, not eligible, like any
// other skip, so its open requests keep their count until they end (a leave
// would release them at once).
func (v *View) routable(md *v1alpha1.ModelDeployment, d *Deployment, inst *v1alpha1.Instance, attached map[string]bool, in Inputs, transport bool) *Instance {
	key := inst.Namespace + "/" + inst.Name
	phase := inst.Status.Phase
	if inst.DeletionTimestamp != nil || phase == v1alpha1.InstanceDraining || phase == v1alpha1.InstanceEnded {
		return nil
	}
	if inst.Status.LeaseEnd == nil {
		return nil // no drain start can be computed: never routable
	}
	prov := v.Providers[inst.Labels[v1alpha1.LabelProvider]]
	if prov == nil || prov.Profile == nil || prov.Kind == v1alpha1.PlatformManaged {
		v.problemf("Instance %s: its Provider %q or that Provider's profile is unknown, or managed; it is not routed", key, inst.Labels[v1alpha1.LabelProvider])
		return nil
	}
	drain, err := v1alpha1.DrainStart(inst.Status.LeaseEnd.Time, prov.Profile.Spec, md.Spec.Routing)
	if err != nil {
		v.problemf("Instance %s: drain start: %v; it is not routed", key, err)
		return nil
	}
	if !in.Now.Before(drain) {
		return nil
	}
	if v.NextChange.IsZero() || drain.Before(v.NextChange) {
		v.NextChange = drain
	}
	ready := phase == v1alpha1.InstanceReady
	sel := attached[prov.Name]
	if !in.Joined[inst.UID] && !(ready && transport && sel) {
		return nil
	}
	return &Instance{
		Key: key, Namespace: inst.Namespace, Name: inst.Name, UID: inst.UID, Deployment: d.Key,
		Provider: prov.Name, DeploymentID: string(inst.Spec.DeploymentID), DisplayID: inst.Spec.DeploymentID.Display(),
		Cap: instanceCap(md.Spec.Routing, inst), KVCacheTokens: clonePtr(inst.Status.KVCacheTokens), CapWorkers: capWorkers(inst),
		LeaseEnd: inst.Status.LeaseEnd.Time, DrainStart: drain,
		Eligible: ready && transport && sel && !conditionTrue(inst.Status.Conditions, v1alpha1.ConditionAgentUnreachable),
	}
}

func instanceCap(r *v1alpha1.Routing, inst *v1alpha1.Instance) int {
	if inst.Status.HealthyWorkers != nil {
		return routedCap(r, inst, capWorkers(inst))
	}
	if r != nil && r.InstanceCap != nil && *r.InstanceCap > 0 {
		return int(*r.InstanceCap)
	}
	seqs := int(inst.Spec.Launch.MaxNumSeqs)
	if seqs <= 0 {
		seqs = v1alpha1.DefaultMaxNumSeqs
	}
	return seqs * capWorkers(inst)
}

// capWorkers is the workers instanceCap counts: the healthy workers behind a router, which reports them, else Workers.
// The token budget multiplies kvCacheTokens by this same number (Instance.TokenBudget), so B and the cap count one
// set of workers.
func capWorkers(inst *v1alpha1.Instance) int {
	if h := inst.Status.HealthyWorkers; h != nil {
		return int(*h)
	}
	return Workers
}

// clonePtr copies the value a pointer holds, so a view never shares a pointer with the snapshot it was built from.
func clonePtr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// bounds returns the tight and loose bounds as KubeAI percents.
func bounds(r *v1alpha1.Routing) (tight, loose int, err error) {
	t, l := v1alpha1.LoadFactor(DefaultTight), v1alpha1.LoadFactor(DefaultLoose)
	if r != nil && r.LoadBound != nil {
		if r.LoadBound.Tight != nil {
			t = *r.LoadBound.Tight
		}
		if r.LoadBound.Loose != nil {
			l = *r.LoadBound.Loose
		}
	}
	if tight, err = Percent(t); err != nil {
		return 0, 0, err
	}
	if loose, err = Percent(l); err != nil {
		return 0, 0, err
	}
	return tight, loose, nil
}

// loadFactorPattern is what the API accepts of a LoadFactor (v1alpha1's
// kubebuilder pattern): digits with an optional fraction, at most 16 characters.
var loadFactorPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

// Percent converts a load factor ("1.25") to KubeAI's MeanLoadPercentage
// (125), exactly: the front never rounds the configured bound
// (@hpc-burst-science-agent, 31 Oct 2026). KubeAI's setting, and the forked
// group's pick, take a whole percent, so a factor with a nonzero third
// decimal cannot be used as configured and is refused; a contracts PR limits
// loadBound.tight and .loose to two decimals, so that cannot be admitted.
// The digits are read as written, not through a float, since 1.15 x 100 is
// 114.99999999999999 in float64.
func Percent(f v1alpha1.LoadFactor) (int, error) {
	bad := fmt.Errorf("load factor %q is not a decimal of at least 1", f)
	if !loadFactorPattern.MatchString(string(f)) {
		return 0, bad
	}
	whole, frac, _ := strings.Cut(string(f), ".")
	if len(frac) > 2 && strings.Trim(frac[2:], "0") != "" {
		return 0, fmt.Errorf("load factor %q has more than two decimals, which the front cannot use exactly", f)
	}
	n, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || n > (math.MaxInt-99)/100 {
		return 0, bad
	}
	cents, _ := strconv.Atoi((frac + "00")[:2])
	if p := int(n)*100 + cents; p >= 100 {
		return p, nil
	}
	return 0, bad
}

func conditionTrue(conds []metav1.Condition, t string) bool {
	for _, c := range conds {
		if c.Type == t {
			return c.Status == metav1.ConditionTrue
		}
	}
	return false
}

// selected reports whether a ModelDeployment's provider selection allows p,
// by name or by label selector.
func selected(sel v1alpha1.ProviderSelection, p *v1alpha1.Provider) (bool, error) {
	for _, n := range sel.Names {
		if n == p.Name {
			return true, nil
		}
	}
	if sel.Selector == nil {
		return false, nil
	}
	s, err := metav1.LabelSelectorAsSelector(sel.Selector)
	if err != nil {
		return false, err
	}
	return s.Matches(labels.Set(p.Labels)), nil
}

// durationOr parses an optional duration with a default.
func durationOr(d *v1alpha1.Duration, def time.Duration) (time.Duration, error) {
	if d == nil {
		return def, nil
	}
	return d.AsDuration()
}

// routedCap is the cap of an Instance behind a router, which reports its healthy workers (HBEP-5, Load
// bound and cap): a set instanceCap scaled by healthy workers over desired workers, rounded down, and
// never below 1 while a worker is healthy, since the balancer reads a cap of 0 as no cap; else the
// engine's maximum concurrent sequences times the healthy workers. Desired workers are the Instance's
// own launch.workers (HBEP-7, Several workers). With no healthy worker the Instance is not eligible
// (build), whatever its cap.
func routedCap(r *v1alpha1.Routing, inst *v1alpha1.Instance, healthy int) int {
	if r != nil && r.InstanceCap != nil && *r.InstanceCap > 0 {
		c := int(*r.InstanceCap) * healthy / int(v1alpha1.LaunchWorkers(inst.Spec.Launch))
		if c < 1 && healthy > 0 {
			c = 1
		}
		return c
	}
	seqs := int(inst.Spec.Launch.MaxNumSeqs)
	if seqs <= 0 {
		seqs = v1alpha1.DefaultMaxNumSeqs
	}
	return seqs * healthy
}
