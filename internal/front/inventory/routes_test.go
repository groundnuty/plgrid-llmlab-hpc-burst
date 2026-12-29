package inventory

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
)

// HBEP-5, Request path, The routing record (amended 2026-12-29, #834): for each Instance the front watches, `reason`,
// when it is not an eligible member, "is the first that holds of this fixed list, in this order: deleting; ended;
// draining; no served deployment (...); no lease end; its Provider unknown or managed; its profile missing; its Provider
// not selected; its drain start not computable; past its drain start; an invalid load bound; not ready; not registered
// (Reachability); agent unreachable; no healthy worker; paused." The list below is that text's, typed here by hand; the
// router adds the last, paused (internal/front, record_test.go).
var hbep5Order = []string{
	"deleting", "ended", "draining", "no_served_deployment", "no_lease_end", "provider_unknown_or_managed", "profile_missing",
	"provider_not_selected", "drain_start_not_computable", "past_drain_start", "invalid_load_bound", "not_ready", "not_registered",
	"agent_unreachable", "no_healthy_worker", "paused",
}

func TestTheReasonsAreHBEP5sListInItsOrder(t *testing.T) {
	var got []string
	for _, r := range routingrecord.Reasons {
		got = append(got, string(r))
	}
	if !slices.Equal(got, hbep5Order) {
		t.Fatalf("routingrecord.Reasons = %q\nwant HBEP-5's list %q", got, hbep5Order)
	}
}

// injected is one Instance's state, as the test sets it, condition by condition: each field is one of HBEP-5's
// conditions, or a group of those that exclude each other (a phase, the owner, the Provider, the lease end). The
// conditions that hold are known from the fields alone, never from the code under test.
type injected struct {
	deleting    bool
	phase       v1alpha1.InstancePhase // ready, ended, draining, or starting (not ready)
	owner       string                 // "served", "managed" (switched to managed), "none" (its deployment deleted)
	lease       string                 // "ok", "none", "past"
	provider    string                 // "ok", "unknown", "managed", "noprofile"
	notSelected bool                   // the deployment does not select the Instance's Provider
	badWindow   bool                   // the Provider's profile has a drain window that is not a duration
	badBound    bool                   // the deployment's load bound is invalid
	noTransport bool
	unreachable bool
	noHealthy   bool
}

// holds lists the reasons the injection makes hold, in HBEP-5's order. A condition that a group excludes is not set.
func (c injected) holds() []string {
	var out []string
	add := func(b bool, r string) {
		if b {
			out = append(out, r)
		}
	}
	add(c.deleting, "deleting")
	add(c.phase == v1alpha1.InstanceEnded, "ended")
	add(c.phase == v1alpha1.InstanceDraining, "draining")
	add(c.owner != "served", "no_served_deployment")
	add(c.lease == "none", "no_lease_end")
	add(c.provider == "unknown" || c.provider == "managed", "provider_unknown_or_managed")
	add(c.provider == "noprofile", "profile_missing")
	add(c.notSelected, "provider_not_selected")
	add(c.badWindow, "drain_start_not_computable")
	add(c.lease == "past", "past_drain_start")
	add(c.badBound, "invalid_load_bound")
	add(c.phase != v1alpha1.InstanceReady, "not_ready")
	add(c.noTransport, "not_registered")
	add(c.unreachable, "agent_unreachable")
	add(c.noHealthy, "no_healthy_worker")
	return out
}

// want is the first of HBEP-5's list among the conditions that hold, or "" when none does. A condition that cannot
// be judged once an earlier one holds (the drain start of an Instance with no lease end, say) is irrelevant, since
// the earlier one comes first in the list.
func (c injected) want() string {
	h := c.holds()
	for _, r := range hbep5Order {
		if slices.Contains(h, r) {
			return r
		}
	}
	return ""
}

// world builds a snapshot holding the one Instance "inst", under the state c, at now.
func (c injected) world() (Snapshot, Inputs) {
	s := Snapshot{
		Profiles: []v1alpha1.PlatformProfile{profile("batch", v1alpha1.PlatformBatch), profile("managed", v1alpha1.PlatformManaged), profile("badwin", v1alpha1.PlatformBatch)},
	}
	s.Profiles[2].Spec.DrainWindow = dur("not a duration")
	batchProfile := "batch"
	if c.badWindow {
		batchProfile = "badwin"
	}
	provName := "p"
	switch c.provider {
	case "ok":
		s.Providers = append(s.Providers, prov("p", batchProfile, "helios"))
	case "unknown":
		provName = "nosuch"
	case "managed":
		s.Providers = append(s.Providers, prov("p", "managed", "llmlab"))
	case "noprofile":
		s.Providers = append(s.Providers, prov("p", "absent", "helios"))
	}
	s.Providers = append(s.Providers, prov("other", "batch", "helios"))
	md := served("md", "m", 1)
	md.Spec.Providers.Names = []string{"p"}
	if c.notSelected {
		md.Spec.Providers.Names = []string{"other"}
	}
	if c.badBound {
		f := v1alpha1.LoadFactor("0.5")
		md.Spec.Routing = &v1alpha1.Routing{LoadBound: &v1alpha1.LoadBound{Tight: &f}}
	}
	switch c.owner {
	case "managed":
		md.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{Platform: "llmlab", CatalogName: "m"}}
	case "none":
		// The deployment that made it was deleted: the snapshot no longer holds it.
	}
	le := now.Add(48 * time.Hour)
	switch c.lease {
	case "past":
		le = now.Add(time.Minute) // the default drain window is longer than a minute
	}
	var leaseEnd *time.Time
	if c.lease != "none" {
		leaseEnd = &le
	}
	inst := instance(&md, "inst", provName, c.phase, leaseEnd)
	if c.owner != "none" {
		s.Deployments = append(s.Deployments, md)
	}
	if c.deleting {
		inst.DeletionTimestamp = &metav1.Time{Time: now.Add(-time.Second)}
		inst.Finalizers = []string{"example.test/hold"}
	}
	if c.unreachable {
		inst.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionAgentUnreachable, Status: metav1.ConditionTrue}}
	}
	if c.noHealthy {
		inst.Status.HealthyWorkers = ptr.To(int32(0))
	}
	s.Instances = append(s.Instances, inst)
	transport := !c.noTransport
	return s, Inputs{Now: now, HasTransport: func(types.UID) bool { return transport }, MaxRequestDuration: time.Hour}
}

// Every combination of the conditions, each Instance built alone: its reason is the first of HBEP-5's list that holds,
// its membership is the HBEP's (a member is routable: ready, with a lease end, before its drain start, registered, and
// selected; agent unreachable and no healthy worker make a member that is not eligible), and the reason is empty exactly
// when the view itself holds it as an eligible member of its deployment.
func TestEachInstancesReasonIsTheFirstOfHBEP5sListThatHolds(t *testing.T) {
	n, firsts := 0, map[string]int{}
	for _, deleting := range []bool{false, true} {
		for _, phase := range []v1alpha1.InstancePhase{v1alpha1.InstanceReady, v1alpha1.InstanceEnded, v1alpha1.InstanceDraining, v1alpha1.InstanceStarting} {
			for _, owner := range []string{"served", "managed", "none"} {
				for _, lease := range []string{"ok", "none", "past"} {
					for _, provider := range []string{"ok", "unknown", "managed", "noprofile"} {
						for bits := range 1 << 6 {
							c := injected{deleting: deleting, phase: phase, owner: owner, lease: lease, provider: provider,
								notSelected: bits&1 != 0, badWindow: bits&2 != 0, badBound: bits&4 != 0, noTransport: bits&8 != 0, unreachable: bits&16 != 0, noHealthy: bits&32 != 0}
							checkInjected(t, c)
							n++
							firsts[c.want()]++
						}
					}
				}
			}
		}
	}
	// Each reason of the control plane's part of the list was the first in some combination, and none was missed.
	for _, r := range hbep5Order[:len(hbep5Order)-1] {
		if firsts[r] == 0 {
			t.Errorf("no combination had %q first", r)
		}
	}
	if firsts[""] == 0 {
		t.Error("no combination was an eligible member")
	}
	t.Logf("%d combinations: %v", n, firsts)
}

func checkInjected(t *testing.T, c injected) {
	t.Helper()
	s, in := c.world()
	v := Build(s, in)
	if len(v.Routes) != 1 {
		t.Fatalf("%+v: %d routes, want 1, the snapshot's one Instance", c, len(v.Routes))
	}
	r := v.Routes[0]
	want := c.want()
	if string(r.Reason) != want {
		t.Errorf("%+v: reason %q, want %q (the conditions that hold, in HBEP-5's order: %q)", c, r.Reason, want, c.holds())
	}
	wantMember := want == "" || want == "agent_unreachable" || want == "no_healthy_worker"
	if r.Member != wantMember {
		t.Errorf("%+v: member %v, want %v (reason %q)", c, r.Member, wantMember, want)
	}
	// The view's own decision: the Instance is a member of the deployment's group, and eligible there.
	viewMember, viewEligible := false, false
	if m := v.Models["m"]; m != nil {
		for _, d := range m.Served {
			for _, i := range d.Members {
				if i.UID == r.UID {
					viewMember, viewEligible = true, i.Eligible
				}
			}
		}
	}
	if r.Member != viewMember || r.Eligible != viewEligible {
		t.Errorf("%+v: the route says member %v eligible %v, the view's group member %v eligible %v", c, r.Member, r.Eligible, viewMember, viewEligible)
	}
	if (r.Reason == "") != (viewMember && viewEligible) {
		t.Errorf("%+v: reason %q, while the view holds it member %v eligible %v: the reason is empty exactly for an eligible member", c, r.Reason, viewMember, viewEligible)
	}
}

// An Instance that joined stays a member through a skip (HBEP-5, Routable): its Provider deselected, it is a member that
// is not eligible, with its reason. Built twice, as the router does, the second build given the first's Joined.
func TestAMemberWhoseProviderIsDeselectedKeepsItsPlaceWithItsReason(t *testing.T) {
	c := injected{phase: v1alpha1.InstanceReady, owner: "served", lease: "ok", provider: "ok"}
	s, in := c.world()
	first := Build(s, in)
	if r := first.Routes[0]; !r.Member || !r.Eligible || r.Reason != "" {
		t.Fatalf("before: %+v, want an eligible member with no reason", r)
	}
	s.Deployments[0].Spec.Providers.Names = []string{"other"}
	in.Joined = first.Joined
	second := Build(s, in)
	if r := second.Routes[0]; !r.Member || r.Eligible || r.Reason != routingrecord.ProviderNotSelected {
		t.Fatalf("after the deselection: %+v, want a member, not eligible, reason provider_not_selected", r)
	}
	// Not ready as well, and not registered: the first of the three in the list is still the Provider.
	s.Instances[0].Status.Phase = v1alpha1.InstanceStarting
	in.HasTransport = func(types.UID) bool { return false }
	in.Joined = second.Joined
	if r := Build(s, in).Routes[0]; !r.Member || r.Reason != routingrecord.ProviderNotSelected {
		t.Fatalf("deselected, not ready and not registered: %+v, want a member with reason provider_not_selected", r)
	}
}

// Every Instance of the snapshot has one route, sorted by namespace/name, naming the ModelDeployment that controls it
// (by its owner reference) or none.
func TestEveryWatchedInstanceHasOneRoute(t *testing.T) {
	s := batchSnap()
	md := &s.Deployments[0]
	le := now.Add(48 * time.Hour)
	for i, name := range []string{"c", "a", "b"} {
		in := instance(md, name, "helios-a", v1alpha1.InstanceReady, &le)
		if i == 2 {
			in.OwnerReferences = nil
		}
		s.Instances = append(s.Instances, in)
	}
	other := instance(md, "z", "helios-a", v1alpha1.InstanceEnded, &le)
	other.Namespace, other.OwnerReferences = "aa", nil
	s.Instances = append(s.Instances, other)
	v := Build(s, Inputs{Now: now, HasTransport: all})
	var got []string
	for _, r := range v.Routes {
		got = append(got, fmt.Sprintf("%s %s %s %s", r.Key, r.UID, r.Deployment, r.Reason))
	}
	want := []string{
		"aa/z uid-z  ended", // ended comes before no served deployment
		"ns/a uid-a md ",
		"ns/b uid-b  no_served_deployment",
		"ns/c uid-c md ",
	}
	if !slices.Equal(got, want) {
		t.Errorf("routes\n got %q\nwant %q", got, want)
	}
}

// The registration changes outside the router's lock (the prober, Tunnel.Bump), so a build must read it ONCE per Instance and
// decide membership, eligibility and the reason from that one answer. Here it flips at every call: whatever each Instance
// got, its reason is empty exactly when the view holds it as an eligible member, and each Instance's registration was read
// once in the build (#899, Carbon's major 1).
func TestTheRegistrationIsReadOncePerInstanceSoTheReasonAgreesWithTheView(t *testing.T) {
	s := batchSnap()
	md := &s.Deployments[0]
	le := now.Add(48 * time.Hour)
	for i := range 40 {
		s.Instances = append(s.Instances, instance(md, fmt.Sprintf("i-%02d", i), "helios-a", v1alpha1.InstanceReady, &le))
	}
	calls, flip := map[types.UID]int{}, false
	in := Inputs{Now: now, HasTransport: func(uid types.UID) bool {
		calls[uid]++
		flip = !flip
		return flip
	}}
	var joined map[types.UID]bool
	for round := range 3 { // a second and third build carry the first's members, as the router does
		clear(calls)
		in.Joined = joined
		v := Build(s, in)
		joined = v.Joined
		eligible := map[types.UID]bool{}
		for _, i := range members(v) {
			eligible[i.UID] = i.Eligible
		}
		for _, r := range v.Routes {
			e, member := eligible[r.UID]
			if r.Member != member || r.Eligible != (member && e) {
				t.Errorf("round %d, %s: the route says member %v eligible %v, the view member %v eligible %v", round, r.Name, r.Member, r.Eligible, member, e)
			}
			if (r.Reason == "") != (member && e) {
				t.Errorf("round %d, %s: reason %q while the view holds it member %v eligible %v", round, r.Name, r.Reason, member, e)
			}
			if r.Reason != "" && r.Reason != routingrecord.NotRegistered {
				t.Errorf("round %d, %s: reason %q, want not_registered or none", round, r.Name, r.Reason)
			}
			if calls[r.UID] != 1 {
				t.Errorf("round %d, %s: its registration was read %d times in one build, want once", round, r.Name, calls[r.UID])
			}
		}
	}
}

// A provider selector the build cannot read selects no Provider, and an Instance that is otherwise eligible is not routed:
// its reason is provider_not_selected.
func TestAnUnreadableProviderSelectorGivesProviderNotSelected(t *testing.T) {
	c := injected{phase: v1alpha1.InstanceReady, owner: "served", lease: "ok", provider: "ok"}
	s, in := c.world()
	s.Deployments[0].Spec.Providers = v1alpha1.ProviderSelection{Selector: &metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "example.test/x", Operator: "NotAnOperator", Values: []string{"y"}}}}}
	v := Build(s, in)
	if r := v.Routes[0]; r.Member || r.Eligible || r.Reason != routingrecord.ProviderNotSelected {
		t.Fatalf("with an unreadable selector: %+v, want not a member, reason provider_not_selected", r)
	}
	if len(v.Problems) == 0 || !strings.Contains(strings.Join(v.Problems, "\n"), "provider selector") {
		t.Errorf("the unreadable selector was not logged as a problem: %q", v.Problems)
	}
}
