package launcher

// The agents' namespace, roles and bindings (HBEP-10, Identities and roles; issue #589, PR 2).
// config/rbac/agents.yaml holds the namespace hpcburst-agents, the ClusterRoles hpcburst-agent-read,
// hpcburst-agent and hpcburst-operator, and the two ClusterRoleBindings that give the first two to
// the GROUP system:serviceaccounts:hpcburst-agents. up installs them on every start and resets each
// to the manifest, as it does the CRD deletion guard (guard.go); status reports whether they are the
// manifest's. identity.go makes the ServiceAccounts that the group holds.
//
// A binding to the group, never one per agent, is the point: the RBAC subject and the admission
// policies' match condition (PR 3) are then one predicate, so no identity can hold the agent role
// and be outside the policies, and a ServiceAccount made by hand in another namespace gets nothing.
//
// The role hpcburst-agent has two forms, in two hand-written files (PR 3): the NARROW one, read-only
// (config/rbac/agents-narrow.yaml), and the WIDE one with the writes the admission policies bound
// (config/rbac/agents.yaml, the manifest). up applies the narrow one before the policies are known to be
// enforced, and the wide one after (InstallAgentAccess in admission.go), so no moment lets an agent's
// role grant a write before the policy that bounds it is enforced. InstallAgentRBAC applies the wide
// form: call it only after the policies are enforced, as InstallAgentAccess does.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/config/rbac"
)

const (
	// AgentsNamespace is the namespace of the agents' ServiceAccounts.
	AgentsNamespace = "hpcburst-agents"
	// AgentsGroup is the group every ServiceAccount of AgentsNamespace belongs to (Kubernetes names
	// it system:serviceaccounts:<namespace>). The two agent bindings name it.
	AgentsGroup = "system:serviceaccounts:" + AgentsNamespace
)

var (
	agentRoleNames    = []string{"hpcburst-agent-read", "hpcburst-agent", "hpcburst-operator"}
	agentBindingNames = []string{"hpcburst-agent-read", "hpcburst-agent"}

	namespaceGVR          = schemaGVR("", "v1", "namespaces")
	clusterRoleGVR        = schemaGVR("rbac.authorization.k8s.io", "v1", "clusterroles")
	clusterRoleBindingGVR = schemaGVR("rbac.authorization.k8s.io", "v1", "clusterrolebindings")
)

// agentManifest is the decoded config/rbac/agents.yaml, in apply order.
type agentManifest struct {
	namespace *unstructured.Unstructured
	roles     []*unstructured.Unstructured
	bindings  []*unstructured.Unstructured
	// routingRole and routingBinding are the Role and RoleBinding of hpcburst-system by which the agents' group reads
	// the front's routing record (beta; HBEP-10, Identities and roles; #834). They are not among all(): that namespace
	// does not exist yet when up applies the rest, and InstallFrontRouting applies them once it does.
	routingRole    *unstructured.Unstructured
	routingBinding *unstructured.Unstructured
}

// all returns the objects InstallAgentAccess applies, in apply order: the namespace, the ClusterRoles, then the
// ClusterRoleBindings.
func (m *agentManifest) all() []*unstructured.Unstructured {
	out := []*unstructured.Unstructured{m.namespace}
	out = append(out, m.roles...)
	return append(out, m.bindings...)
}

// everything returns every object of the file, in its order: all(), then the routing record's Role and RoleBinding.
func (m *agentManifest) everything() []*unstructured.Unstructured {
	return append(m.all(), m.routingRole, m.routingBinding)
}

// agentObjects decodes the embedded manifest and checks its shape (agentManifestOf).
func agentObjects() (*agentManifest, error) {
	objs, err := decodeManifests(bytes.NewReader(rbac.Agents), "config/rbac/agents.yaml")
	if err != nil {
		return nil, err
	}
	return agentManifestOf(objs)
}

// agentManifestOf sorts decoded objects into an agentManifest. It refuses anything but the namespace,
// the three roles and the two bindings, and the routing record's Role and RoleBinding (routingReadOf), each
// once, so that a change to the file that the launcher does not understand stops here and not at a start.
func agentManifestOf(objs []*unstructured.Unstructured) (*agentManifest, error) {
	m := &agentManifest{}
	for _, o := range objs {
		inSystem := o.GetNamespace() == v1alpha1.ControllerNamespace && o.GetName() == v1alpha1.FrontRoutingReadRole &&
			o.GetAPIVersion() == "rbac.authorization.k8s.io/v1"
		switch {
		case o.GetKind() == "Namespace" && m.namespace == nil && o.GetName() == AgentsNamespace:
			m.namespace = o
		case o.GetKind() == "ClusterRole" && o.GetAPIVersion() == "rbac.authorization.k8s.io/v1" && o.GetNamespace() == "":
			m.roles = append(m.roles, o)
		case o.GetKind() == "ClusterRoleBinding" && o.GetAPIVersion() == "rbac.authorization.k8s.io/v1" && o.GetNamespace() == "":
			m.bindings = append(m.bindings, o)
		case o.GetKind() == "Role" && inSystem && m.routingRole == nil:
			m.routingRole = o
		case o.GetKind() == "RoleBinding" && inSystem && m.routingBinding == nil:
			m.routingBinding = o
		default:
			return nil, fmt.Errorf("the agents manifest holds an unexpected %s %s/%s, want the namespace %s, the ClusterRoles %v, the ClusterRoleBindings %v, and the Role and RoleBinding %s of %s, each once",
				o.GetKind(), o.GetNamespace(), o.GetName(), AgentsNamespace, agentRoleNames, agentBindingNames, v1alpha1.FrontRoutingReadRole, v1alpha1.ControllerNamespace)
		}
	}
	if err := routingReadOf(m.routingRole, m.routingBinding); err != nil {
		return nil, err
	}
	names := func(os []*unstructured.Unstructured) []string {
		var n []string
		for _, o := range os {
			n = append(n, o.GetName())
		}
		slices.Sort(n)
		return n
	}
	if m.namespace == nil || !slices.Equal(names(m.roles), sorted(agentRoleNames)) || !slices.Equal(names(m.bindings), sorted(agentBindingNames)) {
		return nil, fmt.Errorf("the agents manifest holds the roles %v and the bindings %v, want the namespace %s, the ClusterRoles %v and the ClusterRoleBindings %v, each once",
			names(m.roles), names(m.bindings), AgentsNamespace, sorted(agentRoleNames), sorted(agentBindingNames))
	}
	return m, nil
}

// routingRead is what the agents' Role in hpcburst-system may grant, by hand from HBEP-10 (Identities and roles):
// get of the ConfigMap hpcburst-front-routing and of the Lease front, each by name, and nothing else.
var routingRead = []string{
	" configmaps get " + v1alpha1.FrontRoutingConfigMap,
	"coordination.k8s.io leases get " + v1alpha1.LeaseFront,
}

// routingReadOf checks the routing record's Role and RoleBinding (HBEP-10, Identities and roles; beta, #834): the Role
// grants exactly routingRead, rule by rule each of one group, one resource, one name and the verb get, with no
// aggregationRule; the RoleBinding names that Role and the agents' group, and nothing else.
func routingReadOf(role, binding *unstructured.Unstructured) error {
	if role == nil || binding == nil {
		return fmt.Errorf("the agents manifest lacks the Role or the RoleBinding %s of %s, by which the agents read the front's routing record", v1alpha1.FrontRoutingReadRole, v1alpha1.ControllerNamespace)
	}
	if _, ok := role.Object["aggregationRule"]; ok {
		return fmt.Errorf("the Role %s has an aggregationRule", role.GetName())
	}
	rules, _, err := unstructured.NestedSlice(role.Object, "rules")
	if err != nil {
		return fmt.Errorf("the Role %s's rules: %w", role.GetName(), err)
	}
	var got []string
	for i, r := range rules {
		rm, _ := r.(map[string]any)
		one := func(key string) (string, bool) {
			vals, _ := rm[key].([]any)
			if len(vals) != 1 {
				return "", false
			}
			s, ok := vals[0].(string)
			return s, ok
		}
		g, okG := one("apiGroups")
		res, okR := one("resources")
		name, okN := one("resourceNames")
		verb, okV := one("verbs")
		_, urls := rm["nonResourceURLs"]
		if !okG || !okR || !okN || !okV || verb != "get" || urls {
			return fmt.Errorf("the Role %s's rule %d is %v: each rule is one group, one resource, one name and the verb get", role.GetName(), i+1, rm)
		}
		got = append(got, g+" "+res+" "+verb+" "+name)
	}
	slices.Sort(got)
	if want := sorted(routingRead); !slices.Equal(got, want) {
		return fmt.Errorf("the Role %s grants %q, want %q: get of the routing record and of the front's Lease, by name, and nothing else", role.GetName(), got, want)
	}
	ref, _, _ := unstructured.NestedStringMap(binding.Object, "roleRef")
	if ref["kind"] != "Role" || ref["name"] != v1alpha1.FrontRoutingReadRole || ref["apiGroup"] != "rbac.authorization.k8s.io" {
		return fmt.Errorf("the RoleBinding %s names the role %v, want the Role %s", binding.GetName(), ref, v1alpha1.FrontRoutingReadRole)
	}
	subjects, _, _ := unstructured.NestedSlice(binding.Object, "subjects")
	if len(subjects) != 1 {
		return fmt.Errorf("the RoleBinding %s has %d subjects, want only the group %s", binding.GetName(), len(subjects), AgentsGroup)
	}
	if sm, _ := subjects[0].(map[string]any); sm["kind"] != "Group" || sm["name"] != AgentsGroup || sm["apiGroup"] != "rbac.authorization.k8s.io" || sm["namespace"] != nil {
		return fmt.Errorf("the RoleBinding %s names the subject %v, want only the group %s", binding.GetName(), sm, AgentsGroup)
	}
	return nil
}

func sorted(s []string) []string {
	c := slices.Clone(s)
	slices.Sort(c)
	return c
}

// AgentRoleName is the ClusterRole that has a narrow and a wide form.
const AgentRoleName = "hpcburst-agent"

// agentNarrowRole decodes the embedded narrow form of the agent role and checks its shape: one
// ClusterRole, named AgentRoleName.
func agentNarrowRole() (*unstructured.Unstructured, error) {
	objs, err := decodeManifests(bytes.NewReader(rbac.AgentsNarrow), "config/rbac/agents-narrow.yaml")
	if err != nil {
		return nil, err
	}
	if len(objs) != 1 || objs[0].GetKind() != "ClusterRole" || objs[0].GetAPIVersion() != "rbac.authorization.k8s.io/v1" || objs[0].GetName() != AgentRoleName {
		return nil, fmt.Errorf("config/rbac/agents-narrow.yaml holds %d objects, want the one ClusterRole %s", len(objs), AgentRoleName)
	}
	return objs[0], nil
}

// narrowed returns a copy of m whose agent role is the narrow form. The namespace, the other roles and
// the bindings are the manifest's, and m is not changed.
func (m *agentManifest) narrowed() (*agentManifest, error) {
	narrow, err := agentNarrowRole()
	if err != nil {
		return nil, err
	}
	out := &agentManifest{namespace: m.namespace, bindings: m.bindings, routingRole: m.routingRole, routingBinding: m.routingBinding}
	for _, r := range m.roles {
		if r.GetName() == AgentRoleName {
			r = narrow
		}
		out.roles = append(out.roles, r)
	}
	return out, nil
}

// InstallAgentRBAC makes the namespace, the roles and the bindings exist and be the manifest's, the
// agent role in its WIDE form, and applies them with server-side apply, so repeating it is safe. Objects
// that exist already are set to the manifest's rules and subjects first (resetAgentObjects); only then
// does the apply create what is missing. The wide role grants the writes the admission policies bound,
// so it is applied after they are enforced: up goes through InstallAgentAccess (admission.go), which
// does that. A caller that applies it alone opens the window that function closes.
func InstallAgentRBAC(ctx context.Context, cfg *rest.Config, log io.Writer) error {
	m, err := agentObjects()
	if err != nil {
		return err
	}
	return installAgentManifest(ctx, cfg, m, log)
}

// InstallAgentRBACNarrow is InstallAgentRBAC with the agent role in its NARROW form, which is read-only.
// It also narrows a role that an earlier start widened.
func InstallAgentRBACNarrow(ctx context.Context, cfg *rest.Config, log io.Writer) error {
	wide, err := agentObjects()
	if err != nil {
		return err
	}
	m, err := wide.narrowed()
	if err != nil {
		return err
	}
	return installAgentManifest(ctx, cfg, m, log)
}

func installAgentManifest(ctx context.Context, cfg *rest.Config, m *agentManifest, log io.Writer) error {
	dyn, mapper, err := newApplier(cfg)
	if err != nil {
		return err
	}
	if err := resetAgentObjects(ctx, dyn, m, log); err != nil {
		return err
	}
	for _, o := range m.all() {
		if err := applyOne(ctx, dyn, mapper, o); err != nil {
			return err
		}
		logf(log, "applied %s %s", o.GetKind(), o.GetName())
	}
	return nil
}

// resetAgentObjects sets each role and binding that exists to the manifest's, before the apply, so that
// what was added by hand does not survive a start. A role keeps exactly the manifest's rules and has no
// aggregationRule (a controller would fill the rules of a role that has one, after this reset). A
// binding keeps exactly the manifest's subjects; one whose roleRef differs is deleted, for roleRef
// cannot change, and the apply makes it again. The objects are replaced in place when they can be,
// and a conflicting write is retried.
func resetAgentObjects(ctx context.Context, dyn dynamic.Interface, m *agentManifest, log io.Writer) error {
	for _, want := range m.roles {
		if err := resetFields(ctx, dyn, clusterRoleGVR, want, "rules", "aggregationRule"); err != nil {
			return err
		}
	}
	for _, want := range m.bindings {
		cur, err := dyn.Resource(clusterRoleBindingGVR).Get(ctx, want.GetName(), metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			continue // the apply creates it
		case err != nil:
			return fmt.Errorf("read the ClusterRoleBinding %s: %w", want.GetName(), err)
		}
		if !sameField(cur, want, "roleRef") {
			uid := cur.GetUID()
			err := dyn.Resource(clusterRoleBindingGVR).Delete(ctx, want.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
			if err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete the ClusterRoleBinding %s, whose roleRef differs from the manifest's: %w", want.GetName(), err)
			}
			logf(log, "deleted ClusterRoleBinding %s: its roleRef differs from the manifest's, and a roleRef cannot change", want.GetName())
			continue
		}
		if err := resetFields(ctx, dyn, clusterRoleBindingGVR, want, "subjects"); err != nil {
			return err
		}
	}
	return nil
}

// sameField reports whether got and want hold equal values at the top-level field key, and both
// lack it or both have it.
func sameField(got, want *unstructured.Unstructured, key string) bool {
	g, gok := got.Object[key]
	w, wok := want.Object[key]
	return gok == wok && apiequality.Semantic.DeepEqual(g, w)
}

// resourceOf is the client of want's kind: namespaced when want names a namespace (a Role, a RoleBinding),
// else cluster-wide (a ClusterRole, a ClusterRoleBinding).
func resourceOf(dyn dynamic.Interface, gvr schema.GroupVersionResource, want *unstructured.Unstructured) dynamic.ResourceInterface {
	if ns := want.GetNamespace(); ns != "" {
		return dyn.Resource(gvr).Namespace(ns)
	}
	return dyn.Resource(gvr)
}

// resetFields makes the top-level fields keys of the existing object named like want equal to want's:
// set when want has the field, removed when it has not. An object that does not exist is left to the
// apply. A conflicting write is retried.
func resetFields(ctx context.Context, dyn dynamic.Interface, gvr schema.GroupVersionResource, want *unstructured.Unstructured, keys ...string) error {
	res := resourceOf(dyn, gvr, want)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur, err := res.Get(ctx, want.GetName(), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		changed := false
		for _, k := range keys {
			if sameField(cur, want, k) {
				continue
			}
			changed = true
			if w, ok := want.Object[k]; ok {
				cur.Object[k] = runtime.DeepCopyJSONValue(w)
			} else {
				delete(cur.Object, k)
			}
		}
		if !changed {
			return nil
		}
		_, err = res.Update(ctx, cur, metav1.UpdateOptions{FieldManager: fieldManager})
		return err
	})
	if err != nil {
		return fmt.Errorf("set the %s %s to the manifest's: %w", want.GetKind(), want.GetName(), err)
	}
	return nil
}

var configMapGVR = schemaGVR("", "v1", "configmaps")

// InstallFrontRouting is what up and upgrade do for the front's routing record right after they create the namespace
// hpcburst-system (beta, proposed; HBEP-5, Request path, The routing record; HBEP-10, Identities and roles; HBEP-11,
// Controllers; #834). It creates the ConfigMap v1alpha1.FrontRoutingConfigMap there, empty, when it is absent, and
// leaves one that exists as it is, so the front's record survives every up and upgrade: the front's role cannot create
// it, since a role cannot narrow a create by name. And it applies the agents' Role and RoleBinding of agents.yaml by
// which every agent reads the record and the front's Lease, reset to the file first as the agents' other objects are:
// the Role's rules and no aggregationRule, the binding's subjects, and a binding whose roleRef differs deleted and made
// again. The namespace must exist (ensureControllerNamespace).
func InstallFrontRouting(ctx context.Context, cfg *rest.Config, log io.Writer) error {
	m, err := agentObjects()
	if err != nil {
		return err
	}
	dyn, mapper, err := newApplier(cfg)
	if err != nil {
		return err
	}
	return installFrontRouting(ctx, dyn, m, func(o *unstructured.Unstructured) error { return applyOne(ctx, dyn, mapper, o) }, log)
}

func installFrontRouting(ctx context.Context, dyn dynamic.Interface, m *agentManifest, apply func(*unstructured.Unstructured) error, log io.Writer) error {
	cm := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": v1alpha1.FrontRoutingConfigMap, "namespace": v1alpha1.ControllerNamespace}}}
	switch _, err := dyn.Resource(configMapGVR).Namespace(v1alpha1.ControllerNamespace).Create(ctx, cm, metav1.CreateOptions{FieldManager: fieldManager}); {
	case apierrors.IsAlreadyExists(err):
		logf(log, "the ConfigMap %s/%s exists: kept as it is", v1alpha1.ControllerNamespace, v1alpha1.FrontRoutingConfigMap)
	case err != nil:
		return fmt.Errorf("create the front's routing record, the ConfigMap %s/%s: %w", v1alpha1.ControllerNamespace, v1alpha1.FrontRoutingConfigMap, err)
	default:
		logf(log, "created the ConfigMap %s/%s, empty", v1alpha1.ControllerNamespace, v1alpha1.FrontRoutingConfigMap)
	}
	if err := resetFields(ctx, dyn, roleGVR, m.routingRole, "rules", "aggregationRule"); err != nil {
		return err
	}
	want := m.routingBinding
	res := resourceOf(dyn, roleBindingGVR, want)
	cur, err := res.Get(ctx, want.GetName(), metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return fmt.Errorf("read the RoleBinding %s: %w", want.GetName(), err)
	case !sameField(cur, want, "roleRef"):
		uid := cur.GetUID()
		if err := res.Delete(ctx, want.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete the RoleBinding %s, whose roleRef differs from the manifest's: %w", want.GetName(), err)
		}
		logf(log, "deleted RoleBinding %s: its roleRef differs from the manifest's, and a roleRef cannot change", want.GetName())
	default:
		if err := resetFields(ctx, dyn, roleBindingGVR, want, "subjects"); err != nil {
			return err
		}
	}
	for _, o := range []*unstructured.Unstructured{m.routingRole, m.routingBinding} {
		if err := apply(o); err != nil {
			return err
		}
		logf(log, "applied %s %s/%s", o.GetKind(), o.GetNamespace(), o.GetName())
	}
	return nil
}

// AgentRBACState is what the API server says about the agents' namespace, roles and bindings.
type AgentRBACState struct {
	// Present is true when the namespace, the three roles and the two bindings exist and are the
	// manifest's: the roles' rules, the bindings' roleRef and subjects. The agent role may be either of
	// its two forms (the wide one in agents.yaml, or the narrow one in agents-narrow.yaml).
	Present bool `json:"present"`
	// Writes is true when the agent role is the wide form, which grants the writes the admission policies
	// bound. Present with Writes false is a host whose agents are read-only: up found no CRD to probe a
	// policy with, or is in the middle of its wait.
	Writes bool `json:"writes"`
	// Detail names what differs when Present is false, and why the agents' writes are off when Present is
	// true and Writes is not.
	Detail string `json:"detail,omitempty"`
}

// CheckAgentRBAC asks the API server for the namespace, the roles and the bindings. An error is a
// failure to ask, never a role that differs.
func CheckAgentRBAC(ctx context.Context, cfg *rest.Config) (*AgentRBACState, error) {
	dyn, _, err := newApplier(cfg)
	if err != nil {
		return nil, err
	}
	return checkAgentRBAC(ctx, dyn)
}

func checkAgentRBAC(ctx context.Context, dyn dynamic.Interface) (*AgentRBACState, error) {
	m, err := agentObjects()
	if err != nil {
		return nil, err
	}
	narrow, err := agentNarrowRole()
	if err != nil {
		return nil, err
	}
	var diffs []string
	writes, narrowForm := false, false
	get := func(gvr schema.GroupVersionResource, want *unstructured.Unstructured) (*unstructured.Unstructured, error) {
		cur, err := dyn.Resource(gvr).Get(ctx, want.GetName(), metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			diffs = append(diffs, fmt.Sprintf("the %s %s is not there", want.GetKind(), want.GetName()))
			return nil, nil
		case err != nil:
			return nil, fmt.Errorf("read the %s %s: %w", want.GetKind(), want.GetName(), err)
		}
		return cur, nil
	}
	if _, err := get(namespaceGVR, m.namespace); err != nil {
		return nil, err
	}
	for _, want := range m.roles {
		cur, err := get(clusterRoleGVR, want)
		if err != nil {
			return nil, err
		}
		if cur == nil {
			continue
		}
		switch {
		case sameField(cur, want, "rules"):
			if want.GetName() == AgentRoleName {
				writes = true
			}
		case want.GetName() == AgentRoleName && sameField(cur, narrow, "rules"):
			narrowForm = true
		default:
			diffs = append(diffs, fmt.Sprintf("the ClusterRole %s has rules that differ from the manifest's", want.GetName()))
		}
		if _, ok := cur.Object["aggregationRule"]; ok {
			diffs = append(diffs, fmt.Sprintf("the ClusterRole %s has an aggregationRule, which the manifest does not set and which lets a controller rewrite its rules", want.GetName()))
		}
	}
	for _, want := range m.bindings {
		cur, err := get(clusterRoleBindingGVR, want)
		if err != nil {
			return nil, err
		}
		if cur == nil {
			continue
		}
		if !sameField(cur, want, "roleRef") {
			diffs = append(diffs, fmt.Sprintf("the ClusterRoleBinding %s has a roleRef that differs from the manifest's", want.GetName()))
		}
		if !sameField(cur, want, "subjects") {
			diffs = append(diffs, fmt.Sprintf("the ClusterRoleBinding %s has subjects that differ from the manifest's (it must name only the group %s)", want.GetName(), AgentsGroup))
		}
	}
	if len(diffs) > 0 {
		return &AgentRBACState{Detail: strings.Join(diffs, "; ")}, nil
	}
	if narrowForm {
		return &AgentRBACState{Present: true, Detail: "the ClusterRole " + AgentRoleName + " is the narrow, read-only form: the agents' writes are off until an up finds the ModelDeployment, Operation and Approval custom resource definitions and sees each admission policy refuse its probe"}, nil
	}
	return &AgentRBACState{Present: true, Writes: writes}, nil
}
