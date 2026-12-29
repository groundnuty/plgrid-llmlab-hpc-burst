package launcher

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// The front's routing record, launcher side (beta, proposed; #834; amended 2026-12-29). HBEP-10, Identities and roles:
// "hpcburst-front-routing-read, a Role in hpcburst-system: get on the ConfigMap hpcburst-front-routing and the Lease
// front, by name and nothing else [...]. It is bound once, by the RoleBinding hpcburst-front-routing-read in
// hpcburst-system, to the group of every agent identity, system:serviceaccounts:hpcburst-agents [...]; the launcher
// installs both at every up and upgrade that creates or keeps hpcburst-system, after it creates the namespace". HBEP-11,
// Controllers: "The launcher also creates there, empty, the front's routing record, the ConfigMap hpcburst-front-routing,
// when it is absent, at every up and every upgrade". The values below are typed from those passages. What the API server
// then grants an agent is judged in api/v1alpha1/e2e, on envtest with RBAC (front_routing_test.go there).

// TestTheAgentsReadTheRoutingRecordByNameAndNothingElse: the Role and its binding as the HBEP words them, and neither is
// among what InstallAgentAccess applies before hpcburst-system exists.
func TestTheAgentsReadTheRoutingRecordByNameAndNothingElse(t *testing.T) {
	m, err := agentObjects()
	if err != nil {
		t.Fatal(err)
	}
	r, b := m.routingRole, m.routingBinding
	if r.GetKind() != "Role" || r.GetNamespace() != "hpcburst-system" || r.GetName() != "hpcburst-front-routing-read" {
		t.Errorf("the Role is %s %s/%s, want Role hpcburst-system/hpcburst-front-routing-read", r.GetKind(), r.GetNamespace(), r.GetName())
	}
	want := []string{" configmaps get name=hpcburst-front-routing", "coordination.k8s.io leases get name=front"}
	if got := rulesOf(t, r); !slices.Equal(got, want) {
		t.Errorf("the Role grants %q, want %q", got, want)
	}
	if b.GetKind() != "RoleBinding" || b.GetNamespace() != "hpcburst-system" || b.GetName() != "hpcburst-front-routing-read" {
		t.Errorf("the binding is %s %s/%s, want RoleBinding hpcburst-system/hpcburst-front-routing-read", b.GetKind(), b.GetNamespace(), b.GetName())
	}
	subjects, _, _ := unstructured.NestedSlice(b.Object, "subjects")
	if wantS := []any{map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Group", "name": "system:serviceaccounts:hpcburst-agents"}}; !reflect.DeepEqual(subjects, wantS) {
		t.Errorf("the binding's subjects are %v, want only the agents' group", subjects)
	}
	ref, _, _ := unstructured.NestedStringMap(b.Object, "roleRef")
	if ref["kind"] != "Role" || ref["name"] != "hpcburst-front-routing-read" {
		t.Errorf("the binding's roleRef is %v, want the Role hpcburst-front-routing-read", ref)
	}
	for _, o := range m.all() {
		if o.GetNamespace() == "hpcburst-system" {
			t.Errorf("InstallAgentAccess applies %s %s/%s, before up creates hpcburst-system", o.GetKind(), o.GetNamespace(), o.GetName())
		}
	}
}

// TestTheAgentsRoutingReadIsRefusedWhenItsShapeIsWrong: each way of widening the agents' read, or of binding it to
// another than their group, stops at the launcher's check of the agents' manifest.
func TestTheAgentsRoutingReadIsRefusedWhenItsShapeIsWrong(t *testing.T) {
	fresh := func() *agentManifest {
		m, err := agentObjects()
		if err != nil {
			t.Fatal(err)
		}
		c := *m
		c.routingRole, c.routingBinding = m.routingRole.DeepCopy(), m.routingBinding.DeepCopy()
		return &c
	}
	rule := func(m *agentManifest, i int, key string, val any) {
		rules, _, _ := unstructured.NestedSlice(m.routingRole.Object, "rules")
		if val == nil {
			delete(rules[i].(map[string]any), key)
		} else {
			rules[i].(map[string]any)[key] = val
		}
		_ = unstructured.SetNestedSlice(m.routingRole.Object, rules, "rules")
	}
	for _, c := range []struct {
		name string
		edit func(m *agentManifest) []*unstructured.Unstructured
		want string
	}{
		{"a list of the ConfigMap", func(m *agentManifest) []*unstructured.Unstructured {
			rule(m, 0, "verbs", []any{"get", "list"})
			return m.everything()
		}, "one group, one resource, one name and the verb get"},
		{"an update of the ConfigMap", func(m *agentManifest) []*unstructured.Unstructured {
			rule(m, 0, "verbs", []any{"update"})
			return m.everything()
		}, "the verb get"},
		{"another ConfigMap", func(m *agentManifest) []*unstructured.Unstructured {
			rule(m, 0, "resourceNames", []any{"kube-root-ca.crt"})
			return m.everything()
		}, "nothing else"},
		{"every ConfigMap", func(m *agentManifest) []*unstructured.Unstructured {
			rule(m, 0, "resourceNames", nil)
			return m.everything()
		}, "one name"},
		{"every Lease", func(m *agentManifest) []*unstructured.Unstructured {
			rule(m, 1, "resourceNames", nil)
			return m.everything()
		}, "one name"},
		{"another Lease", func(m *agentManifest) []*unstructured.Unstructured {
			rule(m, 1, "resourceNames", []any{"lifecycle"})
			return m.everything()
		}, "nothing else"},
		{"a third rule", func(m *agentManifest) []*unstructured.Unstructured {
			rules, _, _ := unstructured.NestedSlice(m.routingRole.Object, "rules")
			rules = append(rules, map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "resourceNames": []any{"x"}, "verbs": []any{"get"}})
			_ = unstructured.SetNestedSlice(m.routingRole.Object, rules, "rules")
			return m.everything()
		}, "nothing else"},
		{"an aggregationRule", func(m *agentManifest) []*unstructured.Unstructured {
			m.routingRole.Object["aggregationRule"] = map[string]any{}
			return m.everything()
		}, "aggregationRule"},
		{"a ServiceAccount subject", func(m *agentManifest) []*unstructured.Unstructured {
			_ = unstructured.SetNestedSlice(m.routingBinding.Object, []any{map[string]any{"kind": "ServiceAccount", "name": "agent-a", "namespace": "hpcburst-agents"}}, "subjects")
			return m.everything()
		}, "only the group"},
		{"a second subject", func(m *agentManifest) []*unstructured.Unstructured {
			s, _, _ := unstructured.NestedSlice(m.routingBinding.Object, "subjects")
			_ = unstructured.SetNestedSlice(m.routingBinding.Object, append(s, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Group", "name": "system:authenticated"}), "subjects")
			return m.everything()
		}, "only the group"},
		{"a binding to a ClusterRole", func(m *agentManifest) []*unstructured.Unstructured {
			_ = unstructured.SetNestedField(m.routingBinding.Object, "ClusterRole", "roleRef", "kind")
			return m.everything()
		}, "want the Role"},
		{"the Role missing", func(m *agentManifest) []*unstructured.Unstructured {
			return slices.DeleteFunc(m.everything(), func(o *unstructured.Unstructured) bool { return o.GetKind() == "Role" })
		}, "lacks the Role or the RoleBinding"},
		{"the binding missing", func(m *agentManifest) []*unstructured.Unstructured {
			return slices.DeleteFunc(m.everything(), func(o *unstructured.Unstructured) bool { return o.GetKind() == "RoleBinding" })
		}, "lacks the Role or the RoleBinding"},
		{"the Role in another namespace", func(m *agentManifest) []*unstructured.Unstructured {
			m.routingRole.SetNamespace("default")
			return m.everything()
		}, "unexpected Role"},
		{"a second Role", func(m *agentManifest) []*unstructured.Unstructured {
			return append(m.everything(), m.routingRole.DeepCopy())
		}, "unexpected Role"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := agentManifestOf(c.edit(fresh()))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("the check answered %v, want a refusal naming %q", err, c.want)
			}
		})
	}
}

// routingFake is a fake API holding objs, with Roles, RoleBindings and ConfigMaps, recording each write.
func routingFake(objs ...runtime.Object) (*fake.FakeDynamicClient, *[]string) {
	kinds := map[schema.GroupVersionResource]string{roleGVR: "RoleList", roleBindingGVR: "RoleBindingList", configMapGVR: "ConfigMapList"}
	f := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), kinds, objs...)
	var verbs []string
	f.PrependReactor("*", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if v := a.GetVerb(); v == "update" || v == "delete" || v == "create" {
			verbs = append(verbs, v+" "+a.GetResource().Resource)
		}
		return false, nil, nil
	})
	return f, &verbs
}

// applyByReplace stands in for the server-side apply on the fake: create, or replace what is there.
func applyByReplace(f *fake.FakeDynamicClient) func(o *unstructured.Unstructured) error {
	return func(o *unstructured.Unstructured) error {
		gvr := roleGVR
		if o.GetKind() == "RoleBinding" {
			gvr = roleBindingGVR
		}
		res := f.Resource(gvr).Namespace(o.GetNamespace())
		if _, err := res.Create(context.Background(), o.DeepCopy(), metav1.CreateOptions{}); apierrors.IsAlreadyExists(err) {
			cur, gerr := res.Get(context.Background(), o.GetName(), metav1.GetOptions{})
			if gerr != nil {
				return gerr
			}
			next := o.DeepCopy()
			next.SetResourceVersion(cur.GetResourceVersion())
			_, err = res.Update(context.Background(), next, metav1.UpdateOptions{})
			return err
		} else if err != nil {
			return err
		}
		return nil
	}
}

func recordConfigMap(data map[string]any) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "hpcburst-front-routing", "namespace": "hpcburst-system"}}}
	if data != nil {
		o.Object["data"] = data
	}
	return o
}

// TestInstallFrontRoutingCreatesTheEmptyRecordOnlyWhenAbsent: on a host with none, the ConfigMap is created empty in
// hpcburst-system; on a host where the front has written its record, every later up or upgrade keeps it as it is.
func TestInstallFrontRoutingCreatesTheEmptyRecordOnlyWhenAbsent(t *testing.T) {
	m, err := agentObjects()
	if err != nil {
		t.Fatal(err)
	}
	f, verbs := routingFake()
	if err := installFrontRouting(context.Background(), f, m, applyByReplace(f), io.Discard); err != nil {
		t.Fatal(err)
	}
	cm, err := f.Resource(configMapGVR).Namespace("hpcburst-system").Get(context.Background(), "hpcburst-front-routing", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("no ConfigMap after the install: %v", err)
	}
	if _, has := cm.Object["data"]; has {
		t.Errorf("the ConfigMap the launcher creates holds %v, want it empty", cm.Object["data"])
	}
	if !slices.Contains(*verbs, "create configmaps") {
		t.Errorf("writes %v, want a create of the ConfigMap", *verbs)
	}

	written := map[string]any{"record.json": `{"run":"0123456789abcdef0123456789abcdef","written":"2026-12-29T10:00:00Z","instances":[]}`}
	f, verbs = routingFake(recordConfigMap(written))
	for range 2 { // an up, then an upgrade
		if err := installFrontRouting(context.Background(), f, m, applyByReplace(f), io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	cm, err = f.Resource(configMapGVR).Namespace("hpcburst-system").Get(context.Background(), "hpcburst-front-routing", metav1.GetOptions{})
	if err != nil || !reflect.DeepEqual(cm.Object["data"], written) {
		t.Errorf("the front's record after two installs: %v (%v), want it kept as it was", cm.Object["data"], err)
	}
	for _, v := range *verbs {
		if strings.HasSuffix(v, " configmaps") && v != "create configmaps" {
			t.Errorf("the install wrote the existing ConfigMap: %v", *verbs)
		}
	}

	// A failure to create other than "it exists" fails the step.
	f, _ = routingFake()
	f.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is away")
	})
	if err := installFrontRouting(context.Background(), f, m, applyByReplace(f), io.Discard); err == nil || !strings.Contains(err.Error(), "routing record") {
		t.Errorf("a failed create: %v, want the step's error", err)
	}
}

// TestInstallFrontRoutingResetsTheAgentsReadToTheManifest: what was added by hand to the agents' Role or binding does
// not survive an up or an upgrade, and a binding whose roleRef differs is deleted and made again.
func TestInstallFrontRoutingResetsTheAgentsReadToTheManifest(t *testing.T) {
	m, err := agentObjects()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(r, b *unstructured.Unstructured)
		verb string
	}{
		{"an extra rule", func(r, _ *unstructured.Unstructured) {
			rules, _, _ := unstructured.NestedSlice(r.Object, "rules")
			_ = unstructured.SetNestedSlice(r.Object, append(rules, map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"}, "verbs": []any{"list"}}), "rules")
		}, "update roles"},
		{"an aggregationRule", func(r, _ *unstructured.Unstructured) { r.Object["aggregationRule"] = map[string]any{} }, "update roles"},
		{"an extra subject", func(_, b *unstructured.Unstructured) {
			s, _, _ := unstructured.NestedSlice(b.Object, "subjects")
			_ = unstructured.SetNestedSlice(b.Object, append(s, map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": "example-user"}), "subjects")
		}, "update rolebindings"},
		{"another roleRef", func(_, b *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(b.Object, "hpcburst-front", "roleRef", "name")
		}, "delete rolebindings"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, b := m.routingRole.DeepCopy(), m.routingBinding.DeepCopy()
			tc.edit(r, b)
			f, verbs := routingFake(r, b, recordConfigMap(nil))
			if err := installFrontRouting(context.Background(), f, m, applyByReplace(f), io.Discard); err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(*verbs, tc.verb) {
				t.Errorf("the install wrote %v, want it to include %q", *verbs, tc.verb)
			}
			gotR, err := f.Resource(roleGVR).Namespace("hpcburst-system").Get(context.Background(), "hpcburst-front-routing-read", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			gotB, err := f.Resource(roleBindingGVR).Namespace("hpcburst-system").Get(context.Background(), "hpcburst-front-routing-read", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range []string{"rules", "aggregationRule"} {
				if !sameField(gotR, m.routingRole, k) {
					t.Errorf("after the install the Role's %s is %v, want the manifest's", k, gotR.Object[k])
				}
			}
			for _, k := range []string{"subjects", "roleRef"} {
				if !sameField(gotB, m.routingBinding, k) {
					t.Errorf("after the install the binding's %s is %v, want the manifest's", k, gotB.Object[k])
				}
			}
		})
	}
}
