package e2e

// The front's routing record against a real API server with RBAC (beta, proposed; #834; amended 2026-12-29). HBEP-10,
// Identities and roles: the agents' Role hpcburst-front-routing-read grants "get on the ConfigMap hpcburst-front-routing
// and the Lease front, by name and nothing else"; "It is bound once [...] to the group of every agent identity [...], so
// an identity made before it, or by another install, holds it too; the launcher installs both at every up and upgrade
// [...] after it creates the namespace". HBEP-11, Controllers: the launcher creates the ConfigMap "empty [...] when it is
// absent, at every up and every upgrade"; "The front's grant is a rule of its Role in hpcburst-system [...]: get and
// update on that one resourceName, the verbs the front calls, with no create and no other ConfigMap."
//
// Every judgement is the API server's: an agent's own credential asks, or reads; a role is judged alone by binding it,
// for the test only, to a user who holds nothing else, and asking for that user. The objects are installed by the
// launcher's own step (launcher.InstallFrontRouting, which up and upgrade run after they create hpcburst-system) and the
// front's Role is the one of config/rbac/controllers.yaml, as the launcher installs it.

import (
	"bytes"
	"io"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/config/rbac"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

const (
	routingNS      = "hpcburst-system"
	routingRecord  = "hpcburst-front-routing"
	routingRead    = "hpcburst-front-routing-read"
	routingFront   = "front"
	routingAgentNS = "default"
)

// named is one question with a name: may this credential do verb on the named object?
type named struct {
	group, resource, namespace, name, verb string
	may                                    bool
}

func askNamed(cs kubernetes.Interface, q named) (bool, error) {
	res, err := cs.AuthorizationV1().SelfSubjectAccessReviews().Create(bg(), &authorizationv1.SelfSubjectAccessReview{
		Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: q.namespace, Verb: q.verb, Group: q.group, Resource: q.resource, Name: q.name,
		}},
	}, metav1.CreateOptions{})
	if err != nil {
		return false, err
	}
	return res.Status.Allowed, nil
}

// askFor asks, as the admin, whether user (in no group but the API server's own) may do q.
func askFor(cs kubernetes.Interface, user string, q named) (bool, error) {
	res, err := cs.AuthorizationV1().SubjectAccessReviews().Create(bg(), &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{User: user, ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: q.namespace, Verb: q.verb, Group: q.group, Resource: q.resource, Name: q.name,
		}},
	}, metav1.CreateOptions{})
	if err != nil {
		return false, err
	}
	return res.Status.Allowed, nil
}

func judgeNamed(t *testing.T, label string, ask func(named) (bool, error), qs []named) {
	t.Helper()
	for _, q := range qs {
		got, err := ask(q)
		if err != nil {
			t.Errorf("%s: %s %s %s/%s %q: %v", label, q.verb, q.resource, q.namespace, q.name, q.group, err)
			continue
		}
		if got != q.may {
			t.Errorf("%s: %s %s %s/%s (group %q): allowed %v, want %v", label, q.verb, q.resource, q.namespace, q.name, q.group, got, q.may)
		}
	}
}

func ensureRoutingNamespace(t *testing.T) {
	t.Helper()
	err := c.Create(bg(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: routingNS}})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create %s: %v", routingNS, err)
	}
}

// TestAnAgentMadeBeforeTheInstallReadsTheRoutingRecordAfterIt: the agent's identity is made first, with neither the Role
// nor its binding on the host, and it may not read the record; the launcher's step for up and upgrade then installs
// them, and the same identity, not made again, may get the record and the front's Lease by name and does read them, and
// may do nothing else with any ConfigMap.
func TestAnAgentMadeBeforeTheInstallReadsTheRoutingRecordAfterIt(t *testing.T) {
	adminCS, _ := clientsFromConfig(t, cfg)
	ensureRoutingNamespace(t)
	// No binding of the agents' read is on the host before the identity is made: an earlier test may have installed it.
	if err := c.Delete(bg(), &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: routingNS, Name: routingRead}}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	a := newAgents(t, "routing-a")[0]
	requireAgentIdentity(t, a)
	// The agent's own roles visible to the authorizer first, so a denial below is judged for what they hold, not for
	// what the authorizer has not read yet; then the front's Lease denied before the routing Role exists: hpcburst-agent
	// grants no Lease (#834), so the Role installed below is the only grant of it.
	waitForAgentMatrix(t, a.cs, expectedAgentMatrix())
	getFront := named{"coordination.k8s.io", "leases", routingNS, routingFront, "get", true}
	if ok, err := askNamed(a.cs, getFront); err != nil || ok {
		t.Fatalf("before the routing Role, the agent's get of the front's Lease: allowed %v, %v; want denied", ok, err)
	}
	getRecord := named{"", "configmaps", routingNS, routingRecord, "get", true}
	waitUntil(t, a.cs, getRecord, false)

	must(t, launcher.InstallFrontRouting(bg(), cfg, io.Discard), "the launcher's step for the routing record")
	waitUntil(t, a.cs, getRecord, true)
	judgeNamed(t, "an agent made before the install", func(q named) (bool, error) { return askNamed(a.cs, q) }, []named{
		getRecord,
		{"coordination.k8s.io", "leases", routingNS, routingFront, "get", true},
		// The front's Lease is the only one an agent reads: hpcburst-agent grants no Lease (#834).
		{"coordination.k8s.io", "leases", routingNS, "lifecycle", "get", false},
		{"coordination.k8s.io", "leases", routingNS, "", "list", false},
		{"coordination.k8s.io", "leases", routingNS, "", "watch", false},
		{"coordination.k8s.io", "leases", routingNS, routingFront, "update", false},
		{"", "configmaps", routingNS, "kube-root-ca.crt", "get", false},
		{"", "configmaps", routingNS, "", "list", false},
		{"", "configmaps", routingNS, "", "watch", false},
		{"", "configmaps", routingNS, "", "create", false},
		{"", "configmaps", routingNS, routingRecord, "update", false},
		{"", "configmaps", routingNS, routingRecord, "patch", false},
		{"", "configmaps", routingNS, routingRecord, "delete", false},
		{"", "configmaps", routingAgentNS, routingRecord, "get", false},
	})

	// The agent reads them, with its own credential: the record the launcher made, empty, and the Lease.
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: routingNS, Name: routingFront}}
	if err := c.Create(bg(), lease); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	cm, err := a.cs.CoreV1().ConfigMaps(routingNS).Get(bg(), routingRecord, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the agent's read of the record: %v", err)
	}
	if len(cm.Data) != 0 || len(cm.BinaryData) != 0 {
		t.Errorf("the record the launcher made holds %v, want it empty", cm.Data)
	}
	if _, err := a.cs.CoordinationV1().Leases(routingNS).Get(bg(), routingFront, metav1.GetOptions{}); err != nil {
		t.Errorf("the agent's read of the front's Lease: %v", err)
	}
	if _, err := a.cs.CoreV1().ConfigMaps(routingNS).List(bg(), metav1.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("the agent's list of ConfigMaps in %s: %v, want Forbidden", routingNS, err)
	}

	// A record the front wrote survives the next up or upgrade: the step creates the ConfigMap only when it is absent.
	cm.Data = map[string]string{"record.json": `{"run":"x"}`}
	_, err = adminCS.CoreV1().ConfigMaps(routingNS).Update(bg(), cm, metav1.UpdateOptions{})
	must(t, err, "write a record as the front would")
	must(t, launcher.InstallFrontRouting(bg(), cfg, io.Discard), "the step again, as an upgrade runs it")
	after, err := adminCS.CoreV1().ConfigMaps(routingNS).Get(bg(), routingRecord, metav1.GetOptions{})
	if err != nil || after.Data["record.json"] != `{"run":"x"}` {
		t.Errorf("the record after the step ran again: %v (%v), want it kept", after.Data, err)
	}
}

// TestTheRoutingRolesAloneGrantTheirNamesAndNothingElse: each role is bound, for this test only, to a user who holds no
// other role, and the API server's answers for that user are the role's alone: the roles' own grants, judged apart from
// anything else an identity may hold. An agent identity holds no other Lease grant (hpcburst-agent grants none; #834),
// which TestAnAgentMadeBeforeTheInstallReadsTheRoutingRecordAfterIt judges for the agent itself. The front's Role is the
// one config/rbac/controllers.yaml holds.
func TestTheRoutingRolesAloneGrantTheirNamesAndNothingElse(t *testing.T) {
	adminCS, _ := clientsFromConfig(t, cfg)
	ensureRoutingNamespace(t)
	must(t, launcher.InstallFrontRouting(bg(), cfg, io.Discard), "the launcher's step for the routing record")

	front := frontRoleOfTheManifest(t)
	front.Name = "test-only-front-role"
	front.ResourceVersion = ""
	must(t, c.Create(bg(), front), "the front's Role under a test name")
	t.Cleanup(func() { _ = c.Delete(bg(), front) })

	bind := func(user, role string) {
		t.Helper()
		b := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: routingNS, Name: "test-only-" + user},
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: role},
			Subjects: []rbacv1.Subject{{APIGroup: "rbac.authorization.k8s.io", Kind: "User", Name: user}}}
		must(t, c.Create(bg(), b), "bind "+role+" to "+user)
		t.Cleanup(func() { _ = c.Delete(bg(), b) })
	}
	const agentRoleUser, frontRoleUser = "example-routing-reader", "example-front-writer"
	bind(agentRoleUser, routingRead)
	bind(frontRoleUser, front.Name)
	asUser := func(user string) func(named) (bool, error) {
		return func(q named) (bool, error) { return askFor(adminCS, user, q) }
	}
	eventually(t, 60*time.Second, "the authorizer to see the test bindings", func() (bool, error) {
		a, err := askFor(adminCS, agentRoleUser, named{"", "configmaps", routingNS, routingRecord, "get", true})
		if err != nil || !a {
			return false, err
		}
		return askFor(adminCS, frontRoleUser, named{"", "configmaps", routingNS, routingRecord, "update", true})
	})

	judgeNamed(t, "the agents' Role alone", asUser(agentRoleUser), []named{
		{"", "configmaps", routingNS, routingRecord, "get", true},
		{"coordination.k8s.io", "leases", routingNS, routingFront, "get", true},
		{"coordination.k8s.io", "leases", routingNS, "lifecycle", "get", false},
		{"coordination.k8s.io", "leases", routingNS, "", "list", false},
		{"coordination.k8s.io", "leases", routingNS, routingFront, "update", false},
		{"", "configmaps", routingNS, "kube-root-ca.crt", "get", false},
		{"", "configmaps", routingNS, "", "list", false},
		{"", "configmaps", routingNS, routingRecord, "update", false},
		{"", "configmaps", routingAgentNS, routingRecord, "get", false},
	})
	judgeNamed(t, "the front's Role alone", asUser(frontRoleUser), []named{
		{"", "configmaps", routingNS, routingRecord, "get", true},
		{"", "configmaps", routingNS, routingRecord, "update", true},
		{"", "configmaps", routingNS, "", "create", false},
		{"", "configmaps", routingNS, routingRecord, "create", false},
		{"", "configmaps", routingNS, routingRecord, "patch", false},
		{"", "configmaps", routingNS, routingRecord, "delete", false},
		{"", "configmaps", routingNS, "", "list", false},
		{"", "configmaps", routingNS, "", "watch", false},
		{"", "configmaps", routingNS, "kube-root-ca.crt", "get", false},
		{"", "configmaps", routingNS, "kube-root-ca.crt", "update", false},
		{"", "configmaps", routingAgentNS, routingRecord, "get", false},
		{"", "configmaps", routingAgentNS, routingRecord, "update", false},
		{"coordination.k8s.io", "leases", routingNS, routingFront, "update", true}, // its heartbeat, beside the record
	})
}

// frontRoleOfTheManifest is the Role hpcburst-front of config/rbac/controllers.yaml, as the launcher installs it.
func frontRoleOfTheManifest(t *testing.T) *rbacv1.Role {
	t.Helper()
	for _, doc := range bytes.Split(rbac.Controllers, []byte("\n---")) {
		var r rbacv1.Role
		if err := yaml.Unmarshal(doc, &r); err != nil {
			t.Fatal(err)
		}
		if r.Kind == "Role" && r.Name == "hpcburst-front" && r.Namespace == routingNS {
			return &r
		}
	}
	t.Fatal("config/rbac/controllers.yaml holds no Role hpcburst-front in hpcburst-system")
	return nil
}

// waitUntil polls a named question until the API server's answer is may.
func waitUntil(t *testing.T, cs kubernetes.Interface, q named, may bool) {
	t.Helper()
	eventually(t, 60*time.Second, "the authorizer's answer to the named question", func() (bool, error) {
		got, err := askNamed(cs, q)
		return err == nil && got == may, err
	})
}
