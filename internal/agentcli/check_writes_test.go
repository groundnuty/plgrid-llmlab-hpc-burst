package agentcli

// The command's reach, read from the wire: hpcburst check with its REAL credential path (loadCaller, which makes the SelfSubjectReview) and the real REST client, against a
// stand-in API server that serves the kinds it may read from the rig's fake API and writes down every request. The test is the guard's runtime half
// (check_guard_test.go parses the code; this watches the calls): the API sees no write but the SelfSubjectReview, and only reads of the three kinds the agent role grants; the
// front sees POSTs to /v1/chat/completions alone; and the Hub is asked only for the template files.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

// miniAPI is a stand-in API server for the check's reads: discovery, the SelfSubjectReview, and the ModelDeployment, the Instances and the ControllerRevisions of the base.
type miniAPI struct {
	*httptest.Server
	base   client.Client
	scheme *runtime.Scheme
	mu     sync.Mutex
	reqs   []string
}

func (a *miniAPI) seen() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.reqs)
}

func newMiniAPI(t *testing.T, base client.Client, scheme *runtime.Scheme) *miniAPI {
	t.Helper()
	a := &miniAPI{base: base, scheme: scheme}
	a.Server = httptest.NewServer(http.HandlerFunc(a.serve))
	t.Cleanup(a.Close)
	return a
}

func (a *miniAPI) serve(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.reqs = append(a.reqs, r.Method+" "+r.URL.Path)
	a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	resources := func(gv string, rs ...[3]string) {
		var list []map[string]any
		for _, x := range rs {
			list = append(list, map[string]any{"name": x[0], "kind": x[1], "namespaced": true, "singularName": "", "verbs": strings.Split(x[2], ",")})
		}
		write(map[string]any{"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": gv, "resources": list})
	}
	group := func(name, version string) map[string]any {
		gv := map[string]any{"groupVersion": name + "/" + version, "version": version}
		return map[string]any{"name": name, "versions": []any{gv}, "preferredVersion": gv}
	}
	const hb = "/apis/hpcburst.groundnuty.github.io/v1alpha1"
	switch p := r.URL.Path; {
	case r.Method == http.MethodPost && p == "/apis/authentication.k8s.io/v1/selfsubjectreviews":
		write(map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview",
			"status": map[string]any{"userInfo": map[string]any{"username": userA, "groups": groupsOfAgent}}})
	case r.Method != http.MethodGet:
		http.Error(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"MethodNotAllowed","code":405}`, http.StatusMethodNotAllowed)
	case p == "/api":
		write(map[string]any{"kind": "APIVersions", "versions": []string{"v1"}})
	case p == "/api/v1":
		resources("v1")
	case p == "/apis":
		write(map[string]any{"kind": "APIGroupList", "apiVersion": "v1", "groups": []any{group("hpcburst.groundnuty.github.io", "v1alpha1"), group("apps", "v1")}})
	case p == hb:
		resources("hpcburst.groundnuty.github.io/v1alpha1", [3]string{"modeldeployments", "ModelDeployment", "get,list"}, [3]string{"instances", "Instance", "get,list"})
	case p == "/apis/apps/v1":
		resources("apps/v1", [3]string{"controllerrevisions", "ControllerRevision", "get,list"})
	case strings.HasPrefix(p, hb+"/namespaces/"+modelchecktest.Namespace+"/modeldeployments/"):
		a.object(w, &v1alpha1.ModelDeployment{}, strings.TrimPrefix(p, hb+"/namespaces/"+modelchecktest.Namespace+"/modeldeployments/"))
	case p == hb+"/namespaces/"+modelchecktest.Namespace+"/instances":
		a.list(w, &v1alpha1.InstanceList{})
	case strings.HasPrefix(p, hb+"/namespaces/"+modelchecktest.Namespace+"/instances/"):
		a.object(w, &v1alpha1.Instance{}, strings.TrimPrefix(p, hb+"/namespaces/"+modelchecktest.Namespace+"/instances/"))
	case strings.HasPrefix(p, "/apis/apps/v1/namespaces/"+modelchecktest.Namespace+"/controllerrevisions/"):
		a.object(w, &appsv1.ControllerRevision{}, strings.TrimPrefix(p, "/apis/apps/v1/namespaces/"+modelchecktest.Namespace+"/controllerrevisions/"))
	default:
		http.Error(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`, http.StatusNotFound)
	}
}

func (a *miniAPI) object(w http.ResponseWriter, obj client.Object, name string) {
	if err := a.base.Get(context.Background(), client.ObjectKey{Namespace: modelchecktest.Namespace, Name: name}, obj); err != nil {
		http.Error(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`, http.StatusNotFound)
		return
	}
	gvk, _ := apiutil.GVKForObject(obj, a.scheme)
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	_ = json.NewEncoder(w).Encode(obj)
}

func (a *miniAPI) list(w http.ResponseWriter, l client.ObjectList) {
	if err := a.base.List(context.Background(), l, client.InNamespace(modelchecktest.Namespace)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	gvk, _ := apiutil.GVKForObject(l, a.scheme)
	l.GetObjectKind().SetGroupVersionKind(gvk)
	_ = json.NewEncoder(w).Encode(l)
}

func TestCheckTheCommandMakesNoAPIWriteButTheSelfSubjectReviewAndSendsOnlyChats(t *testing.T) {
	// The Instance started with an earlier template and the spec has none now, so the Hub is read too: every outside call the command makes is on the wire.
	md := modelchecktest.Deployment()
	md.Spec.Source.Served.ChatTemplate = nil
	rig := modelchecktest.NewRig(t, modelchecktest.Opts{Variant: &modelchecktest.Stale, Deployment: md})
	api := newMiniAPI(t, rig.Base, modelchecktest.Scheme(t))
	hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision,
		map[string]string{"config.json": "{}", "model.safetensors": "weights", "tokenizer.json": "{}", "chat_template.jinja": modelchecktest.StaleTemplate})
	dir := t.TempDir()
	kubeconfig := kubeconfigFor(t, dir, "kubeconfig", api.URL, modelchecktest.Namespace)
	key := filepath.Join(dir, "front.key")
	if err := os.WriteFile(key, []byte(modelchecktest.Key), 0o600); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(dir, "hub.token")
	if err := os.WriteFile(tokenFile, []byte("example-hub-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := Env{}
	rt := &cli{env: env, hubBase: hub.URL}
	rt.connectNoProgram = func(ctx context.Context, kubeconfig string, stderr io.Writer) (*caller, error) {
		return loadCallerWith(ctx, kubeconfig, env, stderr, callerOptions{noProgram: true})
	}
	var out, errs strings.Builder
	code := rt.run(context.Background(), []string{"check", modelchecktest.DeploymentName, "--kubeconfig", kubeconfig, "--front", rig.FrontURL, "--key-file", key, "--hub-token-file", tokenFile, "--json"},
		strings.NewReader(""), &out, &errs)
	if code != exitOK {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, out.String(), errs.String())
	}
	for _, s := range []string{out.String(), errs.String()} {
		if strings.Contains(s, modelchecktest.Key) || strings.Contains(s, "example-hub-token") {
			t.Errorf("a key or token is in the output")
		}
	}
	// The API: the one SelfSubjectReview is the only write, and the rest are GETs of discovery and of the three kinds.
	var writes, reads []string
	for _, r := range api.seen() {
		if strings.HasPrefix(r, "GET ") {
			reads = append(reads, r)
		} else {
			writes = append(writes, r)
		}
	}
	if !slices.Equal(writes, []string{"POST /apis/authentication.k8s.io/v1/selfsubjectreviews"}) {
		t.Errorf("the API saw the non-GET requests %q, want the SelfSubjectReview alone", writes)
	}
	const hb = "GET /apis/hpcburst.groundnuty.github.io/v1alpha1/namespaces/example-ns/"
	var resource []string
	for _, r := range reads {
		if strings.Contains(r, "/namespaces/") {
			resource = append(resource, r)
		}
	}
	slices.Sort(resource)
	wantResources := []string{
		hb + "instances",
		hb + "instances/example-deployment-aaaaa", hb + "instances/example-deployment-aaaaa", hb + "instances/example-deployment-aaaaa",
		hb + "modeldeployments/example-deployment",
		"GET /apis/apps/v1/namespaces/example-ns/controllerrevisions/id-" + modelchecktest.StaleID[:12],
		"GET /apis/apps/v1/namespaces/example-ns/controllerrevisions/" + modelchecktest.RecordName,
	}
	slices.Sort(wantResources)
	if !slices.Equal(resource, wantResources) {
		t.Errorf("the API reads of the kinds were\n  %q\nwant exactly\n  %q", resource, wantResources)
	}
	// The front: POSTs to /v1/chat/completions, with the key, and nothing else.
	for _, q := range rig.Front.Requests() {
		if q.Method != http.MethodPost || q.Path != "/v1/chat/completions" || q.Auth != "Bearer "+modelchecktest.Key {
			t.Errorf("the front took %s %s", q.Method, q.Path)
		}
	}
	if n := len(rig.Front.Requests()); n != 3 {
		t.Errorf("the front took %d requests, want the text, the tool call and the stream", n)
	}
	// The Hub: the tree listings and the download of the template file, and no other file.
	tree, downloads := hub.Requests()
	if len(tree) == 0 || !slices.Equal(downloads, []string{"chat_template.jinja"}) {
		t.Errorf("the Hub saw %d listings and the downloads %v, want the template file alone", len(tree), downloads)
	}
	for _, q := range tree {
		if !strings.HasPrefix(q, "/api/models/"+modelchecktest.Repository+"/tree/"+modelchecktest.Revision) {
			t.Errorf("a Hub listing: %s", q)
		}
	}
}
