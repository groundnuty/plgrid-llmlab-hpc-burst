package modelcheck

// The attach-mode world's own tests (attach.go), those that need its inside: the settings it refuses before it is made, the kubeconfig it reads without running
// anything, the Reader it holds and the rule of attribution. The runs of the whole flow over a fake API and a front are internal/alpha's
// (sanomodel_attach_dry_test.go) and the command's (internal/agentcli), through the exported seam. Every expected value is typed here by hand.

import (
	"net/http"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// attachDryDeployID is a full deployment ID (64 hex), typed by hand.
const attachDryDeployID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// emptyReader is a Reader over an empty fake API, the seam the world is made over where a test reads nothing.
func emptyReader(t *testing.T) client.Reader {
	t.Helper()
	s := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(s).Build()
}

// The settings are checked before the world is made, and each refusal names the part and never the value.
func TestTheAttachWorldRefusesWhatItCannotNameBeforeItIsMade(t *testing.T) {
	rd := emptyReader(t)
	good := AttachConfig{Front: "https://front.example:8443", Key: "example-key-9f3", Deployment: "ns/name"}
	with := func(f func(c *AttachConfig)) AttachConfig { c := good; f(&c); return c }
	for _, c := range []struct {
		name string
		cfg  AttachConfig
		want string
	}{
		{"a deployment with no slash", with(func(c *AttachConfig) { c.Deployment = "examplename" }), "the deployment is not <namespace>/<name> in DNS-1123 form"},
		{"a deployment with an upper case name", with(func(c *AttachConfig) { c.Deployment = "ns/Name" }), "the deployment is not <namespace>/<name> in DNS-1123 form"},
		{"a deployment with three parts", with(func(c *AttachConfig) { c.Deployment = "a/b/c" }), "the deployment is not <namespace>/<name> in DNS-1123 form"},
		{"a front with no scheme", with(func(c *AttachConfig) { c.Front = "front.example:8443" }), "the front's URL is neither http nor https"},
		{"a front that is ftp", with(func(c *AttachConfig) { c.Front = "ftp://front.example:21" }), "the front's URL is neither http nor https"},
		{"a front with credentials", with(func(c *AttachConfig) { c.Front = "https://user:pw@front.example:8443" }), "the front's URL holds credentials"},
		{"a front with a path", with(func(c *AttachConfig) { c.Front = "https://front.example:8443/v1" }), "the front's URL holds more than a scheme, a host and a port"},
		{"a front with a query", with(func(c *AttachConfig) { c.Front = "https://front.example:8443/?a=b" }), "the front's URL holds more than a scheme, a host and a port"},
		{"a front with a port out of range", with(func(c *AttachConfig) { c.Front = "https://front.example:70000" }), "the front's URL has a port that is not 1 to 65535"},
		{"a front with no host", with(func(c *AttachConfig) { c.Front = "https://:8443" }), "the front's URL has no host"},
		{"an empty key", with(func(c *AttachConfig) { c.Key = "" }), "the front's client key is empty or holds a character a header cannot"},
		{"a key with a newline", with(func(c *AttachConfig) { c.Key = "k\nX-Other: 1" }), "the front's client key is empty or holds a character a header cannot"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewAttachFromReader(c.cfg, rd)
			if err == nil || err.Error() != c.want {
				t.Errorf("the error is %v, want %q", err, c.want)
			}
			for _, v := range []string{c.cfg.Front, c.cfg.Key, c.cfg.Deployment} {
				if v != "" && err != nil && strings.Contains(err.Error(), v) {
					t.Errorf("the refusal carries the value %q", v)
				}
			}
		})
	}
	if _, err := NewAttachFromReader(good, rd); err != nil {
		t.Errorf("a good config is refused: %v", err)
	}
	for _, f := range []string{"https://front.example:8443", "http://127.0.0.1:8080", "https://front.example", "http://[::1]:9000/"} {
		if _, err := attachFrontOf(f); err != nil {
			t.Errorf("the front %q is refused: %v", f, err)
		}
	}
}

// The kubeconfig: a static credential builds a Reader, with no contact; one that runs a program for its credentials is refused (the run starts no process);
// and a text that is no kubeconfig is refused in fixed words.
// attachDryKubeconfig is a kubeconfig with a static credential.
const attachDryKubeconfig = `apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://127.0.0.1:1"}}]
users: [{name: u, user: {token: "example-token"}}]
contexts: [{name: x, context: {cluster: c, user: u}}]
current-context: x
`

func TestTheAttachKubeconfigIsReadWithoutRunningAnything(t *testing.T) {
	rd, err := attachReader([]byte(attachDryKubeconfig), t.Logf)
	if err != nil || rd == nil {
		t.Fatalf("a static kubeconfig: %v", err)
	}
	execCfg := strings.Replace(attachDryKubeconfig, `user: {token: "example-token"}`, `user: {exec: {apiVersion: client.authentication.k8s.io/v1, command: example-credential-helper, interactiveMode: Never}}`, 1)
	if _, err := attachReader([]byte(execCfg), t.Logf); err == nil || err.Error() != "the kubeconfig runs a program for its credentials, which an attach-mode run refuses" {
		t.Errorf("an exec kubeconfig: %v", err)
	}
	if _, err := attachReader([]byte("this is no kubeconfig: ["), t.Logf); err == nil || err.Error() != "the kubeconfig could not be read as a kubeconfig" {
		t.Errorf("garbage: %v", err)
	}
	// The world made from it holds the Reader and the HTTP client and no more.
	w, err := NewAttach(AttachConfig{Front: "https://front.example:8443", Key: "k", Kubeconfig: []byte(attachDryKubeconfig), Deployment: "ns/name"})
	if err != nil || w == nil {
		t.Fatalf("NewModelAttach: %v", err)
	}
}

// The world's Reader is a readOnlyAPI, however it was made: not the client it was built from, and no value of a wider type, by assertion or otherwise. The
// Reader attachReader returns from a kubeconfig is one too.
func TestTheWorldsReaderCannotBeTurnedIntoAClient(t *testing.T) {
	ic := emptyReader(t)
	w, err := NewAttachFromReader(AttachConfig{Front: "https://front.example:8443", Key: "k", Deployment: "ns/name"}, ic)
	if err != nil {
		t.Fatal(err)
	}
	var held any = w.(*attachWorld).reader
	if _, ok := held.(readOnlyAPI); !ok {
		t.Errorf("the world's Reader is a %T, want a readOnlyAPI", held)
	}
	if _, ok := held.(client.Client); ok {
		t.Errorf("the world's Reader can be asserted to a client.Client")
	}
	if _, ok := held.(client.Writer); ok {
		t.Errorf("the world's Reader can be asserted to a client.Writer")
	}
	if _, ok := held.(client.StatusClient); ok {
		t.Errorf("the world's Reader can be asserted to a client.StatusClient")
	}
	rd, err := attachReader([]byte(attachDryKubeconfig), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	var built any = rd
	if _, ok := built.(readOnlyAPI); !ok {
		t.Errorf("attachReader returns a %T, want a readOnlyAPI", built)
	}
	if _, ok := built.(client.Client); ok {
		t.Errorf("attachReader's Reader can be asserted to a client.Client")
	}
	// What a test gives the world is a client (the fake is one), and the world wraps it: the control that the wrapper is what hides it.
	if _, ok := ic.(client.Client); !ok {
		t.Errorf("the fake behind the world is no client, so the check above shows nothing")
	}
}

// AttributedToAttached, case by case: a reply is the attached deployment's only if the Instance emitted it and it names that Provider, that deployment ID, and
// that Instance by name and UID. Every other combination is refused.
func TestAttributedToAttachedNamesTheDeploymentTheProviderAndTheInstance(t *testing.T) {
	good := func() http.Header {
		h := http.Header{}
		for k, v := range map[string]string{"Hpcburst-Request-Id": "req-1", "Hpcburst-Emitter": "instance", "Hpcburst-Provider": "example-provider", "Hpcburst-Deployment-Id": "0123456789ab",
			"Hpcburst-Instance": "example-ns/example-instance", "Hpcburst-Instance-Uid": "uid-1"} {
			h.Set(k, v)
		}
		return h
	}
	rule := func(h http.Header) bool {
		return AttributedToAttached(h, "example-provider", "0123456789ab", "example-ns/example-instance", "uid-1")
	}
	if !rule(good()) {
		t.Fatal("the reply that names everything is refused")
	}
	for name, edit := range map[string]func(h http.Header){
		"no request ID":             func(h http.Header) { h.Del("Hpcburst-Request-Id") },
		"the front's":               func(h http.Header) { h.Set("Hpcburst-Emitter", "front") },
		"a Provider's":              func(h http.Header) { h.Set("Hpcburst-Emitter", "provider") },
		"no emitter":                func(h http.Header) { h.Del("Hpcburst-Emitter") },
		"another Provider":          func(h http.Header) { h.Set("Hpcburst-Provider", "other-provider") },
		"no Provider":               func(h http.Header) { h.Del("Hpcburst-Provider") },
		"another deployment":        func(h http.Header) { h.Set("Hpcburst-Deployment-Id", "ffffffffffff") },
		"no deployment ID":          func(h http.Header) { h.Del("Hpcburst-Deployment-Id") },
		"a deployment ID in full":   func(h http.Header) { h.Set("Hpcburst-Deployment-Id", attachDryDeployID) },
		"another Instance by name":  func(h http.Header) { h.Set("Hpcburst-Instance", "example-ns/another") },
		"another Instance by UID":   func(h http.Header) { h.Set("Hpcburst-Instance-Uid", "uid-2") },
		"no Instance UID":           func(h http.Header) { h.Del("Hpcburst-Instance-Uid") },
		"the UID of an empty value": func(h http.Header) { h.Set("Hpcburst-Instance-Uid", "") },
	} {
		h := good()
		edit(h)
		if rule(h) {
			t.Errorf("a reply with %s is attributed", name)
		}
	}
	// What the rule is given of the Instance is held too: nothing named is no reply of anything.
	if AttributedToAttached(good(), "", "0123456789ab", "example-ns/example-instance", "uid-1") || AttributedToAttached(good(), "example-provider", "short", "example-ns/example-instance", "uid-1") ||
		AttributedToAttached(good(), "example-provider", "0123456789ab", "", "uid-1") || AttributedToAttached(good(), "example-provider", "0123456789ab", "example-ns/example-instance", "") {
		t.Errorf("a reply is attributed to a Provider, an ID, an Instance or a UID that is empty or malformed")
	}
}

// The command validates the front and the name before it reads anything: the same rules as the world's, by their own names.
func TestCheckFrontAndCheckNameAreTheWorldsRules(t *testing.T) {
	for f, want := range map[string]string{
		"https://front.example:8443":         "",
		"http://127.0.0.1:8080":              "",
		"front.example:8443":                 "the front's URL is neither http nor https",
		"ftp://front.example:21":             "the front's URL is neither http nor https",
		"https://user:pw@front.example:8443": "the front's URL holds credentials",
		"https://front.example:8443/v1":      "the front's URL holds more than a scheme, a host and a port",
		"https://front.example:70000":        "the front's URL has a port that is not 1 to 65535",
		"https://:8443":                      "the front's URL has no host",
	} {
		err := CheckFront(f)
		if (want == "") != (err == nil) || (err != nil && err.Error() != want) {
			t.Errorf("CheckFront(%q) is %v, want %q", f, err, want)
		}
		if err != nil && strings.Contains(err.Error(), "user:pw") {
			t.Errorf("the refusal carries the value")
		}
	}
	for n, ok := range map[string]bool{"example-deployment": true, "a": true, "a.b-c": true, "Example": false, "a/b": false, "": false, "-a": false, "a-": false} {
		if err := CheckName(n); (err == nil) != ok {
			t.Errorf("CheckName(%q) is %v, want ok %t", n, err, ok)
		}
	}
}
