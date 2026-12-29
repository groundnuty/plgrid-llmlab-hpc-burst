package modelcheck

// The Hub read of the recompute (hub.go) against the controller's own: for the same fake Hub, the chat template's hash by HubTemplates (each of the three template files
// by Client.Content, so that the other files of the checkpoint are never downloaded) is the hash the controller gets (internal/lifecycle's HubSource, which lists the
// checkpoint with Client.Files, which downloads and hashes every non-LFS file, then reads the template files from those entries, then
// deploymentid.ResolveChatTemplate). The empty template's hash is typed by hand (sha256 of zero bytes).

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/lifecycle"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
)

// The hashes of the texts these tests serve, as sha256sum prints them. The empty template's is the well-known one of zero bytes.
const hashOfEmpty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func checkpoint() v1alpha1.CheckpointSpec {
	return v1alpha1.CheckpointSpec{Repository: modelchecktest.Repository, Revision: modelchecktest.Revision}
}

// controllersHash is the chat template's hash by the controller's own path: Files, then TemplateSources, then ResolveChatTemplate, as identity.go's templateSHA does it.
func controllersHash(t *testing.T, base string) (string, error) {
	t.Helper()
	ctx := context.Background()
	hs := &lifecycle.HubSource{BaseURL: base}
	files, err := hs.Files(ctx, checkpoint())
	if err != nil {
		return "", err
	}
	ts, err := hs.TemplateSources(ctx, checkpoint(), files)
	if err != nil {
		return "", err
	}
	ts.Spec = nil
	text, err := deploymentid.ResolveChatTemplate(ts)
	if err != nil {
		return "", err
	}
	return deploymentid.ChatTemplateSHA256(text)
}

func TestTheHubReadGivesTheHashTheControllerGets(t *testing.T) {
	const (
		jinja = "{{ jinja }}"
		jsonT = "{{ json }}"
		tokT  = "{{ tokenizer }}"
	)
	files := func(extra map[string]string) map[string]string {
		m := map[string]string{"config.json": `{"model_type":"x"}`, "model.safetensors": "weights"}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}
	cases := []struct {
		name  string
		extra map[string]string
		// downloads are the template files the Hub must have been asked for by HubTemplates, and nothing else.
		downloads []string
		wantEmpty bool
	}{
		{"chat_template.jinja only", map[string]string{"chat_template.jinja": jinja}, []string{"chat_template.jinja"}, false},
		{"chat_template.json only", map[string]string{"chat_template.json": `{"chat_template":"` + jsonT + `"}`}, []string{"chat_template.json"}, false},
		{"tokenizer_config.json only", map[string]string{"tokenizer_config.json": `{"chat_template":"` + tokT + `"}`}, []string{"tokenizer_config.json"}, false},
		{"no template at all", nil, nil, true},
		{"an empty chat_template.jinja, which disables the fallbacks", map[string]string{"chat_template.jinja": "", "tokenizer_config.json": `{"chat_template":"` + tokT + `"}`},
			[]string{"chat_template.jinja", "tokenizer_config.json"}, true},
		{"chat_template.jinja and tokenizer_config.json: the jinja wins", map[string]string{"chat_template.jinja": jinja, "tokenizer_config.json": `{"chat_template":"` + tokT + `"}`},
			[]string{"chat_template.jinja", "tokenizer_config.json"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, files(c.extra))
			want, err := controllersHash(t, hub.URL)
			if err != nil {
				t.Fatalf("the controller's path: %v", err)
			}
			_, controllerDownloads := hub.Requests()
			got, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, HubTemplates{BaseURL: hub.URL})
			if err != nil {
				t.Fatalf("the check's path: %v", err)
			}
			if got != want {
				t.Errorf("the check's template hash is %s, the controller's %s", got, want)
			}
			if c.wantEmpty != (want == hashOfEmpty) {
				t.Errorf("the controller's hash is %s: the empty template's is %s, and this case expects it: %t", want, hashOfEmpty, c.wantEmpty)
			}
			// The Hub is asked only for the template files: the controller's path downloaded every file of the checkpoint to hash it, and this one none of the others.
			tree, all := hub.Requests()
			mine := all[len(controllerDownloads):]
			slices.Sort(mine)
			if !slices.Equal(mine, c.downloads) {
				t.Errorf("the check downloaded %v, want exactly the template files %v", mine, c.downloads)
			}
			if len(controllerDownloads) < 2 || !slices.Contains(controllerDownloads, "config.json") {
				t.Errorf("the controller's path downloaded %v: the control that it reads every non-LFS file shows nothing", controllerDownloads)
			}
			if len(tree) == 0 {
				t.Errorf("no tree listing was read")
			}
		})
	}
	// The hashes of the distinct templates differ, so the equalities above are not equalities of one hash: jinja, json and tokenizer templates, each alone.
	seen := map[string]string{}
	for _, c := range cases[:3] {
		hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, files(c.extra))
		h, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, HubTemplates{BaseURL: hub.URL})
		if err != nil {
			t.Fatal(err)
		}
		if prev, dup := seen[h]; dup {
			t.Errorf("the templates of %q and %q hash alike: %s", prev, c.name, h)
		}
		seen[h] = c.name
	}
}

// A template file that is in the tree and cannot be read is an error and never an absent file: the comparison is then unknown, and the file is not read as if it were
// not there (which would hash another template, or none).
func TestATemplateFileInTheTreeThatCannotBeReadIsAnErrorNotAnAbsentFile(t *testing.T) {
	hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"chat_template.jinja": "{{ jinja }}", "tokenizer_config.json": `{"chat_template":"{{ tok }}"}`})
	hub.Fail["chat_template.jinja"] = 500
	_, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, HubTemplates{BaseURL: hub.URL})
	if err == nil || !errors.Is(err, ErrTemplate) {
		t.Fatalf("a listed template that the Hub fails to serve: err %v, want ErrTemplate (never the tokenizer's template as a fallback)", err)
	}
	// A file that is not valid UTF-8 is refused, as the controller refuses it.
	bad := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"chat_template.jinja": "{{ \xff }}"})
	if _, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, HubTemplates{BaseURL: bad.URL}); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Errorf("a chat_template.jinja that is not UTF-8: err %v", err)
	}
	if _, err := controllersHash(t, bad.URL); err == nil {
		t.Errorf("the controller's path accepts it, so the case shows nothing")
	}
	// The spec's own template needs no Hub at all.
	own := "{{ own }}"
	if _, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint(), ChatTemplate: &own}, nil); err != nil {
		t.Errorf("a spec with a template of its own reads no Hub: %v", err)
	}
	// With no reader and no template of the spec's own, the hash is unknown, never a guess.
	if _, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, nil); err == nil || !errors.Is(err, ErrTemplate) {
		t.Errorf("no reader and no template: err %v, want ErrTemplate", err)
	}
}

// A template that cannot be read is an error in every way it can fail to be read, and never the empty template (whose hash a missing file would give): a listed file the
// Hub answers 404 for, and a tree the Hub does not have (an unknown revision), each end in ErrTemplate and not in e3b0c442....
func TestATemplateThatIsNotThereToReadIsAnErrorAndNeverTheEmptyTemplate(t *testing.T) {
	// A file the listing names and the download refuses with a 404.
	hub := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"chat_template.jinja": "{{ x }}"})
	hub.Fail["chat_template.jinja"] = http.StatusNotFound
	got, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, HubTemplates{BaseURL: hub.URL})
	if err == nil || !errors.Is(err, ErrTemplate) || got == hashOfEmpty {
		t.Errorf("a listed file that answers 404: %q, %v", got, err)
	}
	// A revision the Hub does not have: the tree is a 404.
	other := checkpoint()
	other.Revision = strings.Repeat("a", 40)
	hub = modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"chat_template.jinja": "{{ x }}"})
	got, err = templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: other}, HubTemplates{BaseURL: hub.URL})
	if err == nil || !errors.Is(err, ErrTemplate) || got == hashOfEmpty {
		t.Errorf("a revision the Hub does not have: %q, %v", got, err)
	}
	// The control: the controller's own path (Files, then TemplateSources) refuses the same two Hubs, so what the check calls an error is what the controller calls an
	// error, and not a case the controller would read some other way. The healthy Hub is the control of the control: the controller's path reads it.
	if _, err := controllersHash(t, hub.URL); err != nil {
		t.Fatalf("the controller's path refuses the healthy Hub, so a refusal below shows nothing: %v", err)
	}
	notServed := modelchecktest.NewHub(t, modelchecktest.Repository, modelchecktest.Revision, map[string]string{"chat_template.jinja": "{{ x }}"})
	notServed.Fail["chat_template.jinja"] = http.StatusNotFound
	if got, err := controllersHash(t, notServed.URL); err == nil {
		t.Errorf("the controller's path reads a listed file that answers 404 as the template %s, so it does not refuse what the check refuses", got)
	}
	otherRev := modelchecktest.NewHub(t, modelchecktest.Repository, strings.Repeat("a", 40), map[string]string{"chat_template.jinja": "{{ x }}"})
	if got, err := controllersHash(t, otherRev.URL); err == nil {
		t.Errorf("the controller's path reads a revision the Hub does not have as the template %s, so it does not refuse what the check refuses", got)
	}
}

// The whole read of the template files is bounded: a Hub that never answers ends the read at its cap, as an error (so the comparison is unknown), and does not hold the
// run for hubfiles' five minutes a request. And the command's run reads the Hub ONCE, whatever the number of ready Instances whose IDs it recomputes, so the cap is
// HubReadCap once in its worst case: with three Instances on a Hub that never answers, the Hub takes one request (a read gives up at its first listing), and every
// Instance's recompute is unknown with that read's error.
func TestTheHubReadIsBoundedByItsCap(t *testing.T) {
	release := make(chan struct{})
	var mu sync.Mutex
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked++
		mu.Unlock()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	old := hubReadCap
	hubReadCap = 300 * time.Millisecond
	t.Cleanup(func() { hubReadCap = old })
	start := time.Now()
	_, err := templateSHA(context.Background(), &v1alpha1.ServingSpec{Checkpoint: checkpoint()}, HubTemplates{BaseURL: srv.URL})
	if err == nil || !errors.Is(err, ErrTemplate) {
		t.Fatalf("a Hub that never answers: err %v, want ErrTemplate", err)
	}
	if d := time.Since(start); d > 30*time.Second {
		t.Errorf("the read took %s, far past its cap", d)
	}
	// The command's run of three ready Instances: one read.
	mu.Lock()
	asked = 0
	mu.Unlock()
	md := modelchecktest.Deployment()
	md.Spec.Source.Served.ChatTemplate = nil
	var ins []*v1alpha1.Instance
	for _, n := range []string{"example-deployment-aaaaa", "example-deployment-bbbbb", "example-deployment-ccccc"} {
		ins = append(ins, modelchecktest.Stale.Instance(n, types.UID("00000000-0000-4000-8000-0000000000"+n[len(n)-2:]), v1alpha1.InstanceReady))
	}
	rig := modelchecktest.NewRig(t, modelchecktest.Opts{Variant: &modelchecktest.Stale, Deployment: md, Instances: ins})
	w, err := NewAttachFromReader(AttachConfig{Front: rig.FrontURL, Key: modelchecktest.Key, Deployment: modelchecktest.Namespace + "/" + modelchecktest.DeploymentName,
		Templates: HubTemplates{BaseURL: srv.URL}, Logf: t.Logf, Spread: true}, rig.Reader)
	if err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	_, err = w.Start(context.Background())
	var u *Undecided
	if !errors.As(err, &u) || len(u.Reasons) != 3 {
		t.Fatalf("three Instances on a Hub that never answers: %v, want an *Undecided naming each", err)
	}
	for _, r := range u.Reasons {
		if !strings.Contains(r, "the chat template could not be read") {
			t.Errorf("a reason %q is not the template read's", r)
		}
	}
	mu.Lock()
	n := asked
	mu.Unlock()
	if n != 1 {
		t.Errorf("the Hub took %d requests for three Instances, want 1: one read of the template per run", n)
	}
	if d := time.Since(start); d > 30*time.Second {
		t.Errorf("the run's start took %s, far past one read's cap", d)
	}
	if len(rig.Front.Requests()) != 0 {
		t.Errorf("the front took a request of a run decided before any")
	}
	if HubReadCap != 5*time.Minute || AttachWorstCase < AttachMostRequests*AttachRequestCap+HubReadCap {
		t.Errorf("the attach row's worst case %s does not hold the Hub read's cap %s", AttachWorstCase, HubReadCap)
	}
	// The command's: six attempts of each check's requests (the text, the tool call, the image pair and the stream), 30 at their cap, ONE Hub read whatever the number
	// of Instances, and the reads at 30 s: 2 + 5 per Instance + 30 lists again. Typed by hand: 240 min + 5 min + 37 x 30 s with one Instance, 42 x 30 s with two.
	if AttachMostAttempts != 6 || CheckMostRequests != 30 || attachReadCap != 30*time.Second || CheckWorstCase(1) != 263*time.Minute+30*time.Second || CheckWorstCase(2) != 266*time.Minute {
		t.Errorf("the command's worst case is %s with one Instance and %s with two, want 4h23m30s and 4h26m", CheckWorstCase(1), CheckWorstCase(2))
	}
}
