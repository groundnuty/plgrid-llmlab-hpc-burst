package alpha

// The model rows' (sanomodel.go) own tests, with no stack and no cluster: the rows as the ruling declares them, the post's seams, and the first clock that
// decides what a job that never starts is. The checks' own tests (the bodies of the flow's requests, the markers of a tool call that no parser took out) are
// internal/modelcheck's. Every expected value is typed here by hand.

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

// A third model is one constructor, a line in SanoModelRows and one in the registry, and the facts typed for the dry run: none of the three is left out unseen.
func TestEverySanoModelRowIsRegisteredAndHasItsTypedFacts(t *testing.T) {
	for _, m := range SanoModelRows() {
		if r, ok := RowByName(m.Name); !ok || !reflect.DeepEqual(r, m) {
			t.Errorf("%s is a model row and not, as it is, a row of the registry", m.Name)
		}
		if _, ok := dryModelFacts[m.Name]; !ok {
			t.Errorf("%s has no typed facts in dryModelFacts (its example's max-model-len and engine version)", m.Name)
		}
		if !m.KeepMaxModelLen || m.Cluster != "sano" || m.PostsTo != "#735" {
			t.Errorf("%s is not built by sanoModelRow: %+v", m.Name, m)
		}
	}
	for _, r := range Rows() {
		if IsSanoModel(r.Name) != (r.KeepMaxModelLen) {
			t.Errorf("%s: IsSanoModel is %t and KeepMaxModelLen %t: the only rows that keep their example's max-model-len are the model rows", r.Name, IsSanoModel(r.Name), r.KeepMaxModelLen)
		}
	}
}

func TestTheModelRowsAreDeclaredAsTheRulingSays(t *testing.T) {
	for _, c := range []struct {
		name, deployment string
		images           bool
	}{
		{"alpha-sano-model-nanbeige", "modeldeployment-sano-nanbeige43-3b.yaml", false},
		{"alpha-sano-model-inkling", "modeldeployment-sano-inkling-2-mini.yaml", true},
	} {
		r, ok := RowByName(c.name)
		if !ok {
			t.Fatalf("no row %s", c.name)
		}
		want := Row{Name: c.name, Cluster: "sano", Partition: "gpu", GPUs: 1, Lease: 106 * time.Minute, Budget: 150 * time.Minute, MostJobs: 1, PostsTo: "#735",
			Deployment: c.deployment, ProviderStaging: true, KeepMaxModelLen: true, ImageCheck: c.images}
		if !reflect.DeepEqual(r, want) {
			t.Errorf("%s is\n  %+v\nwant\n  %+v", c.name, r, want)
		}
		if !IsSanoModel(c.name) {
			t.Errorf("IsSanoModel(%q) is false", c.name)
		}
	}
	if IsSanoModel(SanoServeName) || IsSanoModel("alpha-sano-model") {
		t.Error("IsSanoModel takes a row that is not a model row")
	}
}

// The first clock of a model row (one job, a 106-minute lease, no start wait) is cut a minute before the deployment's first end, 106 - 15 - 1 = 90 minutes,
// when the wait asked is longer: the script's default is two hours. The marker of a job that never starts then names that end, which is why the script's
// not_run_verdict lists these rows beside the serve row's (hack/live-checks.sh, first_end_marker).
func TestAModelRowsFirstClockIsCutAtItsDeploymentsFirstEnd(t *testing.T) {
	for _, name := range []string{"alpha-sano-model-nanbeige", "alpha-sano-model-inkling"} {
		row := rowOf(name)
		bound, pastEnd := FirstClock(row, 2*time.Hour, 106*time.Minute, 15*time.Minute)
		if bound != 90*time.Minute || !pastEnd {
			t.Errorf("%s: a 2 h wait is %s, past the end %t; want 1h30m0s, true", name, bound, pastEnd)
		}
		if bound, pastEnd = FirstClock(row, 30*time.Minute, 106*time.Minute, 15*time.Minute); bound != 30*time.Minute || pastEnd {
			t.Errorf("%s: a 30 min wait is %s, past the end %t; want 30m0s, false", name, bound, pastEnd)
		}
		note := NotRunNote(row, 2*time.Hour, &NotStartedError{Bound: 90 * time.Minute, PastEnd: true})
		if !strings.Contains(note, "a minute before the deployment's first end") {
			t.Errorf("%s: the marker of a job still pending at its first end is %q", name, note)
		}
	}
}

// A post carries no text the engine or the model wrote: a version, a digest, a fingerprint or a duration of another shape is posted in words.
func TestAPostCarriesValuesOfTheirShapeAlone(t *testing.T) {
	row := rowOf(SanoModelNanbeigeName)
	o := ModelServeObs{Obs: modelcheck.Obs{Engine: modelcheck.EngineObs{Name: "vllm", Version: "/some/path 1.0", ImageDigest: "not-a-digest"}, Record: modelcheck.RecordObs{EngineVersion: "x y", Fingerprint: "a b/../c"}}}
	post := modelServePost(row, o, []string{"x"})
	for _, banned := range []string{"/some/path", "not-a-digest", "x y", "a b/../c"} {
		if strings.Contains(post, banned) {
			t.Errorf("the post carries %q:\n%s", banned, post)
		}
	}
	if !strings.Contains(post, "image digest (present, of a shape that is not posted)") {
		t.Errorf("the post does not say the digest's shape is not posted:\n%s", post)
	}
}
