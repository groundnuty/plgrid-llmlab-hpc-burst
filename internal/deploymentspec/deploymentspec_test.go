package deploymentspec

import (
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
)

// The cases are the lifecycle controller's (internal/lifecycle, shutsDown before #834), each with its reason, and an
// end time is reached at the instant itself: at now equal to endTime the deployment ends.
func TestShutsDownIsTheControllersTest(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	served := func() *v1alpha1.ModelDeployment {
		return &v1alpha1.ModelDeployment{Spec: v1alpha1.ModelDeploymentSpec{Instances: 1, Source: v1alpha1.ModelSource{Served: &v1alpha1.ServingSpec{}}}}
	}
	at := func(t time.Time) *metav1.Time { m := metav1.NewTime(t); return &m }
	cases := []struct {
		name   string
		md     func() *v1alpha1.ModelDeployment
		down   bool
		reason string
	}{
		{"none", func() *v1alpha1.ModelDeployment { return nil }, true, ReasonGone},
		{"managed", func() *v1alpha1.ModelDeployment {
			md := served()
			md.Spec.Source = v1alpha1.ModelSource{Managed: &v1alpha1.ManagedCatalogEntry{}}
			return md
		}, true, ReasonManaged},
		{"being deleted", func() *v1alpha1.ModelDeployment { md := served(); md.DeletionTimestamp = at(now); return md }, true, ReasonDeleting},
		{"held", func() *v1alpha1.ModelDeployment { md := served(); md.Spec.Instances = 0; return md }, true, ReasonHeld},
		{"ended at its end time", func() *v1alpha1.ModelDeployment { md := served(); md.Spec.EndTime = at(now); return md }, true, ReasonEnded},
		{"ended before now", func() *v1alpha1.ModelDeployment { md := served(); md.Spec.EndTime = at(now.Add(-time.Hour)); return md }, true, ReasonEnded},
		{"windowed", func() *v1alpha1.ModelDeployment {
			md := served()
			md.Spec.EndTime = at(now.Add(time.Second))
			return md
		}, false, ""},
		{"no end time", served, false, ""},
	}
	for _, c := range cases {
		down, reason := ShutsDown(c.md(), now)
		if down != c.down || reason != c.reason {
			t.Errorf("%s: ShutsDown = %t, %q; want %t, %q", c.name, down, reason, c.down, c.reason)
		}
	}
}

// A recorded end shuts the deployment down whatever spec.endTime and spec.instances say, and is reported before held;
// a named reopen pending (the annotation names the record's time exactly, the record's reason is EndTime, and it is not
// the end the last reopen cleared) lets the spec decide again, as the controller's next pass will (HBEP-7, The recorded
// end). The operator's case of 27 Dec 2026 is the second row: an ended deployment whose end time was moved later.
func TestShutsDownReadsTheRecordedEnd(t *testing.T) {
	now := time.Date(2026, 12, 27, 15, 0, 0, 0, time.UTC)
	recorded := time.Date(2026, 12, 27, 14, 0, 0, 0, time.UTC)
	at := func(t time.Time) *metav1.Time { m := metav1.NewTime(t); return &m }
	md := func(f func(*v1alpha1.ModelDeployment)) *v1alpha1.ModelDeployment {
		m := &v1alpha1.ModelDeployment{Spec: v1alpha1.ModelDeploymentSpec{Instances: 1, Source: v1alpha1.ModelSource{Served: &v1alpha1.ServingSpec{}}}}
		m.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(recorded), Reason: v1alpha1.EndRecordEndTime, EndTime: at(recorded)}
		f(m)
		return m
	}
	reopen := func(v string) func(*v1alpha1.ModelDeployment) {
		return func(m *v1alpha1.ModelDeployment) {
			m.Spec.EndTime = at(now.Add(time.Hour))
			m.Annotations = map[string]string{v1alpha1.AnnotationReopen: v}
		}
	}
	cases := []struct {
		name   string
		md     *v1alpha1.ModelDeployment
		down   bool
		reason string
	}{
		{"recorded, end time past", md(func(m *v1alpha1.ModelDeployment) { m.Spec.EndTime = at(recorded) }), true, ReasonEnded},
		{"recorded, end time moved 2 min ahead", md(func(m *v1alpha1.ModelDeployment) { m.Spec.EndTime = at(now.Add(2 * time.Minute)) }), true, ReasonEnded},
		{"recorded, end time removed", md(func(m *v1alpha1.ModelDeployment) { m.Spec.EndTime = nil }), true, ReasonEnded},
		{"recorded while held, instances raised", md(func(m *v1alpha1.ModelDeployment) { m.Spec.EndTime = nil }), true, ReasonEnded},
		{"recorded and held: ended, not held", md(func(m *v1alpha1.ModelDeployment) { m.Spec.Instances = 0 }), true, ReasonEnded},
		{"a reopen naming the record", md(reopen("2026-12-27T14:00:00Z")), false, ""},
		{"a reopen with spaces around it", md(reopen(" 2026-12-27T14:00:00Z ")), false, ""},
		{"a reopen naming another time", md(reopen("2026-12-27T14:00:01Z")), true, ReasonEnded},
		{"a reopen in another zone's form", md(reopen("2026-12-27T15:00:00+01:00")), true, ReasonEnded},
		{"a reopen of the end the last reopen cleared", md(func(m *v1alpha1.ModelDeployment) {
			reopen("2026-12-27T14:00:00Z")(m)
			m.Status.LastReopen = at(recorded)
		}), true, ReasonEnded},
		{"a reopen of a serving window's end", md(func(m *v1alpha1.ModelDeployment) {
			reopen("2026-12-27T14:00:00Z")(m)
			m.Status.Ended.Reason = v1alpha1.EndRecordServingWindow
		}), true, ReasonEnded},
		{"a reopen naming the record, end time still past", md(func(m *v1alpha1.ModelDeployment) {
			reopen("2026-12-27T14:00:00Z")(m)
			m.Spec.EndTime = at(recorded)
		}), true, ReasonEnded},
		{"being deleted comes first", md(func(m *v1alpha1.ModelDeployment) { m.DeletionTimestamp = at(now) }), true, ReasonDeleting},
	}
	for _, c := range cases {
		down, reason := ShutsDown(c.md, now)
		if down != c.down || reason != c.reason {
			t.Errorf("%s: ShutsDown = %t, %q; want %t, %q", c.name, down, reason, c.down, c.reason)
		}
	}
	if got := FormatRecordedEnd(time.Date(2026, 12, 27, 15, 0, 0, 900, time.FixedZone("CET", 3600))); got != "2026-12-27T14:00:00Z" {
		t.Errorf("FormatRecordedEnd = %q, want UTC to the second", got)
	}
}

// The serving spec carries every field of the served source that the ID hashes, in the spec's order, with the template's
// hash as given. The expected value is written out by hand.
func TestServingSpecCarriesEverySourceField(t *testing.T) {
	s := &v1alpha1.ServingSpec{
		Checkpoint: v1alpha1.CheckpointSpec{Repository: "org/model", Revision: "0123456789abcdef0123456789abcdef01234567"},
		Engine:     v1alpha1.EngineSpec{Name: "vllm", Version: "0.35.0", ImageDigest: "sha256:" + "ab"},
		Flags:      []v1alpha1.EngineFlag{{Name: "max-model-len", Value: "65536"}, {Name: "tensor-parallel-size", Value: "1"}},
		Env:        []v1alpha1.EnvVar{{Name: "A", Value: "1"}},
	}
	got := ServingSpec(s, "e3b0c442")
	want := deploymentid.ServingSpec{
		Checkpoint:         deploymentid.Checkpoint{Repository: "org/model", Revision: "0123456789abcdef0123456789abcdef01234567"},
		Engine:             deploymentid.Engine{Name: "vllm", Version: "0.35.0", ImageDigest: "sha256:ab"},
		Flags:              []deploymentid.Flag{{Name: "max-model-len", Value: "65536"}, {Name: "tensor-parallel-size", Value: "1"}},
		Env:                []deploymentid.EnvVar{{Name: "A", Value: "1"}},
		ChatTemplateSHA256: "e3b0c442",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ServingSpec:\n got %+v\nwant %+v", got, want)
	}
}

// A windowed deployment past its window's end, as its status shows it, is shut down (ended) before the controller has
// recorded the end, so hpcburst can-submit agrees with the controller while it is stopped (HBEP-7, The one-off serving
// window): start + servingWindow passed, or the latest reachable end passed. Before the start it is not.
func TestShutsDownReadsTheServingWindow(t *testing.T) {
	now := time.Date(2026, 12, 27, 15, 0, 0, 0, time.UTC)
	at := func(t time.Time) *metav1.Time { m := metav1.NewTime(t); return &m }
	md := func(start, latest *metav1.Time) *v1alpha1.ModelDeployment {
		w := v1alpha1.Duration("2h")
		m := &v1alpha1.ModelDeployment{Spec: v1alpha1.ModelDeploymentSpec{Instances: 1, ServingWindow: &w, Source: v1alpha1.ModelSource{Served: &v1alpha1.ServingSpec{}}}}
		m.Status.ServingWindow = &v1alpha1.ServingWindowStatus{Start: start, LatestEnd: latest}
		return m
	}
	cases := []struct {
		name   string
		md     *v1alpha1.ModelDeployment
		down   bool
		reason string
	}{
		{"before the start", md(nil, nil), false, ""},
		{"inside the window", md(at(now.Add(-time.Hour)), nil), false, ""},
		{"at start + window", md(at(now.Add(-2*time.Hour)), nil), true, ReasonEnded},
		{"past the latest reachable end, inside the window", md(at(now.Add(-time.Hour)), at(now.Add(-time.Minute))), true, ReasonEnded},
		{"the latest end ahead", md(at(now.Add(-time.Hour)), at(now.Add(time.Minute))), false, ""},
	}
	for _, c := range cases {
		down, reason := ShutsDown(c.md, now)
		if down != c.down || reason != c.reason {
			t.Errorf("%s: ShutsDown = %t, %q; want %t, %q", c.name, down, reason, c.down, c.reason)
		}
	}
}
