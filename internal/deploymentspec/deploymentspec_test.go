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
