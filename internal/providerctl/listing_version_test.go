package providerctl

import (
	"context"
	"io"
	"strings"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// listingRefused is a Runner over the fake Slurm session that answers the queue listing with exit 1 and stderr, as a
// cluster that no longer carries the profile's data_parser plugin fails it; every other command reaches the fake.
type listingRefused struct {
	inner  slurm.Runner
	stderr string
}

func (l *listingRefused) Run(ctx context.Context, c slurm.Command) (slurm.Result, error) {
	if strings.HasPrefix(c.Line, "squeue --me ") && !strings.Contains(c.Line, "--jobs=") {
		return slurm.Result{ExitCode: 1, Stderr: []byte(l.stderr)}, nil
	}
	return l.inner.Run(ctx, c)
}

func (l *listingRefused) Generation() uint64 { return l.inner.Generation() }

// After a Slurm upgrade that drops the profile's data_parser plugin, the listing fails with squeue's own error, not
// with a reply in another version: the Provider's Ready is False with ReadsFailing, and its message names the
// --json=<v> asked for and squeue's text, so an operator tells it apart from a connection fault; DialectMismatch is not
// True, since no reply was read (HBEP-4, The Slurm dialect; amended 2027-01-01). Nobody has measured what Slurm prints
// for a version it lacks: the error line is invented, and it does not name the version, so the version in the message
// is the controller's. The whole message is written out by hand.
func TestReadsFailingNamesTheVersionAndSqueuesError(t *testing.T) {
	clock := fake.NewClock(at(12, 0, 0))
	sl := newSlurm(clock, fakeslurm.Config{})
	r := &listingRefused{stderr: "squeue: error: the requested data parser plugin is not available\n"}
	e := newRealEnv(t, clock, sl, newFakeClient(t, "prov-a"), "prov-a", "user-a", func(e *realEnv) {
		r.inner = e.session
		e.opts.NewPlatform = func(v slurm.Validated) (Platform, io.Closer, error) {
			e.batch = slurm.NewBatch(r, v.Profile, v.Settings, slurm.Options{Clock: e.clock})
			return e.batch, io.NopCloser(nil), nil
		}
	})
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	st := e.provStatus()
	const want = "no status read has succeeded yet; the latest listing failed: " +
		"squeue --json=v0.0.42: exit 1: squeue: error: the requested data parser plugin is not available"
	c := apimeta.FindStatusCondition(st.Conditions, v1alpha1.ConditionProviderReady)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != v1alpha1.ReasonReadsFailing || c.Message != want {
		t.Errorf("Ready %+v; want False, ReadsFailing, %q", c, want)
	}
	if d := apimeta.FindStatusCondition(st.Conditions, v1alpha1.ConditionDialectMismatch); d != nil && d.Status == metav1.ConditionTrue {
		t.Errorf("DialectMismatch %+v; want it not True: no reply was read", d)
	}
	if st.LastSuccessfulStatusRead != nil {
		t.Errorf("lastSuccessfulStatusRead %v after a failed listing; want none", st.LastSuccessfulStatusRead)
	}
}
