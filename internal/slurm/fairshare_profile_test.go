package slurm

import (
	"errors"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// A Provider's fairShare that can't be read is refused by the profile reader, naming the field, so no pending-queue
// read is made for it; one that reads is carried in the settings (HBEP-4, Provider settings).
func TestTheProfileReaderRefusesAnUnreadableFairShare(t *testing.T) {
	r := newProfileRig(t)
	r.prov.Spec.FairShare = &v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "60m"}
	v, err := r.read()
	if err != nil || v.Settings.FairShare == nil || v.Settings.FairShare.OthersWaitAfter != "60m" {
		t.Fatalf("a readable fairShare: settings %+v, error %v; want it carried", v.Settings.FairShare, err)
	}
	within := v1alpha1.Duration("0s")
	for _, c := range []struct {
		name  string
		fs    v1alpha1.FairShare
		field string
	}{
		{"othersWaitAfter overflows", v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "2562048h"}, "provider.spec.fairShare.othersWaitAfter"},
		{"othersWaitAfter is zero", v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "0s"}, "provider.spec.fairShare.othersWaitAfter"},
		{"earlyHandoverWithin is zero", v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "60m", EarlyHandoverWithin: &within}, "provider.spec.fairShare.earlyHandoverWithin"},
		{"no GPUs", v1alpha1.FairShare{MaxGPUsWhileOthersWait: 0, OthersWaitAfter: "60m"}, "provider.spec.fairShare.maxGPUsWhileOthersWait"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newProfileRig(t)
			fs := c.fs
			r.prov.Spec.FairShare = &fs
			_, err := r.read()
			var inv *provider.InvalidProfileError
			if !errors.As(err, &inv) {
				t.Fatalf("got %v, want an InvalidProfileError", err)
			}
			for _, f := range inv.Fields {
				if f.Field == c.field {
					return
				}
			}
			t.Errorf("field %s not named in %v", c.field, inv.Fields)
		})
	}
}
