package lifecycle

// A dead claim is no co-tenant (HBEP-259, phase 1, The throughput gate, as amended 2026-12-31; the science agent's
// ruling on PR D3, #259 comment 8266329701). The share record is literal JSON; every expected count is written out.

import (
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// TestADeadClaimIsNoCoTenant (HBEP-259, phase 1, The throughput gate, as amended 2026-12-31): md-z's z1 has its claim,
// confirmed, on GPU 0 of alloc-a beside md-w's claim. Unconfirmed on a started job, md-w's claim is dead (no confirm
// lands once the job has started) and z1's co-tenancy is 1; unconfirmed while the job is pending, or confirmed, it
// counts, and z1's co-tenancy is 2.
func TestADeadClaimIsNoCoTenant(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase v1alpha1.AllocationPhase
		wUID  string
		want  int32
	}{
		{"unconfirmed, the job started: dead", v1alpha1.AllocationRunning, "", 1},
		{"unconfirmed, the job pending", v1alpha1.AllocationPending, "", 2},
		{"confirmed, the job started", v1alpha1.AllocationRunning, "uid-w1", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			z1 := svInst("z1", "md-z")
			w := `{"deployment":"md-w","instance":"w1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi"`
			if tc.wUID != "" {
				w += `,"uid":"` + tc.wUID + `"`
			}
			a := svAlloc(`[{"deployment":"md-z","instance":"z1","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"32Gi","uid":"uid-z1"},` + w + `}]`)
			a.Status.AtProvider.Phase = tc.phase
			s, found, err := shareOf(z1, a)
			if err != nil || !found || s.coTenancy != tc.want {
				t.Errorf("z1's co-tenancy %d (found %v, err %v), want %d", s.coTenancy, found, err, tc.want)
			}
		})
	}
}
