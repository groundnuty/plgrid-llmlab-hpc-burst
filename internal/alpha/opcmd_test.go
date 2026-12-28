package alpha

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// What the operator-commands row applies (the 26 Dec hand runs' traps, the science agent's rulings on #145): the Nanbeige example with the row's
// plan, so routing.maxRequestDuration 5m beside the lease of MinLease (a lease that short without it is PartitionTooShort, and no job), the example's
// overAllocation 0, the run's own Provider alone, whose name shares no prefix with the other stack's sano-a100, and an end at create, in the future,
// that keeps the row to its one job (a fresh Provider plans a successor at the job's start whatever the lease without it).
func TestTheOperatorCommandsRowAppliesTheRuledDeployment(t *testing.T) {
	row := SanoOperatorCommandsRow()
	if row.Deployment != SanoNanbeigeDeployment || row.MostJobs != 1 || row.Cluster != "sano" || row.Partition != "gpu" || row.KeepMaxModelLen {
		t.Fatalf("the row is %+v", row)
	}
	var base v1alpha1.ModelDeployment
	readYAML(t, filepath.Join("..", "..", "examples", row.Deployment), &base)
	const provider = "alpha-0123456789"
	md := applyPlan(&base, row, provider)
	if md.Spec.Routing == nil || md.Spec.Routing.MaxRequestDuration == nil || *md.Spec.Routing.MaxRequestDuration != "5m0s" {
		t.Errorf("routing %+v, want maxRequestDuration 5m", md.Spec.Routing)
	}
	if md.Spec.OverAllocation == nil || *md.Spec.OverAllocation != 0 {
		t.Errorf("overAllocation %v, want 0", md.Spec.OverAllocation)
	}
	if md.Spec.LeaseLimit == nil || *md.Spec.LeaseLimit != *minutes(MinLease()) {
		t.Errorf("leaseLimit %v, want %s", md.Spec.LeaseLimit, *minutes(MinLease()))
	}
	if got := md.Spec.Providers.Names; len(got) != 1 || got[0] != provider {
		t.Errorf("providers %v, want the run's own Provider alone", got)
	}
	for _, other := range []string{"sano-a100", "sano"} {
		if strings.HasPrefix(provider, other) || strings.HasPrefix(other, provider) {
			t.Errorf("the run's Provider %s shares a prefix with %s", provider, other)
		}
	}
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	tm := row.Clock()
	if end := FirstEndOfOne(now, row.Lease, DrainWindow(tm.MaxRequestDuration, tm.DrainMargin, 0)); !end.After(now) {
		t.Errorf("the end at create %s is not after the cluster's clock %s", end, now)
	}
}

// The row runs in its own port block, 28620-28639 (IMPL-COMMON), and keeps the dial-home listener the settings name.
func TestTheOperatorCommandsRowRunsInItsOwnPortBlock(t *testing.T) {
	p := portsFor(SanoOperatorCommandsName, livePorts("192.0.2.10:29999"))
	if p.Base != 28620 || p.ClientAddr != "127.0.0.1:28633" || p.DialHomeListen != "192.0.2.10:29999" {
		t.Errorf("ports %+v, want base 28620, the client at 127.0.0.1:28633 and the settings' listener", p)
	}
	if q := portsFor(SanoServeName, livePorts("x")); q.Base != 29700 {
		t.Errorf("the serve row's base is %d: the block is the operator-commands row's alone", q.Base)
	}
}

// The text to post names other stacks' jobs by Provider prefix and count only: never a job's name, which carries its tag, nor anything of the
// commands' arguments, which hold paths.
func TestTheOperatorCommandsPostNamesNoOtherStacksJob(t *testing.T) {
	foreign := []ForeignJob{{Name: "hb-sano-a100-ab12c-0123456789ab", ProviderPrefix: "sano-a100"}, {Name: "hb-sano-a100-cd34e-abcdef012345", ProviderPrefix: "sano-a100"}}
	o := OperatorObs{Provider: "alpha-0123456789", Tags: []string{"hb-alpha-0123456789-zz9zz-0123456789ab"},
		Check:    OpCommand{Args: []string{"check", "--key-file", "/private/key"}, Ran: true, Verdict: "pass"},
		Serving:  OpCommand{Args: []string{"can-submit", "--state-dir", "/private/state"}, Ran: true, Exit: 1, Verdict: "unsafe"},
		AfterEnd: OpCommand{Args: []string{"can-submit", "--state-dir", "/private/state"}, Ran: true, Verdict: "safe", Foreign: foreign}}
	post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil)
	for _, bad := range []string{foreign[0].Name, foreign[1].Name, "/private"} {
		if strings.Contains(post, bad) {
			t.Errorf("the text to post holds %q:\n%s", bad, post)
		}
	}
	if !strings.Contains(post, "2 other stack's job(s) listed under foreign: 2 of Provider sano-a100…") {
		t.Errorf("the text to post does not count the other stack's jobs by their Provider:\n%s", post)
	}
	o.Edit = EditObs{Applied: true, Passes: 10, FirstPass: time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC), LastPass: time.Date(2026, 12, 28, 10, 4, 30, 0, time.UTC), Ignored: 1, IgnoredCount: 1}
	if post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil); !strings.Contains(post, "10 lifecycle passes over 4m30s, 30s apart on average") {
		t.Errorf("the text does not post the passes' measured spacing:\n%s", post)
	}
	o.AfterEnd.Foreign = nil
	if post := operatorCommandsPost(SanoOperatorCommandsRow(), o, nil); !strings.Contains(post, "the shared-login path (foreign) was not exercised") {
		t.Errorf("with no other stack's job, the text does not say the shared-login path was not exercised:\n%s", post)
	}
}
