package alpha

// The shared-GPU row's pieces that need no cluster: the engine the kill picks in a job that runs two capped engines, the caps and shares the row
// expects against the example, and the cap's comparison as a number. The expected values are written out, never computed by the code under test.

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// Two engines of one job on one device, each launched by the agent through Apptainer with its own command and its cap appended last (HBEP-259,
// phase 1, The cap). The kill's command, the victim's launch command with its cap, picks the victim's engine alone; the launch command without
// the cap picks none (the agent appends it, so a kill that forgot it would kill nothing); and the survivor's command picks the survivor alone.
func TestTheKillPicksTheVictimsCappedEngineAloneBesideItsCoTenant(t *testing.T) {
	victim := []string{"vllm", "serve", "/hpcburst/model", "--uds=/hpcburst/run/worker-0.sock", "--served-model-name=Nanbeige/Nanbeige4.3-3B", "--max-model-len=32768"}
	survivor := []string{"vllm", "serve", "/hpcburst/model", "--uds=/hpcburst/run/worker-0.sock", "--served-model-name=thinkingmachines/Inkling-2-Mini", "--max-model-len=32768"}
	onNode := func(cmd []string, cap string) []string {
		return append(append([]string{"/usr/bin/python3", "/usr/local/bin/vllm"}, cmd[1:]...), "--gpu-memory-utilization="+cap)
	}
	agent := NodeProc{PID: 5, PPID: 1, InJob: true, Env: EnvJob, Argv: []string{"/scratch/stage/hb-agent", "run"}}
	procs := []NodeProc{agent,
		{PID: 10, PPID: 5, InJob: true, Env: EnvJob, Argv: []string{"Apptainer runtime parent"}},
		{PID: 12, PPID: 10, Env: EnvOther, Argv: onNode(victim, "0.3")},
		{PID: 20, PPID: 5, InJob: true, Env: EnvJob, Argv: []string{"Apptainer runtime parent"}},
		{PID: 22, PPID: 20, Env: EnvOther, Argv: onNode(survivor, "0.6")},
	}
	if p, err := PickEngine(procs, append(slices.Clone(victim), "--gpu-memory-utilization=0.3"), MatchesCommand); err != nil || p.PID != 12 {
		t.Errorf("the victim's command with its cap: PickEngine = %+v, %v; want PID 12", p, err)
	}
	if p, err := PickEngine(procs, append(slices.Clone(survivor), "--gpu-memory-utilization=0.6"), MatchesCommand); err != nil || p.PID != 22 {
		t.Errorf("the survivor's command with its cap: PickEngine = %+v, %v; want PID 22", p, err)
	}
	var ec ErrEngineCount
	if p, err := PickEngine(procs, victim, MatchesCommand); !errors.As(err, &ec) || ec.N != 0 {
		t.Errorf("the victim's launch command without its cap: PickEngine = %+v, %v; want none", p, err)
	}
	if p, err := PickEngine(procs, append(slices.Clone(victim), "--gpu-memory-utilization=0.6"), MatchesCommand); !errors.As(err, &ec) || ec.N != 0 {
		t.Errorf("the victim's command with the survivor's cap: PickEngine = %+v, %v; want none", p, err)
	}
}

// The members the row expects are the example's: its two documents, in order, by name, model and share, and each cap is the share over the
// 81,920 MiB a Sano A100 registers, rounded down to four decimals: the one rule the agent and the controller apply (agentapi.GPUMemoryUtilization).
func TestTheSharedRowsMembersAreTheExamplesAndTheirCapsTheRule(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "examples", SanoSharedDeployment))
	if err != nil {
		t.Fatal(err)
	}
	group, err := groupOf(b)
	if err != nil {
		t.Fatal(err)
	}
	gib := int64(1) << 30
	for i, c := range []struct {
		name, model, share, cap string
		bytes                   int64
		with                    string
		images                  bool
	}{
		{"sano-shared-nanbeige43-3b", "Nanbeige/Nanbeige4.3-3B", "24Gi", "0.3", 24 * gib, "sano-shared-inkling-2-mini", false},
		{"sano-shared-inkling-2-mini", "thinkingmachines/Inkling-2-Mini", "48Gi", "0.6", 48 * gib, "sano-shared-nanbeige43-3b", true},
	} {
		m := SanoSharedMembers()[i]
		if m.Name != c.name || m.Model != c.model || m.Share != c.share || m.Cap != c.cap || m.Images != c.images {
			t.Errorf("member %d is %+v, want %+v", i, m, c)
		}
		md := group[i]
		if md.Name != c.name || md.Spec.Model != c.model || md.Spec.Share == nil || md.Spec.Share.GPUMemory.String() != c.share ||
			md.Spec.Share.GPUMemory.Value() != c.bytes || !slices.Equal(md.Spec.Share.With, []string{c.with}) {
			t.Errorf("the example's deployment %d is %q of %q, share %+v; want %s of %s, %s with %s", i, md.Name, md.Spec.Model, md.Spec.Share, c.name, c.model, c.share, c.with)
		}
		if got, err := agentapi.GPUMemoryUtilization(c.bytes, 81920); err != nil || got != c.cap {
			t.Errorf("the cap of %s on 81,920 MiB is %q, %v; want %s", c.share, got, err, c.cap)
		}
	}
	if v, s := SharedVictim, SharedSurvivor; v == s || SanoSharedMembers()[v].Model != "Nanbeige/Nanbeige4.3-3B" {
		t.Errorf("the victim is member %d and the survivor %d: want Nanbeige killed and Inkling serving on", v, s)
	}
}

// A reported cap is the injected one as a number (the controller's rule: 0.30 is 0.3); anything that is not a number is no cap.
func TestAReportedCapIsComparedAsANumber(t *testing.T) {
	for _, c := range []struct {
		a, b string
		same bool
	}{
		{"0.3", "0.3", true}, {"0.30", "0.3", true}, {" 0.6", "0.6", true}, {"0.6", "0.60", true},
		{"0.2999", "0.3", false}, {"0.92", "0.6", false}, {"", "0.3", false}, {"auto", "0.3", false},
	} {
		if got := sameCap(c.a, c.b); got != c.same {
			t.Errorf("sameCap(%q, %q) = %t, want %t", c.a, c.b, got, c.same)
		}
	}
}

// The row runs in its own port block, 28680-28699 (IMPL-COMMON), and keeps the dial-home listener the settings name; the other rows' blocks stay
// theirs.
func TestTheSharedRowRunsInItsOwnPortBlock(t *testing.T) {
	p := portsFor(SanoSharedGPUName, livePorts("192.0.2.10:29999"))
	if p.Base != 28680 || p.ClientAddr != "127.0.0.1:28693" || p.DialHomeListen != "192.0.2.10:29999" {
		t.Errorf("ports %+v, want base 28680, the client at 127.0.0.1:28693 and the settings' listener", p)
	}
	for _, c := range []struct {
		row  string
		base int
	}{{SanoServingWindowName, 28640}, {SanoOperatorCommandsName, 28620}, {SanoModelNanbeigeName, 29700}} {
		if q := portsFor(c.row, livePorts("x")); q.Base != c.base {
			t.Errorf("%s's block starts at %d, want %d", c.row, q.Base, c.base)
		}
	}
	if end := p.Base + 19; end != 28699 || p.Base <= 28660+19 {
		t.Errorf("the block %d-%d is not 28680-28699, clear of the upgrade test's 28660-28679", p.Base, end)
	}
}
