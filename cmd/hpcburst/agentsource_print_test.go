package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// The text status shows each agent build's source beside this hpcburst's, and the degraded line when one differs;
// a report with no source compared shows none of those lines. The lines are written out here.
func TestPrintAgentBuildsSources(t *testing.T) {
	const commit = "0123456789abcdef0123456789abcdef01234567"
	agent := func(arch, source, verdict string) launcher.ArchBuilds {
		return launcher.ArchBuilds{CPUArch: arch, Partitions: []string{"example-batch/example-" + arch},
			Agent: launcher.BuildFile{Name: "hb-agent-" + arch, Present: true, SHA256: "aa", Machine: "EM_X", OK: true, Source: source, SourceVerdict: verdict},
			Frpc:  launcher.BuildFile{Name: "frpc-" + arch, Present: true, SHA256: "bb", Expected: "bb", OK: true}}
	}
	degraded := "agent builds from v0.1.0-alpha.3 (hb-agent-x86_64), this hpcburst is v0.1.0-alpha.6 (commit " + commit + ")"
	var b bytes.Buffer
	printAgentBuilds(&b, &launcher.AgentBuilds{Dir: "/d", Checked: true, Profiles: 1, Hpcburst: "v0.1.0-alpha.6 (commit " + commit + ")", Degraded: degraded,
		Archs: []launcher.ArchBuilds{
			agent("aarch64", "v0.1.0-alpha.6", launcher.SourceSame),
			agent("x86_64", "v0.1.0-alpha.3", launcher.SourceDiffers),
			agent("riscv64", `unknown (it carries main.version "dev": built by hack/build-agents.sh without --version)`, launcher.SourceUnknown),
		}})
	want := []string{
		"agent builds (/d):",
		"  aarch64: hb-agent-aarch64 ok (EM_X, sha256 aa), frpc-aarch64 ok (sha256 bb) (partitions example-batch/example-aarch64)",
		"  x86_64: hb-agent-x86_64 ok (EM_X, sha256 aa), frpc-x86_64 ok (sha256 bb) (partitions example-batch/example-x86_64)",
		"  riscv64: hb-agent-riscv64 ok (EM_X, sha256 aa), frpc-riscv64 ok (sha256 bb) (partitions example-batch/example-riscv64)",
		"  this hpcburst's source: v0.1.0-alpha.6 (commit " + commit + ")",
		"  hb-agent-aarch64 source: v0.1.0-alpha.6, the same as this hpcburst's",
		"  hb-agent-x86_64 source: v0.1.0-alpha.3, NOT this hpcburst's",
		`  hb-agent-riscv64 source: unknown (it carries main.version "dev": built by hack/build-agents.sh without --version), not compared`,
		"  degraded: " + degraded,
	}
	if got := strings.Split(strings.TrimSuffix(b.String(), "\n"), "\n"); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("the agent builds' lines:\n%s\nwant:\n%s", b.String(), strings.Join(want, "\n"))
	}

	b.Reset()
	printAgentBuilds(&b, &launcher.AgentBuilds{Dir: "/d", Checked: true, Profiles: 1, Archs: []launcher.ArchBuilds{agent("x86_64", "", "")}})
	if out := b.String(); strings.Contains(out, "source") || strings.Contains(out, "degraded") {
		t.Errorf("a report with no source compared prints a source or degraded line:\n%s", out)
	}
}
