package launcher

// The source of each agent build beside the running hpcburst's (the science agent's ask of 1 Jan 2027, from an
// operator's report: a stack restarted on v0.1.0-alpha.6 binaries kept an agent build of 18 Nov, crash-looped a
// model, and status said its agent builds were ok, since any valid agent for the architecture passes).
//
// What an agent build carries. hack/build-agents.sh builds with -trimpath -buildvcs=false, so the build information
// Go keeps in it (debug/buildinfo.ReadFile, which parses the file and runs nothing) names no commit and gives the
// main module's version as "(devel)"; under -trimpath Go does not record the -ldflags either. What the build does
// carry, when hack/build-agents.sh was given --version VERSION, as hack/release-archive.sh gives it for every
// release, is the string main.version, which the linker set to VERSION: the version the release's host binaries
// report (its tag, or a dry run's pseudo-version), which release-archive.sh checks the agent reports. It is read
// here from the ELF symbol table and the bytes it points at, never by running the build, which may be for another
// machine. A build made without --version carries main.version "dev", which names no source.
//
// What is compared. The running hpcburst's source is its own build information (internal/version: the main
// module's version, vcs.revision and vcs.modified). The strongest fact both sides carry is compared: the commit
// when both carry one (an agent made by go build in a clone); otherwise the version, the agent's main module
// version when Go stamped one and its main.version when not. A side that carries neither is unknown, and so is the
// comparison: "(devel)", "(unknown)", "dev" and an empty value are the absence of a source, never a value to
// compare. A build from a modified tree and one from the clean commit differ; two from modified trees of the same
// commit cannot be told apart, so that comparison is unknown too.
//
// What follows. A build whose source differs is degraded, never a problem: the host stays healthy, status exits 0,
// and up and upgrade warn and go on (the ask: degraded, not unhealthy; warn, not refuse). A build with no source,
// main.version "dev" or another placeholder, or a stamp that cannot be read, is degraded too when this hpcburst
// carries a version, since its release's builds carry it (the science agent's ruling on #944, option B): the read
// fails safe, never passing a build it could not read. Beside an hpcburst with no version either, nothing can be
// compared, and the source is stated as unknown and changes nothing, as status states an open-files reading it
// could not make. The fix commands give hack/build-agents.sh this hpcburst's version, when it has one.
//
// Provenance: new code; the standard library's debug/buildinfo and debug/elf, and internal/version.

import (
	"debug/buildinfo"
	"debug/elf"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/version"
)

// The verdicts of an agent build's source against the running hpcburst's (BuildFile.SourceVerdict).
const (
	SourceSame    = "same"
	SourceDiffers = "differs"
	SourceUnknown = "unknown"
)

// maxVersionStamp bounds the main.version read from a build: a Go version is a few tens of bytes.
const maxVersionStamp = 256

// buildSource is what a build says of its source: a version, a commit, whether its tree was modified, and why it
// is unknown when it names neither a version nor a commit.
type buildSource struct {
	version  string
	revision string
	modified bool
	why      string
}

func (s buildSource) known() bool { return s.version != "" || s.revision != "" }

// String is the source as status prints it: "v0.1.0-alpha.6", "v0.1.0-alpha.6 (commit <hex>)", with ", modified"
// for a modified tree, or "unknown (<why>)".
func (s buildSource) String() string {
	var notes []string
	if s.revision != "" {
		notes = append(notes, "commit "+s.revision)
	}
	if s.modified {
		notes = append(notes, "modified")
	}
	switch {
	case s.version != "" && len(notes) > 0:
		return s.version + " (" + strings.Join(notes, ", ") + ")"
	case s.version != "":
		return s.version
	case s.revision != "":
		return strings.Join(notes, ", ")
	}
	return "unknown (" + s.why + ")"
}

// noSource reports whether a version or commit is a placeholder for none, on either side: Go's "(devel)" and
// "(unknown)", internal/version's "unknown", cmd/hb-agent's "dev", or nothing.
func noSource(v string) bool {
	switch v {
	case "", "dev", version.Devel, version.NoBuildInfo, version.Unknown:
		return true
	}
	return false
}

// sourceOfInfo is the source internal/version reads from a build's information; its placeholders for what the
// information lacks are no source.
func sourceOfInfo(i version.Info) buildSource {
	var s buildSource
	if !noSource(i.Tag) {
		s.version = i.Tag
	}
	if !noSource(i.Commit) {
		s.revision = i.Commit
	}
	if s.known() {
		s.modified = i.Dirty
	}
	return s
}

// hpcburstSource is the running hpcburst's source.
func hpcburstSource() buildSource {
	s := sourceOfInfo(version.Current())
	if !s.known() {
		s.why = "this hpcburst carries no version or commit: built with -buildvcs=false, outside a repository, or in a git worktree"
	}
	return s
}

// agentSource reads the source of the agent build at path without running it: its Go build information, and when
// that names no version or commit, as a build of hack/build-agents.sh's does not, its main.version.
func agentSource(path string) buildSource {
	bi, err := buildinfo.ReadFile(path)
	if err != nil {
		return buildSource{why: "it carries no Go build information: " + err.Error()}
	}
	s := sourceOfInfo(version.FromBuildInfo(bi, true))
	if s.known() {
		return s
	}
	stamp, err := versionStamp(path)
	// A "+dirty" suffix is a modified tree, as internal/version reads it from build information.
	v, dirty := strings.CutSuffix(stamp, "+dirty")
	switch {
	case err != nil:
		s.why = "its build information names no version or commit, and its main.version cannot be read: " + err.Error()
	case stamp == "" || stamp == "dev":
		s.why = fmt.Sprintf("it carries main.version %q: built by hack/build-agents.sh without --version", stamp)
	case noSource(v):
		s.why = fmt.Sprintf("it carries main.version %q, which names no version", stamp)
	default:
		s.version, s.modified = v, dirty
	}
	return s
}

// AgentBuildSource is the source of the agent build at path as status prints it, read without running the file:
// its version, its commit, or "unknown (<why>)". cmd/hpcburst's TestUpAndStatusCheckTheAgentBuilds reads
// hack/build-agents.sh's real builds through it.
func AgentBuildSource(path string) string { return agentSource(path).String() }

// versionStamp reads the string variable main.version of an ELF build without running it: the string's header, a
// pointer and a length in the build's word size and byte order, at the symbol's address, then the bytes the pointer
// names, each read from the file through the loadable segment that holds it. It is the value -ldflags "-X
// main.version=..." set, or the source's initial value. A value that is not printable, or longer than a version, is
// an error, never a source.
func versionStamp(path string) (string, error) {
	f, err := elf.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	syms, err := f.Symbols()
	if err != nil {
		return "", err
	}
	word := uint64(8)
	if f.Class == elf.ELFCLASS32 {
		word = 4
	}
	for _, s := range syms {
		if s.Name != "main.version" {
			continue
		}
		if s.Size != 2*word {
			return "", fmt.Errorf("its main.version is %d bytes, not a string header of %d", s.Size, 2*word)
		}
		h, err := readVirtual(f, s.Value, 2*word)
		if err != nil {
			return "", fmt.Errorf("its main.version: %w", err)
		}
		ptr, n := wordAt(f, h[:word]), wordAt(f, h[word:])
		if n == 0 {
			return "", nil
		}
		if n > maxVersionStamp {
			return "", fmt.Errorf("its main.version is %d bytes long, more than the %d of a version", n, maxVersionStamp)
		}
		b, err := readVirtual(f, ptr, n)
		if err != nil {
			return "", fmt.Errorf("the bytes of its main.version: %w", err)
		}
		if strings.IndexFunc(string(b), func(r rune) bool { return r == unicode.ReplacementChar || !unicode.IsGraphic(r) || unicode.IsSpace(r) }) >= 0 {
			return "", fmt.Errorf("its main.version %q is not a version", b)
		}
		return string(b), nil
	}
	return "", errors.New("it has no main.version symbol")
}

// wordAt reads an unsigned word of the ELF file's byte order: 4 or 8 bytes.
func wordAt(f *elf.File, b []byte) uint64 {
	if len(b) == 4 {
		return uint64(f.ByteOrder.Uint32(b))
	}
	return f.ByteOrder.Uint64(b)
}

// readVirtual reads n bytes at the virtual address addr of an ELF file, from the file bytes of the loadable segment
// that holds all of them; an address in no segment, or past a segment's file bytes (zeroed memory), is an error.
func readVirtual(f *elf.File, addr, n uint64) ([]byte, error) {
	for _, p := range f.Progs {
		if p.Type != elf.PT_LOAD || addr < p.Vaddr || addr-p.Vaddr > p.Filesz || n > p.Filesz-(addr-p.Vaddr) {
			continue
		}
		b := make([]byte, n)
		if _, err := p.ReadAt(b, int64(addr-p.Vaddr)); err != nil {
			return nil, err
		}
		return b, nil
	}
	return nil, fmt.Errorf("the %d bytes at %#x are in no loadable segment's file bytes", n, addr)
}

// compareSources judges an agent build's source against the running hpcburst's: SourceSame, SourceDiffers, or
// SourceUnknown when either names no source or the two name none in common.
func compareSources(agent, host buildSource) string {
	if !agent.known() || !host.known() {
		return SourceUnknown
	}
	var a, h string
	switch {
	case agent.revision != "" && host.revision != "":
		a, h = agent.revision, host.revision
	case agent.version != "" && host.version != "":
		a, h = agent.version, host.version
	default:
		return SourceUnknown
	}
	switch {
	case a != h || agent.modified != host.modified:
		return SourceDiffers
	case agent.modified:
		return SourceUnknown // two modified trees of one commit: their changes cannot be compared
	}
	return SourceSame
}

// judgeAgentSources sets the Source and SourceVerdict of each agent build of rep that is OK, and rep.Hpcburst and
// rep.Degraded, against host, the running hpcburst's source. It adds no problem. A build from another source is
// degraded; so is one with no source beside an hpcburst that carries a version (the science agent's ruling on #944,
// option B), since the builds of that hpcburst's release carry it, and a stamp that cannot be read is no source,
// never a guess. Beside an hpcburst with no version either, a build with no source is unknown and changes nothing.
func judgeAgentSources(rep *AgentBuilds, dir string, host buildSource) {
	rep.hpcburstVersion = host.version
	var differ, none []string // each differing source, in the order of rep.Archs; the builds with no source
	by := map[string][]string{}
	for i := range rep.Archs {
		a := &rep.Archs[i].Agent
		if !a.OK {
			continue
		}
		rep.Hpcburst = host.String()
		src := agentSource(filepath.Join(dir, a.Name))
		a.Source, a.SourceVerdict = src.String(), compareSources(src, host)
		switch {
		case a.SourceVerdict == SourceDiffers:
			if _, seen := by[a.Source]; !seen {
				differ = append(differ, a.Source)
			}
			by[a.Source] = append(by[a.Source], a.Name)
		case !src.known() && host.version != "":
			none = append(none, a.Name)
		}
	}
	var says []string
	if len(differ) > 0 {
		parts := make([]string, len(differ))
		for i, s := range differ {
			parts[i] = s + " (" + strings.Join(by[s], ", ") + ")"
		}
		says = append(says, "agent builds from "+strings.Join(parts, " and ")+", this hpcburst is "+rep.Hpcburst)
	}
	if len(none) > 0 {
		says = append(says, "agent builds have no source ("+strings.Join(none, ", ")+"); this hpcburst is "+rep.Hpcburst)
	}
	rep.Degraded = strings.Join(says, "; ")
}

// buildAgentsFix is the command that builds the agent for cpuArch into dir ("" builds every cpuArch), given this
// hpcburst's version when it carries one, so that the build carries it and status finds it from this hpcburst's
// source.
func buildAgentsFix(dir, cpuArch, hpcburstVersion string) string {
	cmd := "hack/build-agents.sh "
	if hpcburstVersion != "" {
		cmd += "--version " + ShellQuote(hpcburstVersion) + " "
	}
	cmd += ShellQuote(dir)
	if cpuArch != "" {
		cmd += " " + cpuArch
	}
	return cmd
}

// buildSourceWarning is up's and upgrade's warning when the agent builds are degraded (judgeAgentSources): they warn
// and go on, never refuse. "" when they are not.
func buildSourceWarning(ab *AgentBuilds) string {
	if ab == nil || ab.Degraded == "" {
		return ""
	}
	return "warning: " + ab.Degraded + "; the host runs, and its Allocations are staged with those builds: put this hpcburst's agent builds in " +
		ShellQuote(ab.Dir) + " (the release archive's agent-builds/, or " + buildAgentsFix(ab.Dir, "", ab.hpcburstVersion) + "), then run hpcburst status"
}

// warnOfBuildSources adds buildSourceWarning, when there is one, to warnings and logs it.
func warnOfBuildSources(ab *AgentBuilds, warnings *[]string, log io.Writer) {
	if w := buildSourceWarning(ab); w != "" {
		*warnings = append(*warnings, w)
		logf(log, "%s", w)
	}
}
