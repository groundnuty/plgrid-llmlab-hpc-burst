package launcher

// The options of the last start that succeeded, kept so that a stopped stack can be resumed
// (HBEP-11, Single-user host, the launcher: "keeps the last start's options, and resumes from
// them"; open question 9; #834). The launcher's record (state.json) is written as k3s is spawned,
// before readiness, so it can describe a start that never finished, and down deletes it
// (clearRecord). last-up.json is neither: only an up whose host is ready and whose controllers have
// started, or an upgrade that did, writes it, and down, a crash, a stale record's replacement and a
// start that fails leave it as it is.
//
// It holds no k3s release: each start resolves that by the store's version rule (startVersion),
// so a resume after an upgrade or a restore starts the release the store was last written by.
//
// Since schema 2 it also holds the digests of the build the start ran (builddigests.go; HBEP-11, amended
// 2026-12-29, a build-only upgrade): the next upgrade compares them to tell a new build of the framework from the
// same one, and up warns when it starts another build. A schema-1 file is still read, as one with no digests, which
// counts as a changed build.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventlog"
)

// lastUpSchema is the version of last-up.json's layout this launcher writes: 2 adds the build's digests
// (Builds). It still reads lastUpSchemaNoBuilds, as a file without digests.
const (
	lastUpSchema         = 2
	lastUpSchemaNoBuilds = 1
)

// LastUpFileName is the file, in the state directory, that keeps the last successful start's
// options.
const LastUpFileName = "last-up.json"

// ErrNoLastUp is ReadLastUp's error for a state directory with no last-up.json: a stack that never
// started successfully, or one last started before the file existed, has nothing to resume.
var ErrNoLastUp = errors.New("no " + LastUpFileName + ": this stack has no successful start to resume")

// LastUp is the options a start that succeeded ran with, as up --resume gives them back to up.
// Every path is absolute, since a resume may run from another working directory (a systemd unit).
type LastUp struct {
	Schema    int       `json:"schema"`
	WrittenBy string    `json:"written_by"` // "up" or "upgrade"
	WrittenAt time.Time `json:"written_at"`

	BinDir   string `json:"bin_dir"`
	PortBase int    `json:"port_base"`
	Nice     int    `json:"nice,omitempty"`
	Front    Front  `json:"front"`
	// FrontAddrExternal is up --front-addr-external: a direct-mode front address this host can't
	// see on its interfaces (a NAT or floating address), accepted by the preflight.
	FrontAddrExternal bool `json:"front_addr_external,omitempty"`

	// ControllerBin and FrpsBin are empty when none ran: a resume then starts none (ExactBinaries),
	// never the default found beside hpcburst or under the binary directory.
	ControllerBin  string          `json:"controller_bin,omitempty"`
	FrontConfig    string          `json:"front_config,omitempty"`
	FrontBin       string          `json:"front_bin,omitempty"`
	FrpsBin        string          `json:"frps_bin,omitempty"`
	RelayKeeper    bool            `json:"relay_keeper,omitempty"`
	BulkPath       bool            `json:"bulk_path,omitempty"`
	InstanceRouter string          `json:"instance_router,omitempty"`
	EventLog       *EventLogConfig `json:"event_log,omitempty"`

	// Builds are the digests of the build the start ran (schema 2). Nil in a schema-1 file, and in one whose start
	// could not read them: either counts as a changed build. They are a record of what ran, not an option, and up
	// --resume does not use them.
	Builds *BuildDigests `json:"builds,omitempty"`
}

func (l layout) lastUpFile() string { return filepath.Join(l.dir, LastUpFileName) }

// lastUpFrom builds the file from the record of a start that succeeded, the binary directory the
// start resolved its k3s binary from, and the one option the record does not hold.
func lastUpFrom(st *State, binDir string, external bool, by string, now time.Time) (LastUp, error) {
	abs, err := filepath.Abs(binDir)
	if err != nil {
		return LastUp{}, fmt.Errorf("the binary directory %q: %w", binDir, err)
	}
	front := st.Front
	if front.KeyPath != "" {
		if front.KeyPath, err = filepath.Abs(front.KeyPath); err != nil {
			return LastUp{}, fmt.Errorf("the front's key %q: %w", st.Front.KeyPath, err)
		}
	}
	lu := LastUp{
		Schema: lastUpSchema, WrittenBy: by, WrittenAt: now.UTC(),
		BinDir: abs, PortBase: st.Ports.Base(), Nice: st.Nice, Front: front, FrontAddrExternal: external,
		RelayKeeper: st.RelayKeeper, BulkPath: st.BulkPath, InstanceRouter: st.InstanceRouter,
	}
	if st.Controllers != nil {
		lu.ControllerBin = st.Controllers.Binary
	}
	if st.FrontRun != nil {
		lu.FrontConfig, lu.FrontBin = st.FrontRun.Config, st.FrontRun.Binary
	}
	if st.Frps != nil {
		lu.FrpsBin = st.Frps.Binary
	}
	if st.EventLog != nil {
		c := *st.EventLog
		lu.EventLog = &c
	}
	return lu, lu.check()
}

// check refuses a file that up could not run from: another schema, no binary directory or port
// base, or a path that is not absolute; and digests in a schema-1 file, or digests that are not sha256.
func (lu LastUp) check() error {
	if lu.Schema != lastUpSchema && lu.Schema != lastUpSchemaNoBuilds {
		return fmt.Errorf("schema %d, this launcher reads schemas %d and %d", lu.Schema, lastUpSchemaNoBuilds, lastUpSchema)
	}
	if lu.Builds != nil {
		if lu.Schema == lastUpSchemaNoBuilds {
			return fmt.Errorf("schema %d holds no builds", lastUpSchemaNoBuilds)
		}
		if err := lu.Builds.check(); err != nil {
			return err
		}
	}
	if lu.PortBase <= 0 {
		return fmt.Errorf("port base %d", lu.PortBase)
	}
	for name, p := range map[string]string{"bin_dir": lu.BinDir, "controller_bin": lu.ControllerBin, "front_config": lu.FrontConfig, "front_bin": lu.FrontBin, "frps_bin": lu.FrpsBin, "front.key_path": lu.Front.KeyPath} {
		if name == "bin_dir" && p == "" {
			return errors.New("no bin_dir")
		}
		if p != "" && !filepath.IsAbs(p) {
			return fmt.Errorf("%s %q is not an absolute path", name, p)
		}
	}
	if lu.EventLog != nil {
		if err := lu.EventLog.Validate(); err != nil {
			return fmt.Errorf("event_log: %w", err)
		}
	}
	return nil
}

// saveLastUp writes the file atomically, mode 600.
func (l layout) saveLastUp(lu LastUp) error {
	if err := lu.check(); err != nil {
		return fmt.Errorf("%s: %w", l.lastUpFile(), err)
	}
	b, err := json.MarshalIndent(lu, "", "  ")
	if err != nil {
		return err
	}
	return eventlog.WriteFileAtomic(l.lastUpFile(), append(b, '\n'), 0o600)
}

// readLastUp reads and checks the file; ErrNoLastUp when there is none.
func (l layout) readLastUp() (*LastUp, error) {
	b, err := os.ReadFile(l.lastUpFile())
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%s: %w", l.dir, ErrNoLastUp)
	}
	if err != nil {
		return nil, err
	}
	var lu LastUp
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&lu); err != nil {
		return nil, fmt.Errorf("%s is not a valid record of a start (%w)", l.lastUpFile(), err)
	}
	if err := lu.check(); err != nil {
		return nil, fmt.Errorf("%s: %w", l.lastUpFile(), err)
	}
	return &lu, nil
}

// ReadLastUp reads the state directory's last-up.json; ErrNoLastUp (wrapped) when there is none.
func ReadLastUp(stateDir string) (*LastUp, error) {
	l, err := newLayout(stateDir)
	if err != nil {
		return nil, err
	}
	return l.readLastUp()
}

// Options gives the start's options back as up takes them. Version is empty, so the store's
// version rule picks the release; ManifestsDir is empty, since the objects it applied live in the
// store. The caller sets the per-call options (ReadyTimeout, MinFree, Log) and Preflight.
func (lu LastUp) Options(stateDir string) UpOptions {
	o := UpOptions{
		StateDir: stateDir, BinDir: lu.BinDir, PortBase: lu.PortBase, Front: lu.Front, Nice: lu.Nice,
		FrontAddrExternal: lu.FrontAddrExternal,
		ControllerBin:     lu.ControllerBin, FrontConfig: lu.FrontConfig, FrontBin: lu.FrontBin, FrpsBin: lu.FrpsBin,
		RelayKeeper: lu.RelayKeeper, BulkPath: lu.BulkPath, InstanceRouter: lu.InstanceRouter,
		ExactBinaries: true,
	}
	if lu.EventLog != nil {
		o.EventLog = true
		o.EventLogEventsCap = ByteSize(lu.EventLog.Caps.Events)
		o.EventLogUsageCap = ByteSize(lu.EventLog.Caps.Usage)
		o.EventLogFloor = ByteSize(lu.EventLog.Floor)
	}
	return o
}

// keepLastUp writes the file after a start that succeeded, with the digests of the build it ran, and
// turns a failure into a warning: the stack is up, and only a later resume or upgrade needs the file.
// Digests that can't be read leave the file without them, with a warning: the next upgrade then counts
// the build as changed.
func (l layout) keepLastUp(st *State, binDir string, external bool, by string, log io.Writer) string {
	lu, err := lastUpFrom(st, binDir, external, by, time.Now())
	if err != nil {
		w := fmt.Sprintf("warning: the options of this start were not kept for up --resume: %v", err)
		logf(log, "%s", w)
		return w
	}
	var w string
	if lu.Builds, err = currentBuildOf(l, st); err != nil {
		w = fmt.Sprintf("warning: the digests of this start's build were not kept in %s (%v): the next upgrade counts the build as changed, and the next up warns", LastUpFileName, err)
		logf(log, "%s", w)
	}
	if err := l.saveLastUp(lu); err != nil {
		w = fmt.Sprintf("warning: the options of this start were not kept for up --resume: %v", err)
		logf(log, "%s", w)
	}
	return w
}

// exactControllerBin is the controller binary a start runs: the resolved one, except on a resume
// (ExactBinaries) whose last start ran none, where it is none, whatever is found beside hpcburst.
func exactControllerBin(o UpOptions, resolved string) string {
	if o.ExactBinaries && o.ControllerBin == "" {
		return ""
	}
	return resolved
}

// wantsFrps is whether a start with controllers looks for frps: always, except on a resume whose
// last start ran none.
func wantsFrps(o UpOptions) bool { return !(o.ExactBinaries && o.FrpsBin == "") }
