package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// UpgradeOptions are the inputs of Upgrade.
type UpgradeOptions struct {
	StateDir string
	BinDir   string
	// To is the target k3s release; empty is the running release, which only an upgrade whose build changed keeps
	// (HBEP-11, amended 2026-12-29, a build-only upgrade).
	To string
	// ManifestsDir is upgrade --manifests: applied once the new host is ready and before the controllers start, as
	// up applies it, with the steps of up that follow it (the CRD deletion guard, the agents' access, the global
	// approval policy, the controllers' CRDs, and the agent builds' check last). An upgrade whose build changed
	// needs it: without it the upgrade is refused before anything stops.
	ManifestsDir string
	Grace        time.Duration
	ReadyTimeout time.Duration
	Log          io.Writer

	// supervisorArgv, set by tests only, replaces the supervisor's command line.
	supervisorArgv []string
	// CheckFrontKeys reads the client keys file the front's configuration names with the front's own
	// loader (cmd/hpcburst fills it from internal/front; ResolveKeysFile resolves a relative path). With a
	// front recorded, an error refuses the upgrade before anything stops, so that an upgrade never stops a
	// front that serves its last good set to start one that would fail (HBEP-11; #834, amended 2026-12-29).
	CheckFrontKeys func(config, stateDir string) error
	// FrontClientAddr is StatusOptions.FrontClientAddr for the health check before the upgrade.
	FrontClientAddr func(config string) (string, error)

	// disk, set by tests only, replaces the reads of the free space and the sizes behind the event
	// log's floor (nil reads the file system).
	disk diskReader
	// ops, set by tests only, replaces the steps that reach k3s (nil is realUpgradeOps).
	ops upgradeOps
}

// noFrpsUpgradeWarning is printed when upgrade keeps a host whose record runs the controllers
// without frps (one that an earlier release started, or one up found no frps for): upgrade runs
// what the record names and resolves no binary.
const noFrpsUpgradeWarning = "warning: the host runs the controllers without frps, and upgrade keeps what it runs: Instances cannot open their dial-home tunnels (HBEP-6); to run frps, hpcburst down, then up with --frps-bin or frp-" + DefaultFrpVersion + "/frps in --bin-dir"

// frpsMissing reports whether the record runs the controllers but no frps.
func (s *State) frpsMissing() bool { return s.Controllers != nil && s.Frps == nil }

// UpgradeReport is the outcome of an upgrade.
type UpgradeReport struct {
	From         string       `json:"from"`
	To           string       `json:"to"`
	Backup       string       `json:"backup"`
	Verification Verification `json:"verification"`
	StopMS       int64        `json:"stop_ms"`
	ReadyMS      int64        `json:"ready_ms"`
	StopToReady  int64        `json:"stop_to_ready_ms"`
	RSSMiB       float64      `json:"rss_mib"`
	Warnings     []string     `json:"warnings,omitempty"`
	// ControllerIdentities are the identities issued for the controllers and the front before the supervisor
	// started again (controller_identities.go); never the tokens. Empty when no controllers run.
	ControllerIdentities []ControllerIdentity `json:"controller_identities,omitempty"`
	// BuildChanged names what of the build differs from the one the last successful start kept (buildChange):
	// empty when the build is the same.
	BuildChanged []string `json:"build_changed,omitempty"`
	// Applied is how many objects --manifests applied; AgentBuilds is the check of the agent builds made last,
	// when --manifests was given and the controllers run. When it finds a problem, Upgrade returns this report
	// together with an *AgentBuildsError, and the host keeps running.
	Applied     int          `json:"manifests_applied,omitempty"`
	AgentBuilds *AgentBuilds `json:"agent_builds,omitempty"`
}

// Upgrade moves a running host one step up (the next minor, or a newer patch of the same minor), or
// onto a new build of the framework on the same release: it snapshots every object, stops the host,
// backs the store and the agent builds up, starts the new binary on the same data directory, and
// compares the objects. It reports the comparison; a host that lost or changed an object fails the
// upgrade, though it is left running so the damage can be inspected. With --manifests it then runs
// up's steps that depend on the build, in up's order, before the controllers start again. Every
// refusal comes before anything stops.
func Upgrade(ctx context.Context, o UpgradeOptions) (*UpgradeReport, error) {
	l, err := newLayout(o.StateDir)
	if err != nil {
		return nil, err
	}
	if o.Grace <= 0 {
		o.Grace = DefaultGrace
	}
	if o.ReadyTimeout <= 0 {
		o.ReadyTimeout = DefaultReadyTimeout
	}
	ops := o.ops
	if ops == nil {
		ops = realUpgradeOps{}
	}
	unlock, err := l.lockState()
	if err != nil {
		return nil, err
	}
	defer unlock()
	st, err := l.loadState()
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, fmt.Errorf("%w (%s): start one with hpcburst up", errNotRunning, l.dir)
	}
	// The front's keys file, before anything else is read or stopped (HBEP-11).
	if st.FrontRun != nil && o.CheckFrontKeys != nil {
		if err := o.CheckFrontKeys(st.FrontRun.Config, l.dir); err != nil {
			return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: %w", err)
		}
	}
	// An existing stack id that cannot be read, or is malformed, is a refusal; a new one is written only before the
	// host is replaced, after every refusal (stackid.go).
	if _, err := l.readStackID(); err != nil {
		return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: %w", err)
	}
	sv, err := l.loadStoreVersion()
	if err != nil {
		return nil, err
	}
	if sv == nil {
		return nil, fmt.Errorf("%s is missing: there is no record of the k3s release that wrote the store, so no upgrade step can be checked", l.storeVersionFile())
	}
	if sv.Version != st.Version {
		return nil, fmt.Errorf("the host runs k3s %s, but the store is recorded as written by %s; refusing to upgrade a host in that state", st.Version, sv.Version)
	}
	from, err := ParseVersion(sv.Version)
	if err != nil {
		return nil, err
	}
	// The target is the pinned release --to names, or the running one; judged before the binary is opened.
	target := o.To
	if target == "" {
		target = sv.Version
	}
	to, err := pinnedVersion(target)
	if err != nil {
		return nil, err
	}
	// The build, by content: hpcburst itself, the controller and the front at the paths the record names (an upgrade
	// never resolves them again), and the agent builds, against what the last successful start kept.
	now, err := currentBuildOf(l, st)
	if err != nil {
		return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: the digests of the build could not be read: %w", err)
	}
	prev, prevErr := l.readLastUp()
	changed := buildChange(prev, prevErr, now)
	if err := checkUpgradePath(from, to, len(changed) > 0); err != nil {
		return nil, err
	}
	if len(changed) > 0 && o.ManifestsDir == "" {
		return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: the build changed since the last successful start (%s), and an upgrade that changes the build takes --manifests DIR, the new build's CRDs (config/crd), which it applies once k3s is back and before the controllers start, as up does; re-applying unchanged CRDs is harmless", strings.Join(changed, ", "))
	}
	// A manifests directory that does not decode refuses the upgrade here, not once the new host runs without its
	// controllers.
	if o.ManifestsDir != "" {
		if _, err := readManifests(o.ManifestsDir); err != nil {
			return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: --manifests: %w", err)
		}
	}
	// The backup copies the agent builds that ran, the copy the last successful start kept (ranbuilds.go), so that a
	// restore puts back the agents the running controllers started with, though new ones are in place by now. With no
	// usable copy (a host started before it was kept, a damaged copy, or one that lacks a build the stack needs), it
	// copies the live builds instead, which are the new ones when they changed: said, not left to be found after a
	// rollback.
	ran, ranErr := l.readRanBuilds()
	// A copy that lacks a build the stack needs at the upgrade is no usable copy (team-lead's ruling of 29 Dec
	// 2026): its backup could restore to builds missing. It is removed before the host stops, below, so that the
	// backup copies the live builds instead.
	dropRan := false
	if ran != nil {
		needed, neededErr := ops.neededBuilds(ctx, l, st)
		if why := ranCopyUnusable(ran, needed, neededErr); why != "" {
			ran, ranErr, dropRan = nil, errors.New(why), true
		}
	}
	backupSrc, refresh := l.ranBuildsDir(), true
	var agentWarning string
	if ran == nil {
		backupSrc = l.agentBuildsDir()
		if !(prevErr == nil && prev.Builds != nil && maps.Equal(prev.Builds.AgentBuilds, now.AgentBuilds)) {
			why := "no copy of the agent builds that ran is kept (the host was started before it was)"
			if ranErr != nil {
				why = fmt.Sprintf("the copy of the agent builds that ran can't be used (%v)", ranErr)
			}
			agentWarning = "warning: " + why + ", and the agent builds changed since the last successful start, or can't be compared, so this upgrade's backup copies them as they are now: a restore of it puts these builds back, not the ones the running controllers started with; to roll the agent builds back too, put the earlier ones back after the restore (hack/build-agents.sh --version <the earlier version>, hack/fetch-frp.sh --agent-builds)"
		}
	} else {
		refresh = !maps.Equal(ran.AgentBuilds, now.AgentBuilds)
	}
	bin, err := ops.resolveBinary(o.BinDir, to.String())
	if err != nil {
		return nil, err
	}
	defer bin.Close()
	if err := checkGrace(st, o.Grace); err != nil {
		return nil, err
	}
	// The space, refused before anything stops: the backup of the API store (its files and the server token, as
	// backupStore will copy them) and the agent builds' two copies (the backup's, and the refreshed copy of the builds
	// that ran when they changed) must fit and leave the floor: without the durable log, log rotation's, the larger of
	// 256 MiB and 1% of the file system (checkUpgradeCopiesFit); with it, the upgrade also replaces its copy of the
	// log's store, and the log's floor counts all of it (HBEP-8, Retention, In the durable log; HBEP-11, amended
	// 2026-12-30).
	disk := o.disk
	if disk == nil {
		disk = osDisk{}
	}
	copies, err := buildCopiesFor(l, backupSrc, refresh)
	if err != nil {
		return nil, err
	}
	if copies.store, err = storeBackupSize(l); err != nil {
		return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: the size of the store's backup: %w", err)
	}
	if st.EventLog != nil {
		if err := checkUpgradeFloor(disk, l, *st.EventLog, copies); err != nil {
			return nil, err
		}
	} else if err := checkUpgradeCopiesFit(disk, l, copies); err != nil {
		return nil, err
	}
	// Only a healthy host is upgraded: the snapshot below needs the API, and a host that is
	// already sick would make the comparison meaningless.
	if err := ops.health(ctx, StatusOptions{StateDir: l.dir, FrontClientAddr: o.FrontClientAddr}); err != nil {
		return nil, err
	}
	// The controllers' certificate pair is kept, and checked before the old host is stopped: a pair
	// that has since been broken is found while nothing has changed.
	if st.Controllers != nil {
		if err := ensureAgentEndpointPair(l.host(st.Ports), o.Log); err != nil {
			return nil, err
		}
	}
	if st.BulkPath {
		if err := ensureBulkCert(l.host(st.Ports), o.Log); err != nil {
			return nil, err
		}
	}
	before, err := ops.snapshot(ctx, l, st.Ports)
	if err != nil {
		return nil, fmt.Errorf("snapshot of the objects before the upgrade: %w", err)
	}
	if len(changed) > 0 {
		logf(o.Log, "upgrading %s to %s, with a changed build (%s): %d objects recorded", st.Version, bin.Version, strings.Join(changed, ", "), len(before))
		if agentWarning != "" {
			logf(o.Log, "%s", agentWarning)
		}
	} else {
		logf(o.Log, "upgrading %s to %s: %d objects recorded", st.Version, bin.Version, len(before))
	}

	if dropRan {
		if _, err := l.dropRanBuilds(); err != nil {
			return nil, fmt.Errorf("refusing to upgrade, nothing was stopped: the copy of the agent builds that ran can't be used (%v), and could not be removed: %w", ranErr, err)
		}
	}
	nst, backup, stopDur, readyAt, err := replaceHost(ctx, l, st, bin, ops, o.Grace, o.ReadyTimeout, o.Log)
	if err != nil {
		return nil, err
	}
	// replaceHost stopped the supervisor with the old host. The new record keeps what it ran, the
	// controllers and the front (issue #64), from its first write on (replaceHost), so a status
	// taken from here on says they are missing until they are started again, and the new
	// supervisor runs the same set.
	rep := &UpgradeReport{From: st.Version, To: nst.Version, Backup: backup, StopMS: stopDur.Milliseconds(), ReadyMS: readyAt.Milliseconds(), BuildChanged: changed}
	if agentWarning != "" {
		rep.Warnings = append(rep.Warnings, agentWarning)
	}
	if nst.frpsMissing() {
		rep.Warnings = append(rep.Warnings, noFrpsUpgradeWarning) // replaceHost has logged it
	}
	rep.StopToReady = stopDur.Milliseconds() + readyAt.Milliseconds()
	if rss, err := rssMiB([]int{nst.Procs[0].PID}); err == nil {
		rep.RSSMiB = rss
	}
	after, err := ops.snapshot(ctx, l, nst.Ports)
	if err != nil {
		return rep, fmt.Errorf("snapshot of the objects after the upgrade: %w", err)
	}
	rep.Verification = compareSnapshots(before, after)
	if !rep.Verification.OK() {
		return rep, fmt.Errorf("the upgrade lost or changed objects: kept %d of %d, missing %v, changed %v (the new host is running; the backup is %s)",
			rep.Verification.Kept, rep.Verification.Before, rep.Verification.Missing, rep.Verification.Changed, backup)
	}
	// The new build's steps, after the comparison (they write to the store, and the comparison is of what the
	// upgrade itself kept) and before the controllers, in up's order: the manifests, the CRD deletion guard, the
	// agents' access, the global approval policy, then the controllers' CRDs (HBEP-11, amended 2026-12-29). A
	// failure leaves the new host running without its controllers, as a failed start of the controllers does.
	if o.ManifestsDir != "" {
		if err := upgradeBuildSteps(ctx, l, nst, o, ops, rep); err != nil {
			return rep, fmt.Errorf("the new host is running and kept every object, but the controllers were not started: %w (fix it and run hpcburst down, then up with --manifests %s; or go back: hpcburst down, then hpcburst restore --backup %s)", err, o.ManifestsDir, backup)
		}
	}
	// The controllers start again only after the comparison: they write to the store, and the
	// comparison is of what the upgrade itself kept.
	if nst.Controllers != nil {
		argv := o.supervisorArgv
		if argv == nil {
			if argv, err = supervisorArgv(l); err != nil {
				return rep, err
			}
		}
		// The controllers' identities first, as up does: a host that an earlier release started has neither the
		// roles nor the kubeconfigs, and the controller is told to read its own (controller_identities.go).
		ids, err := startControllerSupervisor(ctx, l, nst, argv, superviseStartTimeout, o.Log)
		rep.ControllerIdentities = ids
		if err != nil {
			return rep, fmt.Errorf("the new host is running and kept every object, but the controllers did not start again (hpcburst down, then up): %w", err)
		}
		// The restarted log can be held back for space although the upgrade passed its floor: that
		// floor counts the store and the previous copy, not what the streams can still grow, which
		// the start gate counts too. So upgrade warns as up does, rather than saying nothing (Fable's
		// review of #639).
		if nst.EventLog != nil {
			if _, w := eventLogStartWarning(l); w != "" {
				rep.Warnings = append(rep.Warnings, w)
				logf(o.Log, "%s", w)
			}
		}
	}
	// The upgrade succeeded: its options are kept for up --resume, as an up's are, with the new build's
	// digests (HBEP-11, the launcher).
	if w := l.keepUpgradeLastUp(nst, o.BinDir, o.Log); w != "" {
		rep.Warnings = append(rep.Warnings, w)
	}
	// Last, as up checks them, with the host and its controllers up: a problem with the agent builds is not a
	// failed upgrade, and the host keeps running. With no --manifests no check runs, and the build is the one the
	// last start ran.
	var buildsErr error
	if o.ManifestsDir != "" && nst.Controllers != nil {
		rep.AgentBuilds, buildsErr = ops.checkBuilds(ctx, l, nst.Ports)
		// As up: an agent build from another source than this hpcburst's is warned about, never refused.
		warnOfBuildSources(rep.AgentBuilds, &rep.Warnings, o.Log)
	}
	// The copy of the agent builds that ran follows the check: refreshed when it passed, removed when it failed
	// (ranbuilds.go).
	if nst.Controllers != nil {
		if w := l.ranBuildsAfterCheck(buildsErr, o.Log); w != "" {
			rep.Warnings = append(rep.Warnings, w)
		}
	}
	return rep, buildsErr
}

// upgradeBuildSteps are the steps of up that depend on the build, run by an upgrade with --manifests once the new
// host is ready and has kept every object, in up's order (up.go): the manifests, the CRD deletion guard and its
// enforcement, the admission policies and the agents' roles, the global approval policy, and, when controllers run,
// the CRDs they watch.
func upgradeBuildSteps(ctx context.Context, l layout, nst *State, o UpgradeOptions, ops upgradeOps, rep *UpgradeReport) error {
	n, err := ops.applyManifests(ctx, l, nst.Ports, o.ManifestsDir, o.Log)
	if err != nil {
		return fmt.Errorf("the manifests of %s: %w", o.ManifestsDir, err)
	}
	rep.Applied = n
	if err := ops.installGuard(ctx, l, nst.Ports, o.Log); err != nil {
		return fmt.Errorf("the CRD deletion guard: %w", err)
	}
	writes, err := ops.installAgentAccess(ctx, l, nst.Ports, o.Log)
	if err != nil {
		return fmt.Errorf("the admission policies and agent roles: %w", err)
	}
	if !writes {
		rep.Warnings = append(rep.Warnings, agentWritesOffWarning)
		logf(o.Log, "%s", agentWritesOffWarning)
	}
	outcome, err := ops.ensureApprovalPolicy(ctx, l, nst.Ports, o.Log)
	if err != nil {
		return fmt.Errorf("the global approval policy: %w", err)
	}
	if outcome == GlobalPolicyNoCRD {
		rep.Warnings = append(rep.Warnings, noApprovalPolicyCRDWarning)
		logf(o.Log, "%s", noApprovalPolicyCRDWarning)
	}
	if nst.Controllers != nil {
		if err := ops.checkControllerCRDs(ctx, l, nst.Ports, nst.Controllers.Binary); err != nil {
			return fmt.Errorf("the controllers' CRDs: %w", err)
		}
	}
	return nil
}

// keepUpgradeLastUp keeps a successful upgrade's options. The record holds all of them but
// --front-addr-external, which the previous last-up.json carries, if there is one. The record keeps
// --front-key as the first up was given it, which may be relative to that up's working directory:
// the previous file holds it made absolute there, so a relative key is taken from it, never resolved
// against the upgrade's own working directory. With no previous file, a relative key can't be
// resolved, and the options are not kept, with a warning.
func (l layout) keepUpgradeLastUp(nst *State, binDir string, log io.Writer) string {
	external := false
	st := *nst
	prev, err := l.readLastUp()
	if err == nil {
		external = prev.FrontAddrExternal
	}
	if st.Front.KeyPath != "" && !filepath.IsAbs(st.Front.KeyPath) {
		if err != nil {
			w := fmt.Sprintf("warning: the options of this upgrade were not kept for up --resume: the front's key %q is relative to the first up's working directory, which no last-up.json records; run up with an absolute --front-key once", st.Front.KeyPath)
			logf(log, "%s", w)
			return w
		}
		st.Front.KeyPath = prev.Front.KeyPath
	}
	return l.keepLastUp(&st, binDir, external, "upgrade", log)
}

// hostOps stops and starts a host. Tests replace it to check the order of an upgrade's steps.
type hostOps interface {
	stop(ctx context.Context, st *State, grace time.Duration, log io.Writer) error
	start(ctx context.Context, spec launchSpec, front Front, timeout time.Duration, log io.Writer) (*State, time.Duration, error)
}

type realHost struct{}

func (realHost) stop(ctx context.Context, st *State, grace time.Duration, log io.Writer) error {
	_, err := stopRecorded(ctx, st, grace, log)
	return err
}

func (realHost) start(ctx context.Context, spec launchSpec, front Front, timeout time.Duration, log io.Writer) (*State, time.Duration, error) {
	st, _, readyAt, err := startAndWait(ctx, spec, front, timeout, log)
	return st, readyAt, err
}

// upgradeOps are the steps of an upgrade that reach k3s or its binary: stopping and starting the host, the health
// check and the snapshots, and up's steps that depend on the build. Tests replace them to check which steps run, in
// which order, with no k3s; the controllers' start has its own seam (supervisorStartSteps).
type upgradeOps interface {
	hostOps
	resolveBinary(binDir, version string) (Binary, error)
	health(ctx context.Context, so StatusOptions) error
	snapshot(ctx context.Context, l layout, ports Ports) (Snapshot, error)
	applyManifests(ctx context.Context, l layout, ports Ports, dir string, log io.Writer) (int, error)
	installGuard(ctx context.Context, l layout, ports Ports, log io.Writer) error
	installAgentAccess(ctx context.Context, l layout, ports Ports, log io.Writer) (writes bool, err error)
	ensureApprovalPolicy(ctx context.Context, l layout, ports Ports, log io.Writer) (string, error)
	checkControllerCRDs(ctx context.Context, l layout, ports Ports, ctrlBin string) error
	checkBuilds(ctx context.Context, l layout, ports Ports) (*AgentBuilds, error)
	// neededBuilds is the agent builds the stack needs: the set the builds check reads (neededBuildNames).
	neededBuilds(ctx context.Context, l layout, st *State) ([]string, error)
}

// realUpgradeOps runs each step against the host's k3s, with the functions up runs.
type realUpgradeOps struct{ realHost }

func (realUpgradeOps) resolveBinary(binDir, version string) (Binary, error) {
	return ResolveBinary(binDir, version)
}

func (realUpgradeOps) health(ctx context.Context, so StatusOptions) error {
	sr, err := Status(ctx, so)
	if err != nil {
		return err
	}
	if sr.Health != Healthy {
		return fmt.Errorf("the host is %s (%v); fix it or stop it before upgrading", sr.Health, sr.Reasons)
	}
	return nil
}

func (realUpgradeOps) snapshot(ctx context.Context, l layout, ports Ports) (Snapshot, error) {
	cfg, err := restConfig(l.kubeconfig(), ports, 60*time.Second)
	if err != nil {
		return nil, err
	}
	return TakeSnapshot(ctx, cfg)
}

func (realUpgradeOps) applyManifests(ctx context.Context, l layout, ports Ports, dir string, log io.Writer) (int, error) {
	cfg, err := restConfig(l.kubeconfig(), ports, 30*time.Second)
	if err != nil {
		return 0, err
	}
	return ApplyManifests(ctx, cfg, dir, log)
}

func (realUpgradeOps) installGuard(ctx context.Context, l layout, ports Ports, log io.Writer) error {
	cfg, err := restConfig(l.kubeconfig(), ports, 30*time.Second)
	if err != nil {
		return err
	}
	if err := InstallGuard(ctx, cfg, log); err != nil {
		return err
	}
	return WaitGuardEnforced(ctx, cfg, log)
}

func (realUpgradeOps) installAgentAccess(ctx context.Context, l layout, ports Ports, log io.Writer) (bool, error) {
	cfg, err := restConfig(l.kubeconfig(), ports, 30*time.Second)
	if err != nil {
		return false, err
	}
	return InstallAgentAccess(ctx, cfg, log, AgentAccessOptions{})
}

func (realUpgradeOps) ensureApprovalPolicy(ctx context.Context, l layout, ports Ports, log io.Writer) (string, error) {
	cfg, err := restConfig(l.kubeconfig(), ports, 30*time.Second)
	if err != nil {
		return "", err
	}
	return EnsureGlobalApprovalPolicy(ctx, cfg, log)
}

func (realUpgradeOps) checkControllerCRDs(ctx context.Context, l layout, ports Ports, ctrlBin string) error {
	cfg, err := restConfig(l.kubeconfig(), ports, 30*time.Second)
	if err != nil {
		return err
	}
	return CheckControllerCRDs(ctx, cfg, ctrlBin)
}

func (realUpgradeOps) checkBuilds(ctx context.Context, l layout, ports Ports) (*AgentBuilds, error) {
	return checkBuilds(ctx, l, ports)
}

func (realUpgradeOps) neededBuilds(ctx context.Context, l layout, st *State) ([]string, error) {
	cfg, err := restConfig(l.kubeconfig(), st.Ports, 30*time.Second)
	if err != nil {
		return nil, err
	}
	_, refs, err := listPartitionArchs(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return neededBuildNames(refs, st.InstanceRouter != ""), nil
}

// replaceHost is the part of an upgrade that touches the store, in this order: stop the old host,
// back the store up, record the new release as the store's writer, start the new host. So the
// backup holds the store exactly as the old release left it, and nothing the new release wrote;
// and once the new release may have written the store, the record says so, which leaves a restore
// as the only way back.
func replaceHost(ctx context.Context, l layout, st *State, bin Binary, ops hostOps, grace, timeout time.Duration, log io.Writer) (nst *State, backup string, stopDur, readyAt time.Duration, err error) {
	t0 := time.Now()
	if err := ops.stop(ctx, st, grace, log); err != nil {
		return nil, "", 0, 0, fmt.Errorf("stopping the old host: %w", err)
	}
	stopDur = time.Since(t0)
	// The stack id, once the old host is stopped (so no controller started without one still submits beside it) and
	// before the backup, which records it: a state directory whose first up came before the marker gets its id here
	// (stackid.go).
	if _, err := l.ensureStackID(); err != nil {
		return nil, "", stopDur, 0, fmt.Errorf("the old host is stopped, but the stack id could not be written (nothing was started; hpcburst up starts %s again): %w", st.Version, err)
	}
	backup, err = backupStore(l, st.Version)
	if err != nil {
		return nil, "", stopDur, 0, fmt.Errorf("the old host is stopped, but the store could not be backed up (nothing was started; hpcburst up starts %s again): %w", st.Version, err)
	}
	logf(log, "backed up the store to %s", backup)
	// With the durable log, the copy of its store replaces the previous upgrade's, beside this backup,
	// once the log has stopped (it stops last). A failed copy stops the upgrade here, before the new
	// release is recorded: the live log store is only read.
	if st.EventLog != nil {
		if err := backupEventLog(l, backup, st.Version); err != nil {
			return nil, backup, stopDur, 0, fmt.Errorf("the old host is stopped and the store is backed up to %s, but the event log's store could not be copied, so nothing else was changed (the live log store is untouched; to start the old release %s again, run hpcburst up --event-log, with the same --event-log-* sizes if you gave any): %w", backup, st.Version, err)
		}
		logf(log, "copied the event log's store to %s, beside that backup", l.eventLogCopyDir())
	}
	if err := l.saveStoreVersion(bin.Version.String(), "upgrade"); err != nil {
		return nil, backup, stopDur, 0, fmt.Errorf("the old host is stopped and backed up to %s, but the new release could not be recorded: %w", backup, err)
	}
	// The replacement's first record carries the old host's supervision, so an upgrade interrupted
	// while the new k3s starts leaves a record that still names the controllers and the front.
	spec := launchSpec{l: l, bin: bin, ports: st.Ports, nice: st.Nice, controllers: st.Controllers, frontRun: st.FrontRun, frps: st.Frps}
	// A keeper host comes back as one: the keeper, the controller's socket and the switch back's
	// premise all ride on this (the review of PR 361).
	spec.relayKeeper = st.RelayKeeper
	spec.bulkPath = st.BulkPath
	spec.instanceRouter = st.InstanceRouter
	spec.eventLog = st.EventLog
	if st.frpsMissing() {
		logf(log, "%s", noFrpsUpgradeWarning)
	}
	nst, readyAt, err = ops.start(ctx, spec, st.Front, timeout, log)
	if err != nil {
		return nil, backup, stopDur, 0, fmt.Errorf("the new host did not come up (the host is stopped; the store in %s is recorded as written by %s; to go back to %s, run hpcburst restore --backup %s): %w",
			l.dataDir(), bin.Version, st.Version, backup, err)
	}
	return nst, backup, stopDur, readyAt, nil
}

// backupInfo is backup.json, inside every backup.
type backupInfo struct {
	Version string    `json:"version"` // the k3s release that wrote the store
	TakenAt time.Time `json:"taken_at"`
	Files   []string  `json:"files"`
	// AgentBuilds is the copy of the host's agent-builds directory (HBEP-11, amended 2026-12-29, a build-only
	// upgrade), apart from Files, which an earlier restore checks entry by entry and would refuse it in. Nil in a
	// backup taken before upgrade backed the agent builds up: restore then leaves them as they are, with a warning.
	AgentBuilds *backupAgentBuilds `json:"agent_builds,omitempty"`
	// StackID is the state directory's stack id when the backup was taken, "" in a backup taken before the marker
	// (stackid.go); restore writes or checks it.
	StackID string `json:"stack_id,omitempty"`
}

// backupAgentBuilds lists the agent builds a backup holds, by name, under backupAgentBuildsDir; an empty list is a
// host that had none. From says where they were copied from: "ran", the copy of the agent builds that ran, or "live",
// the agent-builds directory, when no such copy was kept.
type backupAgentBuilds struct {
	Files []string `json:"files"`
	From  string   `json:"from,omitempty"`
}

const (
	backupInfoFile       = "backup.json"
	backupAgentBuildsDir = "agent-builds"
)

// storeFile is one file of the API store that backupStore copies: its name, its path, and its apparent size.
type storeFile struct {
	name, path string
	size       int64
}

// storeFiles lists the files of the API store that backupStore copies: every regular file of data/server/db, with its
// apparent size, which the copy writes whole (copyFileSync streams it). A symbolic link or a directory there is
// neither copied nor counted. A store with no file is an error, as it is for the backup. The upgrade's space check
// sizes the backup from this same list (storeBackupSize), so the two cannot drift apart.
func storeFiles(l layout) ([]storeFile, error) {
	ents, err := os.ReadDir(l.sqliteDir())
	if err != nil {
		return nil, err
	}
	var files []storeFile
	for _, e := range ents {
		if !e.Type().IsRegular() {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			return nil, err
		}
		files = append(files, storeFile{name: e.Name(), path: filepath.Join(l.sqliteDir(), e.Name()), size: fi.Size()})
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no store files found in %s", l.sqliteDir())
	}
	return files, nil
}

// storeBackupSize is the bytes backupStore writes for the API store, which the upgrade's space check counts before
// anything stops: the apparent sizes of storeFiles and of the server token, followed as the copy follows it. It reads
// the store as it is then, running.
func storeBackupSize(l layout) (int64, error) {
	files, err := storeFiles(l)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, f := range files {
		n += f.size
	}
	tok, err := os.Stat(l.tokenFile())
	if err != nil {
		return 0, fmt.Errorf("the server token: %w", err)
	}
	return n + tok.Size(), nil
}

// backupStore copies the store as k3s left it to a new directory under backups/: every file of
// data/server/db (storeFiles), and the server token, without which k3s cannot read a restored store (k3s's
// backup and restore documentation), and the agent builds (backupAgentBuildsTo). Each file is
// streamed and synced to disk, and backup.json names the release that wrote the store. The
// directory gets its final name only once it is complete. The store must not be in use.
func backupStore(l layout, version string) (string, error) {
	// Named by the second and the release; a second backup of the same release in the same second (two upgrades
	// back to back, a build-only upgrade after another) gets a counter, rather than fail after the host has stopped.
	base := filepath.Join(l.backupsDir(), fmt.Sprintf("%s-%s", time.Now().UTC().Format("20060102T150405Z"), version))
	dst := base
	for n := 2; ; n++ {
		_, errDst := os.Lstat(dst)
		_, errTmp := os.Lstat(dst + ".partial")
		if errors.Is(errDst, os.ErrNotExist) && errors.Is(errTmp, os.ErrNotExist) {
			break
		}
		dst = fmt.Sprintf("%s.%d", base, n)
	}
	tmp := dst + ".partial"
	if err := os.MkdirAll(filepath.Join(tmp, "db"), 0o700); err != nil {
		return "", err
	}
	// Listed again here, with the host stopped, not taken from the space check's listing: the store's -wal and -shm
	// files can change between the two.
	files, err := storeFiles(l)
	if err != nil {
		return "", err
	}
	info := backupInfo{Version: version, TakenAt: time.Now().UTC()}
	id, err := l.readStackID()
	if err != nil {
		return "", err
	}
	info.StackID = id
	for _, f := range files {
		if err := copyFileSync(f.path, filepath.Join(tmp, "db", f.name)); err != nil {
			return "", err
		}
		info.Files = append(info.Files, "db/"+f.name)
	}
	if err := copyFileSync(l.tokenFile(), filepath.Join(tmp, "token")); err != nil {
		return "", fmt.Errorf("the server token: %w", err)
	}
	info.Files = append(info.Files, "token")
	// The agent builds that ran with the store, the copy the last successful start kept; the live ones when there is
	// no usable copy (ranbuilds.go).
	src, from := l.ranBuildsDir(), "ran"
	if rec, err := l.readRanBuilds(); err != nil || rec == nil {
		src, from = l.agentBuildsDir(), "live"
	}
	builds, err := backupAgentBuildsTo(src, filepath.Join(tmp, backupAgentBuildsDir))
	if err != nil {
		return "", fmt.Errorf("the agent builds: %w", err)
	}
	info.AgentBuilds = &backupAgentBuilds{Files: builds, From: from}
	b, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return "", err
	}
	if err := writeFileAtomic(filepath.Join(tmp, backupInfoFile), append(b, '\n'), 0o600); err != nil {
		return "", err
	}
	for _, d := range []string{filepath.Join(tmp, "db"), filepath.Join(tmp, backupAgentBuildsDir), tmp} {
		if err := syncDir(d); err != nil {
			return "", err
		}
	}
	if err := os.Rename(tmp, dst); err != nil {
		return "", err
	}
	return dst, syncDir(l.backupsDir())
}

// backupAgentBuildsTo copies the builds of the agent-builds directory dir into the new directory dst, mode kept, and
// returns their names, sorted: each agent, frpc and Envoy build (buildKind) that is a regular file, a symbolic link
// followed as the controllers follow it when they stage the build. These are the files whose digests the upgrade
// read before it stopped anything. A missing dir is an empty copy.
//
// Copies, never hard links, though they would cost no space: a link holds the old build only while every writer of
// the directory replaces a file by rename, and the release archive's install (docs/quickstart.md, cp agent-builds/*
// "$STATE/agent-builds/") and the rehearsal's harness (internal/rehearsal/stack) write a build over an existing one in
// place, which would rewrite the linked backup with it. hack/build-agents.sh, hack/fetch-frp.sh --agent-builds and
// hack/fetch-envoy.sh --agent-builds rename (mv -fT).
func backupAgentBuildsTo(dir, dst string) ([]string, error) {
	if err := os.Mkdir(dst, 0o700); err != nil {
		return nil, err
	}
	return copyAgentBuilds(dir, dst)
}

// copyAgentBuilds is backupAgentBuildsTo into the directory dst, which exists: it copies agentBuildFiles(dir).
func copyAgentBuilds(dir, dst string) ([]string, error) {
	files, err := agentBuildFiles(dir)
	if err != nil {
		return nil, err
	}
	names := []string{}
	for _, f := range files {
		if err := copyBuildFile(f.path, filepath.Join(dst, f.name), f.mode); err != nil {
			return nil, err
		}
		names = append(names, f.name)
	}
	return names, nil
}

// buildFile is one build a copy of the agent builds writes: its name, its path, and the mode and apparent size of
// the file the path resolves to.
type buildFile struct {
	name, path string
	mode       os.FileMode
	size       int64
}

// agentBuildFiles are the files a copy of the agent-builds directory dir writes, sorted by name: each agent, frpc and
// Envoy build (buildKind) whose path resolves to a regular file, dir itself and each entry followed when they are
// symbolic links, as the controllers follow them when they stage a build. A missing dir has none. The copy and the
// space check both read this list, so they count the same files, resolved the same way.
func agentBuildFiles(dir string) ([]buildFile, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []buildFile
	for _, e := range ents {
		if buildKind(e.Name()) == "" {
			continue
		}
		p := filepath.Join(dir, e.Name())
		fi, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if !fi.Mode().IsRegular() {
			continue
		}
		out = append(out, buildFile{name: e.Name(), path: p, mode: fi.Mode().Perm(), size: fi.Size()})
	}
	return out, nil
}

// copyFileSync streams src to a new file dst (mode 0600) and syncs it to disk.
func copyFileSync(src, dst string) error { return copyFileSyncMode(src, dst, 0o600) }

// copyFileSyncMode is copyFileSync with dst's mode set to mode, whatever the umask.
func copyFileSyncMode(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if err := out.Chmod(mode); err != nil {
		out.Close()
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return fmt.Errorf("copy %s: %w", src, err)
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
