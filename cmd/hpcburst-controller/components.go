package main

// The components the binary mounts beside the lifecycle controller, in its
// manager (docs/development.md, Process layout; HBEP-7, Controllers; HBEP-4,
// Two controllers):
//
//   - the per-Provider manager supervisor for the batch Providers
//     (internal/providerctl, #59), which runs providerctl.Setup over the Slurm
//     plugin in one manager per Provider, each with its own Lease;
//   - the same supervisor for the managed Providers, with managed.Setup (#69);
//   - the agent API's HTTP server (internal/agentserver, #60) on the agent
//     endpoint, agentapi.Host.AgentEndpointAddr() (base+3), which
//     authenticates each call from the manager's cache and the credential files
//     and then calls the lifecycle controller's Backend.
//
// The two supervisors follow the lifecycle leader: they run only in the
// process that leads the Lease v1alpha1.LeaseLifecycle, or in the one process
// with --leader-elect=false (HBEP-11, Controllers: one manager per provider;
// `@hpc-burst-science-agent`, 1 Nov 2026, for #132). The agent API runs in
// every copy and answers CodeUnavailable where it does not lead.

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/crossplane/crossplane-runtime/v2/pkg/event"
	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agentserver"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventcount"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/hostdial"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/managed"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/providerctl"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// deps are the parts of run that a test replaces; main passes defaultDeps().
// Everything else run builds the one way, in tests too.
type deps struct {
	// providerScheme builds the scheme of every Provider manager.
	providerScheme func() (*runtime.Scheme, error)
	// newPlatform makes a batch Provider's Platform; nil means the production
	// one, a slurm.Batch over ssh (providerctl.SSHPlatform).
	newPlatform providerctl.PlatformFactory
	// frpcDigests gives the frpc digest per cpuArch; nil means the pinned
	// ones, launcher.FrpcDigests of the release the launcher runs.
	frpcDigests func() (map[string]string, error)
	// username gives the ssh dial-home user; nil means the user who runs the
	// binary (user.Current).
	username func() (string, error)
	// registry is where the lifecycle controller registers its metrics
	// collectors; nil means controller-runtime's registry, which its metrics
	// server serves. A test that runs several copies of the controller in one
	// process gives each its own: the collectors' names are registered once
	// per registry.
	registry prometheus.Registerer
	// listen binds an address the binary's own servers listen on: the agent
	// endpoint and frps's plugin. nil means TCP (net.Listen). A test that picks
	// those ports before the binary runs gives a listen that returns listeners
	// it holds, so that no port is released between the pick and the bind
	// (issue #219). The health probes and the metrics are bound by
	// controller-runtime v0.23.1 from an address, with no listener to hand over
	// (HBEP-15 pins the version), so they do not go through listen.
	listen func(addr string) (net.Listener, error)
	// eventPublisher builds the process's publisher to the durable log from the flags; nil means
	// newEventPublisher. A test of the wiring gives one that keeps the publisher, to ask which recorders
	// were built with it.
	eventPublisher func(flags) (*eventcount.Publisher, error)
	// wrapConfig, when set, changes the lifecycle manager's client configuration after it is read from its
	// kubeconfig: a test puts a transport on it that faults one request (identities_operation_test.go). The Provider
	// managers' configuration is not touched. nil leaves it as read.
	wrapConfig func(*rest.Config)
}

// listeners binds through deps.listen and remembers each listener it bound, so
// that run can close, at its end, what no component served to the end: a
// listener bound before a later step of run failed is closed by no server's
// stop. Closing one a server already closed returns an error, which is not
// actionable.
type listeners struct {
	listen func(addr string) (net.Listener, error)

	mu    sync.Mutex
	bound []net.Listener
}

func newListeners(d deps) *listeners {
	l := &listeners{listen: d.listen}
	if l.listen == nil {
		l.listen = func(addr string) (net.Listener, error) { return net.Listen("tcp", addr) }
	}
	return l
}

// Listen is deps.listen, with the listener recorded.
func (l *listeners) Listen(addr string) (net.Listener, error) {
	ln, err := l.listen(addr)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	l.bound = append(l.bound, ln)
	l.mu.Unlock()
	return ln, nil
}

func (l *listeners) closeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ln := range l.bound {
		_ = ln.Close()
	}
	l.bound = nil
}

func (d deps) digests() (map[string]string, error) {
	if d.frpcDigests != nil {
		return d.frpcDigests()
	}
	return launcher.FrpcDigests(launcher.DefaultFrpVersion)
}

func (d deps) user() (string, error) {
	if d.username != nil {
		return d.username()
	}
	u, err := user.Current()
	if err != nil {
		return "", err
	}
	return u.Username, nil
}

func defaultDeps() deps { return deps{providerScheme: providerScheme} }

// providerScheme is the Provider managers' scheme: the built-in kinds, apps/v1
// among them, and the framework's.
func providerScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := v1alpha1.AddToScheme(s); err != nil {
		return nil, err
	}
	return s, nil
}

// checkScheme refuses, at start, a Provider-manager scheme that lacks a kind
// the Provider controllers read or write. apps/v1's ControllerRevision is the
// accounting record of a deleted Allocation (HBEP-8, Provider accounting;
// #113). providerctl.New refuses such a scheme too (#118), but it runs inside
// the supervisor, which only backs off and retries, so the binary would keep
// running with no Provider controller at all; here it exits instead.
//
// The list kinds are checked too: the managers' typed informers list each
// kind they cache, so a scheme without, say, AllocationList would pass a check
// of Allocation alone and fail only after the start (review of PR 132: N1).
func checkScheme(s *runtime.Scheme) error {
	var missing []error
	for _, gvk := range []schema.GroupVersionKind{
		appsv1.SchemeGroupVersion.WithKind("ControllerRevision"),
		appsv1.SchemeGroupVersion.WithKind("ControllerRevisionList"),
		v1alpha1.GroupVersion.WithKind("Allocation"),
		v1alpha1.GroupVersion.WithKind("AllocationList"),
		v1alpha1.GroupVersion.WithKind("Provider"),
		v1alpha1.GroupVersion.WithKind("ProviderList"),
		v1alpha1.GroupVersion.WithKind("PlatformProfile"),
		v1alpha1.GroupVersion.WithKind("PlatformProfileList"),
	} {
		if !s.Recognizes(gvk) {
			missing = append(missing, fmt.Errorf("the Provider managers' scheme does not know %s (register %s)", gvk, gvk.GroupVersion()))
		}
	}
	return errors.Join(missing...)
}

// frontSettings are the batch Providers' front and agent-endpoint settings
// (providerctl.FrontSettings), from the front the launcher recorded; nil when
// it recorded none, and then nothing is submitted (HBEP-11, open question 8).
// The pin is the agent endpoint certificate's, which the launcher created, and
// the settings keep the certificate's PEM too, from the same read: Create stages
// it as each Allocation's dial-home.crt (HBEP-4, Submission: Files first); the
// frpc digest per cpuArch is the one internal/launcher/frp-pins.txt pins for
// the frp release the launcher runs (HBEP-4, Submission: Files first), for
// x86_64 and aarch64 (Helios GH200) alike; in ssh mode the user is the one who
// runs this binary, and the two forwarded ports are the Host's
// (agentapi.Host); in host-dialed mode there is no endpoint and no ssh setting,
// because the host dials the jobs (HBEP-6, Dial-home modes; HBEP-11, open
// question 8, amended 9 Nov 2026), and parse refused an address for it. The settings are checked as agent.json takes them
// (checkFront), so a value every submission would fail on stops the binary
// here, before anything listens.
//
// With --bulk-path (beta; HBEP-6, The bulk path) the settings also keep the launcher's second
// certificate (BulkCertPEM), which Create stages beside the first and names in agent.json's bulk block.
func frontSettings(f flags, d deps) (*providerctl.FrontSettings, error) {
	if f.frontMode == "" {
		return nil, nil
	}
	certPEM, pin, err := endpointCert(f.host.AgentCertFile())
	if err != nil {
		return nil, err
	}
	digests, err := d.digests()
	if err != nil {
		return nil, fmt.Errorf("the frpc digests: %w", err)
	}
	fs := &providerctl.FrontSettings{
		Mode: agentapi.DialHomeMode(f.frontMode), Endpoint: f.frontAddr, CertPin: pin, CertPEM: certPEM,
		FrpcDigests: maps.Clone(digests),
	}
	// Behind a router, every job gets Envoy's build, staged by its pinned digest (#454).
	if f.instanceRouter == string(v1alpha1.InstanceRouterEnvoy) {
		if fs.EnvoyDigests, err = launcher.EnvoyDigests(); err != nil {
			return nil, fmt.Errorf("the Envoy digests: %w", err)
		}
	}
	if fs.Mode == agentapi.DialHomeSSH {
		u, err := d.user()
		if err != nil {
			return nil, fmt.Errorf("the ssh dial-home user: %w", err)
		}
		fs.SSHUser, fs.AgentPort, fs.DialHomePort = u, f.host.AgentEndpointPort(), f.host.DialHomePort()
	}
	if f.bulkPath {
		bulkPEM, err := bulkEndpointCert(f.host.BulkCertFile())
		if err != nil {
			return nil, err
		}
		fs.BulkCertPEM = bulkPEM
	}
	if err := checkFront(fs); err != nil {
		return nil, fmt.Errorf("the front settings: %w", err)
	}
	return fs, nil
}

// bulkEndpointCert reads the bulk path's second certificate, which `hpcburst up --bulk-path` issues for
// the agent endpoint's key (agentapi.Host.BulkCertFile; HBEP-6, The bulk path). The bytes are kept as
// they are, since Create stages them unchanged; checkFront then verifies them against the bulk name and
// the first certificate's pin, with the agent's own check.
func bulkEndpointCert(path string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the bulk dial-home certificate (hpcburst up --bulk-path issues it): %w", err)
	}
	if len(b) == 0 {
		// Empty bytes would read as "no bulk path" (FrontSettings.BulkPathOn), so the controller would
		// run with --bulk-path while staging nothing for it: refused like a missing file (the review of
		// #474).
		return nil, fmt.Errorf("the bulk dial-home certificate %s is empty (hpcburst up --bulk-path issues it)", path)
	}
	return b, nil
}

// sampleTag, sampleStaging and sampleDialHome stand in, in checkFront, for
// the values a Create fills from the Allocation and the platform.
var (
	sampleTag      = v1alpha1.JobTag("example", "example", "00000000-0000-0000-0000-000000000000")
	sampleStaging  = "/scratch/example/stage"
	sampleDialHome = filepath.Join("/home/example", agentapi.DialHomeDir)
	sampleUID      = "00000000-0000-0000-0000-000000000000"
)

// checkFront encodes, for each cpuArch, the agent.json a Create would write,
// through agentapi's own Encode and its validation, with the front's values
// and sample ones for the rest. Validation used to happen only at Encode,
// inside a Create and after the platform calls, so a front address without a
// usable port, a digest that is not 64 lowercase hex characters or a user
// name agentapi refuses let the binary start, report ready and fail every
// submission (review of PR 132: B3).
func checkFront(fs *providerctl.FrontSettings) error {
	if len(fs.FrpcDigests) == 0 {
		return errors.New("no frpc digest is configured for any cpuArch")
	}
	// The certificate Create stages must be exactly one, with the pin agent.json
	// names: a file of two certificates would stop every job's frpc.
	var errs []error
	if err := fs.CheckCertificate(time.Now()); err != nil {
		errs = append(errs, err)
	}
	// The second certificate, when the bulk path is on, is judged against its own name and the same pin.
	if err := fs.CheckBulkCertificate(time.Now()); err != nil {
		errs = append(errs, err)
	}
	for _, arch := range slices.Sorted(maps.Keys(fs.FrpcDigests)) {
		c := agentapi.AgentConfig{
			ProtocolVersion: agentapi.ProtocolVersion, Tag: sampleTag, Mode: fs.Mode, Endpoint: fs.Endpoint,
			CertSPKISHA256: fs.CertPin, FrpcDigest: fs.FrpcDigests[arch], StagingDir: sampleStaging, DialHomeDir: sampleDialHome,
		}
		switch fs.Mode {
		case agentapi.DialHomeSSH:
			c.SSH = &agentapi.SSHForward{User: fs.SSHUser, AgentPort: fs.AgentPort, DialHomePort: fs.DialHomePort}
		case agentapi.DialHomeHostDialed:
			c.Allocation = sampleUID
		}
		if fs.BulkPathOn() {
			c.Bulk = &agentapi.BulkPath{ServerName: agentapi.BulkDialHomeServerName}
		}
		if _, err := c.Encode(); err != nil {
			errs = append(errs, fmt.Errorf("agent.json for cpuArch %s: %w", arch, err))
		}
	}
	return errors.Join(errs...)
}

// endpointCert reads the agent endpoint's PEM certificate and returns it with
// its pin, from one read, so the two always agree.
func endpointCert(path string) (certPEM []byte, pin string, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("the agent endpoint certificate: %w", err)
	}
	blk, _ := pem.Decode(b)
	if blk == nil || blk.Type != "CERTIFICATE" {
		return nil, "", fmt.Errorf("the agent endpoint certificate %s holds no PEM certificate", path)
	}
	c, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		return nil, "", fmt.Errorf("the agent endpoint certificate %s: %w", path, err)
	}
	return b, agentapi.PinOf(c), nil
}

// sshControlDir is where the batch Providers' ssh masters keep their sockets.
// sshrun caps a socket's path at 90 bytes, so it is not under --state-dir but
// under $XDG_RUNTIME_DIR, or the system's temporary directory, named by the
// user and the port base so that two launchers on one host never share it.
// sshrun creates it with mode 700 and refuses one another user owns.
func sshControlDir(host agentapi.Host) string {
	dir := os.Getenv("XDG_RUNTIME_DIR")
	if !filepath.IsAbs(dir) {
		dir = os.TempDir()
	}
	return filepath.Join(dir, fmt.Sprintf("hpcburst-ssh-%d-%d", os.Geteuid(), host.PortBase))
}

// wiring is what the components are built from.
type wiring struct {
	cfg *rest.Config
	// providerCfg is what the Provider managers connect with (HBEP-10, Audit; #660): the identity
	// hpcburst-provider's, from --provider-kubeconfig. nil means cfg, the lifecycle manager's own, as when
	// the binary is started by hand without the flag.
	providerCfg *rest.Config
	host        agentapi.Host
	scheme      *runtime.Scheme
	front       *providerctl.FrontSettings
	hubEndpoint string // HF_ENDPOINT, for agent.json
	newPlatform providerctl.PlatformFactory
	listen      func(addr string) (net.Listener, error)
	// events is the copy's raised-events counter: each Provider manager's
	// recorder counts into it under provider-<name> (HBEP-8, Raised events).
	events *eventcount.Counter
	// eventLog is the process's publisher to the durable log (beta; HBEP-8), nil without
	// --event-log-token-file: each Provider manager's typed recorder publishes through it.
	eventLog *eventcount.Publisher
	log      logr.Logger
	// keeperSocket is the relay keeper's socket in beta's keeper mode, ""
	// in alpha (--relay-keeper-socket).
	keeperSocket string
	// stackID is the state directory's stack id (stable; launcher.ReadStackID), "" when it has none: every
	// submission's --comment carries it.
	stackID string
}

// providerGrace is each Provider manager's shutdown grace. The Provider
// managers run inside the lifecycle manager, whose grace is
// lifecycle.ShutdownGrace, 30 s, and the supervisor sends the controller
// SIGKILL launcher.ControllerTermGrace (34 s) after SIGTERM: that grace, the
// lifecycle Lease's release budget (leaderlock.ReleaseBudget, 2 s, shared by
// the release's two phases; launcher.ControllerStopBudget), and a margin, so a
// longer outer grace would not help. At a stop the lifecycle manager first
// stops the agent API, then the lifecycle controller and the two supervisors
// together, and with the supervisors every Provider manager at once
// (providerctl.Supervisor), each for at most providerGrace and then its own
// Lease's release, within the same shared 2 s; that leaves 8 s for the
// lifecycle controller, the caches and the health server
// (TestProviderGraceFitsTheStop).
// Those 8 s hold while the API server answers in milliseconds. The budget
// bounds the release's retries, not its first requests: client-go's first
// release read and write, and the retry's first read and write, run under the
// elector's release context, the renew deadline (10 s; leaderelection.go:
// 310-313), each request cut at the lock's client time-out (5 s). Against a
// slow API server a Provider manager's stop can then reach 20 + 10 + 2 = 32 s
// (the release after Start gets at most what the shared 2 s has left), past
// the lifecycle manager's 30 s, whose stop then returns an error (main
// exits 1) and makes no release after Start, the slow-request limit that
// launcher.ControllerTermGrace notes for the lifecycle Lease's own release
// (review of PR #215: N1). With equal graces a
// Provider controller still busy at the stop (a submission's outcome is
// written for up to 30 s; providerctl's Create) used up the outer grace, and a
// normal SIGTERM became exit 1 (review of PR 132: N3).
//
// When this replica loses the lifecycle Lease instead, controller-runtime sets
// the lifecycle manager's grace to 0 (its OnStoppedLeading), so run returns at
// once with an error, without waiting for the Provider managers, and main
// exits 1. They get no graceful stop and their Leases are not released: each
// expires after its duration (controller-runtime's 15 s; providerctl's
// ManagerOptions), and then the new lifecycle leader's supervisors take it. No
// change is needed for that (review of PR 132: N3). That is the one hand-over
// in which two copies' Provider controllers can overlap, since a Lease does
// not fence (HBEP-11, Controllers). After a clean stop there is none: the old
// leader stops its Provider managers, and they release their Leases, before it
// releases the lifecycle Lease, and the new leader starts its supervisors only
// once it holds that.
const providerGrace = 20 * time.Second

func (w wiring) newProviderManager(provider string) (manager.Manager, error) {
	return providerctl.NewProviderManager(w.providerConfig(), w.scheme, provider, providerctl.ManagerOptions{GracefulShutdownTimeout: providerGrace})
}

// providerConfig is what the Provider managers connect with: the identity hpcburst-provider's when the
// launcher gave --provider-kubeconfig, else the lifecycle manager's own configuration (HBEP-10, Audit; #660).
func (w wiring) providerConfig() *rest.Config {
	if w.providerCfg != nil {
		return w.providerCfg
	}
	return w.cfg
}

// setupBatch registers a batch Provider's controller with its manager. Its
// recorder is crossplane-runtime's over the manager's, so the Allocation events
// reach the API; providerctl's default drops them (#90's wiring note; HBEP-8,
// Code that differs). It writes core/v1 Events with no action, which readers
// treat as type "other" (HBEP-8, open question 14).
//
// The manager's recorder is counted under provider-<name> with action none
// (HBEP-8, Raised events). The count wraps the inner recorder, which
// providerctl's created-event filter wraps in turn, so an event the filter
// suppresses is not counted, and crossplane-runtime's WithAnnotations, which
// builds a new APIRecorder over that inner recorder, keeps the count. These
// untyped series appear at the Provider's first event.
//
// The typed Allocation events (beta; HBEP-8, Allocation events) go through a
// second recorder, client-go's events.k8s.io one, counted under the same
// controller label with the type in the action. Their series are created at 0
// when the Provider's controller is set up (Options.Counter), and deleted when
// the batch supervisor drops the Provider (providerctl.ForgetSeries).
func (w wiring) setupBatch(pm manager.Manager, provider string) error {
	controller := eventcount.ControllerProvider(provider)
	return providerctl.Setup(pm, providerctl.Options{
		Provider:       provider,
		Profiles:       w.profileReader(pm.GetClient()),
		NewPlatform:    w.newPlatform,
		CredentialsDir: w.host.CredentialsDir(),
		AgentBuildsDir: w.host.AgentBuildsDir(),
		Front:          w.front,
		Relays:         w.relaySettings(),
		HubEndpoint:    w.hubEndpoint,
		Log:            logging.NewLogrLogger(pm.GetLogger().WithName("provider").WithValues("provider", provider)),
		Recorder:       event.NewAPIRecorder(eventcount.Legacy(pm.GetEventRecorderFor(v1alpha1.FieldManagerProvider), w.events, controller)),
		// The typed Allocation events (beta; HBEP-8, Allocation events): client-go's
		// events.k8s.io recorder, counted under the same controller label with the
		// type in the action, beside the legacy one above, which keeps the
		// Provider's untyped diagnostics.
		TypedRecorder: eventcount.Events(pm.GetEventRecorder(v1alpha1.FieldManagerProvider), w.events, controller,
			w.eventLog.OptionFor(func() (*runtime.Scheme, string, eventcount.LeaseFunc) {
				return pm.GetScheme(), v1alpha1.FieldManagerProvider, eventcount.LeaseOf(pm.GetAPIReader(), v1alpha1.ControllerNamespace, v1alpha1.ProviderLeaseName(provider))
			})),
		// The typed series are created at 0 under provider-<name> once the Provider's
		// controller is set up, and deleted by the batch supervisor's Dropped hook
		// (providerctl.ForgetSeries).
		Counter: w.events,
	})
}

// profileReader is every batch Provider's profile reader: it checks the
// Provider's partition against the launcher's recorded dial-home mode, the one
// of the front settings (HBEP-4, Core operations, ReadProfile). A launcher that
// recorded no front leaves the mode empty, and then nothing is checked.
func (w wiring) profileReader(r client.Reader) *slurm.ProfileReader {
	pr := &slurm.ProfileReader{Reader: r}
	if w.front != nil {
		pr.DialHomeMode = w.front.Mode
	}
	return pr
}

// relaySettings are host-dialed mode's relay settings for every batch
// Provider (HBEP-6, Dial-home modes, host-dialed mode), nil in the other
// modes: control relays dial the agent endpoint (base+3), serving relays the
// dial-home listener (base+7); every Provider of this process takes its
// relays' slots from one hostdial.SharedSlots, so the limit of 4 per login node
// (2 for each Allocation of a profile's budgeted cap: syncRelays) holds across
// Providers on one cluster; and the relays' ssh configuration
// file is kept beside the ssh masters' sockets.
func (w wiring) relaySettings() *providerctl.RelaySettings {
	if w.front == nil || w.front.Mode != agentapi.DialHomeHostDialed {
		return nil
	}
	if w.keeperSocket != "" {
		// Beta's keeper mode: the keeper holds the relays, its own slots and
		// ssh configuration (HBEP-6, The relay keeper).
		return &providerctl.RelaySettings{Ports: w.host.RelayChannelPorts(), KeeperSocket: w.keeperSocket}
	}
	return &providerctl.RelaySettings{Ports: w.host.RelayChannelPorts(), Slots: hostdial.SharedSlots, ControlDir: sshControlDir(w.host)}
}

// component is one part of the binary in the lifecycle controller's manager.
// It logs when it starts and stops, so the controller's log shows every part
// running. A leader component starts only once this process leads the
// lifecycle Lease (or at once with --leader-elect=false): the two Provider
// supervisors, so that a copy that does not lead runs no Provider, with
// credentials and a front endpoint the leader never wrote; each Provider's
// manager still takes its own Lease, provider-<name> (HBEP-11, Controllers;
// `@hpc-burst-science-agent`, 1 Nov 2026, for #132; review of PR 132: B5).
// The agent API is not a leader component: it answers through the Backend,
// which says CodeUnavailable while this process does not lead.
type component struct {
	name   string
	log    logr.Logger
	leader bool
	start  func(context.Context) error
}

var _ manager.LeaderElectionRunnable = component{}

func (c component) NeedLeaderElection() bool { return c.leader }

func (c component) Start(ctx context.Context) error {
	c.log.Info("component starting")
	if err := c.start(ctx); err != nil {
		c.log.Error(err, "component failed")
		return fmt.Errorf("%s: %w", c.name, err)
	}
	c.log.Info("component stopped")
	return nil
}

// mount adds the components to the lifecycle controller's manager. Each reads
// through the manager's cache, which already watches the Providers,
// PlatformProfiles and Allocations for the lifecycle controller.
func mount(mgr manager.Manager, w wiring, backend agentapi.Backend) error {
	newPlatform := w.newPlatform
	if newPlatform == nil {
		newPlatform = providerctl.SSHPlatform(providerctl.SSHPlatformOptions{ControlDir: sshControlDir(w.host), StackID: w.stackID})
	}
	w.newPlatform = newPlatform
	batch := &providerctl.Supervisor{
		Kind: v1alpha1.PlatformBatch, Client: mgr.GetClient(), NewManager: w.newProviderManager, Setup: w.setupBatch,
		Dropped: providerctl.ForgetSeries(w.events),
		Log:     logging.NewLogrLogger(w.log.WithName("providers-batch")),
	}
	catalog := &providerctl.Supervisor{
		Kind: v1alpha1.PlatformManaged, Client: mgr.GetClient(), NewManager: w.newProviderManager, Setup: managed.SetupWithLog(w.events, w.eventLog),
		Dropped: managed.Forget(w.events),
		Log:     logging.NewLogrLogger(w.log.WithName("providers-managed")),
	}
	srv, err := agentserver.New(agentserver.Config{
		Lookup: agentserver.NewClientLookup(mgr.GetClient()), CredentialsDir: w.host.CredentialsDir(),
		Backend: backend, Host: w.host, Logger: slog.New(logr.ToSlogHandler(w.log.WithName("agent-api"))),
		Listen: w.listen,
	})
	if err != nil {
		return err
	}
	named := func(name string, kv ...any) logr.Logger {
		return w.log.WithValues(append([]any{"component", name}, kv...)...)
	}
	for _, c := range []component{
		{name: "provider-supervisor-batch", log: named("provider-supervisor-batch"), leader: true, start: batch.Start},
		{name: "provider-supervisor-managed", log: named("provider-supervisor-managed"), leader: true, start: catalog.Start},
		{name: "agent-api", log: named("agent-api", "addr", w.host.AgentEndpointAddr()), start: srv.Start},
	} {
		if err := mgr.Add(c); err != nil {
			return err
		}
	}
	return nil
}
