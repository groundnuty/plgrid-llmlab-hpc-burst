package agentapi

import (
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// The file layout the provider, the agent and the controller share.

// ---- on the platform, relative to the profile's resolved stagingDir (HBEP-4, Submission) ----

// AgentBinaryName is the agent binary's file name wherever it is staged.
const AgentBinaryName = "hb-agent"

// StagedAgentPath is where the provider stages the agent build with this
// SHA-256 (hex): agent/<digest>/hb-agent. The bootstrap checks it against the
// Allocation's agentDigest before running it.
func StagedAgentPath(digest string) string { return path.Join("agent", digest, AgentBinaryName) }

// FrpcBinaryName is frpc's file name wherever it is staged.
const FrpcBinaryName = "frpc"

// StagedFrpcPath is where the provider stages the frpc binary with this
// SHA-256 (hex), relative to the profile's resolved stagingDir:
// frpc/<digest>/frpc, next to the agent's binary (HBEP-4, Submission: Files
// first). frpc is a pinned release binary for the partition's cpuArch, not part
// of the agent's build, so it has its own digest (AgentConfig.FrpcDigest),
// which the agent checks before it runs frpc. AgentConfig.FrpcPath joins it to
// the staging directory.
func StagedFrpcPath(digest string) string { return path.Join("frpc", digest, FrpcBinaryName) }

// EnvoyBinaryName is Envoy's file name wherever it is staged.
const EnvoyBinaryName = "envoy"

// StagedEnvoyPath is where the provider stages the Envoy binary with this SHA-256 (hex), relative to
// the profile's resolved stagingDir: envoy/<digest>/envoy, next to frpc's. Envoy is the router an
// Instance runs in front of its workers when the controller runs with --instance-router envoy (beta,
// opt-in; #429, #454). It is a pinned release binary, run bare as frpc is, and agent.json does not name
// its digest: the agent finds it by the digest of the Envoy pinned in its own build
// (internal/agent/envoypin) and checks it against that pin before it runs it.
func StagedEnvoyPath(digest string) string { return path.Join("envoy", digest, EnvoyBinaryName) }

// AllocationDir is the Allocation's directory, alloc/<tag>; the bootstrap runs
// the agent with its absolute path as the only argument.
func AllocationDir(tag string) string { return path.Join("alloc", tag) }

// StagedCredentialPath is the Allocation's credential, alloc/<tag>/credential,
// mode 600.
func StagedCredentialPath(tag string) string { return path.Join(AllocationDir(tag), "credential") }

// StagedDialHomeCertName is the file name of the launcher's dial-home
// certificate in the Allocation's directory. It is public, and frpc verifies
// the front with it (HBEP-4, Submission: Files first; HBEP-6, frpc in the job).
const StagedDialHomeCertName = "dial-home.crt"

// StagedDialHomeCertPath is the Allocation's copy of the launcher's dial-home
// certificate, alloc/<tag>/dial-home.crt. It is the same certificate as
// Host.AgentCertFile's, the one whose pin agent.json carries
// (AgentConfig.CertSPKISHA256): the agent checks that pin against this file
// before it runs frpc, and refuses to run frpc without the file (HBEP-6,
// frpc in the job).
func StagedDialHomeCertPath(tag string) string {
	return path.Join(AllocationDir(tag), StagedDialHomeCertName)
}

// StagedBulkDialHomeCertName is the file name of the bulk path's second
// certificate in the Allocation's directory (beta; HBEP-6, The bulk path;
// `@hpc-burst-science-agent`, 12 Nov 2026, #448). It is public, and only the
// bulk frpc trusts it.
const StagedBulkDialHomeCertName = "dial-home-bulk.crt"

// StagedBulkDialHomeCertPath is the Allocation's copy of the bulk path's
// second certificate, alloc/<tag>/dial-home-bulk.crt: Host.BulkCertFile's,
// for the key whose pin agent.json carries. It is staged only with
// agent.json's bulk block, and the agent checks it against that pin and
// BulkDialHomeServerName (VerifyDialHomeCertFor) before it runs the bulk frpc.
func StagedBulkDialHomeCertPath(tag string) string {
	return path.Join(AllocationDir(tag), StagedBulkDialHomeCertName)
}

// StagedConfigPath is the Allocation's agent.json, mode 600.
func StagedConfigPath(tag string) string { return path.Join(AllocationDir(tag), ConfigFileName) }

// ConfigFileName is agent.json's file name in the Allocation's directory.
const ConfigFileName = "agent.json"

// JobOutputName and JobErrorName are the job's standard output and error
// files in the Allocation's directory (sbatch --output, --error).
const (
	JobOutputName = "job.out"
	JobErrorName  = "job.err"
)

// ImagesDir is where the agent pulls images by digest.
const ImagesDir = "images"

// StagedImagePath is where the agent keeps an image in one format, relative to
// stagingDir: images/<64 hex>.sif, a file, for ImageFormatSIF, and
// images/<64 hex>.sandbox, a directory, for ImageFormatSandbox. digest is
// "sha256:" and 64 hex characters (Launch.ImageDigest); the prefix is dropped,
// because ":" is not safe in every path the agent passes to Apptainer. An empty
// format is ImageFormatSIF.
func StagedImagePath(digest string, format ImageFormat) string {
	hex := strings.TrimPrefix(digest, "sha256:")
	if format == ImageFormatSandbox {
		return path.Join(ImagesDir, hex+".sandbox")
	}
	return path.Join(ImagesDir, hex+".sif")
}

// StagedCheckpointDir is where the agent stages a checkpoint:
// checkpoints/<repository>/<revision>.
func StagedCheckpointDir(repository, revision string) string {
	return path.Join("checkpoints", repository, revision)
}

// CheckpointsDir is where the agent stages checkpoints, relative to stagingDir.
const CheckpointsDir = "checkpoints"

// CheckpointRepositoryForm and CheckpointRevisionForm are the forms a staged checkpoint's repository (<owner>/<name>)
// and revision (a full commit id) take: the agent stages nothing else, and the staging inventory recognises nothing
// else (HBEP-11, What is staged).
var (
	CheckpointRepositoryForm = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$`)
	CheckpointRevisionForm   = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

// CheckpointLockName is the agent's lock file inside a checkpoint's revision directory: every download, move aside
// and the staging prune's removal runs under it, and it is never removed (HBEP-7, What it runs: Staging).
const CheckpointLockName = ".hpcburst-stage.lock"

// StagedImageLockPath is the agent's lock beside an image, relative to stagingDir: images/.<64 hex>.lock. Every pull
// or build, move aside, and the staging prune's removal runs under it, and it is never removed.
func StagedImageLockPath(digest string) string {
	return path.Join(ImagesDir, "."+strings.TrimPrefix(digest, "sha256:")+".lock")
}

// DialHomeDir is the dial-home directory relative to the user's home on the
// platform: ~/.hpcburst/dial-home, outside stagingDir, on storage that is not
// purged (HBEP-4, Submission). The operator places the restricted key and the
// pinned host key there once, mode 600; agent.json carries its resolved
// absolute path.
const DialHomeDir = ".hpcburst/dial-home"

// DialHomeKeyFile and DialHomeKnownHostsFile are the two files in DialHomeDir
// that the provider checks before any submission in ssh mode
// (v1alpha1.ConditionDialHomeKeyMissing) and the agent's ssh forward uses.
const (
	DialHomeKeyFile        = "key"
	DialHomeKnownHostsFile = "known_hosts"
)

// ---- inside the engine's container (the paths a launch's Command names) ----

const (
	// ContainerModelDir is where the agent binds the staged checkpoint,
	// read-only.
	ContainerModelDir = "/hpcburst/model"
	// ContainerRunDir is where the agent binds the job's private temporary
	// directory, which holds the engines' Unix sockets.
	ContainerRunDir = "/hpcburst/run"
	// ContainerChatTemplate is where the agent writes the launch's chat
	// template, when it has one.
	ContainerChatTemplate = ContainerRunDir + "/chat-template.jinja"
	// ContainerCacheDir is where the agent binds the Allocation's cache
	// directory (AllocationCacheDirName); the engine's cache variables point
	// under it.
	ContainerCacheDir = "/hpcburst/cache"
)

// AllocationCacheDirName is the engines' cache directory inside the
// Allocation's directory: compile and JIT caches that worker restarts within
// the Allocation reuse, and that its teardown, which removes the Allocation's
// directory, removes with it (science-agent ruling, 1 Nov 2026, issue #125).
const AllocationCacheDirName = "cache"

// AllocationEngineHomeDirName is the engines' home directory inside the
// Allocation's directory, bound as the worker's HOME (the science agent's
// ruling of 16 Dec 2026, issue #735). It is a sibling of the cache directory,
// never inside a directory bound into the container, so nothing the engine runs
// can replace it with a symlink; teardown removes it with the Allocation's
// directory.
const AllocationEngineHomeDirName = "engine-home"

// WorkerName returns the name of an Instance's i-th worker: worker-<i>. It
// equals v1alpha1.WorkerName, which names the worker's restart-generation
// annotation.
func WorkerName(i int) string { return "worker-" + strconv.Itoa(i) }

// ContainerEngineSocket is a worker's Unix socket inside the container:
// /hpcburst/run/<worker>.sock.
func ContainerEngineSocket(worker string) string { return path.Join(ContainerRunDir, worker+".sock") }

// ---- on the control-plane host ----

// Host is the control-plane host's runtime layout: the paths and the port that
// several components share. The launcher (hpcburst up) owns the state
// directory and the loopback port block, and passes both to the controller
// binary and the front, which each fill a Host from them (docs/development.md,
// Runtime conventions). agent.json follows from it: Mode and Endpoint are the
// front the launcher recorded, SSH.User is the user who runs the controller,
// SSH.AgentPort is AgentEndpointPort, and CertSPKISHA256 is PinOf the
// certificate at AgentCertFile.
type Host struct {
	// StateDir is the launcher's state directory.
	StateDir string
	// PortBase is the start of the launcher's loopback port block.
	PortBase int
}

// Names under the launcher's state directory, and the other components' places
// in the port block. The launcher binds base, base+1, base+2 and reserves
// base+5 (internal/launcher, PortsFromBase); base+3 is the agent endpoint's,
// base+7 the dial-home listener's, and base+8 to base+11 belong to the frp
// server (HBEP-6): the lifecycle controller binds base+8, and frps, which the
// launcher starts, binds base+9 to base+11.
const (
	// CredentialsDirName is the controller's credentials directory, mode
	// 0700 (KeyDirMode), which holds allocations/ and instances/.
	CredentialsDirName = "credentials"
	// AgentBuildsDirName holds the agent builds, AgentBuildName files.
	AgentBuildsDirName = "agent-builds"
	// AgentEndpointDirName holds the agent endpoint's certificate and key,
	// which the launcher creates.
	AgentEndpointDirName = "agent-endpoint"
	// AgentCertFileName and AgentKeyFileName are the certificate (PEM) and
	// its private key (PEM, mode 0600).
	AgentCertFileName = "tls.crt"
	AgentKeyFileName  = "tls.key"
	// AgentBulkCertFileName is the bulk path's second certificate (PEM), in
	// AgentEndpointDirName beside the first: issued for the first's key, for
	// BulkDialHomeServerName only (beta; HBEP-6, The bulk path). It has no key
	// file of its own.
	AgentBulkCertFileName = "tls-bulk.crt"
	// AgentEndpointPortOffset is the agent endpoint's port, relative to the
	// launcher's port base.
	AgentEndpointPortOffset = 3
	// DialHomePortOffset is the front's dial-home listener's default port in
	// ssh dial-home mode, relative to the launcher's port base
	// (`@hpc-burst-science-agent`, 31 Oct 2026). Each platform's restricted
	// VM key permits forwards to exactly this port and the agent endpoint's,
	// so a launcher started with another port base needs new keys. In direct
	// mode the dial-home listener's address stays required and explicit,
	// because compute nodes must reach it, and this default does not apply.
	DialHomePortOffset = 7
	// FrpsPluginPortOffset is the port of frps's server plugin, plain HTTP on
	// loopback, relative to the launcher's port base (HBEP-6, Loopback ports;
	// `@hpc-burst-science-agent`, 31 Oct 2026). The lifecycle controller binds
	// it, in its own process, and frps posts its Login, NewProxy and CloseProxy
	// calls to it. It is not the agent endpoint's port, because the restricted
	// key opens that one to every job.
	FrpsPluginPortOffset = 8
	// FrpsBindPortOffset is frps's bind port, where the front's dial-home
	// listener passes frpc's websocket (GET /~!frp).
	FrpsBindPortOffset = 9
	// FrpsTCPMuxPortOffset is frps's tcpmux CONNECT port, where the front
	// sends CONNECT <Instance UID>:80 to reach an Instance.
	FrpsTCPMuxPortOffset = 10
	// FrpsWebPortOffset is frps's web server, whose API lists the proxies
	// (GET /api/proxy/tcpmux). The lifecycle controller reads it with
	// FrpsWebUser and the password in Host.FrpsWebPasswordFile; the launcher's
	// health check uses its unauthenticated /healthz.
	FrpsWebPortOffset = 11
	// ControllerMetricsPortOffset is the lifecycle controller's /metrics,
	// served on loopback by controller-runtime's metrics server, relative to
	// the launcher's port base (HBEP-8, Metrics; HBEP-11). It makes the
	// launcher's block 13 ports, base to base+12.
	ControllerMetricsPortOffset = 12
	// FrpsBulkBindPortOffset, FrpsBulkTCPMuxPortOffset and FrpsBulkWebPortOffset
	// are the second frps's bind port, tcpmux CONNECT port and web server, for
	// the bulk path (beta; HBEP-6, The bulk path): base+13 to base+15, since
	// base+12 is the controller's metrics. Only a launcher run with the bulk
	// path starts that frps, so nothing binds them otherwise.
	FrpsBulkBindPortOffset   = 13
	FrpsBulkTCPMuxPortOffset = 14
	FrpsBulkWebPortOffset    = 15
	// EventLogPortOffset and EventLogMonitorPortOffset are the durable log's client port and its
	// nats-server monitoring port (beta; HBEP-8, The durable log; HBEP-11, Single-user host):
	// base+16 and base+17, since base+13 to base+15 stay the bulk path's whether or not it runs.
	// Only a launcher run with --event-log starts the log, so nothing binds them otherwise. The
	// monitoring port's GET /healthz is the log's health check.
	EventLogPortOffset        = 16
	EventLogMonitorPortOffset = 17

	// FrpsDirName is the launcher's frps directory under the state directory,
	// which holds the web password file.
	FrpsDirName = "frps"
	// FrpsWebPasswordFileName is the web password file's name in FrpsDirName.
	FrpsWebPasswordFileName = "web-password"
	// FrpsWebUser is the web server's user name (frps's webServer.user); the
	// launcher writes it into frps's configuration and the lifecycle
	// controller sends it as the basic-auth user.
	FrpsWebUser = "hpcburst"
	// FrpsPluginPath is the plugin endpoint's path (frps's httpPlugins path),
	// which the launcher writes into frps's configuration and the lifecycle
	// controller serves.
	FrpsPluginPath = "/frp/v1/handler"
	// FrontFrpsPluginPath is the path of frps's second server plugin, the
	// front's, served on the front's health address (base+4). frps posts each
	// NewProxy and CloseProxy there after the lifecycle controller's plugin
	// admitted it, so the front stops routing to an Instance's UID before
	// frps registers it again (HBEP-6, Admission; #371).
	FrontFrpsPluginPath = "/frp/v1/front"

	// FrpsBulkDirName is the second frps's directory under the state
	// directory, for the bulk path (beta): it holds that frps's own web
	// password file (FrpsWebPasswordFileName), apart from the first's (HBEP-6,
	// The bulk path: its own configuration file and web password).
	FrpsBulkDirName = "frps-bulk"
	// FrpsBulkPluginPath and FrontFrpsBulkPluginPath are the paths the second
	// frps posts to on the lifecycle controller's plugin (base+8) and on the
	// front's (base+4), for the bulk path (beta). A plugin call carries nothing
	// that names its frps, so the path is how each plugin keeps its state per
	// frps: a bulk NewProxy or CloseProxy moves only the UID's bulk epoch
	// (HBEP-6, The bulk path: admission and the front's plugin, proposed paths).
	FrpsBulkPluginPath      = "/frp/v1/handler/bulk"
	FrontFrpsBulkPluginPath = "/frp/v1/front/bulk"
)

// CredentialsDir is <state>/credentials, the dir of AllocationCredentialPath
// and InstanceKeyPath.
func (h Host) CredentialsDir() string { return filepath.Join(h.StateDir, CredentialsDirName) }

// AgentBuildsDir is <state>/agent-builds.
func (h Host) AgentBuildsDir() string { return filepath.Join(h.StateDir, AgentBuildsDirName) }

// AgentCertFile is <state>/agent-endpoint/tls.crt. The agent API's server
// presents it, and so does the front's dial-home listener in direct mode.
func (h Host) AgentCertFile() string {
	return filepath.Join(h.StateDir, AgentEndpointDirName, AgentCertFileName)
}

// AgentKeyFile is <state>/agent-endpoint/tls.key.
func (h Host) AgentKeyFile() string {
	return filepath.Join(h.StateDir, AgentEndpointDirName, AgentKeyFileName)
}

// AgentEndpointPort is the agent endpoint's loopback port: the port base plus
// AgentEndpointPortOffset.
func (h Host) AgentEndpointPort() int { return h.PortBase + AgentEndpointPortOffset }

// AgentEndpointAddr is "127.0.0.1:<AgentEndpointPort>", where the agent API's
// server listens and the front's direct-mode passthrough connects.
func (h Host) AgentEndpointAddr() string {
	return "127.0.0.1:" + strconv.Itoa(h.AgentEndpointPort())
}

// DialHomePort is the dial-home listener's default loopback port in ssh mode:
// the port base plus DialHomePortOffset.
func (h Host) DialHomePort() int { return h.PortBase + DialHomePortOffset }

// DialHomeAddr is "127.0.0.1:<DialHomePort>", the front's default dial-home
// listener in ssh mode, which a job's second ssh forward reaches.
func (h Host) DialHomeAddr() string {
	return "127.0.0.1:" + strconv.Itoa(h.DialHomePort())
}

// FrpsPluginPort is the frps server plugin's loopback port: the port base plus
// FrpsPluginPortOffset.
func (h Host) FrpsPluginPort() int { return h.PortBase + FrpsPluginPortOffset }

// FrpsPluginAddr is "127.0.0.1:<FrpsPluginPort>", where the lifecycle
// controller serves the plugin and frps's httpPlugins addr points.
func (h Host) FrpsPluginAddr() string { return loopback(h.FrpsPluginPort()) }

// FrpsBindPort is frps's bind port: the port base plus FrpsBindPortOffset.
func (h Host) FrpsBindPort() int { return h.PortBase + FrpsBindPortOffset }

// FrpsBindAddr is "127.0.0.1:<FrpsBindPort>", the front's target for frpc's
// websocket.
func (h Host) FrpsBindAddr() string { return loopback(h.FrpsBindPort()) }

// FrpsTCPMuxPort is frps's tcpmux CONNECT port: the port base plus
// FrpsTCPMuxPortOffset.
func (h Host) FrpsTCPMuxPort() int { return h.PortBase + FrpsTCPMuxPortOffset }

// FrpsTCPMuxAddr is "127.0.0.1:<FrpsTCPMuxPort>", the transport address the
// front dials for an Instance's UID.
func (h Host) FrpsTCPMuxAddr() string { return loopback(h.FrpsTCPMuxPort()) }

// FrpsWebPort is frps's web server port: the port base plus FrpsWebPortOffset.
func (h Host) FrpsWebPort() int { return h.PortBase + FrpsWebPortOffset }

// FrpsWebAddr is "127.0.0.1:<FrpsWebPort>", the IPv4 loopback address of frps's
// web server (HBEP-6, Path state).
func (h Host) FrpsWebAddr() string { return loopback(h.FrpsWebPort()) }

// ControllerMetricsPort is the lifecycle controller's /metrics port: the port
// base plus ControllerMetricsPortOffset.
func (h Host) ControllerMetricsPort() int { return h.PortBase + ControllerMetricsPortOffset }

// ControllerMetricsAddr is "127.0.0.1:<ControllerMetricsPort>", the bind
// address of the lifecycle controller's metrics server.
func (h Host) ControllerMetricsAddr() string { return loopback(h.ControllerMetricsPort()) }

// FrpsWebPasswordFile is <state>/frps/web-password, mode 600, which holds the
// password of frps's web server (HBEP-6, frps on the control-plane host, which
// proposes this path). The launcher writes it, with the password in frps's
// configuration file; the lifecycle controller reads it to list the proxies.
//
// HBEP-6 fixes only "random, in a mode-600 file". The contract's choice is the
// form of a key file (CheckKey: 64 lowercase hex characters, no newline), so the
// launcher writes it with NewKey and WriteKeyFile and the controller reads it
// with ReadKeyFile, which refuses another form, mode, owner or a symlink. A
// trailing newline from a shell would otherwise make the controller's password
// differ from frps's.
func (h Host) FrpsWebPasswordFile() string {
	return filepath.Join(h.StateDir, FrpsDirName, FrpsWebPasswordFileName)
}

// BulkCertFile is <state>/agent-endpoint/tls-bulk.crt, the bulk path's second
// certificate: the first's key, BulkDialHomeServerName only (beta; HBEP-6, The
// bulk path). The dial-home listener serves it, with AgentKeyFile, to a client
// that names BulkDialHomeServerName.
func (h Host) BulkCertFile() string {
	return filepath.Join(h.StateDir, AgentEndpointDirName, AgentBulkCertFileName)
}

// FrpsBulkBindPort is the second frps's bind port, for the bulk path: the port
// base plus FrpsBulkBindPortOffset.
func (h Host) FrpsBulkBindPort() int { return h.PortBase + FrpsBulkBindPortOffset }

// FrpsBulkBindAddr is "127.0.0.1:<FrpsBulkBindPort>", where the dial-home
// listener passes the bulk frpc's websocket (HBEP-5, Parameters:
// frpsBulkBindAddr's default).
func (h Host) FrpsBulkBindAddr() string { return loopback(h.FrpsBulkBindPort()) }

// FrpsBulkTCPMuxPort is the second frps's tcpmux CONNECT port: the port base
// plus FrpsBulkTCPMuxPortOffset.
func (h Host) FrpsBulkTCPMuxPort() int { return h.PortBase + FrpsBulkTCPMuxPortOffset }

// FrpsBulkTCPMuxAddr is "127.0.0.1:<FrpsBulkTCPMuxPort>", which the front's bulk
// transport dials (HBEP-5, Parameters: frpsBulkMuxAddr's default).
func (h Host) FrpsBulkTCPMuxAddr() string { return loopback(h.FrpsBulkTCPMuxPort()) }

// FrpsBulkWebPort is the second frps's web server port: the port base plus
// FrpsBulkWebPortOffset.
func (h Host) FrpsBulkWebPort() int { return h.PortBase + FrpsBulkWebPortOffset }

// FrpsBulkWebAddr is "127.0.0.1:<FrpsBulkWebPort>": the lifecycle controller
// reads the second frps's proxy list there, and the launcher its /healthz.
func (h Host) FrpsBulkWebAddr() string { return loopback(h.FrpsBulkWebPort()) }

// FrpsBulkWebPasswordFile is <state>/frps-bulk/web-password, mode 600: the
// second frps's web password, a key file as FrpsWebPasswordFile is, and never
// the same file (HBEP-6, The bulk path: its own web password).
func (h Host) FrpsBulkWebPasswordFile() string {
	return filepath.Join(h.StateDir, FrpsBulkDirName, FrpsWebPasswordFileName)
}

// EventLogPort is the durable log's client port: the port base plus EventLogPortOffset.
func (h Host) EventLogPort() int { return h.PortBase + EventLogPortOffset }

// EventLogAddr is "127.0.0.1:<EventLogPort>", where the controllers and the front connect to the
// durable log, with the token in EventLogTokenFile (HBEP-8, The durable log).
func (h Host) EventLogAddr() string { return loopback(h.EventLogPort()) }

// EventLogMonitorPort is nats-server's monitoring port, the log's health: the port base plus
// EventLogMonitorPortOffset.
func (h Host) EventLogMonitorPort() int { return h.PortBase + EventLogMonitorPortOffset }

// EventLogMonitorAddr is "127.0.0.1:<EventLogMonitorPort>", where the launcher asks GET /healthz
// and GET /jsz.
func (h Host) EventLogMonitorAddr() string { return loopback(h.EventLogMonitorPort()) }

// EventLogDir is <state>/eventlog, mode 700: the durable log's store, its configuration, its token
// and its caps (HBEP-8, The durable log, Where it runs).
func (h Host) EventLogDir() string { return filepath.Join(h.StateDir, "eventlog") }

// EventLogTokenFile is <state>/eventlog/token, mode 600: the log's token, which the launcher writes
// and the controllers and the front read (--event-log-token-file). The log refuses a client without it.
func (h Host) EventLogTokenFile() string { return filepath.Join(h.EventLogDir(), "token") }

// RelayKeeperDir is <state>/relaykeeper, mode 700: the relay keeper's own
// directory, which holds its state file, its process lock and its ssh
// directory (HBEP-6, The relay keeper; #343). The launcher's down keeps it.
func (h Host) RelayKeeperDir() string { return filepath.Join(h.StateDir, "relaykeeper") }

// RelayKeeperSocket is <state>/relaykeeper.sock, the relay keeper's Unix
// socket (HBEP-6, The relay keeper; #343): the keeper binds it, and the
// launcher passes it to the controller as --relay-keeper-socket. The launcher
// refuses a state directory of 80 bytes or more, so the path stays within
// MaxRelaySocketPath.
func (h Host) RelayKeeperSocket() string { return filepath.Join(h.StateDir, "relaykeeper.sock") }

// loopback is "127.0.0.1:<port>".
func loopback(port int) string { return "127.0.0.1:" + strconv.Itoa(port) }

// AllocationCredentialPath is where the lifecycle controller keeps an
// Allocation's credential: <dir>/allocations/<Allocation UID>, mode 600, where
// dir is the controller's credentials directory (HBEP-7, Provisioning). The
// lifecycle controller writes it once the create has returned the UID; the
// provider waits for it before it submits (docs/development.md), reads it to
// stage it, and the agent API's server reads it to authenticate.
//
// The file holds a key's form (CheckKey) and nothing else. Every writer uses
// WriteKeyFile, which the controller calls with a key from NewKey, and every
// reader ReadKeyFile.
func AllocationCredentialPath(dir, allocationUID string) string {
	return filepath.Join(dir, "allocations", allocationUID)
}

// InstanceKeyPath is where the lifecycle controller keeps an Instance's key:
// <dir>/instances/<Instance UID>, mode 600, which the front reads (HBEP-7,
// Keys). HBEP-7 fixes nothing more than that, so the contract's choice is that
// an Instance's key has the Allocation credential's form (CheckKey), and the
// file is written with WriteKeyFile and read with ReadKeyFile:
//
//   - the agent generates the key with NewKey at Instance start and sends it as
//     InstanceReport.Key until DesiredInstance.KeyStored is true;
//   - the lifecycle controller checks it with CheckKey, writes it with
//     WriteKeyFile and only then sets KeyStored;
//   - the front reads it with ReadKeyFile and sends it to the engine's serving
//     path as "Authorization: Bearer <key>".
func InstanceKeyPath(dir, instanceUID string) string {
	return filepath.Join(dir, "instances", instanceUID)
}

// AgentBuildName is the file name of the agent build for a CPU architecture
// in the controller's agent-builds directory: hb-agent-<cpuArch>, with the
// profile's cpuArch strings (aarch64, x86_64). Its SHA-256 is the
// agentDigest the lifecycle controller sets, and the provider finds the file
// to stage by that digest.
func AgentBuildName(cpuArch string) string { return AgentBinaryName + "-" + cpuArch }

// FrpcBuildName is the file name of the frpc build for a CPU architecture in
// the same agent-builds directory: frpc-<cpuArch>, with the profile's cpuArch
// strings (aarch64, x86_64), not frp's own (arm64, amd64). Its SHA-256 is the
// pinned digest in internal/launcher/frp-pins.txt, which the controller puts in
// agent.json (AgentConfig.FrpcDigest); the provider stages the file at
// StagedFrpcPath of that digest, and refuses one with another digest (HBEP-4,
// Submission: Files first). hack/fetch-frp.sh --agent-builds places it.
func FrpcBuildName(cpuArch string) string { return FrpcBinaryName + "-" + cpuArch }

// EnvoyBuildName is the file name of the Envoy build for a CPU architecture in the same agent-builds
// directory: envoy-<cpuArch>, with the profile's cpuArch strings. Its SHA-256 is the digest pinned in
// internal/agent/envoypin's envoy-pins.txt; the provider stages it at StagedEnvoyPath of that digest,
// and refuses one with another digest. hack/fetch-envoy.sh --agent-builds places it.
func EnvoyBuildName(cpuArch string) string { return EnvoyBinaryName + "-" + cpuArch }

// CheckCredential returns an error unless b is an Allocation credential's exact
// form, which is a key's form (CheckKey): 256 random bits as 64 lowercase hex
// characters, with no newline (HBEP-7, Provisioning). The error never contains b.
func CheckCredential(b []byte) error { return CheckKey(b) }
