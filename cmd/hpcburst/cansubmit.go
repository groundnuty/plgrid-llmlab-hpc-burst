package main

// hpcburst can-submit: can anything of this host's stack still submit a job, or still hold one (HBEP-11, Can
// anything still submit: hpcburst can-submit, beta; issue #834)? This file is the command line, the reads, the
// classification and the report. It reads the API (every namespace) and, for each cluster Provider, its queue
// listing through the Provider's own credentials, and it writes nothing: no API write, and no cluster call but
// the queue listing. What decides whether a deployment may still provision is internal/deploymentspec's
// ShutsDown, the lifecycle controller's own test; nothing here has a second copy of it.

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/accounting"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agentcli"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/sshrun"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// canSubmitUsage is the help of hpcburst can-submit.
const canSubmitUsage = `usage: hpcburst can-submit [--state-dir DIR | --kubeconfig FILE] [--json]

Says whether anything of this host's stack can still submit a job, or still holds one. It reads the API with
the host's kubeconfig (<state-dir>/kubeconfig), or the one --kubeconfig names (give one flag, never an empty
one), in every namespace: the
ModelDeployments, Instances, Allocations and Operations, the Providers with their PlatformProfiles, and the
accounting records. For each
cluster Provider it reads the queue listing of the calling user's jobs through the Provider's own credentials
file (read as the controller reads it), so it runs on the control-plane host; a managed Provider has no queue. It
writes nothing: no API object, and no command on a cluster but the queue listing.

A ModelDeployment is shut down (held, ended, being deleted or managed), windowed (it can submit until its
endTime) or able to submit (no endTime). An Instance is live until its phase is ended; an Allocation is live
unless it is Ended, Failed, Lost or Refused and no job of it is completing. A job is the stack's when its name is
exactly the job tag of one of the stack's Allocations, and live unless the scheduler reports a final state and the
job is not completing. A live job whose name has the shape of a tag but matches none of the stack's Allocations
is another stack's, listed and not counted, when its Allocation name fits no Provider this stack has or has had
(today's, and those its accounting records name); otherwise it makes the verdict UNKNOWN: it may be this stack's
job whose Allocation is gone. After a restore (<state-dir>/restored.json), such a job submitted before it, or
with no submit time, stays UNKNOWN while live; with --kubeconfig no state directory is read, so a restore cannot be
ruled out and no job is called another stack's.
In stable, every job the framework submits carries its stack's marker, --comment=hpcburst:<stack id> (the id in
<state-dir>/stack-id), and a live job that matches none of the stack's Allocations is judged by it first, whatever
its name: marked with this stack's id, it is a live job of the stack that nothing will end (UNSAFE); marked with
another id, another stack's, listed and not counted, unless it may be from before a restore whose backup recorded no
stack id (UNKNOWN). With this stack's id unknown (--kubeconfig, or no stack-id in the state directory), a marked job
stays UNKNOWN; a stack-id that cannot be read is a part not read. A job with no marker follows the rules above.
Any other name is not the framework's and is not counted.

Exit codes: 0 SAFE (every deployment shut down, nothing live, every part read), 1 UNSAFE (something can submit
or is live; it wins over UNKNOWN), 3 UNKNOWN (nothing UNSAFE, but a part could not be read or a tag-shaped live
job is unmatched; never SAFE), 2 a usage error. --json prints {"schemaVersion": 1, "canSubmit": {...}} with the
same parts and "verdict": "safe", "unsafe" or "unknown".

When the ModelDeployments and the Allocations were both read and none exists, a line says that the framework will
submit nothing new (--json: "nothingWillSubmit": true, left out otherwise). It changes no verdict: a job already
queued, or a part not read, counts as before, so an empty stack whose queue cannot be read stays UNKNOWN.`

// canSubmitHeading is the first line of the text report.
const canSubmitHeading = "Can anything of this host's stack still submit a job, or still hold one?"

// canSubmitNothingLine is the text report's line for nothingWillSubmit, just above the verdict.
const canSubmitNothingLine = "no ModelDeployment or Allocation exists, so the framework will submit nothing new"

// Verdicts of the report; the exit code follows them.
const (
	verdictSafe    = "safe"
	verdictUnsafe  = "unsafe"
	verdictUnknown = "unknown"

	// exitUnsafe and exitUnknown are can-submit's own: 1 is UNSAFE (a fact that something can submit or is
	// live), and 3 is UNKNOWN. hpcburst status's 3, stopped, is another command's.
	exitUnsafe  = exitFail
	exitUnknown = 3
)

// canSubmitQueueTimeout bounds one Provider's whole queue read: the connection and the listing.
const canSubmitQueueTimeout = 2 * time.Minute

// queueLister is what the command needs of a Provider's batch connection: the queue listing of the calling user's
// jobs, each with the scheduler's own state. *slurm.Batch implements it. It is QueueStates and not Queue: Queue gives
// each job a phase and fails the whole listing for one job it can give none (an empty state, or a base state such as
// SPECIAL_EXIT, RESIZING or STAGE_OUT), so a foreign job under the same login could turn a live job of the stack from
// UNSAFE into UNKNOWN.
type queueLister interface {
	QueueStates(ctx context.Context) ([]slurm.QueueState, error)
}

// queueOpener makes the queue reader of one cluster Provider from its validated profile and credentials, which
// the command has read as the Provider's controller reads them (slurm.ProfileReader). The caller closes the
// Closer. It is the command's one seam to a cluster: production builds the controller's ssh batch (sshQueueOpener),
// a test hands it slurm.NewBatch over a fakeslurm session.
type queueOpener func(v slurm.Validated) (queueLister, io.Closer, error)

type nopCloser struct{}

func (nopCloser) Close() error { return nil }

// sshQueueOpener returns the production opener: per Provider an ssh transport (one master per login node and
// credential file, under a control directory of this run's own, so it never shares the controller's master) and
// a slurm.Batch over it, as the Provider controller builds one (providerctl.SSHPlatform). Every read is fresh.
// done removes the control directory; call it after the last Close.
func sshQueueOpener() (open queueOpener, done func()) {
	dir := ""
	open = func(v slurm.Validated) (queueLister, io.Closer, error) {
		if dir == "" {
			base := os.Getenv("XDG_RUNTIME_DIR")
			if !filepath.IsAbs(base) {
				base = os.TempDir()
			}
			d, err := os.MkdirTemp(base, "hpcburst-cs-")
			if err != nil {
				return nil, nil, fmt.Errorf("make the ssh control directory: %w", err)
			}
			dir = d
		}
		t, err := sshrun.New(sshrun.Options{Name: "can-submit-" + v.Settings.Provider, Config: v.SSH, ControlDir: dir, MaxConcurrent: 1})
		if err != nil {
			return nil, nil, fmt.Errorf("the ssh transport: %w", err)
		}
		fresh := slurm.Options{PollInterval: time.Nanosecond, BusyInterval: time.Nanosecond}
		return slurm.NewBatch(t, v.Profile, v.Settings, fresh), t, nil
	}
	done = func() {
		if dir != "" {
			_ = os.RemoveAll(dir)
		}
	}
	return open, done
}

// canSubmitInput is what a run reads from: the API (or why there is none), the opener of cluster queues and the
// clock, read once.
type canSubmitInput struct {
	Client    client.Reader
	ClientErr error
	Open      queueOpener
	Now       time.Time
	// Restore is the state directory's restore record, nil when there is none; RestoreErr says why whether a restore
	// happened cannot be told (the record cannot be read, or no state directory was read). Either keeps every
	// unmatched tag-shaped job that a restore could have orphaned UNKNOWN.
	Restore    *launcher.RestoreRecord
	RestoreErr error
	// StackID is the state directory's stack id (stable; launcher.ReadStackID): "" with --kubeconfig, which reads no
	// state directory, and when the state directory has none. StackIDErr says why it could not be read: a part not
	// read. With no id, a live job marked with any stack id stays UNKNOWN.
	StackID    string
	StackIDErr error
	// NoStateDir says no state directory was read (--kubeconfig), so the stack's id is unknown.
	NoStateDir bool
}

// restoreOf is the restore record of the state directory dir, or why whether a restore happened cannot be told. An
// empty dir is the API named by --kubeconfig: no state directory is read, so a restore record cannot be seen.
func restoreOf(dir string) (*launcher.RestoreRecord, error) {
	if dir == "" {
		return nil, errors.New("no state directory was read (the API was named by --kubeconfig), so a restore of its store cannot be ruled out")
	}
	return launcher.ReadRestoreRecord(dir)
}

// restoreSkew is the margin for the skew between the host's clock, which the restore record holds, and the cluster's,
// which a job's submit time is on (HBEP-11, Can anything still submit: a job submitted before a restore).
const restoreSkew = 10 * time.Minute

// submittedBeforeRestore says whether a job may be an orphan of a restore: there is a restore record, and the job was
// submitted before its time plus the skew margin, or the listing gives no submit time.
func submittedBeforeRestore(j slurm.QueueState, rec *launcher.RestoreRecord) bool {
	if rec == nil {
		return false
	}
	return j.SubmitTime == nil || j.SubmitTime.Before(rec.RestoredAt.Add(restoreSkew))
}

func cmdCanSubmit(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flags("can-submit", stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, canSubmitUsage)
		fs.PrintDefaults()
	}
	var sd, kubeconfig string
	var asJSON bool
	fs.StringVar(&sd, "state-dir", "", stateDirUsage)
	fs.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig to read with (default <state-dir>/kubeconfig, the host's)")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if code, done := parse(fs, args); done {
		return code
	}
	// A flag that was given and is empty ("$VAR" with VAR unset) is a usage error, and so is giving both: which of
	// them was given is read from the flag set (Visit), not from the values, since an empty value looks like none and
	// would silently make the command read the default API, a different one from the person's intent.
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	switch {
	case given["state-dir"] && given["kubeconfig"]:
		fmt.Fprintln(stderr, "hpcburst can-submit: --state-dir and --kubeconfig name two APIs; give one")
		return exitUsage
	case given["state-dir"] && sd == "":
		fmt.Fprintln(stderr, "hpcburst can-submit: --state-dir is empty; give a directory, or leave the flag out for the default one")
		return exitUsage
	case given["kubeconfig"] && kubeconfig == "":
		fmt.Fprintln(stderr, "hpcburst can-submit: --kubeconfig is empty; give a file, or leave the flag out to read <state-dir>/kubeconfig")
		return exitUsage
	}
	in := canSubmitInput{Now: time.Now()}
	// A kubeconfig or a state directory that cannot be used is the API not read: UNKNOWN, never a plain failure,
	// whose exit code (1) here means UNSAFE.
	if !given["kubeconfig"] {
		if dir, err := stateDir(sd); err != nil {
			in.ClientErr = err
		} else {
			kubeconfig = filepath.Join(dir, "kubeconfig")
			in.Restore, in.RestoreErr = restoreOf(dir)
			in.StackID, in.StackIDErr = launcher.ReadStackID(dir)
		}
	} else {
		in.Restore, in.RestoreErr = restoreOf("")
		in.NoStateDir = true
	}
	if in.ClientErr == nil {
		in.Client, in.ClientErr = canSubmitClient(kubeconfig)
	}
	open, done := sshQueueOpener()
	defer done()
	in.Open = open
	return runCanSubmit(ctx, in, asJSON, stdout)
}

// canSubmitClient is a client of the API the kubeconfig names, with the framework's types. The file is loaded by
// agentcli's one loader: by itself (an empty file is an error and never the in-cluster configuration or another
// kubeconfig), and a fault in it is a fixed message that names the file and never quotes it, since client-go's own
// text can hold the file's credentials and this error reaches the report.
// canSubmitScheme is the scheme of can-submit's API client: the framework's types, and the ControllerRevisions that
// hold the accounting records, whose Provider names are the Providers this stack has had.
func canSubmitScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return scheme, nil
}

func canSubmitClient(kubeconfig string) (client.Client, error) {
	cfg, err := agentcli.RESTConfigFromKubeconfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	cfg.Timeout = 30 * time.Second
	scheme, err := canSubmitScheme()
	if err != nil {
		return nil, err
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("connect to the API server: %w", err)
	}
	return c, nil
}

// runCanSubmit reads, classifies, prints the report and returns the exit code of its verdict.
func runCanSubmit(ctx context.Context, in canSubmitInput, asJSON bool, stdout io.Writer) int {
	r := gatherCanSubmit(ctx, in)
	if asJSON {
		emitJSON(stdout, canSubmitEnvelope{SchemaVersion: 1, CanSubmit: r})
	} else {
		printCanSubmit(stdout, r)
	}
	switch r.Verdict {
	case verdictSafe:
		return exitOK
	case verdictUnsafe:
		return exitUnsafe
	}
	return exitUnknown
}

// canSubmitEnvelope is the --json output: the report under "canSubmit", as docs/agent-cli.md's outputs wrap
// theirs. The verdict is no boolean: a consumer reads "verdict", and UNKNOWN cannot be taken for safe. The report's
// one boolean of its own, nothingWillSubmit, is there only when true and is no verdict (canSubmitReport).
type canSubmitEnvelope struct {
	SchemaVersion int              `json:"schemaVersion"`
	CanSubmit     *canSubmitReport `json:"canSubmit"`
}

// canSubmitReport is what the command found. Times are RFC 3339 in UTC; a field that is empty is left out,
// except the lists, which are always arrays.
type canSubmitReport struct {
	// Verdict is "safe", "unsafe" or "unknown".
	Verdict string `json:"verdict"`
	// Reasons say why the verdict is not safe: each fact that made it unsafe, then each part that could not be
	// read, and each unmatched tag-shaped live job. Empty for safe.
	Reasons []canSubmitReason `json:"reasons"`
	// ReadAt is the clock the classification used.
	ReadAt time.Time `json:"readAt"`
	// Seen counts what was read, so a verdict over an empty or wrong API shows as such.
	Seen        canSubmitSeen         `json:"seen"`
	Deployments []canSubmitDeployment `json:"deployments"`
	// Instances and Allocations list the live ones only.
	Instances   []canSubmitInstance   `json:"instances"`
	Allocations []canSubmitAllocation `json:"allocations"`
	Providers   []canSubmitProvider   `json:"providers"`
	// Operations are those confirmed and not finished, information only (HBEP-10): what they change shows in the
	// deployments' classes.
	Operations []canSubmitOperation `json:"operations"`
	// Records says what the accounting records gave: the Providers this stack has had, which tell another stack's
	// tag-shaped jobs from this stack's.
	Records canSubmitRecords `json:"records"`
	// Restore is the store's last restore, when the state directory records one, or why that cannot be told.
	Restore *canSubmitRestore `json:"restore,omitempty"`
	// StackID is this stack's id, which its jobs' comments carry as hpcburst:<id> (stable); "" when it is unknown.
	// StackIDError says why it could not be read.
	StackID      string `json:"stackId,omitempty"`
	StackIDError string `json:"stackIdError,omitempty"`
	// NothingWillSubmit is true only when the ModelDeployments and the Allocations were both read, in every namespace,
	// and neither list holds any: the framework will submit nothing new, since the lifecycle controller makes an
	// Allocation only for a ModelDeployment and the Provider's controller submits only for an Allocation. It is left out
	// whenever either list, or the API, was not read: a failed read never claims it. It is no verdict and changes none:
	// a job already queued, an unmatched job or a part not read still counts, so an empty stack whose queue cannot be
	// read is UNKNOWN with it.
	NothingWillSubmit bool `json:"nothingWillSubmit,omitempty"`
}

// canSubmitRestore is what the restore record says: a job submitted before RestoredAt may be an orphan of a Provider
// the restore dropped. Error says why it could not be read.
type canSubmitRestore struct {
	RestoredAt *time.Time `json:"restoredAt,omitempty"`
	Error      string     `json:"error,omitempty"`
}

// canSubmitRecords is the read of the accounting records (HBEP-8, Provider accounting), which name the Provider of
// every ended Allocation and are kept after the Allocation is deleted.
type canSubmitRecords struct {
	// Read is true when the records were listed and every one parsed. Only then can a tag-shaped job be another
	// stack's.
	Read bool `json:"read"`
	// Error says why they were not read: the list failed, or a record did not parse.
	Error string `json:"error,omitempty"`
	// Providers are the Provider names the records hold, sorted, each once.
	Providers []string `json:"providers,omitempty"`
}

type canSubmitReason struct {
	// Kind is "unsafe" or "unknown".
	Kind string `json:"kind"`
	Text string `json:"text"`
}

type canSubmitSeen struct {
	ModelDeployments int `json:"modelDeployments"`
	Instances        int `json:"instances"`
	Allocations      int `json:"allocations"`
	Providers        int `json:"providers"`
}

// Classes of a deployment.
const (
	classShutDown = "shutDown"
	classWindowed = "windowed"
	classAble     = "ableToSubmit"
)

type canSubmitDeployment struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// Class is "shutDown", "windowed" or "ableToSubmit".
	Class string `json:"class"`
	// Reason is why a shut-down deployment provisions nothing: held, ended, being deleted or managed.
	Reason string `json:"reason,omitempty"`
	// EndTime is the deployment's endTime, when it has one: ahead for a windowed one, passed for an ended one.
	EndTime *time.Time `json:"endTime,omitempty"`
}

type canSubmitInstance struct {
	Namespace  string `json:"namespace"`
	Name       string `json:"name"`
	Phase      string `json:"phase,omitempty"`
	Allocation string `json:"allocation,omitempty"`
}

type canSubmitAllocation struct {
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	Phase           string `json:"phase,omitempty"`
	Provider        string `json:"provider,omitempty"`
	ModelDeployment string `json:"modelDeployment,omitempty"`
	JobCompleting   bool   `json:"jobCompleting,omitempty"`
}

// Queue states of a Provider.
const (
	queueRead    = "read"
	queueNotRead = "notRead"
	queueManaged = "none"
)

type canSubmitProvider struct {
	Name string `json:"name"`
	// Kind is "cluster", or "managed" for a Provider with no queue (HBEP-5).
	Kind string `json:"kind"`
	// Queue is "read", "notRead", or "none" for a managed Provider, which is not read and not counted as not
	// read.
	Queue string `json:"queue"`
	// Error says why the queue was not read.
	Error string `json:"error,omitempty"`
	// Listed is how many jobs of the calling user the listing held.
	Listed int `json:"listed,omitempty"`
	// Jobs are the listed jobs whose name is exactly the job tag of one of the stack's Allocations, live or not.
	Jobs []canSubmitJob `json:"jobs,omitempty"`
	// Unmatched are the live jobs with a name of the shape of a tag that match none of the stack's Allocations and
	// may be this stack's: each makes the verdict UNKNOWN.
	Unmatched []canSubmitJob `json:"unmatched,omitempty"`
	// Foreign are the live jobs that match none of the stack's Allocations and are another stack's, listed and not
	// counted: marked with another stack's id, or, unmarked, with a name of the shape of a tag whose Allocation-name part
	// fits no Provider this stack has or has had.
	Foreign []canSubmitJob `json:"foreign,omitempty"`
	// Orphans are the live jobs marked with this stack's id that match none of its Allocations, whatever their name:
	// live jobs of the stack that nothing will end, or whose Allocation could not be read. Each makes the verdict
	// UNSAFE (stable).
	Orphans []canSubmitJob `json:"orphans,omitempty"`
	// Ignored counts the listed jobs that are neither: another name, or a tag-shaped name no longer live.
	Ignored int `json:"ignored,omitempty"`
}

type canSubmitJob struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	State []string `json:"state"`
	// Live is true unless the scheduler reports a final state and the job is not completing.
	Live bool `json:"live"`
	// ProviderPrefix is, for another stack's job, the start of the Provider name its Allocation name was made from.
	ProviderPrefix string `json:"providerPrefix,omitempty"`
	// SubmitTime is when the scheduler says the job was submitted, when the listing gives it.
	SubmitTime *time.Time `json:"submitTime,omitempty"`
	// Stack is the stack id the job's comment names (hpcburst:<id>), "" for a job with no marker.
	Stack string `json:"stack,omitempty"`
	// Allocation is the matched Allocation, namespace/name.
	Allocation string `json:"allocation,omitempty"`
}

type canSubmitOperation struct {
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	Action          string `json:"action"`
	ModelDeployment string `json:"modelDeployment,omitempty"`
	Phase           string `json:"phase,omitempty"`
}

// finalJobStates are the scheduler's final job states (HBEP-4, Phases); a job in one is not live unless it is
// completing. They are read from the job's own state, never from its phase, which maps a requeued job that still
// runs to Failed.
var finalJobStates = map[string]bool{
	"COMPLETED": true, "CANCELLED": true, "FAILED": true, "TIMEOUT": true, "NODE_FAIL": true,
	"PREEMPTED": true, "OUT_OF_MEMORY": true, "BOOT_FAIL": true, "DEADLINE": true,
}

// jobIsLive says whether a job of the queue listing is live, from the scheduler's own state: it is unless its base
// state is a final one and it has no COMPLETING flag. Held, pending, running, suspended, requeued, configuring and
// completing jobs all are, and so is a job with no state or a base state this code does not know, since a state that
// cannot be read is not a final one.
func jobIsLive(state []string) bool {
	if provider.StateHasFlag(state, provider.FlagCompleting) {
		return true
	}
	if len(state) == 0 {
		return true
	}
	return !finalJobStates[strings.ToUpper(state[0])]
}

// tagShape is what v1alpha1.JobTag can make: hb-, 1 to 40 characters of an Allocation name (lowercase letters,
// digits, '.' and '-'; the name is cut at 40 without trimming, so it may end in '-'), '-', and 12 lowercase hex
// digits.
var tagShape = regexp.MustCompile(`^hb-[a-z0-9.-]{1,40}-[0-9a-f]{12}$`)

// allocationNamePart is the Allocation-name part of a name of the shape of a tag: what lies between "hb-" and the
// final "-" and 12 hex digits.
func allocationNamePart(tag string) string { return tag[len("hb-") : len(tag)-len("-")-12] }

// fitsProvider says whether n, the Allocation-name part of a tag, can come from an Allocation the lifecycle
// controller made on Provider p (HBEP-11, Can anything still submit). The controller names every Allocation
// randomName(p) (internal/lifecycle): p with trailing '-' and '.' trimmed, '-', and 5 characters of [a-z0-9]; and
// JobTag keeps the name's first 40 characters. So with a = trimmed p + "-", n fits when it has min(40, len(a)+5)
// characters, begins with the first min(40, len(a)) characters of a, and every character after them is in [a-z0-9].
func fitsProvider(n, p string) bool {
	a := strings.TrimRight(p, "-.") + "-"
	k := min(40, len(a))
	if len(n) != min(40, len(a)+5) || !strings.HasPrefix(n, a[:k]) {
		return false
	}
	for _, c := range n[k:] {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// providerPrefix is the start of the Provider name an Allocation-name part was made from (HBEP-11, Can anything still
// submit): the part less a final "-" and 5 characters of [a-z0-9] when it is shorter than 40 characters and ends so, else
// the part itself, a start of a Provider name.
func providerPrefix(n string) string {
	if len(n) >= 40 || len(n) < 7 || n[len(n)-6] != '-' {
		return n
	}
	for _, c := range n[len(n)-5:] {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return n
		}
	}
	return n[:len(n)-6]
}

// allocationIsLive says whether an Allocation is live: unless its phase is Ended, Failed, Lost or Refused and no
// job of it is completing. An Allocation with no phase yet, Submitting, SubmissionUnknown, Held, Pending or
// Running is live, and so is a phase this code does not know.
func allocationIsLive(a *v1alpha1.Allocation) bool {
	if a.Status.AtProvider.JobCompleting {
		return true
	}
	switch a.Status.AtProvider.Phase {
	case v1alpha1.AllocationEnded, v1alpha1.AllocationFailed, v1alpha1.AllocationLost, v1alpha1.AllocationRefused:
		return false
	}
	return true
}

// operationIsOpen says whether an Operation is confirmed and not finished (HBEP-10): the owner confirmed a plan, and
// the phase is not Done, Stale or Refused, and the Operation is not a PartlyFailed one with status.finishedAt set. A
// PartlyFailed Operation whose failures are still retried has no finishedAt, and still holds the one-at-a-time slot
// and its Allocations; it is finished only once every failure is final (the lifecycle controller's isExecuting).
func operationIsOpen(o *v1alpha1.Operation) bool {
	if o.Spec.Confirm == nil {
		return false
	}
	switch o.Status.Phase {
	case v1alpha1.OperationPhaseDone, v1alpha1.OperationPhaseStale, v1alpha1.OperationPhaseRefused:
		return false
	case v1alpha1.OperationPhasePartlyFailed:
		return o.Status.FinishedAt == nil
	}
	return true
}

func key(namespace, name string) string { return namespace + "/" + name }

// gatherCanSubmit reads every part, whatever another part's read did, and classifies. A part that cannot be read
// is noted and makes the verdict UNKNOWN unless a fact already makes it UNSAFE.
func gatherCanSubmit(ctx context.Context, in canSubmitInput) *canSubmitReport {
	r := &canSubmitReport{
		ReadAt: in.Now.UTC(), Reasons: []canSubmitReason{}, Deployments: []canSubmitDeployment{},
		Instances: []canSubmitInstance{}, Allocations: []canSubmitAllocation{}, Providers: []canSubmitProvider{},
		Operations: []canSubmitOperation{},
	}
	unsafe := func(format string, a ...any) {
		r.Reasons = append(r.Reasons, canSubmitReason{Kind: verdictUnsafe, Text: fmt.Sprintf(format, a...)})
	}
	var unknown []canSubmitReason
	notRead := func(format string, a ...any) {
		unknown = append(unknown, canSubmitReason{Kind: verdictUnknown, Text: fmt.Sprintf(format, a...)})
	}

	if in.ClientErr != nil || in.Client == nil {
		err := in.ClientErr
		if err == nil {
			err = fmt.Errorf("no API client")
		}
		notRead("the API was not read: %v", err)
		return finishCanSubmit(r, unknown)
	}
	c := in.Client

	// Deployments: the lifecycle controller's own test, nothing else.
	var mds v1alpha1.ModelDeploymentList
	mdsRead := true
	if err := c.List(ctx, &mds); err != nil {
		mdsRead = false
		notRead("the ModelDeployments were not read: %v", err)
	}
	r.Seen.ModelDeployments = len(mds.Items)
	for i := range mds.Items {
		md := &mds.Items[i]
		d := canSubmitDeployment{Namespace: md.Namespace, Name: md.Name}
		if md.Spec.EndTime != nil {
			t := md.Spec.EndTime.UTC()
			d.EndTime = &t
		}
		switch down, reason := deploymentspec.ShutsDown(md, in.Now); {
		case down:
			d.Class, d.Reason = classShutDown, reason
		case md.Spec.EndTime != nil:
			d.Class = classWindowed
			unsafe("ModelDeployment %s can submit until %s", key(md.Namespace, md.Name), d.EndTime.Format(time.RFC3339))
		default:
			d.Class = classAble
			unsafe("ModelDeployment %s can submit: it is not shut down and has no endTime", key(md.Namespace, md.Name))
		}
		r.Deployments = append(r.Deployments, d)
	}
	sort.Slice(r.Deployments, func(i, j int) bool {
		return key(r.Deployments[i].Namespace, r.Deployments[i].Name) < key(r.Deployments[j].Namespace, r.Deployments[j].Name)
	})

	// Instances.
	var insts v1alpha1.InstanceList
	if err := c.List(ctx, &insts); err != nil {
		notRead("the Instances were not read: %v", err)
	}
	r.Seen.Instances = len(insts.Items)
	for i := range insts.Items {
		it := &insts.Items[i]
		if it.Status.Phase == v1alpha1.InstanceEnded {
			continue
		}
		r.Instances = append(r.Instances, canSubmitInstance{
			Namespace: it.Namespace, Name: it.Name, Phase: string(it.Status.Phase), Allocation: it.Spec.AllocationRef.Name,
		})
		unsafe("Instance %s is live (phase %s)", key(it.Namespace, it.Name), phaseText(string(it.Status.Phase)))
	}
	sort.Slice(r.Instances, func(i, j int) bool {
		return key(r.Instances[i].Namespace, r.Instances[i].Name) < key(r.Instances[j].Namespace, r.Instances[j].Name)
	})

	// Allocations, and the tags of all of them: a job is matched against every Allocation of the stack, whichever
	// Provider the Allocation names, since a tag is unique to its Allocation.
	var allocs v1alpha1.AllocationList
	allocsRead := true
	if err := c.List(ctx, &allocs); err != nil {
		allocsRead = false
		notRead("the Allocations were not read: %v", err)
	}
	r.Seen.Allocations = len(allocs.Items)
	tags := map[string]string{}
	for i := range allocs.Items {
		a := &allocs.Items[i]
		tags[v1alpha1.JobTag(a.Namespace, a.Name, a.UID)] = key(a.Namespace, a.Name)
		if !allocationIsLive(a) {
			continue
		}
		la := canSubmitAllocation{
			Namespace: a.Namespace, Name: a.Name, Phase: string(a.Status.AtProvider.Phase),
			JobCompleting: a.Status.AtProvider.JobCompleting,
		}
		if a.Spec.ProviderConfigReference != nil {
			la.Provider = a.Spec.ProviderConfigReference.Name
		}
		if a.Spec.ModelDeploymentRef != nil {
			la.ModelDeployment = a.Spec.ModelDeploymentRef.Name
		}
		r.Allocations = append(r.Allocations, la)
		unsafe("Allocation %s is live (phase %s%s)", key(a.Namespace, a.Name), phaseText(la.Phase), completingText(la.JobCompleting))
	}
	sort.Slice(r.Allocations, func(i, j int) bool {
		return key(r.Allocations[i].Namespace, r.Allocations[i].Name) < key(r.Allocations[j].Namespace, r.Allocations[j].Name)
	})
	// Nothing new will be submitted only when both lists were read and neither holds any object at all, dead ones
	// included: a held or ended deployment can be reopened, and a dead Allocation is still the framework's.
	r.NothingWillSubmit = mdsRead && allocsRead && len(mds.Items) == 0 && len(allocs.Items) == 0

	// Operations: information.
	var ops v1alpha1.OperationList
	if err := c.List(ctx, &ops); err != nil {
		notRead("the Operations were not read: %v", err)
	}
	for i := range ops.Items {
		o := &ops.Items[i]
		if !operationIsOpen(o) {
			continue
		}
		r.Operations = append(r.Operations, canSubmitOperation{
			Namespace: o.Namespace, Name: o.Name, Action: string(o.Spec.Action),
			ModelDeployment: o.Spec.ModelDeploymentRef.Name, Phase: string(o.Status.Phase),
		})
	}
	sort.Slice(r.Operations, func(i, j int) bool {
		return key(r.Operations[i].Namespace, r.Operations[i].Name) < key(r.Operations[j].Namespace, r.Operations[j].Name)
	})

	// Providers: a managed one has no queue; a cluster one's queue is read with its own credentials. A Provider
	// whose profile is missing, or whose kind cannot be told because the profiles were not read, is read as a
	// cluster Provider, and its read then fails and says why: never skipped as managed.
	var provs v1alpha1.ProviderList
	err := c.List(ctx, &provs)
	if err != nil {
		notRead("the Providers were not read: %v", err)
	}
	r.Seen.Providers = len(provs.Items)
	var profiles v1alpha1.PlatformProfileList
	if err := c.List(ctx, &profiles); err != nil {
		notRead("the PlatformProfiles were not read: %v", err)
	}
	kinds := map[string]v1alpha1.PlatformKind{}
	for i := range profiles.Items {
		kinds[profiles.Items[i].Name] = profiles.Items[i].Spec.ProviderKind
	}

	// The Providers this stack has had: today's, and those the accounting records name. A tag-shaped job that
	// matches no Allocation is another stack's only when both reads are whole and its name part fits none of them.
	// A record that does not parse might name a Provider, so it counts as the records not read. These reads alone
	// never make the verdict UNKNOWN: they only decide whether such a job can be called another stack's.
	providersRead := err == nil
	known := map[string]string{} // Provider name -> how this stack had it: "current" or "recorded"
	for i := range provs.Items {
		known[provs.Items[i].Name] = "current"
	}
	var revs appsv1.ControllerRevisionList
	if lerr := c.List(ctx, &revs, client.MatchingLabels{v1alpha1.LabelRecord: v1alpha1.RecordAccounting}); lerr != nil {
		r.Records.Error = "the accounting records were not listed: " + lerr.Error()
	} else {
		// The records' Provider names (accounting.RecordedProviders, which logs prune --audit counts too). A record
		// that does not parse leaves the others' names and the records not read.
		names, rerr := accounting.RecordedProviders(revs.Items)
		r.Records.Read = rerr == nil
		if rerr != nil {
			r.Records.Error = rerr.Error()
		}
		r.Records.Providers = names
		for _, name := range names {
			if _, ok := known[name]; !ok {
				known[name] = "recorded"
			}
		}
	}
	switch {
	case in.RestoreErr != nil:
		r.Restore = &canSubmitRestore{Error: in.RestoreErr.Error()}
	case in.Restore != nil:
		at := in.Restore.RestoredAt.UTC()
		r.Restore = &canSubmitRestore{RestoredAt: &at}
	}
	r.StackID = in.StackID
	if in.StackIDErr != nil {
		r.StackIDError = in.StackIDErr.Error()
		notRead("the stack id could not be read: %v", in.StackIDErr)
	}
	// ownIDUnknown says why this stack's id is unknown, "" when it is known: a job marked with any id then stays UNKNOWN.
	ownIDUnknown := ""
	switch {
	case in.StackIDErr != nil:
		ownIDUnknown = "the stack id could not be read"
	case in.NoStateDir:
		ownIDUnknown = "no state directory was read (--kubeconfig)"
	case in.StackID == "":
		ownIDUnknown = "the state directory has no stack id"
	}
	// fitting is the first of this stack's Providers that a name part fits, current ones before recorded ones.
	fitting := func(n string) (string, string) {
		names := make([]string, 0, len(known))
		for name := range known {
			names = append(names, name)
		}
		sort.Slice(names, func(i, j int) bool {
			if known[names[i]] != known[names[j]] {
				return known[names[i]] == "current"
			}
			return names[i] < names[j]
		})
		for _, name := range names {
			if fitsProvider(n, name) {
				return name, known[name]
			}
		}
		return "", ""
	}
	sort.Slice(provs.Items, func(i, j int) bool { return provs.Items[i].Name < provs.Items[j].Name })
	for i := range provs.Items {
		p := &provs.Items[i]
		cp := canSubmitProvider{Name: p.Name, Kind: "cluster"}
		if kinds[p.Spec.PlatformProfileRef.Name] == v1alpha1.PlatformManaged {
			cp.Kind, cp.Queue = "managed", queueManaged
			r.Providers = append(r.Providers, cp)
			continue
		}
		jobs, err := readQueue(ctx, c, in.Open, p.Name)
		if err != nil {
			cp.Queue, cp.Error = queueNotRead, err.Error()
			notRead("the queue of Provider %s was not read: %v", p.Name, err)
			r.Providers = append(r.Providers, cp)
			continue
		}
		cp.Queue, cp.Listed = queueRead, len(jobs)
		for _, j := range jobs {
			cj := canSubmitJob{ID: j.ID, Name: j.Name, State: append([]string{}, j.State...), Live: jobIsLive(j.State), SubmitTime: j.SubmitTime}
			if a, ok := tags[j.Name]; ok {
				cj.Allocation = a
				cp.Jobs = append(cp.Jobs, cj)
				if cj.Live {
					unsafe("job %s %s of Allocation %s is live on Provider %s (state %s)", j.ID, j.Name, a, p.Name, strings.Join(cj.State, ","))
				}
				continue
			}
			// The stack's marker first, whatever the job's name and whether or not the Allocations were read (stable;
			// HBEP-11, Can anything still submit, The stack's marker).
			if id, marked := v1alpha1.StackIDOfComment(j.Comment); marked && cj.Live {
				cj.Stack = id
				switch {
				case ownIDUnknown != "":
					cp.Unmatched = append(cp.Unmatched, cj)
					notRead("job %s %s on Provider %s is live, marked with the stack id %s, and matches none of the stack's Allocations; this stack's own id is unknown (%s), so whose it is cannot be told",
						j.ID, j.Name, p.Name, id, ownIDUnknown)
				case id == in.StackID:
					cp.Orphans = append(cp.Orphans, cj)
					unsafe("job %s %s on Provider %s is live, marked as this stack's (%s), and matches none of the stack's Allocations: a live job of the stack that nothing will end, or one whose Allocation could not be read (state %s)",
						j.ID, j.Name, p.Name, id, strings.Join(cj.State, ","))
				case in.RestoreErr != nil:
					cp.Unmatched = append(cp.Unmatched, cj)
					notRead("job %s %s on Provider %s is live, marked with another stack's id (%s), and whether a restore could have left it to this stack cannot be told: %v",
						j.ID, j.Name, p.Name, id, in.RestoreErr)
				case in.Restore != nil && !in.Restore.StackIDRecorded && submittedBeforeRestore(j, in.Restore):
					cp.Unmatched = append(cp.Unmatched, cj)
					notRead("job %s %s on Provider %s is live, marked with another stack's id (%s): the store was restored at %s from a backup that recorded no stack id, and the job is from before it, so it may be this stack's",
						j.ID, j.Name, p.Name, id, in.Restore.RestoredAt.UTC().Format(time.RFC3339))
				default:
					cp.Foreign = append(cp.Foreign, cj)
				}
				continue
			}
			if tagShape.MatchString(j.Name) && cj.Live {
				n := allocationNamePart(j.Name)
				prov, how := fitting(n)
				switch {
				case !allocsRead || !providersRead || !r.Records.Read:
					// Another stack's needs a job shown to match none of the stack's Allocations, and to fit none of its
					// Providers: with the Allocations, the Providers or the records not read whole, neither is shown.
					cp.Unmatched = append(cp.Unmatched, cj)
					why := r.Records.Error
					switch {
					case !allocsRead:
						why = "the Allocations were not read"
					case !providersRead:
						why = "the Providers were not read"
					}
					notRead("job %s on Provider %s is live, named like a job tag (%s) and matches none of the stack's Allocations, and whether it is another stack's cannot be told: %s", j.ID, p.Name, j.Name, why)
				case in.RestoreErr != nil:
					cp.Unmatched = append(cp.Unmatched, cj)
					notRead("job %s on Provider %s is live, named like a job tag (%s) and matches none of the stack's Allocations, and whether a restore could have orphaned it cannot be told: %v", j.ID, p.Name, j.Name, in.RestoreErr)
				case submittedBeforeRestore(j, in.Restore):
					cp.Unmatched = append(cp.Unmatched, cj)
					when := "its submit time is unknown"
					if j.SubmitTime != nil {
						when = "it was submitted at " + j.SubmitTime.UTC().Format(time.RFC3339)
					}
					notRead("job %s on Provider %s is live, named like a job tag (%s) and matches none of the stack's Allocations: the store was restored at %s and %s, before it, so it may be an orphan of a Provider the restore dropped", j.ID, p.Name, j.Name, in.Restore.RestoredAt.UTC().Format(time.RFC3339), when)
				case prov != "":
					cp.Unmatched = append(cp.Unmatched, cj)
					had := "a Provider of this stack"
					if how == "recorded" {
						had = "a Provider this stack had (an accounting record names it)"
					}
					notRead("job %s on Provider %s is live, named like a job tag (%s) whose Allocation name fits %s, %s, and matches none of the stack's Allocations: it may be this stack's job whose Allocation is gone", j.ID, p.Name, j.Name, prov, had)
				default:
					cj.ProviderPrefix = providerPrefix(n)
					cp.Foreign = append(cp.Foreign, cj)
				}
				continue
			}
			cp.Ignored++
		}
		sortJobs(cp.Jobs)
		sortJobs(cp.Unmatched)
		sortJobs(cp.Foreign)
		sortJobs(cp.Orphans)
		r.Providers = append(r.Providers, cp)
	}
	return finishCanSubmit(r, unknown)
}

// finishCanSubmit sets the verdict: UNSAFE wins over UNKNOWN, since something seen live or able to submit is a
// fact whatever else could not be read; UNKNOWN is never SAFE.
func finishCanSubmit(r *canSubmitReport, unknown []canSubmitReason) *canSubmitReport {
	switch {
	case len(r.Reasons) > 0:
		r.Verdict = verdictUnsafe
	case len(unknown) > 0:
		r.Verdict = verdictUnknown
	default:
		r.Verdict = verdictSafe
	}
	r.Reasons = append(r.Reasons, unknown...)
	return r
}

func sortJobs(js []canSubmitJob) {
	sort.Slice(js, func(i, j int) bool {
		if js[i].Name != js[j].Name {
			return js[i].Name < js[j].Name
		}
		return js[i].ID < js[j].ID
	})
}

// readQueue reads one cluster Provider's queue: its profile and credentials as the controller reads them, then
// the listing through the opener's connection, closed on return.
func readQueue(ctx context.Context, c client.Reader, open queueOpener, name string) ([]slurm.QueueState, error) {
	ctx, cancel := context.WithTimeout(ctx, canSubmitQueueTimeout)
	defer cancel()
	v, err := (&slurm.ProfileReader{Reader: c}).Read(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("the Provider's profile and credentials: %w", err)
	}
	if open == nil {
		return nil, fmt.Errorf("no way to reach the cluster")
	}
	q, closer, err := open(v)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	jobs, err := q.QueueStates(ctx)
	if err != nil {
		return nil, fmt.Errorf("the queue listing: %w", err)
	}
	return jobs, nil
}

func phaseText(p string) string {
	if p == "" {
		return "none yet"
	}
	return p
}

func completingText(c bool) string {
	if c {
		return ", a job is completing"
	}
	return ""
}

// printCanSubmit writes the report as text: a line per deployment with its class, the live Instances and
// Allocations, each Provider's queue, and the verdict with its reasons.
func printCanSubmit(w io.Writer, r *canSubmitReport) {
	fmt.Fprintln(w, canSubmitHeading)
	fmt.Fprintf(w, "read at %s: %d ModelDeployment(s), %d Instance(s), %d Allocation(s), %d Provider(s)\n",
		r.ReadAt.Format(time.RFC3339), r.Seen.ModelDeployments, r.Seen.Instances, r.Seen.Allocations, r.Seen.Providers)
	fmt.Fprintln(w, "deployments:")
	if len(r.Deployments) == 0 {
		fmt.Fprintln(w, "  none")
	}
	for _, d := range r.Deployments {
		line := "  " + key(d.Namespace, d.Name) + ": "
		switch d.Class {
		case classShutDown:
			line += "shut down (" + d.Reason + ")"
		case classWindowed:
			line += "windowed: can submit until " + d.EndTime.Format(time.RFC3339)
		default:
			line += "able to submit: no endTime"
		}
		fmt.Fprintln(w, line)
	}
	fmt.Fprintf(w, "live Instances: %d\n", len(r.Instances))
	for _, i := range r.Instances {
		fmt.Fprintf(w, "  %s: phase %s, Allocation %s\n", key(i.Namespace, i.Name), phaseText(i.Phase), i.Allocation)
	}
	fmt.Fprintf(w, "live Allocations: %d\n", len(r.Allocations))
	for _, a := range r.Allocations {
		fmt.Fprintf(w, "  %s: phase %s%s, Provider %s, ModelDeployment %s\n", key(a.Namespace, a.Name), phaseText(a.Phase),
			completingText(a.JobCompleting), a.Provider, a.ModelDeployment)
	}
	fmt.Fprintln(w, "providers:")
	if len(r.Providers) == 0 {
		fmt.Fprintln(w, "  none")
	}
	for _, p := range r.Providers {
		switch p.Queue {
		case queueManaged:
			fmt.Fprintf(w, "  %s (managed): no queue, nothing to read\n", p.Name)
		case queueNotRead:
			fmt.Fprintf(w, "  %s (cluster): queue NOT READ: %s\n", p.Name, p.Error)
		default:
			live := 0
			for _, j := range p.Jobs {
				if j.Live {
					live++
				}
			}
			fmt.Fprintf(w, "  %s (cluster): queue read, %d job(s) listed, %d of the stack (%d live), %d live marked as the stack's and unmatched, %d live and unmatched of unknown stack, %d of another stack, %d ignored\n",
				p.Name, p.Listed, len(p.Jobs), live, len(p.Orphans), len(p.Unmatched), len(p.Foreign), p.Ignored)
			for _, j := range p.Jobs {
				fmt.Fprintf(w, "    job %s %s: %s, %s (Allocation %s)\n", j.ID, j.Name, strings.Join(j.State, ","), liveText(j.Live), j.Allocation)
			}
			for _, j := range p.Orphans {
				fmt.Fprintf(w, "    ORPHAN job %s %s: %s (marked as this stack's, matches no Allocation)\n", j.ID, j.Name, strings.Join(j.State, ","))
			}
			for _, j := range p.Unmatched {
				fmt.Fprintf(w, "    UNMATCHED job %s %s: %s\n", j.ID, j.Name, strings.Join(j.State, ","))
			}
			for _, j := range p.Foreign {
				if j.Stack != "" {
					fmt.Fprintf(w, "    another stack's job %s %s: %s (marked as the stack %s, not counted)\n", j.ID, j.Name, strings.Join(j.State, ","), j.Stack)
					continue
				}
				fmt.Fprintf(w, "    another stack's job %s %s: %s (its Allocation name fits no Provider of this stack: Provider %s…, not counted)\n", j.ID, j.Name, strings.Join(j.State, ","), j.ProviderPrefix)
			}
		}
	}
	if r.Restore != nil {
		if r.Restore.RestoredAt != nil {
			fmt.Fprintf(w, "restore: the store was restored at %s; tag-shaped jobs submitted before it stay UNKNOWN while live\n", r.Restore.RestoredAt.Format(time.RFC3339))
		} else {
			fmt.Fprintf(w, "restore: NOT known (%s): no tag-shaped job is called another stack's\n", r.Restore.Error)
		}
	}
	if r.Records.Read {
		fmt.Fprintf(w, "accounting records: read; Providers this stack has had: %s\n", cmp.Or(strings.Join(r.Records.Providers, ", "), "none recorded"))
	} else {
		fmt.Fprintf(w, "accounting records: NOT read (%s): no tag-shaped job is called another stack's\n", r.Records.Error)
	}
	if len(r.Operations) > 0 {
		fmt.Fprintf(w, "Operations confirmed and not finished (information): %d\n", len(r.Operations))
		for _, o := range r.Operations {
			fmt.Fprintf(w, "  %s: %s of %s, phase %s\n", key(o.Namespace, o.Name), o.Action, o.ModelDeployment, phaseText(o.Phase))
		}
	}
	if r.NothingWillSubmit {
		fmt.Fprintln(w, canSubmitNothingLine)
	}
	fmt.Fprintf(w, "verdict: %s\n", strings.ToUpper(r.Verdict))
	for _, reason := range r.Reasons {
		fmt.Fprintf(w, "  - %s: %s\n", reason.Kind, reason.Text)
	}
}

func liveText(live bool) string {
	if live {
		return "live"
	}
	return "ended, not counted"
}
