package v1alpha1

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ProviderSpec is our access to one platform: provider settings (HBEP-4) and a
// credentials reference. Organization, platform, partition and account are
// also labels on the Provider (HBEP-3), so queries select by label.
type ProviderSpec struct {
	// PlatformProfileRef names the PlatformProfile of the provider's platform.
	// Several providers can share one platform and one profile.
	PlatformProfileRef ObjectReference `json:"platformProfileRef"`

	// Account is the account (or grant account) jobs are charged to. Provider
	// names appear in client model names, so the account is a label and a
	// field here, never part of the name.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Account string `json:"account,omitempty"`

	// Grant names the grant the account belongs to.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Grant string `json:"grant,omitempty"`

	// GrantEnd is when the Provider's grant ends (beta; HBEP-4, Provider
	// settings; HBEP-10, open question 12). Like the account and the grant it
	// is a provider setting, never in a shipped profile. hpcburst accounting
	// shows the time left to it, and HBEP-10's audit retention reads it.
	// Absent, no grant end is recorded.
	//
	// +optional
	GrantEnd *metav1.Time `json:"grantEnd,omitempty"`

	// AllowedPartitions lists the platform partitions this provider may use.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	AllowedPartitions []string `json:"allowedPartitions,omitempty"`

	// QOS is the Slurm quality of service the provider's jobs are to be
	// submitted under. Which QOS a user may name belongs to the user's
	// association, like the account, so it is a provider setting, not a
	// profile field. The Slurm provider adds --qos=<qos> to sbatch, after
	// checking it against the safe pattern of every value placed in a
	// command, and fails reading the profile, with this field named, when the
	// PlatformProfile's qos does not list it (HBEP-4). Absent, no --qos is
	// sent, the association's default QOS applies, and only the partition
	// QOS's typed limits are planned for (HBEP-4, Provider settings, The
	// Slurm dialect and QOS limits; `@hpc-burst-science-agent`, 1 Nov 2026).
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	QOS string `json:"qos,omitempty"`

	// StagingDir is where the agent binary, Allocation directories, images and checkpoints live on a
	// batch platform, overriding the PlatformProfile's stagingDir (HBEP-4, Provider settings; #757, #735).
	// It takes the profile's form: an absolute path, or one that starts with an environment variable set
	// on login and compute nodes, resolved on the login node once per connection. A literal cluster path
	// carries a user name, so, like the account, it is account data: it never appears in a shipped
	// profile, the status, an event or a log. ReadProfile requires one of the two, and this one wins.
	// Changing it under live Allocations has the same risk as editing the profile's stagingDir.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^(/|\$[A-Za-z_][A-Za-z0-9_]*)[A-Za-z0-9._:=,/-]*$`
	// +kubebuilder:validation:XValidation:rule="!self.split('/').exists(s, s == '..')",message="stagingDir must not contain a '..' segment: agent.json refuses one (agentapi.AgentConfig)"
	StagingDir string `json:"stagingDir,omitempty"`

	// StagingShared says that another framework stack is known to share this Provider's staging directory (HBEP-4,
	// Provider settings; HBEP-11, What is staged; #834). `hpcburst staging prune` then refuses the Provider outright,
	// and `list` still lists it: this stack can't read the other stack's API, so items it uses with no live Allocation
	// would look unused. Sharing stacks coordinate by hand. Default false. It changes nothing the controllers do.
	//
	// +optional
	StagingShared bool `json:"stagingShared,omitempty"`

	// CredentialsRef refers to the provider's credentials: a mode-600 file on
	// the control-plane host, or a Secret. The API never holds credentials.
	//
	// +optional
	CredentialsRef *CredentialsReference `json:"credentialsRef,omitempty"`

	// FairShare is our account's courtesy cap on this cluster (beta; HBEP-4, Provider settings; HBEP-7, Fair yielding):
	// while another user's GPU job has waited longer than othersWaitAfter, the lifecycle controller keeps our running
	// GPUs on this Provider at or below maxGPUsWhileOthersWait, one step at a time. Absent, there is no cap and the
	// Provider's controller makes no pending-queue read.
	//
	// +optional
	FairShare *FairShare `json:"fairShare,omitempty"`

	// KeepOnFailure keeps a failed Instance's Allocation for a retry on it, on a scarce cluster where a new job can wait
	// a day or more (beta; HBEP-4, Provider settings; HBEP-7, Keep on failure). Absent, a failed Instance's Allocation
	// is released at once.
	//
	// +optional
	KeepOnFailure *KeepOnFailure `json:"keepOnFailure,omitempty"`
}

// KeepOnFailure is a Provider's keep on failure (HBEP-4, Provider settings; HBEP-7, Keep on failure, The bounds).
type KeepOnFailure struct {
	// IdleLimit is how long after its first kept failure a kept Allocation with nothing placed on it is released.
	// Unset means 1 h; the controller applies the default, so the stored object keeps what was written.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="idleLimit must be a positive duration that fits Go's time.Duration (at most 2562047h)"
	IdleLimit *Duration `json:"idleLimit,omitempty"`

	// MaxRetries is how many retries on a kept Allocation may fail: the next failure releases it. Unset means 1.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxRetries *int32 `json:"maxRetries,omitempty"`
}

// DefaultKeepIdleLimit and DefaultKeepMaxRetries are KeepOnFailure's values when unset (HBEP-7, Keep on failure, The
// setting).
const (
	DefaultKeepIdleLimit  = time.Hour
	DefaultKeepMaxRetries = int32(1)
)

// FairShare is a Provider's fair-share cap (HBEP-4, Provider settings; HBEP-7, Fair yielding). The hand-run's 8 GPUs
// and 60 min are examples, never defaults: the first two fields are required.
type FairShare struct {
	// MaxGPUsWhileOthersWait is how many of our GPUs may run on the Provider while another user waits.
	//
	// +kubebuilder:validation:Minimum=1
	MaxGPUsWhileOthersWait int32 `json:"maxGPUsWhileOthersWait"`

	// OthersWaitAfter is how long another user's GPU job must have pended before the cap is in force.
	//
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="othersWaitAfter must be a positive duration that fits Go's time.Duration (at most 2562047h)"
	OthersWaitAfter Duration `json:"othersWaitAfter"`

	// EarlyHandoverWithin bounds how much of a primary's lease an early handover gives up: only a primary whose natural
	// drain start is within it drains early. Unset means 24 h; the controller applies the default, so the stored object
	// keeps what was written.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="earlyHandoverWithin must be a positive duration that fits Go's time.Duration (at most 2562047h)"
	EarlyHandoverWithin *Duration `json:"earlyHandoverWithin,omitempty"`
}

// DefaultEarlyHandoverWithin is FairShare.EarlyHandoverWithin when unset (HBEP-7, open question 17 (5)).
const DefaultEarlyHandoverWithin = 24 * time.Hour

// Contention is the Provider's pending-queue aggregates (HBEP-4, Provider status, contention): how many jobs of
// another login request a GPU and pend with reason Priority or Resources, the oldest such job's submission time, and
// when the read was made. Only counts and times: no user name, job ID or job name.
type Contention struct {
	// OthersWaiting is how many such jobs the read found.
	OthersWaiting int32 `json:"othersWaiting"`

	// OldestWaitingSince is the oldest such job's submission time; absent when none waits or none gave one.
	//
	// +optional
	OldestWaitingSince *metav1.Time `json:"oldestWaitingSince,omitempty"`

	// ReadTime is when the last good read was made. The lifecycle controller judges a stale read from it: one older
	// than three poll intervals is unknown contention (HBEP-7, Fair yielding, Unknown).
	ReadTime metav1.Time `json:"readTime"`
}

// QueueWait is one recorded job's wait in the queue: from its submission to its
// start, both from the job's accounting record (HBEP-4, Provider status).
type QueueWait struct {
	// JobID is the job's ID.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	JobID string `json:"jobID"`

	// SubmitTime is when the scheduler accepted the job.
	SubmitTime metav1.Time `json:"submitTime"`

	// StartTime is when the job started.
	StartTime metav1.Time `json:"startTime"`
}

// Wait returns the queue wait: StartTime minus SubmitTime.
func (w QueueWait) Wait() time.Duration { return w.StartTime.Sub(w.SubmitTime.Time) }

// MaxQueueWaits is how many queue waits a Provider's status keeps (HBEP-4).
const MaxQueueWaits = 20

// AddQueueWait returns waits with w added at the end, unless a wait with w's
// job ID is already there, in which case it returns waits unchanged. When the
// result would hold more than MaxQueueWaits entries, the oldest are dropped.
// It never changes the slice it is given.
func AddQueueWait(waits []QueueWait, w QueueWait) []QueueWait {
	for _, old := range waits {
		if old.JobID == w.JobID {
			return waits
		}
	}
	out := make([]QueueWait, 0, len(waits)+1)
	out = append(out, waits...)
	out = append(out, w)
	if len(out) > MaxQueueWaits {
		out = out[len(out)-MaxQueueWaits:]
	}
	return out
}

// ProviderStatus is the observed state of a Provider.
type ProviderStatus struct {
	ReconcileStatus `json:",inline"`

	// LastSuccessfulStatusRead is when the provider's status was last read
	// successfully; its age is the age of the control plane's view.
	//
	// +optional
	LastSuccessfulStatusRead *metav1.Time `json:"lastSuccessfulStatusRead,omitempty"`

	// QueueWaits are the last MaxQueueWaits observed queue waits, oldest first
	// (HBEP-4, Provider status). Each is one recorded job's wait from
	// submission to start, from the scheduler's own submit and start times in
	// the job record (provider.Job.SubmitTime and StartTime, as Observe read
	// them from the queue listing or accounting), never from when the
	// controller saw the change. HBEP-4 names the accounting record; taking
	// the same two times from either source is a contracts decision. The
	// Allocation's status.atProvider.queueWaitRecorded makes the write
	// retryable and once-only per job. Entries are keyed
	// by job ID, so a repeated observe adds nothing; a new entry beyond the
	// cap drops the oldest (AddQueueWait). The lifecycle controller plans
	// replacements from them (HBEP-7, Handover), and they live here so a
	// restarted controller plans from the same waits.
	//
	// +optional
	// +listType=map
	// +listMapKey=jobID
	// +kubebuilder:validation:MaxItems=20
	QueueWaits []QueueWait `json:"queueWaits,omitempty"`

	// Catalog is a managed Provider's catalog: one entry per model the
	// gateway has listed (HBEP-4, Managed provider in alpha). An entry that
	// leaves the listing stays, with listed false. The front routes to an
	// entry while it is listed, and a managed-source ModelDeployment's Ready
	// follows it (HBEP-5, Request path; HBEP-7, Reconcile loop, step 1).
	// Empty on a batch Provider.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=1024
	Catalog []CatalogEntryStatus `json:"catalog,omitempty"`

	// LastCatalogRead is when the managed Provider's controller last read the
	// catalog successfully; it reads at most once a minute (HBEP-4).
	//
	// +optional
	LastCatalogRead *metav1.Time `json:"lastCatalogRead,omitempty"`

	// Contention is the last good pending-queue read's aggregates, for a Provider with fairShare whose platform does not
	// hide other users' jobs (beta; HBEP-4, Provider status). It stays as last read when a read fails; the condition
	// ContentionUnknown says so.
	//
	// +optional
	Contention *Contention `json:"contention,omitempty"`

	// Conditions of the provider, for example a credentials file that others
	// can read, or an unreachable platform. The Provider's controller writes
	// them all, under FieldManagerProvider, except DialHomeUnreachable, which
	// the lifecycle controller applies under FieldManagerLifecycle; neither
	// removes the other's (docs/development.md, Single writer;
	// DialHomeUnreachableApply).
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	// +patchStrategy=merge
	// +patchMergeKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// Provider is our access to one platform: an account or grant, its credentials
// and its settings (HBEP-3). Provider names are DNS-1123 labels because they
// appear in client model names and never contain '@', '/' or '.'.
//
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,categories=hpcburst
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Profile",type=string,JSONPath=`.spec.platformProfileRef.name`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="a Provider name must be a DNS-1123 label: lowercase letters, digits and '-', starting and ending with a letter or digit, at most 63 characters, so no '.', '@' or '/'"
type Provider struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ProviderSpec   `json:"spec"`
	Status ProviderStatus `json:"status,omitempty"`
}

// ProviderList is a list of Providers.
//
// +kubebuilder:object:root=true
type ProviderList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Provider `json:"items"`
}

func init() { SchemeBuilder.Register(&Provider{}, &ProviderList{}) }

// CatalogEntryStatus is one model a managed gateway has listed (HBEP-4,
// Managed provider in alpha).
type CatalogEntryStatus struct {
	// Name is the model's name in the catalog, the catalogName a
	// managed-source ModelDeployment names.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Revision is the revision the gateway reports for the entry, absent when
	// it reports none.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Revision *string `json:"revision,omitempty"`

	// ManagedID is the entry's managed deployment ID, over the platform, the
	// catalog name and the revision (HBEP-3, Deployment ID; pkg/deploymentid).
	// The pinned name model@<provider>/<deployment-id> resolves on its display
	// form (HBEP-5).
	ManagedID FullDeploymentID `json:"managedID"`

	// Listed is whether the latest successful catalog read listed the entry.
	Listed bool `json:"listed"`

	// LastListedTime is when a catalog read last listed the entry.
	//
	// +optional
	LastListedTime *metav1.Time `json:"lastListedTime,omitempty"`
}

// ProviderPollInterval is the longest a batch Provider's controller goes
// without reading the platform: on a pass that observes no job it calls
// provider.Batch.Poll, so the Ready condition always rests on a real read
// (HBEP-4, Operational readiness 1).
const ProviderPollInterval = time.Minute

// ProviderReadyStaleness is the oldest a batch Provider's last successful
// status read may be while the Provider counts as ready (HBEP-4, Operational
// readiness 1): five poll intervals, so one or two failed reads do not flip
// it. The Provider's controller sets Ready False with ReasonReadsFailing once
// a pass fails its reads and the last success is older than this, or there
// was none; a reader also checks the age itself (ProviderReady), because a
// stopped controller sets nothing.
const ProviderReadyStaleness = 5 * ProviderPollInterval

// ProviderReady reports whether a batch Provider counts as ready at now: its
// Ready condition is True and its lastSuccessfulStatusRead is at most
// ProviderReadyStaleness old. The lifecycle controller skips a Provider for
// which it is false (HBEP-7, Reconcile loop, step 1). A nil Provider is not
// ready.
func ProviderReady(p *Provider, now time.Time) bool {
	if p == nil || p.Status.LastSuccessfulStatusRead == nil {
		return false
	}
	ready := false
	for _, c := range p.Status.Conditions {
		if c.Type == ConditionProviderReady {
			ready = c.Status == metav1.ConditionTrue
		}
	}
	return ready && now.Sub(p.Status.LastSuccessfulStatusRead.Time) <= ProviderReadyStaleness
}
