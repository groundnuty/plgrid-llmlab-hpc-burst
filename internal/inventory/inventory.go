// Package inventory is HBEP-10's inventory (issue #662, beta step 5): one read-only query that shows
// every ModelDeployment, Allocation and Instance the caller can read, with owner, purpose, state and
// provider facts, each Provider's last successful read with its age, the Operations waiting for
// approval, and whether the front routes to each Instance, from its routing record (routing.go; #834).
// docs/agent-cli.md, "The inventory", is its contract: what each row shows and the shape of --json.
//
// The package has two halves that stay apart. The lister (list.go) reads through a client.Reader, so it
// cannot write by type, and returns an Inventory of rows. The printer (print.go) takes an Inventory and
// writes text or JSON; it reads nothing. Neither imports internal/lifecycle or internal/agentcli: the
// lifecycle package's end-to-end test imports the command package, and the command package calls this
// one. The rules the rows follow, retention's effective mode, the idle anchor and the owner label, are
// api/v1alpha1's helpers.
package inventory

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// SchemaVersion is the "schemaVersion" of the JSON output. A change that breaks a field raises it.
const SchemaVersion = 1

// Options say what to list.
type Options struct {
	// Namespace is the namespace to list. It is ignored when AllNamespaces is set.
	Namespace string
	// AllNamespaces lists every namespace the caller can list: one cluster-wide list per kind.
	AllNamespaces bool
	// Owner, when set, selects the objects of one owner (docs/agent-cli.md, "--owner USER").
	Owner string
}

// Fact is a value that may be unknown: the value, or the reason it is not known. An unknown is never a
// zero or an empty string. The zero Fact is neither, and the rows leave it out of the JSON.
type Fact struct {
	value   any // a string or an int32
	unknown string
}

// Text, Instant, Span and Count are known facts. An Instant is shown as RFC 3339 in UTC, to the second;
// a Span as a Go duration string.
func Text(s string) Fact { return Fact{value: s} }

func Instant(t time.Time) Fact {
	return Fact{value: t.UTC().Truncate(time.Second).Format(time.RFC3339)}
}

func Span(d time.Duration) Fact { return Fact{value: d.String()} }

func Count(n int32) Fact { return Fact{value: n} }

// Routed is an Instance's routing from a current routing record, and RecordWritten the record's write time and age: known
// facts whose value is an object (beta; #834).
func Routed(r InstanceRouting) Fact { return Fact{value: r} }

func RecordWritten(writtenAt string, age Fact) Fact {
	return Fact{value: RoutingRecordRow{WrittenAt: writtenAt, Age: age}}
}

// Unknown is a fact that is not known, with the reason, which is never empty.
func Unknown(reason string) Fact { return Fact{unknown: reason} }

// IsUnknown reports whether the fact is an unknown.
func (f Fact) IsUnknown() bool { return f.unknown != "" }

// IsZero reports whether the fact is neither known nor unknown: a field that does not apply. encoding/json
// leaves such a field out of an object when it is tagged omitzero.
func (f Fact) IsZero() bool { return f.value == nil && f.unknown == "" }

// MarshalJSON writes the value, or {"unknown": "<reason>"}. HTML escaping is off, as in WriteJSON: a purpose holds
// "<" and ">" and means them, and an encoder's setting does not reach the output of a Marshaler.
func (f Fact) MarshalJSON() ([]byte, error) {
	if f.unknown != "" {
		return noEscape(struct {
			Unknown string `json:"unknown"`
		}{f.unknown})
	}
	return noEscape(f.value)
}

func noEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// String is the fact as the text output shows it: the value, or "unknown (<reason>)".
func (f Fact) String() string {
	if f.unknown != "" {
		return "unknown (" + f.unknown + ")"
	}
	return fmt.Sprint(f.value)
}

// Inventory is what the lister returns and the printer prints. Every list is non-nil, so the JSON never
// holds a null where a list belongs.
type Inventory struct {
	SchemaVersion int `json:"schemaVersion"`
	// ObservedAt is the clock the command read once; every age in the inventory counts from it.
	ObservedAt string `json:"observedAt"`
	Scope      Scope  `json:"scope"`
	// SelectedOwner is Options.Owner; it is left out without one.
	SelectedOwner    string          `json:"selectedOwner,omitempty"`
	ModelDeployments []DeploymentRow `json:"modelDeployments"`
	Allocations      []AllocationRow `json:"allocations"`
	Instances        []InstanceRow   `json:"instances"`
	Providers        []ProviderRow   `json:"providers"`
	Operations       []OperationRow  `json:"operationsAwaitingApproval"`
	// RoutingRecord is the front's routing record as read (beta; #834): a RoutingRecordRow, or why it is not known.
	RoutingRecord Fact `json:"routingRecord,omitzero"`
}

// RoutingRecordRow is the front's routing record when it is current: the time the front wrote it, on the front's clock,
// and its age at the command's clock (unknown when the write time is after that clock).
type RoutingRecordRow struct {
	WrittenAt string `json:"writtenAt"`
	Age       Fact   `json:"age"`
}

// InstanceRouting is an Instance's place in the front's routing, as the current record holds it: whether it is a
// routable member of its deployment's group, whether it is eligible now, whether the front pauses it, and the reason
// when it is not an eligible member, the first of HBEP-5's list that holds (left out for an eligible member).
type InstanceRouting struct {
	Member   bool   `json:"member"`
	Eligible bool   `json:"eligible"`
	Paused   bool   `json:"paused"`
	Reason   string `json:"reason,omitempty"`
}

// Scope is the namespace the inventory covers, or every namespace.
type Scope struct {
	Namespace     string `json:"namespace,omitempty"`
	AllNamespaces bool   `json:"allNamespaces,omitempty"`
}

// DeploymentRow is one ModelDeployment.
type DeploymentRow struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Owner     Fact   `json:"owner"`
	Purpose   Fact   `json:"purpose"`
	// Instances is spec.instances; ReadyInstances is the controller's count in status.readyInstances.
	Instances      int32 `json:"instances"`
	ReadyInstances Fact  `json:"readyInstances"`
	// EndTime is spec.endTime, RFC 3339 in UTC; it is left out when the deployment has none.
	EndTime string `json:"endTime,omitempty"`
	// Ended is the recorded end (status.ended, beta; HBEP-7, The recorded end): its time, RFC 3339 in UTC, and its
	// reason, EndTime or ServingWindow; left out when none is recorded. While it is recorded the deployment stays
	// shut down whatever endTime says.
	Ended *EndedFact `json:"ended,omitempty"`
	// ServingWindow is a windowed deployment's window (spec.servingWindow, beta; HBEP-7, The one-off serving window):
	// its length, and the controller's status.servingWindow. Left out when the deployment has no window. A windowed
	// deployment's real end is its window's effective end, status.servingWindow.end, not spec.endTime.
	ServingWindow *ServingWindowFact `json:"servingWindow,omitempty"`
	// Providers are the Providers of the deployment's Allocations that are not over, sorted.
	Providers []string `json:"providers"`
	// EligibleInstances is how many of its Instances the front's current routing record holds eligible, or why that
	// is not known (beta; #834).
	EligibleInstances Fact `json:"eligibleInstances,omitzero"`
	// HostShare is the deployment's spec.resources and which of its allowed Providers' partitions fit it now, by the
	// lifecycle controller's own rule (v1alpha1.HostShareFits; beta; HBEP-7, Provisioning; #834). Left out when the
	// deployment sets no spec.resources.
	HostShare *HostShareFact `json:"hostShare,omitempty"`
}

// ServingWindowFact is a windowed deployment's window: Window is spec.servingWindow as written, and from
// status.servingWindow, each RFC 3339 in UTC and left out until the controller writes it, Start is the first ready
// time of any of its Instances, End the effective end (the earliest of the start plus the window, spec.endTime and
// LatestEnd; before the start, spec.endTime alone), and LatestEnd the serving Instance's drain start. Lengthening or
// shortening an open window moves End at the controller's next pass, with no restart.
type ServingWindowFact struct {
	Window    string `json:"window"`
	Start     string `json:"start,omitempty"`
	End       string `json:"end,omitempty"`
	LatestEnd string `json:"latestEnd,omitempty"`
}

// HostShareFact is a served deployment's host share and the allowed Providers whose partitions fit it: Fits and
// FitsNot by name, sorted, and NotKnown for an allowed Provider whose partition couldn't be read (it is missing, or
// its profile is, its profile isn't a batch one, or it allows no described partition), which the controller reports
// as ProviderUnavailable. A managed Provider is left out, as the controller leaves it out of a served deployment.
type HostShareFact struct {
	CPUsPerGPU *int32   `json:"cpusPerGpu,omitempty"`
	MemPerGPU  string   `json:"memPerGpu,omitempty"`
	Fits       []string `json:"fits"`
	FitsNot    []string `json:"fitsNot"`
	NotKnown   []string `json:"notKnown,omitempty"`
}

// EndedFact is a deployment's recorded end as the inventory shows it.
type EndedFact struct {
	Time   string `json:"time"`
	Reason string `json:"reason"`
}

// AllocationRow is one Allocation. Its owner and purpose are its own annotations: never its
// deployment's.
type AllocationRow struct {
	Namespace       string       `json:"namespace"`
	Name            string       `json:"name"`
	ModelDeployment Fact         `json:"modelDeployment"`
	Owner           Fact         `json:"owner"`
	Purpose         Fact         `json:"purpose"`
	Phase           Fact         `json:"phase"`
	Provider        Fact         `json:"provider"`
	HardEnd         Fact         `json:"hardEnd"`
	Retention       RetentionRow `json:"retention"`
	// IdleSince is the idle anchor; it is left out when the Allocation is not idle.
	IdleSince Fact `json:"idleSince,omitzero"`
	// KeptNoInstance is the marker "kept, no Instance".
	KeptNoInstance bool `json:"keptNoInstance,omitempty"`
}

// RetentionRow is an Allocation's retention. Mode is always set; the other facts are left out when they
// do not apply.
type RetentionRow struct {
	// Mode is Keep or ReleaseWhenIdle: the policy's, with an unset mode read as Keep.
	Mode string `json:"mode"`
	// Until is the policy's keep date.
	Until Fact `json:"until,omitzero"`
	// IdleLimit is the policy's idle limit.
	IdleLimit Fact `json:"idleLimit,omitzero"`
	// ProfileMaxIdle is the maxIdle of the PlatformProfile of the Allocation's Provider.
	ProfileMaxIdle Fact `json:"profileMaxIdle,omitzero"`
}

// InstanceRow is one Instance. Its owner and purpose are its own annotations.
type InstanceRow struct {
	Namespace  string `json:"namespace"`
	Name       string `json:"name"`
	Owner      Fact   `json:"owner"`
	Purpose    Fact   `json:"purpose"`
	Phase      Fact   `json:"phase"`
	Allocation string `json:"allocation"`
	// Routing is its InstanceRouting from the front's current routing record, or why it is not known: the record's
	// reason, or "not in the front's record" (beta; #834).
	Routing Fact `json:"routing,omitzero"`
}

// ProviderRow is one Provider's last successful read and its age at the command's clock.
type ProviderRow struct {
	Name                     string `json:"name"`
	LastSuccessfulStatusRead Fact   `json:"lastSuccessfulStatusRead"`
	Age                      Fact   `json:"age"`
}

// OperationRow is one Operation in AwaitingApproval.
type OperationRow struct {
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	ModelDeployment string `json:"modelDeployment"`
	Action          string `json:"action"`
	PlanID          Fact   `json:"planID"`
	Owner           string `json:"owner"`
}
