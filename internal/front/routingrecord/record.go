// Package routingrecord is the front's routing record (HBEP-5, Request path, The routing record; beta, proposed; #834;
// amended 2026-12-29): the front's view of each Instance it watches, published in the ConfigMap
// v1alpha1.FrontRoutingConfigMap in v1alpha1.ControllerNamespace, which the launcher creates empty (HBEP-11, Controllers)
// and `hpcburst inventory` reads (HBEP-10, Inventory). It holds the format both sides use and nothing that reads or
// writes the API: the front writes it (internal/front, record.go), the inventory reads it (internal/inventory).
package routingrecord

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// DataKey is the ConfigMap's one data key: the record, as JSON. A ConfigMap without it is the launcher's empty one,
// which no front has written yet.
const DataKey = "record.json"

// The front's timing (HBEP-5): a write when the view changes, debounced about 2 s, and at least every 5 minutes; the
// inventory says "not known" for a record older than twice that refresh (HBEP-10, Inventory).
const (
	Debounce     = 2 * time.Second
	RefreshEvery = 5 * time.Minute
	MaxAge       = 2 * RefreshEvery
)

// Reason is why an Instance is not an eligible member of its deployment's group: the first of HBEP-5's fixed list that
// holds (Reasons).
type Reason string

// HBEP-5's fixed list, in its order. The values are the record's, and the inventory's JSON shows them as they are.
const (
	Deleting                 Reason = "deleting"
	Ended                    Reason = "ended"
	Draining                 Reason = "draining"
	NoServedDeployment       Reason = "no_served_deployment"
	NoLeaseEnd               Reason = "no_lease_end"
	ProviderUnknownOrManaged Reason = "provider_unknown_or_managed"
	ProfileMissing           Reason = "profile_missing"
	ProviderNotSelected      Reason = "provider_not_selected"
	DrainStartNotComputable  Reason = "drain_start_not_computable"
	PastDrainStart           Reason = "past_drain_start"
	InvalidLoadBound         Reason = "invalid_load_bound"
	NotReady                 Reason = "not_ready"
	NotRegistered            Reason = "not_registered"
	AgentUnreachable         Reason = "agent_unreachable"
	NoHealthyWorker          Reason = "no_healthy_worker"
	Paused                   Reason = "paused"
)

// Reasons is HBEP-5's list in its order: an Instance's reason is the first of these that holds.
var Reasons = []Reason{
	Deleting, Ended, Draining, NoServedDeployment, NoLeaseEnd, ProviderUnknownOrManaged, ProfileMissing, ProviderNotSelected,
	DrainStartNotComputable, PastDrainStart, InvalidLoadBound, NotReady, NotRegistered, AgentUnreachable, NoHealthyWorker, Paused,
}

// phrases are the reasons as HBEP-5 words them, for a person.
var phrases = map[Reason]string{
	Deleting: "deleting", Ended: "ended", Draining: "draining", NoServedDeployment: "no served deployment",
	NoLeaseEnd: "no lease end", ProviderUnknownOrManaged: "its Provider unknown or managed", ProfileMissing: "its profile missing",
	ProviderNotSelected: "its Provider not selected", DrainStartNotComputable: "its drain start not computable",
	PastDrainStart: "past its drain start", InvalidLoadBound: "an invalid load bound", NotReady: "not ready",
	NotRegistered: "not registered", AgentUnreachable: "agent unreachable", NoHealthyWorker: "no healthy worker", Paused: "paused",
}

// Phrase is the reason as HBEP-5 words it; a reason this build does not know (a newer front's) is shown as it is.
func (r Reason) Phrase() string {
	if p, ok := phrases[r]; ok {
		return p
	}
	return string(r)
}

// Entry is one Instance the front watches (HBEP-5: {namespace, uid, name, deployment, member, eligible, paused,
// reason}). Deployment is the name of the ModelDeployment that controls the Instance, in its namespace, and empty when
// none does. Member says it is a routable member of its deployment's group, Eligible that it is eligible now (the
// control plane's part and no pause; the request's level aside), Paused that the front pauses it. Reason is empty for an
// eligible member, and otherwise the first reason of HBEP-5's list that holds.
type Entry struct {
	Namespace  string `json:"namespace"`
	UID        string `json:"uid"`
	Name       string `json:"name"`
	Deployment string `json:"deployment"`
	Member     bool   `json:"member"`
	Eligible   bool   `json:"eligible"`
	Paused     bool   `json:"paused"`
	Reason     Reason `json:"reason"`
}

// Record is the ConfigMap's content: the front's run ID, the time the front wrote it, on the front's clock, and an
// entry per Instance it watches, sorted by namespace and name.
type Record struct {
	Run       string    `json:"run"`
	Written   time.Time `json:"written"`
	Instances []Entry   `json:"instances"`
}

// Encode is the record as the ConfigMap's DataKey holds it.
func Encode(r Record) (string, error) {
	if r.Instances == nil {
		r.Instances = []Entry{}
	}
	r.Written = r.Written.UTC()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return "", err
	}
	return b.String(), nil
}

// Decode reads a record from the ConfigMap's DataKey. A record with no run ID or no write time is refused: the
// inventory could not tell whose, or how old, it is.
func Decode(s string) (Record, error) {
	var r Record
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	if err := dec.Decode(&r); err != nil {
		return Record{}, fmt.Errorf("the routing record is not JSON: %w", err)
	}
	switch {
	case r.Run == "":
		return Record{}, errors.New("the routing record has no run ID")
	case r.Written.IsZero():
		return Record{}, errors.New("the routing record has no write time")
	}
	return r, nil
}
