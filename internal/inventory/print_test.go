package inventory_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/inventory"
)

// The printer takes rows and prints them: the rows here are built by hand, and the text expected is written by hand from
// the printer's contract, so neither comes from the lister.
func rowsToPrint() *inventory.Inventory {
	return &inventory.Inventory{
		SchemaVersion: 1, ObservedAt: "2026-11-20T10:01:30Z", Scope: inventory.Scope{Namespace: "team"},
		ModelDeployments: []inventory.DeploymentRow{
			{Namespace: "team", Name: "md-alice", Owner: inventory.Text(alice), Purpose: inventory.Text("nightly run"), Instances: 2,
				ReadyInstances: inventory.Count(1), EndTime: "2026-11-22T10:00:00Z", Providers: []string{"sano", "helios"}},
			{Namespace: "team", Name: "md-old", Owner: inventory.Unknown("no owner annotation"), Purpose: inventory.Unknown("no purpose annotation"), Instances: 1,
				ReadyInstances: inventory.Unknown("the controller has not reported on the ModelDeployment yet"), Providers: []string{}},
		},
		Allocations: []inventory.AllocationRow{{
			Namespace: "team", Name: "alloc-a2", ModelDeployment: inventory.Text("md-alice"), Owner: inventory.Text(alice), Purpose: inventory.Text("nightly run"),
			Phase: inventory.Text("Running"), Provider: inventory.Text("sano"), HardEnd: inventory.Text("2026-11-20T12:00:00Z"),
			Retention: inventory.RetentionRow{Mode: "Keep", Until: inventory.Text("2026-11-21T10:00:00Z"), ProfileMaxIdle: inventory.Span(time.Hour)},
			IdleSince: inventory.Text("2026-11-20T09:30:00Z"), KeptNoInstance: true,
		}},
		Instances: []inventory.InstanceRow{
			{Namespace: "team", Name: "inst-a1", Owner: inventory.Text(alice), Purpose: inventory.Text("nightly run"), Phase: inventory.Text("ready"), Allocation: "alloc-a1"}},
		Providers: []inventory.ProviderRow{
			{Name: "helios", LastSuccessfulStatusRead: inventory.Unknown("never read"), Age: inventory.Unknown("never read")},
			{Name: "sano", LastSuccessfulStatusRead: inventory.Text("2026-11-20T10:00:00Z"), Age: inventory.Text("1m30s")}},
		Operations: []inventory.OperationRow{
			{Namespace: "team", Name: "op-wait", ModelDeployment: "md-alice", Action: "Scale", PlanID: inventory.Text("plan-1"), Owner: alice}},
	}
}

func TestTheTextShowsEveryRowAndMarksWhatIsUnknown(t *testing.T) {
	var b bytes.Buffer
	if err := inventory.WriteText(&b, rowsToPrint()); err != nil {
		t.Fatal(err)
	}
	want := `inventory at 2026-11-20T10:01:30Z, namespace team
ModelDeployments:
  team/md-alice: owner example-alice, purpose "nightly run"
    instances 2 (ready 1), ends 2026-11-22T10:00:00Z, Providers sano, helios
  team/md-old: owner unknown (no owner annotation), purpose unknown (no purpose annotation)
    instances 1 (ready unknown (the controller has not reported on the ModelDeployment yet)), no end time, no Provider
Allocations:
  team/alloc-a2: ModelDeployment md-alice, owner example-alice, purpose "nightly run"
    phase Running, Provider sano, hard end 2026-11-20T12:00:00Z
    retention Keep, until 2026-11-21T10:00:00Z, profile maxIdle 1h0m0s
    idle since 2026-11-20T09:30:00Z
    kept, no Instance
Instances:
  team/inst-a1: owner example-alice, purpose "nightly run", phase ready, Allocation alloc-a1
Providers:
  helios: last successful read unknown (never read)
  sano: last successful read 2026-11-20T10:00:00Z, age 1m30s
Operations awaiting approval:
  team/op-wait: Scale of ModelDeployment md-alice, plan plan-1, owner example-alice
`
	if got := b.String(); got != want {
		t.Errorf("the text differs.\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestTheTextNamesTheScopeAndTheSelectedOwnerAndSaysNoneUnderAnEmptyList(t *testing.T) {
	var b bytes.Buffer
	inv := &inventory.Inventory{
		SchemaVersion: 1, ObservedAt: "2026-11-20T10:01:30Z", Scope: inventory.Scope{AllNamespaces: true}, SelectedOwner: bob,
		ModelDeployments: []inventory.DeploymentRow{}, Allocations: []inventory.AllocationRow{}, Instances: []inventory.InstanceRow{},
		Providers: []inventory.ProviderRow{}, Operations: []inventory.OperationRow{},
	}
	if err := inventory.WriteText(&b, inv); err != nil {
		t.Fatal(err)
	}
	want := "inventory at 2026-11-20T10:01:30Z, every namespace\nselected by owner example-bob\n" +
		"ModelDeployments:\n  none\nAllocations:\n  none\nInstances:\n  none\nProviders:\n  none\nOperations awaiting approval:\n  none\n"
	if got := b.String(); got != want {
		t.Errorf("the text differs.\ngot:\n%s\nwant:\n%s", got, want)
	}
}

// A purpose is free text: the JSON keeps "<" and ">" as they are, and the writer's error is returned.
func TestTheJSONKeepsFreeTextAsItIsAndAFailedWriteIsReported(t *testing.T) {
	inv := rowsToPrint()
	inv.ModelDeployments[0].Purpose = inventory.Text("free <slot> & more")
	var b bytes.Buffer
	if err := inventory.WriteJSON(&b, inv); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), `"purpose": "free <slot> & more"`) {
		t.Errorf("the purpose was escaped:\n%s", b.String())
	}
	if err := inventory.WriteJSON(failingWriter{}, inv); err == nil {
		t.Error("a failed write returned no error")
	}
	if err := inventory.WriteText(failingWriter{}, inv); err == nil {
		t.Error("a failed write of the text returned no error")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errWrite }

var errWrite = &writeError{}

type writeError struct{}

func (*writeError) Error() string { return "write failed" }

// A deployment whose end is recorded shows the recorded end and the reopen, not the end time it ignores; a window's end
// shows that it is final (HBEP-7, The recorded end: "ended at T (reopen with …)", "window ended at T (final)"). The
// expected lines are written by hand.
func TestTheTextShowsARecordedEnd(t *testing.T) {
	inv := inventory.Inventory{ObservedAt: "2026-12-27T15:00:00Z", Scope: inventory.Scope{Namespace: "team"}, ModelDeployments: []inventory.DeploymentRow{
		{Namespace: "team", Name: "md-ended", Owner: inventory.Text("example-alice"), Purpose: inventory.Text("study"), Instances: 1,
			ReadyInstances: inventory.Count(0), EndTime: "2026-12-27T15:02:00Z", Providers: []string{},
			Ended: &inventory.EndedFact{Time: "2026-12-27T14:00:00Z", Reason: "EndTime"}},
		{Namespace: "team", Name: "md-window", Owner: inventory.Text("example-alice"), Purpose: inventory.Text("study"), Instances: 1,
			ReadyInstances: inventory.Count(0), Providers: []string{},
			Ended: &inventory.EndedFact{Time: "2026-12-27T13:00:00Z", Reason: "ServingWindow"}},
	}}
	var b bytes.Buffer
	if err := inventory.WriteText(&b, &inv); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"    instances 1 (ready 0), ended at 2026-12-27T14:00:00Z (reopen with hpcburst.groundnuty.github.io/reopen=2026-12-27T14:00:00Z), no Provider\n",
		"    instances 1 (ready 0), window ended at 2026-12-27T13:00:00Z (final), no Provider\n",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("the text lacks %q:\n%s", want, b.String())
		}
	}
	if strings.Contains(b.String(), "ends 2026-12-27T15:02:00Z") {
		t.Errorf("the text shows the ignored end time:\n%s", b.String())
	}
}

// The front's routing (beta; #834), as the printer shows it, by hand from docs/agent-cli.md: the record's write time and
// age in the header, each deployment's eligible count beside its ready count, and under each Instance whether it is an
// eligible member, a member that is not eligible and why, or not a member and why, the reason as HBEP-5 words it, with
// "paused" when the front pauses it for another reason; or why it is not known. The JSON holds the same facts, the reason
// left out of an eligible member.
func TestTheTextAndTheJSONShowTheFrontsRouting(t *testing.T) {
	inv := &inventory.Inventory{
		SchemaVersion: 1, ObservedAt: "2026-11-20T10:01:30Z", Scope: inventory.Scope{Namespace: "team"},
		RoutingRecord: inventory.RecordWritten("2026-11-20T10:00:00Z", inventory.Span(90*time.Second)),
		ModelDeployments: []inventory.DeploymentRow{
			{Namespace: "team", Name: "md-alice", Owner: inventory.Text(alice), Purpose: inventory.Text("nightly run"), Instances: 2,
				ReadyInstances: inventory.Count(2), EligibleInstances: inventory.Count(1), Providers: []string{"sano"}},
		},
		Allocations: []inventory.AllocationRow{},
		Instances: []inventory.InstanceRow{
			{Namespace: "team", Name: "i-1", Owner: inventory.Text(alice), Purpose: inventory.Text("p"), Phase: inventory.Text("ready"), Allocation: "a-1",
				Routing: inventory.Routed(inventory.InstanceRouting{Member: true, Eligible: true})},
			{Namespace: "team", Name: "i-2", Owner: inventory.Text(alice), Purpose: inventory.Text("p"), Phase: inventory.Text("ready"), Allocation: "a-2",
				Routing: inventory.Routed(inventory.InstanceRouting{Member: true, Reason: "agent_unreachable"})},
			{Namespace: "team", Name: "i-3", Owner: inventory.Text(alice), Purpose: inventory.Text("p"), Phase: inventory.Text("ready"), Allocation: "a-3",
				Routing: inventory.Routed(inventory.InstanceRouting{Member: true, Paused: true, Reason: "paused"})},
			{Namespace: "team", Name: "i-4", Owner: inventory.Text(alice), Purpose: inventory.Text("p"), Phase: inventory.Text("ready"), Allocation: "a-4",
				Routing: inventory.Routed(inventory.InstanceRouting{Member: true, Paused: true, Reason: "no_healthy_worker"})},
			{Namespace: "team", Name: "i-5", Owner: inventory.Text(alice), Purpose: inventory.Text("p"), Phase: inventory.Text("draining"), Allocation: "a-5",
				Routing: inventory.Routed(inventory.InstanceRouting{Reason: "past_drain_start"})},
			{Namespace: "team", Name: "i-6", Owner: inventory.Text(alice), Purpose: inventory.Text("p"), Phase: inventory.Text("ready"), Allocation: "a-6",
				Routing: inventory.Unknown("not in the front's record")},
		},
		Providers: []inventory.ProviderRow{}, Operations: []inventory.OperationRow{},
	}
	var b bytes.Buffer
	if err := inventory.WriteText(&b, inv); err != nil {
		t.Fatal(err)
	}
	want := `inventory at 2026-11-20T10:01:30Z, namespace team
front routing record: written at 2026-11-20T10:00:00Z, age 1m30s
ModelDeployments:
  team/md-alice: owner example-alice, purpose "nightly run"
    instances 2 (ready 2, eligible 1), no end time, Providers sano
Allocations:
  none
Instances:
  team/i-1: owner example-alice, purpose "p", phase ready, Allocation a-1
    routing: eligible member
  team/i-2: owner example-alice, purpose "p", phase ready, Allocation a-2
    routing: member, not eligible (agent unreachable)
  team/i-3: owner example-alice, purpose "p", phase ready, Allocation a-3
    routing: member, not eligible (paused)
  team/i-4: owner example-alice, purpose "p", phase ready, Allocation a-4
    routing: member, not eligible (no healthy worker), paused
  team/i-5: owner example-alice, purpose "p", phase draining, Allocation a-5
    routing: not a member (past its drain start)
  team/i-6: owner example-alice, purpose "p", phase ready, Allocation a-6
    routing: unknown (not in the front's record)
Providers:
  none
Operations awaiting approval:
  none
`
	if got := b.String(); got != want {
		t.Errorf("the text differs.\ngot:\n%s\nwant:\n%s", got, want)
	}

	b.Reset()
	if err := inventory.WriteJSON(&b, inv); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		RoutingRecord    json.RawMessage `json:"routingRecord"`
		ModelDeployments []struct {
			EligibleInstances json.RawMessage `json:"eligibleInstances"`
		} `json:"modelDeployments"`
		Instances []struct {
			Routing json.RawMessage `json:"routing"`
		} `json:"instances"`
	}
	if err := json.Unmarshal(b.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	compact := func(raw json.RawMessage) string {
		var c bytes.Buffer
		if err := json.Compact(&c, raw); err != nil {
			t.Fatal(err)
		}
		return c.String()
	}
	if got, want := compact(doc.RoutingRecord), `{"writtenAt":"2026-11-20T10:00:00Z","age":"1m30s"}`; got != want {
		t.Errorf("routingRecord %s, want %s", got, want)
	}
	if got := compact(doc.ModelDeployments[0].EligibleInstances); got != "1" {
		t.Errorf("eligibleInstances %s, want 1", got)
	}
	for i, want := range []string{
		`{"member":true,"eligible":true,"paused":false}`,
		`{"member":true,"eligible":false,"paused":false,"reason":"agent_unreachable"}`,
		`{"member":true,"eligible":false,"paused":true,"reason":"paused"}`,
		`{"member":true,"eligible":false,"paused":true,"reason":"no_healthy_worker"}`,
		`{"member":false,"eligible":false,"paused":false,"reason":"past_drain_start"}`,
		`{"unknown":"not in the front's record"}`,
	} {
		if got := compact(doc.Instances[i].Routing); got != want {
			t.Errorf("instance %d's routing %s, want %s", i, got, want)
		}
	}

	// Not known: the header says why, and the count reads unknown with the same reason.
	notKnown := inventory.Unknown("the front's heartbeat Lease is stale: it has no renewTime")
	inv.RoutingRecord, inv.ModelDeployments[0].EligibleInstances = notKnown, notKnown
	b.Reset()
	if err := inventory.WriteText(&b, inv); err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		"front routing record: unknown (the front's heartbeat Lease is stale: it has no renewTime)\n",
		"    instances 2 (ready 2, eligible unknown (the front's heartbeat Lease is stale: it has no renewTime)), no end time, Providers sano\n",
	} {
		if !strings.Contains(b.String(), line) {
			t.Errorf("the text lacks %q:\n%s", line, b.String())
		}
	}
}
