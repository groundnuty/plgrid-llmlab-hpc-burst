package inventory_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/inventory"
)

// A windowed deployment is listed with its window: spec.servingWindow as written, and the controller's
// status.servingWindow (its start, its effective end and its latest end), each as RFC 3339 in UTC; a window the
// controller hasn't written yet carries the length alone, and an unwindowed deployment none (HBEP-7, The one-off serving
// window). The expected rows are written by hand.
func TestAServingWindowIsListedFromItsSpecAndItsStatus(t *testing.T) {
	open := deployment(owned("team", "md-open", "example-alice", "h1", "study"), 1, mt(t0.Add(5*time.Hour)), true, 1)
	open.Spec.ServingWindow = dur("2h20m")
	open.Status.ServingWindow = &v1alpha1.ServingWindowStatus{Start: mt(t0), End: mt(t0.Add(140 * time.Minute)), LatestEnd: mt(t0.Add(30 * time.Hour))}
	unwritten := deployment(owned("team", "md-unwritten", "example-alice", "h2", "study"), 1, nil, false, 0)
	unwritten.Spec.ServingWindow = dur("10m")
	plain := deployment(owned("team", "md-plain", "example-alice", "h3", "study"), 1, nil, true, 1)

	inv, err := inventory.List(context.Background(), newReader(t, open, unwritten, plain), inventory.Options{Namespace: "team"}, now)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]*inventory.ServingWindowFact{}
	for _, d := range inv.ModelDeployments {
		got[d.Name] = d.ServingWindow
	}
	want := map[string]*inventory.ServingWindowFact{
		"md-open":      {Window: "2h20m", Start: "2026-11-20T10:00:00Z", End: "2026-11-20T12:20:00Z", LatestEnd: "2026-11-21T16:00:00Z"},
		"md-unwritten": {Window: "10m"},
		"md-plain":     nil,
	}
	for name, w := range want {
		if !reflect.DeepEqual(got[name], w) {
			t.Errorf("%s's window is %s, want %s", name, show(got[name]), show(w))
		}
	}
}

// The text shows a windowed deployment's effective end, status.servingWindow.end, not its spec.endTime: an open window
// as "window W, started S, ends E"; a window not yet started as "window W from the first ready, not started", with the
// end by which it ends regardless; a recorded window end still outranks it. The JSON carries the window under
// "servingWindow". The expected text is written by hand.
func TestTheTextShowsAServingWindowsEffectiveEndAndNotItsEndTime(t *testing.T) {
	row := func(name, end string, w *inventory.ServingWindowFact, ended *inventory.EndedFact) inventory.DeploymentRow {
		return inventory.DeploymentRow{Namespace: "team", Name: name, Owner: inventory.Text("example-alice"), Purpose: inventory.Text("study"),
			Instances: 1, ReadyInstances: inventory.Count(1), EndTime: end, Providers: []string{"sano"}, ServingWindow: w, Ended: ended}
	}
	inv := inventory.Inventory{ObservedAt: "2026-12-31T04:00:00Z", Scope: inventory.Scope{Namespace: "team"}, ModelDeployments: []inventory.DeploymentRow{
		row("md-open", "2026-12-31T09:00:00Z", &inventory.ServingWindowFact{Window: "2h20m", Start: "2026-12-31T03:00:00Z", End: "2026-12-31T05:20:00Z", LatestEnd: "2027-01-01T09:00:00Z"}, nil),
		row("md-waiting", "2026-12-31T08:00:00Z", &inventory.ServingWindowFact{Window: "2h", End: "2026-12-31T08:00:00Z"}, nil),
		row("md-unwritten", "2026-12-31T07:00:00Z", &inventory.ServingWindowFact{Window: "10m"}, nil),
		row("md-over", "", &inventory.ServingWindowFact{Window: "2h", Start: "2026-12-31T01:00:00Z", End: "2026-12-31T03:00:00Z"}, &inventory.EndedFact{Time: "2026-12-31T03:00:00Z", Reason: "ServingWindow"}),
	}}
	var b bytes.Buffer
	if err := inventory.WriteText(&b, &inv); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"    instances 1 (ready 1), window 2h20m, started 2026-12-31T03:00:00Z, ends 2026-12-31T05:20:00Z, Providers sano\n",
		"    instances 1 (ready 1), window 2h from the first ready, not started, ends by 2026-12-31T08:00:00Z, Providers sano\n",
		"    instances 1 (ready 1), window 10m from the first ready, not started, ends by 2026-12-31T07:00:00Z, Providers sano\n",
		"    instances 1 (ready 1), window ended at 2026-12-31T03:00:00Z (final), Providers sano\n",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("the text lacks %q:\n%s", want, b.String())
		}
	}
	if strings.Contains(b.String(), "ends 2026-12-31T09:00:00Z") {
		t.Errorf("the text shows the open window's spec.endTime as its end:\n%s", b.String())
	}

	var j bytes.Buffer
	if err := inventory.WriteJSON(&j, &inv); err != nil {
		t.Fatal(err)
	}
	var back struct {
		ModelDeployments []struct {
			Name          string         `json:"name"`
			ServingWindow map[string]any `json:"servingWindow"`
		} `json:"modelDeployments"`
	}
	if err := json.Unmarshal(j.Bytes(), &back); err != nil {
		t.Fatal(err)
	}
	if w := back.ModelDeployments[0].ServingWindow; w["window"] != "2h20m" || w["start"] != "2026-12-31T03:00:00Z" || w["end"] != "2026-12-31T05:20:00Z" || w["latestEnd"] != "2027-01-01T09:00:00Z" {
		t.Errorf("the JSON's servingWindow for md-open is %v", w)
	}
	if w := back.ModelDeployments[2].ServingWindow; len(w) != 1 || w["window"] != "10m" {
		t.Errorf("the JSON's servingWindow for a window the controller hasn't written is %v, want the window alone", w)
	}
}


func show(w *inventory.ServingWindowFact) string {
	if w == nil {
		return "none"
	}
	return fmt.Sprintf("%+v", *w)
}
