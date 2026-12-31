package inventory

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
)

// The printer takes an Inventory and writes it. It reads nothing and holds no clock: every age is already
// in the rows.

// WriteJSON writes the inventory as indented JSON (docs/agent-cli.md, "Inventory (JSON)"). HTML escaping is
// off: a purpose holds "<" and ">" and means them.
func WriteJSON(w io.Writer, inv *Inventory) error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(inv); err != nil {
		return fmt.Errorf("encode the inventory: %w", err)
	}
	_, err := w.Write(b.Bytes())
	return err
}

// WriteText writes the inventory for a person: a header, then each list, with "none" under an empty one.
// An unknown reads "unknown (<reason>)", as in the JSON's {"unknown": ...}.
func WriteText(w io.Writer, inv *Inventory) error {
	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	scope := "namespace " + inv.Scope.Namespace
	if inv.Scope.AllNamespaces {
		scope = "every namespace"
	}
	p("inventory at %s, %s", inv.ObservedAt, scope)
	if inv.SelectedOwner != "" {
		p("selected by owner %s", inv.SelectedOwner)
	}
	if !inv.RoutingRecord.IsZero() {
		p("front routing record: %s", routingRecordText(inv.RoutingRecord))
	}

	p("ModelDeployments:")
	for _, d := range inv.ModelDeployments {
		p("  %s/%s: owner %s, purpose %s", d.Namespace, d.Name, d.Owner, quoted(d.Purpose))
		ends := "no end time"
		if d.EndTime != "" {
			ends = "ends " + d.EndTime
		}
		// A windowed deployment ends at its window's effective end, status.servingWindow.end, the earliest of its start
		// plus the window, spec.endTime and the latest end, not at spec.endTime alone (HBEP-7, The one-off serving window).
		if w := d.ServingWindow; w != nil {
			ends = windowText(w, d.EndTime)
		}
		// The recorded end outranks spec.endTime and the window, which it ignores (HBEP-7, The recorded end).
		switch {
		case d.Ended != nil && d.Ended.Reason == v1alpha1.EndRecordServingWindow:
			ends = "window ended at " + d.Ended.Time + " (final)"
		case d.Ended != nil:
			ends = "ended at " + d.Ended.Time + " (reopen with " + v1alpha1.AnnotationReopen + "=" + d.Ended.Time + ")"
		}
		uses := "no Provider"
		if len(d.Providers) > 0 {
			uses = "Providers " + strings.Join(d.Providers, ", ")
		}
		counts := "ready " + d.ReadyInstances.String()
		if !d.EligibleInstances.IsZero() {
			counts += ", eligible " + d.EligibleInstances.String()
		}
		p("    instances %d (%s), %s, %s", d.Instances, counts, ends, uses)
		if h := d.HostShare; h != nil {
			p("    host share %s: fits %s; not %s%s", hostShareText(h), listOr(h.Fits), listOr(h.FitsNot), notKnownText(h.NotKnown))
		}
	}
	none(&b, len(inv.ModelDeployments))

	p("Allocations:")
	for _, a := range inv.Allocations {
		p("  %s/%s: ModelDeployment %s, owner %s, purpose %s", a.Namespace, a.Name, a.ModelDeployment, a.Owner, quoted(a.Purpose))
		p("    phase %s, Provider %s, hard end %s", a.Phase, a.Provider, a.HardEnd)
		p("    retention %s", retentionText(a.Retention))
		if !a.IdleSince.IsZero() {
			p("    idle since %s", a.IdleSince)
		}
		if a.KeptNoInstance {
			p("    kept, no Instance")
		}
	}
	none(&b, len(inv.Allocations))

	p("Instances:")
	for _, in := range inv.Instances {
		p("  %s/%s: owner %s, purpose %s, phase %s, Allocation %s", in.Namespace, in.Name, in.Owner, quoted(in.Purpose), in.Phase, in.Allocation)
		if !in.Routing.IsZero() {
			p("    routing: %s", routingText(in.Routing))
		}
	}
	none(&b, len(inv.Instances))

	p("Providers:")
	for _, pr := range inv.Providers {
		if pr.LastSuccessfulStatusRead.IsUnknown() {
			p("  %s: last successful read %s", pr.Name, pr.LastSuccessfulStatusRead)
			continue
		}
		p("  %s: last successful read %s, age %s", pr.Name, pr.LastSuccessfulStatusRead, pr.Age)
	}
	none(&b, len(inv.Providers))

	p("Operations awaiting approval:")
	for _, o := range inv.Operations {
		p("  %s/%s: %s of ModelDeployment %s, plan %s, owner %s", o.Namespace, o.Name, o.Action, o.ModelDeployment, o.PlanID, o.Owner)
	}
	none(&b, len(inv.Operations))

	_, err := io.WriteString(w, b.String())
	return err
}

// routingRecordText is the record's fact in a phrase: when it was written and its age, or why it is not known.
func routingRecordText(f Fact) string {
	r, ok := f.value.(RoutingRecordRow)
	if !ok {
		return f.String()
	}
	return fmt.Sprintf("written at %s, age %s", r.WrittenAt, r.Age)
}

// routingText is an Instance's routability in a phrase, its reason as HBEP-5 words it.
func routingText(f Fact) string {
	r, ok := f.value.(InstanceRouting)
	if !ok {
		return f.String()
	}
	reason := routingrecord.Reason(r.Reason).Phrase()
	var s string
	switch {
	case r.Member && r.Eligible:
		s = "eligible member"
	case r.Member:
		s = "member, not eligible (" + reason + ")"
	default:
		s = "not a member (" + reason + ")"
	}
	if r.Paused && r.Reason != string(routingrecord.Paused) {
		s += ", paused"
	}
	return s
}

// none writes the line under an empty list.
func none(b *strings.Builder, n int) {
	if n == 0 {
		b.WriteString("  none\n")
	}
}

// quoted is a known text in quotes, since a purpose is free text, and an unknown as it reads.
func quoted(f Fact) string {
	if f.IsUnknown() {
		return f.String()
	}
	return strconv.Quote(f.String())
}

// retentionText is the retention in a phrase: the mode, then each fact that applies.
func retentionText(r RetentionRow) string {
	parts := []string{r.Mode}
	if !r.Until.IsZero() {
		parts = append(parts, "until "+r.Until.String())
	}
	if !r.IdleLimit.IsZero() {
		parts = append(parts, "idle limit "+r.IdleLimit.String())
	}
	if !r.ProfileMaxIdle.IsZero() {
		parts = append(parts, "profile maxIdle "+r.ProfileMaxIdle.String())
	}
	return strings.Join(parts, ", ")
}

// hostShareText is a host share's values, as spec.resources sets them.
func hostShareText(h *HostShareFact) string {
	var parts []string
	if h.CPUsPerGPU != nil {
		parts = append(parts, fmt.Sprintf("cpusPerGpu %d", *h.CPUsPerGPU))
	}
	if h.MemPerGPU != "" {
		parts = append(parts, "memPerGpu "+h.MemPerGPU)
	}
	return strings.Join(parts, ", ")
}

func listOr(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

func notKnownText(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return "; not known " + strings.Join(names, ", ")
}

// windowText is a windowed deployment's end as the text shows it: the window, when it started, and its effective end,
// "window W, started S, ends E"; before the first ready, "window W from the first ready, not started", with the end by
// which it ends regardless when there is one, the controller's status.servingWindow.end (then spec.endTime alone), or
// spec.endTime before the controller has written it.
func windowText(w *ServingWindowFact, endTime string) string {
	if w.Start != "" {
		t := "window " + w.Window + ", started " + w.Start
		if w.End != "" {
			t += ", ends " + w.End
		}
		return t
	}
	t := "window " + w.Window + " from the first ready, not started"
	switch {
	case w.End != "":
		t += ", ends by " + w.End
	case endTime != "":
		t += ", ends by " + endTime
	}
	return t
}
