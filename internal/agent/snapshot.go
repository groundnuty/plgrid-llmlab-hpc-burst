package agent

import (
	"encoding/json"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// snapshot returns the full report of the agent's state now (HBEP-7,
// Reports). It copies everything, so later changes never reach a report
// already handed to the reporter. Free text is cut to the protocol's bounds.
// Every time in it is in UTC, so it is written with Z and never with the
// node's local offset, which a string comparison misorders (issue #94,
// finding 7). Never set time.Local for this: it races.
func (a *Agent) snapshot() agentapi.Report {
	r := agentapi.Report{Time: a.o.Now().UTC()}
	if in := a.inst; in != nil {
		r.Instance = a.instanceReport(in)
	}
	// The list mode (HBEP-259, phase 1): one report per Instance held, in a.listed's order.
	for _, in := range a.listed {
		r.Instances = append(r.Instances, *a.instanceReport(in))
	}
	return r
}

// instanceReport is one Instance's report, a copy of its state now.
func (a *Agent) instanceReport(in *instance) *agentapi.InstanceReport {
	st := in.staging
	ir := &agentapi.InstanceReport{
		UID:        in.uid,
		Generation: in.generation,
		Staging:    &st,
	}
	if !in.keyStored {
		ir.Key = in.key
	}
	for _, w := range in.workers {
		wr := agentapi.WorkerReport{
			Name:         w.name,
			Phase:        w.phase,
			Generation:   w.generation,
			EngineSocket: w.socket,
			LogTail:      w.logTail,
		}
		if w.proc != nil {
			start := w.proc.Start().UTC()
			wr.PID = w.proc.PID()
			wr.StartTime = &start
		}
		if w.exitCode != nil {
			c := *w.exitCode
			wr.ExitCode = &c
		}
		if w.phase == agentapi.PartExited && !w.exitedAt.IsZero() {
			at := w.exitedAt.UTC()
			wr.ExitedAt = &at
		}
		if w.phase == agentapi.PartRunning && w.health != nil {
			h := cloneHealth(*w.health)
			h.Time = h.Time.UTC()
			if h.MetricsReadAt != nil {
				read := h.MetricsReadAt.UTC()
				h.MetricsReadAt = &read
			}
			wr.Health = &h
		}
		// Several workers: each worker's own checks (DesiredWorker.Checks).
		if ck := in.wck[w.name]; ck != nil && ck.checks != nil {
			c := cloneChecks(*ck.checks)
			cutFreeText(&c)
			wr.Checks = &c
		}
		ir.Workers = append(ir.Workers, wr)
	}
	if w := in.find(agentapi.WorkerName(0)); w != nil && w.phase == agentapi.PartRunning {
		ir.ServingEndpoint = "unix:" + a.fwdOf(in).Path()
	}
	// Behind a router, the path is served once the router runs (router.go).
	if in.routerDesired != nil {
		if r := in.router; r != nil {
			ir.Router = r.report(a.routerListener(in))
		}
		if in.router == nil || in.router.phase != agentapi.PartRunning {
			ir.ServingEndpoint = ""
		}
	}
	if in.ck.checks != nil {
		c := cloneChecks(*in.ck.checks)
		cutFreeText(&c)
		ir.Checks = &c
	}
	// What a listed Instance waits for, this loop pass (shared.go; HBEP-259, phase 1, A waiting Instance says why).
	if in.wait.Reason != "" {
		w := in.wait
		w.Message = agentapi.TruncateUTF8(w.Message, agentapi.MaxMessageBytes)
		ir.Waiting = &w
	}
	return ir
}

// cloneChecks deep-copies check results through JSON: they hold only plain
// values, slices and maps.
func cloneChecks(c agentapi.CheckResults) agentapi.CheckResults {
	b, err := json.Marshal(c)
	if err != nil {
		return agentapi.CheckResults{VerificationGeneration: c.VerificationGeneration}
	}
	var out agentapi.CheckResults
	if err := json.Unmarshal(b, &out); err != nil {
		return agentapi.CheckResults{VerificationGeneration: c.VerificationGeneration}
	}
	return out
}

// cutFreeText cuts the free text of check results to the protocol's bounds
// (agentapi.TruncateUTF8): RequestTiming.Error to MaxTimingErrorBytes,
// VerifyResult.Error and CheckOutcome.Message to MaxMessageBytes. It changes c,
// which must be a copy.
func cutFreeText(c *agentapi.CheckResults) {
	if v := c.Verify; v != nil {
		v.Error = agentapi.TruncateUTF8(v.Error, agentapi.MaxMessageBytes)
	}
	if q := c.Qualify; q != nil {
		for n := range q.Checks {
			q.Checks[n].Message = agentapi.TruncateUTF8(q.Checks[n].Message, agentapi.MaxMessageBytes)
		}
	}
	if w := c.WarmUp; w != nil {
		for _, round := range w.Rounds {
			for n := range round.Requests {
				round.Requests[n].Error = agentapi.TruncateUTF8(round.Requests[n].Error, agentapi.MaxTimingErrorBytes)
			}
		}
	}
}
