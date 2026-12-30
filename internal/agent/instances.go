package agent

// The Instances the agent holds, and each one's own places. In single mode (a desired state with Instance, today's
// form) the agent holds at most one, a.inst, whose files are flat in the agent's run, log and home directories and
// whose serving path is the agent's own forwarder. The code that runs an Instance asks these accessors for its
// places, and never names an agent-wide directory, forwarder or readiness endpoint itself.

// holds reports whether the agent still holds in, the Instance it runs or last ran: an event of an Instance it no
// longer holds is stale.
func (a *Agent) holds(in *instance) bool { return in != nil && a.inst == in }

// instances returns every Instance the agent holds, in the order of its reports.
func (a *Agent) instances() []*instance {
	if a.inst == nil {
		return nil
	}
	return []*instance{a.inst}
}

// anyLive reports whether a process of any Instance the agent holds may still run.
func (a *Agent) anyLive() bool {
	for _, in := range a.instances() {
		if in.anyLive() {
			return true
		}
	}
	return false
}

// instanceOf returns the Instance whose worker w is, or nil when no Instance the agent holds has it.
func (a *Agent) instanceOf(w *worker) *instance {
	for _, in := range a.instances() {
		for _, x := range in.workers {
			if x == w {
				return in
			}
		}
	}
	return nil
}

// runDir is the Instance's run directory: its engines' sockets, its chat template and its router's files. It is
// bound into the Instance's workers at agentapi.ContainerRunDir.
func (a *Agent) runDir(*instance) string { return a.o.RunDir }

// logDir is where the Instance's engine logs are written.
func (a *Agent) logDir(*instance) string { return a.o.LogDir }

// homeDir is the Instance's engine home (ensureEngineHome; WorkerExec.HomeDir).
func (a *Agent) homeDir(*instance) string { return a.o.HomeDir }

// fwdOf is the forwarder that serves the Instance's path.
func (a *Agent) fwdOf(*instance) *Forwarder { return a.fwd }

// readiness is the readiness endpoint the Instance's router health-checks its workers on, nil until the first
// router start binds it (router.go).
func (a *Agent) readiness(*instance) *Readiness { return a.ready }

// setReadiness keeps r as the Instance's readiness endpoint.
func (a *Agent) setReadiness(_ *instance, r *Readiness) { a.ready = r }
