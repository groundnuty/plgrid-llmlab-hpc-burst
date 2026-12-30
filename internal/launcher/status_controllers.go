package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// SupervisorHealth is the supervisor's identity check.
type SupervisorHealth struct {
	Running bool   `json:"running"`
	PID     int    `json:"pid,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

// EntryHealth is the check of one supervised process.
type EntryHealth struct {
	Name      string      `json:"name"`
	Running   bool        `json:"running"` // a live child of the supervisor, verified through its pidfd
	PID       int         `json:"pid,omitempty"`
	State     string      `json:"state"`
	Restarts  int         `json:"restarts"`
	LastExit  *ExitRecord `json:"last_exit,omitempty"`
	Health    string      `json:"health_addr"`
	HealthzOK *bool       `json:"healthz_ok,omitempty"` // nil: not asked
	// HealthSocket, PingOK and KeeperEpoch are the relay keeper's health (relaykeeper.go): its
	// socket, whether a ping was answered with pong within 1 s, and the E it answered. PingOK is
	// nil when not asked, which is every process but the keeper.
	HealthSocket string `json:"health_socket,omitempty"`
	PingOK       *bool  `json:"ping_ok,omitempty"`
	KeeperEpoch  int64  `json:"keeper_epoch,omitempty"`
	// ReadyzOK is whether the lifecycle controller is ready (HBEP-8, Observers), read from its
	// /readyz checks by status code (readyz.go): false for any answer but 200, or none. nil: not
	// asked, which is every process but the controller, and a controller whose /healthz did not
	// answer 200.
	ReadyzOK *bool `json:"readyz_ok,omitempty"`
	// ReadyzState says which of the readiness states the controller is in while ReadyzOK is
	// asked: ReadyzReady, ReadyzStarting, ReadyzNotLeading, or ReadyzUnspecified for a controller
	// whose /readyz does not name its checks apart. It is empty when the answer was an error.
	ReadyzState string `json:"readyz_state,omitempty"`
	// UsageState is the process's usage sink as its /healthz body states it in the usage member
	// (HBEP-8, Usage records): "ok" or "failing". The front reports it; it is empty for a process
	// whose body has no usage member, such as the controller.
	UsageState string `json:"usage_state,omitempty"`
	// UsageLog is the front's usage forwarder as its /healthz body states it in usage.log (HBEP-8,
	// The durable log, When it is down): "connected" or "down". It is empty for a body that has no
	// such member (an older front, or a process that is not the front). A front started without the
	// log says "down" too, so status reads it only on a host whose recorded choice is the log.
	UsageLog string `json:"usage_log,omitempty"`
	// UsageBehindSince is when the front's usage records not yet in the log last became more than
	// none, from usage.behindSince; nil while there are none.
	UsageBehindSince *time.Time `json:"usage_behind_since,omitempty"`
	// FrpsPluginOK is whether the front's frps plugin answered the launcher's no-op call on the
	// front's health address (checkFrontPlugin): frps refuses every new proxy while it does not
	// (HBEP-6, Admission and Operational readiness). nil: not asked, which is every process but the
	// front, and a front whose /healthz did not answer 200.
	FrpsPluginOK *bool `json:"frps_plugin_ok,omitempty"`
	// FrpsBulkPluginOK is the same for the bulk path's plugin path, with the bulk path on
	// (checkFrontBulkPlugin); nil when not asked.
	FrpsBulkPluginOK *bool `json:"frps_bulk_plugin_ok,omitempty"`
	// OpenFiles is a tunnel process's descriptors in use and its soft and hard limits on them,
	// read from /proc/<pid>/limits and /proc/<pid>/fd through the process's verified handle
	// (openfiles.go; HBEP-11, Single-user host; #431). It is set for frps and the front only, and
	// only when the reading succeeded: OpenFilesUnknown says why it did not, and one of the two
	// is set for each tunnel process that runs, so a missing reading is never a reading of 0.
	OpenFiles        *OpenFiles `json:"open_files,omitempty"`
	OpenFilesUnknown string     `json:"open_files_unknown,omitempty"`
	// Degraded names what is degraded while the process keeps serving, joined with "; ":
	// DegradedUsage while its usage sink says failing, DegradedUsageLogBehind while the front's
	// copy of its usage records in the durable log is behind (judgeUsageLog), and
	// DegradedOpenFiles while its descriptors in use pass 80% of its soft limit. It is not a
	// health problem: the report stays healthy and status exits 0, and only this process's line
	// says degraded (@hpc-burst-science-agent, 31 Oct 2026; HBEP-8, Usage records, and HBEP-11).
	Degraded string `json:"degraded,omitempty"`
	Detail   string `json:"detail,omitempty"`
	// Gate is why the process is not started while its start gate is closed (state gated): the
	// durable log, whose caps do not fit the disk (eventlog_status.go). Degraded says it too.
	Gate string `json:"gate,omitempty"`
	// Streams are the durable log's streams with their bytes and messages, read from nats-server's
	// monitoring port while the log answers its /healthz; empty for every other process.
	Streams []StreamHealth `json:"streams,omitempty"`
	// Keys is the front's /healthz keys member (HBEP-8, Usage records): the client keys in force and
	// their reloads, never a key or an ID. Nil for every other process, and for a front whose /healthz
	// did not answer 200 or stated none.
	Keys *FrontKeys `json:"keys,omitempty"`
	// KeysNote is KeysNotReported for a front whose /healthz answered 200 with no keys member, as a front
	// built before v0.1.0-alpha.6 answers, on a host that a launcher from before then last started; it is
	// shown and is never a reason. Empty for every other process, for a front that states its keys, and when
	// checkFrontClient did not judge them.
	KeysNote string `json:"keys_note,omitempty"`
	// healthzNotJSON is set for a front whose /healthz answered 200 with a body that is not JSON (cut at the
	// read limit, or not JSON at all): its keys could not be read, which says nothing of its build.
	healthzNotJSON bool
	// ClientProbe is the keyless probe of the front's client port (HBEP-11; checkFrontClient); nil for
	// every other process, and when status was given no reader of the front's configuration.
	ClientProbe *ClientProbe `json:"client_probe,omitempty"`
}

// ClientProbe is status's keyless probe of the front's client port: GET /v1/models with no key, once,
// within KeylessProbeTimeout. 401 is healthy; anything else is not, a 200 most of all.
type ClientProbe struct {
	// Addr is the client address as the front's configuration gives it; Dialled is where the probe went
	// (ProbeAddr: an unspecified host on loopback).
	Addr    string `json:"addr,omitempty"`
	Dialled string `json:"dialled,omitempty"`
	// Status is the answer's status code; 0 when there was none.
	Status int    `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
	// Skipped says why no probe was made: the front's supervised process does not run, or has not
	// answered /healthz, and the front's existing reason stands.
	Skipped string `json:"skipped,omitempty"`
}

// DegradedKeysRejected is EntryHealth.Degraded for a front whose /healthz states a lastError while a set
// is still in force: the file on disk was rejected by a reload. The exit code stays 0, as for a failing
// usage sink (the science agent's ruling of 29 Dec 2026; HBEP-11).
const DegradedKeysRejected = "the keys file on disk was rejected, the front serves its last good set, and a restart would fail until it is fixed"

// KeysNotReported is EntryHealth.KeysNote for a front whose /healthz answered 200 with no keys member: a front
// built before v0.1.0-alpha.6 has none, and serves its keys all the same. It is not a health problem: the host
// stays healthy and status exits 0, so that upgrade's health check, made before anything stops, takes a host
// that still runs such a front (the science agent's rulings of 30 Dec 2026, #145). The running front's release
// is in neither its /healthz nor the record, so the leniency is judged by the launcher that last started the
// host (startKeptFrontDigest): one from before v0.1.0-alpha.6 kept no build digests, and its release's front
// has no keys member. A host whose last start kept the front's digest keeps the old reason, and so does one whose
// last-up.json is there but can't be read, which says nothing of the launcher that wrote it.
const KeysNotReported = "keys not reported (a front built before v0.1.0-alpha.6)"

// startKeptFrontDigest says whether the host's last successful start kept the front's digest in last-up.json
// (schema 2): a launcher from v0.1.0-alpha.6 on, whose release's front states its keys (the digests came after
// the keys member, #834). No file, schema 1 and a file whose start could not read the digests all say no, so a
// host that an older launcher started is never refused for a missing keys member. A file that is there but can't
// be read or parsed is its error: it doesn't say which launcher wrote it, so the caller keeps the old reason (the
// science agent's note on #925; amended 2026-12-30).
func startKeptFrontDigest(l layout) (bool, error) {
	lu, err := l.readLastUp()
	switch {
	case errors.Is(err, ErrNoLastUp):
		return false, nil
	case err != nil:
		return false, err
	}
	return lu.Builds != nil && lu.Builds.Front != "", nil
}

// checkFrontClient judges the front's client keys from its /healthz and probes its client port with no key
// (HBEP-11, the launcher; #834, amended 2026-12-29), when the command gave the reader of the front's
// configuration and a front is configured. Both run only while the front's supervised process runs and has
// answered /healthz; otherwise the front's existing reason stands. A keys member with a count below 1 is
// unhealthy, and so is a body that is not JSON; a JSON body with no keys member is KeysNotReported, shown and
// not a reason, unless the host's last start kept the front's digest or its last-up.json is there but can't be
// read (amended 2026-12-30); a lastError with a set in force is degraded; the probe's 401 is healthy, and any
// other answer, or none, is unhealthy. Status holds no client key: a keyed request is hpcburst check's.
func checkFrontClient(l layout, st *State, rep *StatusReport, clientAddr func(string) (string, error), bad func(string, ...any)) {
	if clientAddr == nil || st.FrontRun == nil {
		return
	}
	var eh *EntryHealth
	for i := range rep.Controllers {
		if rep.Controllers[i].Name == frontEntryName {
			eh = &rep.Controllers[i]
		}
	}
	if eh == nil {
		return // no supervisor's record of the front: checkSupervision has said why
	}
	probe := &ClientProbe{}
	eh.ClientProbe = probe
	if !eh.Running || eh.HealthzOK == nil || !*eh.HealthzOK {
		probe.Skipped = "the front's process does not run, or has not answered /healthz"
		return
	}
	switch k := eh.Keys; {
	case k == nil && eh.healthzNotJSON:
		bad("front: its /healthz answered with a body that is not JSON, so its client keys could not be read")
	case k == nil:
		switch kept, err := startKeptFrontDigest(l); {
		case err != nil:
			bad("front: its /healthz states no client keys (no keys member), and %s, which would say whether a launcher from before v0.1.0-alpha.6 last started the host, can't be read: %v", LastUpFileName, err)
		case kept:
			bad("front: its /healthz states no client keys (no keys member), though the host's last start kept the front's digest in %s, as a launcher from v0.1.0-alpha.6 on does, whose front states them", LastUpFileName)
		default:
			eh.KeysNote = KeysNotReported
		}
	case k.Count < 1:
		bad("front: its /healthz says %d client keys are in force", k.Count)
	case k.LastError != "":
		eh.addDegraded(DegradedKeysRejected)
	}
	addr, err := clientAddr(st.FrontRun.Config)
	if err != nil {
		probe.Error = err.Error()
		bad("front: its client address could not be read from its configuration %s, so the keyless probe was not made: %v", st.FrontRun.Config, err)
		return
	}
	probe.Addr = addr
	probe.Dialled, _ = ProbeAddr(addr)
	code, err := KeylessProbe(addr)
	switch {
	case err != nil:
		probe.Error = err.Error()
		bad("front: a request with no key to its client address %s failed: %v", addr, err)
	case code != http.StatusUnauthorized:
		probe.Status = code
		bad("front: a request with no key to its client address %s answered %d, not 401%s", addr, code, notEnforced(code))
	default:
		probe.Status = code
	}
}

// DegradedUsage is EntryHealth.Degraded for a failing usage sink. Status prints it as "degraded:
// usage writes failing" (@hpc-burst-science-agent, 31 Oct 2026); it is never reported as unhealthy.
const DegradedUsage = "usage writes failing"

// DegradedUsageLogBehind is EntryHealth.Degraded for a front whose usage copy in the durable log is
// behind (HBEP-8, The durable log, When it is down): its usage.log says down, or the records not
// yet in the log have stayed above none for UsageLogBehindAfter. Status prints it as "degraded:
// usage log behind", exit code 0, as for a failing sink: the files keep every record, so nothing is
// lost.
const DegradedUsageLogBehind = "usage log behind"

// UsageLogBehindAfter is how long the front's unlogged usage records must have stayed above none
// before status calls the front behind while its log is up: the 5 minutes of HBEP-8.
const UsageLogBehindAfter = 5 * time.Minute

// The usage member's states (HBEP-8): ok, or failing while records are lost.
const (
	usageOK      = "ok"
	usageFailing = "failing"
)

// UsageUnknown is EntryHealth.UsageState for a front whose /healthz did not state a known usage
// state. Status prints "usage state unknown" for it; it is not a health problem either.
const UsageUnknown = "unknown"

// healthzTimeout bounds one GET /healthz of a supervised process.
const healthzTimeout = 3 * time.Second

// checkSupervision judges the supervisor and each process it keeps. sup is the verified handle on
// the supervisor, nil when it is not running; the caller has already counted that against health.
// It reads supervisor.json only for the list of children and their identities: every child is
// checked here, through its own pidfd.
//
// now is the clock behind the 5-minute rule for the front's usage copy in the durable log.
func checkSupervision(l layout, st *State, sup *procHandle, rep *StatusReport, now func() time.Time, bad func(string, ...any)) {
	var supRec *ProcRec
	for i := range st.Procs {
		if st.Procs[i].Name == supervisorName {
			supRec = &st.Procs[i]
		}
	}
	switch {
	case supRec == nil && st.Controllers == nil:
		return // no controller binary was found at up: no controllers run, and none were meant to
	case supRec == nil:
		rep.Supervisor = &SupervisorHealth{Detail: "not recorded"}
		bad("controllers are configured, but no supervisor is recorded, so none runs (hpcburst down, then up)")
		return
	}
	rep.Supervisor = &SupervisorHealth{Running: sup != nil, PID: supRec.PID}
	if sup == nil {
		for _, p := range rep.Processes {
			if p.Name == supervisorName {
				rep.Supervisor.Detail = p.Detail
				bad("process %s (pid %d) is not running: %s", p.Name, p.PID, p.Detail)
			}
		}
	}
	f, err := readSupervisorFile(l)
	switch {
	case err != nil:
		bad("cannot read the supervisor's record of its processes: %v", err)
		return
	case f.Supervisor != *supRec:
		bad("%s was written by another supervisor (pid %d), not the recorded one (pid %d)", l.supervisorFile(), f.Supervisor.PID, supRec.PID)
		return
	}
	for _, e := range f.Entries {
		if eventLogGated(e) {
			// Not started on purpose, with the reason on record: degraded, never a fault (HBEP-8, A log
			// refused for space). The host stays healthy and status exits 0.
			rep.Controllers = append(rep.Controllers, gatedEventLogHealth(e))
			continue
		}
		eh, problems := checkEntry(sup, supRec.PID, e)
		if e.Name == eventLogEntryName && eventLogRefusalShown(e, eh) {
			// A log that exited refusing its settings names them, from the file it wrote first, in
			// the backoff and through each restart attempt, until it is healthy (#680).
			if p := eventLogRefusalProblem(l); p != "" {
				problems = append(problems, p)
			}
		}
		if st.BulkPath && e.Name == frontEntryName && eh.HealthzOK != nil && *eh.HealthzOK {
			checkFrontBulkPlugin(e.Health, &eh, func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) })
		}
		if st.EventLog != nil && e.Name == frontEntryName {
			judgeUsageLog(&eh, now())
		}
		rep.Controllers = append(rep.Controllers, eh)
		for _, p := range problems {
			bad("%s: %s", e.Name, p)
		}
	}
}

// checkEntry checks one supervised process the way the host's own are checked: it must be the
// recorded process (PID, start time and boot ID, through a pidfd), a child of the supervisor, and
// hold its health address (that address and port exactly), and only then does its /healthz on that
// address count. After the answer it checks the identity and the address again, so an answer from
// something that took the address over means nothing.
//
// Death is read from the pidfd only (handle.go), and it can come at any point of the check. A
// process that exits tears down its descriptors before its pidfd fires, so a socket read that
// finds nothing proves nothing until the pidfd has been asked again: every finding that rests on
// a /proc read (the parent, the sockets) is confirmed against the handle before it is blamed on
// the process, and a handle that is no longer the recorded process is reported as not running.
func checkEntry(sup *procHandle, supPID int, e EntryRecord) (EntryHealth, []string) {
	eh := EntryHealth{Name: e.Name, State: e.State, Restarts: e.Restarts, LastExit: e.LastExit, Health: e.Health}
	eh.HealthSocket = e.HealthSocket
	var problems []string
	add := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }
	if e.Proc == nil {
		why := "never started"
		if e.LastExit != nil {
			why = fmt.Sprintf("last exit: %s, code %d, at %s", e.LastExit.Detail, e.LastExit.Code, e.LastExit.At.Format(time.RFC3339))
		}
		add("not running (%s; %s)", e.State, why)
		return eh, problems
	}
	eh.PID = e.Proc.PID
	h, v, detail := openRec(*e.Proc)
	if v != Ours {
		add("pid %d is not running: %s", e.Proc.PID, detail)
		return eh, problems
	}
	defer h.Close()
	// lost reports the process as not running when the handle is no longer the recorded one. The
	// finding it guards came from /proc, which a process that is exiting empties before its pidfd
	// fires, so the pidfd is asked again and its answer wins.
	lost := func() bool {
		v, d := h.verify()
		if v == Ours {
			return false
		}
		eh.Running = false
		add("pid %d is not running: %s", e.Proc.PID, d)
		return true
	}
	st, v, detail := h.check()
	if v != Ours { // it exited since openRec looked, and st is empty
		add("pid %d is not running: %s", e.Proc.PID, detail)
		return eh, problems
	}
	if st.PPID != supPID || sup == nil {
		add("pid %d is not a child of the supervisor (pid %d): its parent is pid %d", e.Proc.PID, supPID, st.PPID)
		return eh, problems
	}
	eh.Running = true
	if tunnelEntry(e.Name) {
		// Read before the checks that can end the look early, so that a process too short of
		// descriptors to be healthy still says so. A process that exited meanwhile is reported as
		// not running by the checks below, as at every other look.
		checkOpenFiles(h, &eh)
	}
	if e.HealthSocket != "" {
		// The relay keeper: no port, and a ping answered on its socket (relaykeeper.go). A
		// process that exited since is not running, as at every other look.
		checkKeeperHealth(h, e, &eh, add)
		lost()
		return eh, problems
	}
	if _, err := parsePort(e.Health); err != nil {
		add("health address %q: %v", e.Health, err)
		return eh, problems
	}
	if own, err := addrOwned(h, e.Health); err != nil {
		add("cannot list the sockets of pid %d: %v", e.Proc.PID, err)
		return eh, problems
	} else if !own {
		if !lost() {
			add("pid %d does not hold its health address %s", e.Proc.PID, e.Health)
		}
		return eh, problems
	}
	if len(e.Ports) > 0 {
		// A process with a fixed set of ports (frps, HBEP-6) must hold exactly those, TCP on
		// 127.0.0.1, and nothing else reachable, TCP or UDP, on any address: a missing one is a
		// listener that failed, any other is a listener that must not exist (such as KCP or QUIC
		// on UDP), and a socket at another address on the same port lets something else answer.
		owned, others, err := treeBound(h)
		if err != nil {
			add("cannot list the sockets of pid %d: %v", e.Proc.PID, err)
			return eh, problems
		}
		want := make([]sock, 0, len(e.Ports))
		for _, p := range e.Ports {
			want = append(want, sock{Listener: Listener{Addr: "127.0.0.1", Port: p}, proto: "tcp"})
		}
		if probs := verifyExactListeners(want, owned, others); len(probs) > 0 {
			if !lost() {
				for _, p := range probs {
					add("pid %d: %s", e.Proc.PID, p)
				}
			}
			return eh, problems
		}
	}
	ok := true
	body, err := healthz(e.Health, healthzTimeout)
	if err != nil {
		ok = false
		add("GET /healthz on %s: %v", e.Health, err)
	}
	eh.HealthzOK = &ok
	if ok && e.Name == controllerEntryName {
		checkReadyz(e.Health, &eh, add)
	}
	if ok && e.Name == frontEntryName {
		checkFrontPlugin(e.Health, &eh, add)
	}
	if ok && e.Name == eventLogEntryName {
		checkEventLogStreams(e.Health, &eh, add)
	}
	if ok {
		if e.Name == frontEntryName {
			eh.UsageLog, eh.UsageBehindSince = usageLogOf(body)
			eh.Keys, eh.healthzNotJSON = frontKeysOf(body), !json.Valid(body)
		}
		// A failing usage sink is stated, never counted against health: the front keeps serving.
		switch eh.UsageState = usageStateOf(body); {
		case eh.UsageState == usageFailing:
			eh.addDegraded(DegradedUsage)
		case e.Name == frontEntryName && eh.UsageState != usageOK:
			// The front always states its sink; a body without that member, cut at the read limit,
			// or with a state HBEP-8 does not name leaves it unknown, and status says so.
			eh.UsageState = UsageUnknown
		}
	}
	// A process that exited (or was replaced) since the answer is not running, as at every other
	// look; it is not reported as one that "changed while it ran" with Running still set.
	if lost() {
		return eh, problems
	}
	if own, err := addrOwned(h, e.Health); (err != nil || !own) && !lost() {
		add("pid %d did not hold %s after the answer", e.Proc.PID, e.Health)
	}
	return eh, problems
}

// healthzBodyLimit caps how much of a /healthz body is read. The front's is a few hundred bytes
// plus one line per ModelDeployment.
const healthzBodyLimit = 1 << 20

// healthz asks a supervised process for GET /healthz on its loopback address and returns the body
// of a 200 answer. Any other status is an error.
func healthz(addr string, timeout time.Duration) ([]byte, error) {
	code, body, err := probeEndpoint(addr, "/healthz", timeout)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("answered %d", code)
	}
	return body, nil
}

// probeEndpoint asks a supervised process for GET path on its loopback address and returns the
// status and the body, cut at healthzBodyLimit, whatever the status is.
func probeEndpoint(addr, path string, timeout time.Duration) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := (&http.Client{Timeout: timeout}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, healthzBodyLimit))
	if err != nil {
		return 0, nil, fmt.Errorf("read the answer: %w", err)
	}
	return resp.StatusCode, body, nil
}

// controllerEntryName is the lifecycle controller's entry in the supervised set and in
// supervisor.json: the one process whose health is judged by its /readyz.
const controllerEntryName = "controller"

// judgeUsageLog names the front as behind with its usage copy in the durable log (HBEP-8, The
// durable log, When it is down): while its usage.log says down, or the records not yet in the log
// have stayed above none for UsageLogBehindAfter by the front's own record of when they began
// (usage.behindSince). It runs only on a host whose recorded choice is the log: a front started
// without it says "down" too. It says nothing for a body that states no log member, which is an
// older front's, and never touches the host's health: the files keep every record.
func judgeUsageLog(eh *EntryHealth, now time.Time) {
	switch {
	case eh.UsageLog == usageLogDown:
		eh.addDegraded(DegradedUsageLogBehind)
	case eh.UsageBehindSince != nil && now.Sub(*eh.UsageBehindSince) >= UsageLogBehindAfter:
		eh.addDegraded(DegradedUsageLogBehind)
	}
}

// The usage member's log states (HBEP-8).
const (
	usageLogDown = "down"
)

// usageLogOf returns the usage member's log state and behindSince from a /healthz body: "" and nil
// when the body has none, or a time that does not parse (an unknown is not a reading).
func usageLogOf(body []byte) (string, *time.Time) {
	var b struct {
		Usage *struct {
			Log         string `json:"log"`
			BehindSince string `json:"behindSince"`
		} `json:"usage"`
	}
	if json.Unmarshal(body, &b) != nil || b.Usage == nil {
		return "", nil
	}
	var since *time.Time
	if b.Usage.BehindSince != "" {
		if t, err := time.Parse(time.RFC3339Nano, b.Usage.BehindSince); err == nil {
			since = &t
		}
	}
	return b.Usage.Log, since
}

// usageStateOf returns the usage member's state from a /healthz body (HBEP-8: /healthz carries
// usage with state ok or failing), or "" when the body is not a JSON object with that member.
func usageStateOf(body []byte) string {
	var b struct {
		Usage *struct {
			State string `json:"state"`
		} `json:"usage"`
	}
	if json.Unmarshal(body, &b) != nil || b.Usage == nil {
		return ""
	}
	return b.Usage.State
}
