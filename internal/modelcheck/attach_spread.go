package modelcheck

// The command's run (HBEP-10, Operator checks, "Which Instances it checks", amended 2026-12-29). With more than one ready Instance of the deployment's own when the run
// starts, a handover's or spec.instances', sharing one Provider and one display ID, one pinned name reaches them all and no request can name one. So each attempt goes
// under a fresh session header, a prefix of the run and a counter, for the front's ring to spread the attempts over them (HBEP-5, Conversation key); each check makes at
// most AttachMostAttempts attempts (the image check's pair is one attempt, under one header, both its requests sent), stops once every judged Instance has answered it,
// and stops after an attempt the front refused (no HTTP response, or a 401 or 403 that the front emitted: the client key refused), which is unknown for the run (a rider
// of 29 Dec 2026), while an Instance's own 401 or 403 is unknown for that Instance and the attempts go on; and each reply is judged against the Instance it names
// (whose). The run's deadline (--timeout; a rider of 29 Dec 2026) is its context's: a request in flight at it is cut, and the checks it cuts are unknown (SpreadObs.Cut).
//
// With one ready Instance (lone: the rider of 29 Dec 2026 on the later Instances) the run is the one it always was, request for request, until a reply names an Instance of
// the deployment's own that was not ready at the start: every reply is judged against the one Instance, as before, except that one, which is a later Instance's (listed,
// counted toward the check's attempts, not judged). From then on the deployment has more than one ready Instance, so the check's next attempts, and every later check's,
// go under fresh session headers until the one Instance answers.
//
// This file is the attach world's: guard_test.go parses it under the rules of every attach*.go file. It sends through attach.go's post and reads through its get and
// its Reader alone.

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// spreadInstance is one Instance a spread run judges, with what Start read of it: its deployment ID as the API holds it, and whether the ID recomputed from the current
// spec with its own identity record's file list and accelerator class equals its own.
type spreadInstance struct {
	in         v1alpha1.Instance
	identity   Identity
	recomputed bool
}

// name is the Instance as <namespace>/<name>, as a reply's Hpcburst-Instance names it.
func (j spreadInstance) name() string { return j.in.Namespace + "/" + j.in.Name }

// startSpread is Start for a deployment with more than one ready Instance of its own: it judges them all when they share one Provider and one display ID, which is the
// pinned name, and ends with an *Undecided, before any request, when they do not (one pinned name cannot reach them all, and judging some would pass the others
// unseen), when another deployment's ready Instance is on the same pinned name, or when an Instance's deployment ID recomputed from the current spec with its own identity
// record is not its own or cannot be recomputed (as with one).
func (w *attachWorld) startSpread(ctx context.Context, ready, others []v1alpha1.Instance) (Started, error) {
	sort.Slice(ready, func(i, j int) bool { return ready[i].Name < ready[j].Name })
	providers, displays := map[string]bool{}, map[string]bool{}
	var where []string
	for i := range ready {
		in := &ready[i]
		provider := in.Labels[v1alpha1.LabelProvider]
		if !attachProviderRE.MatchString(provider) {
			return Started{}, undecided("the Instance %s/%s carries no Provider label of a shape a request can be pinned to, so no request was sent", in.Namespace, in.Name)
		}
		id := string(in.Spec.DeploymentID)
		if !FullIDRE.MatchString(id) {
			return Started{}, undecided("the Instance %s/%s carries no full deployment ID, so no request could be pinned to it and none was sent", in.Namespace, in.Name)
		}
		providers[provider], displays[id[:12]] = true, true
		where = append(where, fmt.Sprintf("%s/%s on %s with deployment ID %s", in.Namespace, in.Name, provider, id[:12]))
	}
	if len(providers) > 1 || len(displays) > 1 {
		return Started{}, undecided("the deployment's %d ready Instances (%s) are on more than one Provider or deployment ID, so no one pinned name reaches them all, and judging some would pass the others unseen: no request was sent", len(ready), strings.Join(where, ", "))
	}
	provider, display := ready[0].Labels[v1alpha1.LabelProvider], string(ready[0].Spec.DeploymentID)[:12]
	if r := w.reaching(ctx, others, provider, display); len(r) > 0 {
		all := append(append([]v1alpha1.Instance(nil), ready...), r...)
		return Started{}, undecided("%d ready Instances (%s) have this Provider and deployment ID, the deployment's own (%s) and %d of another deployment of the same model or of none that can be read, so the pinned name reaches them all and a reply of another deployment's cannot be told from this one's: no request was sent", len(all), instanceNames(all), instanceNames(ready), len(r))
	}
	w.provider, w.display = provider, display
	w.pinned = w.md.Spec.Model + "@" + provider + "/" + display
	maxLen, hasFlag := maxModelLenOf(w.md.Spec.Source.Served)
	st := w.started(maxLen, hasFlag)
	// Each Instance's deployment ID and the ID recomputed with its own identity record and the deployment's template, read once for all of them, before any request.
	var u Undecided
	var judged []spreadInstance
	template := w.templateOnce(ctx)
	for i := range ready {
		j := spreadInstance{in: ready[i]}
		var record []byte
		j.identity, record = w.identity(ctx, ready[i])
		ok, r := w.recompute(j.identity, record, template)
		if r != nil {
			for _, reason := range r.Reasons {
				u.Reasons = append(u.Reasons, "Instance "+j.name()+": "+reason)
			}
		}
		j.recomputed = ok
		u.Each = append(u.Each, NamedIdentity{Name: j.name(), Identity: j.identity})
		judged = append(judged, j)
	}
	if len(u.Reasons) > 0 {
		return Started{}, &u
	}
	w.judged = judged
	w.session = "hpcburst-check-" + rand.Text()
	return st, nil
}

// startLone makes the command's run of a deployment with one ready Instance, which Start has decided and read as it always did: that Instance is the one judged.
func (w *attachWorld) startLone(in v1alpha1.Instance, id Identity, recomputed bool) {
	w.judged = []spreadInstance{{in: in, identity: id, recomputed: recomputed}}
	w.session = "hpcburst-check-" + rand.Text()
}

// lone says the run judges one Instance.
func (w *attachWorld) lone() bool { return len(w.judged) == 1 }

// sessionFor is the session header of the next attempt: a fresh one, except in a lone run that has heard from no later Instance yet, whose requests are the ones the
// command always sent, with none.
func (w *attachWorld) sessionFor() string {
	if w.lone() && !w.laterSeen {
		return ""
	}
	return w.nextSession()
}

// nextSession is a fresh session header for the next attempt: the run's prefix and the attempt's number.
func (w *attachWorld) nextSession() string {
	w.attempts++
	return fmt.Sprintf("%s-%d", w.session, w.attempts)
}

// owner is whose a reply is, in a spread run.
type owner int

const (
	// ownerRun: the run's, judged as with one Instance, for the run: no HTTP response, a reply the front emitted (whether or not it names an Instance), or an Instance's
	// reply that names no Instance of the deployment's own (another deployment's, or none).
	ownerRun owner = iota
	// ownerJudged: an Instance's reply that names a judged Instance, judged against it.
	ownerJudged
	// ownerLater: an Instance's reply that names an Instance of the deployment's own that was not ready at the start: listed, counted toward the attempts, not judged.
	ownerLater
	// ownerUntold: an Instance's reply that names an Instance that is not judged, when the Instances could not be read again to tell whose it is: not judged, and
	// attribution is unknown for the run.
	ownerUntold
)

// theRuns is whose a reply is that is no Instance's (no HTTP response, the front's, or another deployment's Instance's): the run's, or in a lone run the one Instance's,
// as every such reply always was (it is judged against it, and fails its attribution).
func (w *attachWorld) theRuns() answer {
	if w.lone() {
		return answer{owner: ownerJudged, index: 0}
	}
	return answer{owner: ownerRun}
}

// answer is whose a reply is, and what the attribution and identity checks read of its headers.
type answer struct {
	owner owner
	// index is the judged Instance, for ownerJudged; later the <namespace>/<name> of the Instance, for ownerLater; uid the UID the reply names.
	index int
	later string
	uid   string
	// heard says the reply is judged: an HTTP response other than 401 or 403. id is its Hpcburst-Deployment-Id, and attributed says it carries the attribution of the
	// judged Instance it names (AttributedToAttached).
	heard      bool
	id         string
	attributed bool
	// refused says the front refused the request: no HTTP response, or a 401 or 403 that the front emitted (Hpcburst-Emitter not "instance"), the client key refused,
	// which ends the check's attempts. cut says the run's deadline cut the request: it is no reply at all, and the check is cut.
	refused bool
	cut     bool
}

// whose tells whose a reply is from its headers: the front's when Hpcburst-Emitter is not "instance"; else the judged Instance its Hpcburst-Instance-Uid names; else,
// by the deployment's Instances read again (ownerOf), a later Instance of its own, or the run's (another deployment's Instance, or none).
func (w *attachWorld) whose(ctx context.Context, status int, h http.Header) answer {
	a := w.theRuns()
	a.heard, a.id, a.uid = judged(status), h.Get("Hpcburst-Deployment-Id"), h.Get("Hpcburst-Instance-Uid")
	a.refused = !a.heard && h.Get("Hpcburst-Emitter") != "instance"
	if a.owner == ownerJudged {
		a.attributed = AttributedToAttached(h, w.provider, w.display, w.judged[0].name(), string(w.judged[0].in.UID))
	}
	if h.Get("Hpcburst-Emitter") != "instance" {
		return a
	}
	for i := range w.judged {
		if j := &w.judged[i]; a.uid != "" && a.uid == string(j.in.UID) {
			a.owner, a.index = ownerJudged, i
			a.attributed = AttributedToAttached(h, w.provider, w.display, j.name(), a.uid)
			return a
		}
	}
	switch name, ok := w.ownerOf(ctx, a.uid); {
	case !ok:
		a.owner = ownerUntold
	case name != "":
		a.owner, a.later = ownerLater, name
	}
	return a
}

// ownerOf says whose the Instance of that UID is: the <namespace>/<name> of one of the deployment's own (its controller owner reference names the deployment by name and
// UID), or "" for one that is not (another deployment's, or no Instance the namespace holds: one that answered and has gone since, which does not come back). The
// deployment's Instances are read again, once for each UID not read yet, and what the read found or did not find is kept; false when that read failed, which the next
// reply naming such a UID tries again (each read bounded by attachReadCap).
func (w *attachWorld) ownerOf(ctx context.Context, uid string) (string, bool) {
	if uid == "" {
		return "", true
	}
	if name, seen := w.owners[uid]; seen {
		return name, true
	}
	var il v1alpha1.InstanceList
	cctx, cancel := context.WithTimeout(ctx, attachReadCap)
	defer cancel()
	if err := w.reader.List(cctx, &il, client.InNamespace(w.ns)); err != nil {
		w.logf("the Instances of the namespace could not be read again, to tell whose a reply is: %v", err)
		return "", false
	}
	if w.owners == nil {
		w.owners = map[string]string{}
	}
	for i := range il.Items {
		in := &il.Items[i]
		name := ""
		if attachOwns(in, w.name, string(w.md.UID)) {
			name = in.Namespace + "/" + in.Name
		}
		w.owners[string(in.UID)] = name
	}
	if _, found := w.owners[uid]; !found {
		w.owners[uid] = ""
	}
	return w.owners[uid], true
}

// noReply is the answer of a request that got no HTTP response: refused, or cut when the run's deadline (ctx's) has passed.
func (w *attachWorld) noReply(ctx context.Context) answer {
	a := w.theRuns()
	a.refused = true
	a.cut = ctx.Err() != nil
	return a
}

// chatAs sends one chat of an attempt, under its session header, and says whose the reply is.
func (w *attachWorld) chatAs(ctx context.Context, body, session string) (Reply, answer) {
	resp, cancel, err := w.post(ctx, body, session)
	if err != nil {
		w.logf("a request to the front got no answer")
		return Reply{NoAnswer: true}, w.noReply(ctx)
	}
	defer cancel()
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, attachBodyMax))
	if err != nil {
		w.logf("a reply of the front was cut")
		if ctx.Err() != nil {
			return Reply{NoAnswer: true}, w.noReply(ctx) // the run's deadline cut it, not the front
		}
	}
	return Reply{Status: resp.StatusCode, Body: string(b)}, w.whose(ctx, resp.StatusCode, resp.Header)
}

// streamAs sends the stream of an attempt, under its session header, reads it to its end and says whose it is.
func (w *attachWorld) streamAs(ctx context.Context, body, session string) (Stream, answer) {
	start := time.Now()
	resp, cancel, err := w.post(ctx, body, session)
	if err != nil {
		w.logf("the stream got no answer")
		return Stream{Opened: start, Ended: time.Now(), Error: "no reply", NoAnswer: true}, w.noReply(ctx)
	}
	defer cancel()
	defer resp.Body.Close()
	s := w.readStream(resp, start)
	if !s.Complete && ctx.Err() != nil {
		return Stream{Opened: start, Ended: time.Now(), Error: "no reply", NoAnswer: true}, w.noReply(ctx) // the run's deadline cut it, not the front
	}
	return s, w.whose(ctx, resp.StatusCode, resp.Header)
}

// note counts a reply where it belongs: toward the judged Instance it names (its replies' deployment IDs, its attributed replies, those not judged), the run's, or
// the later Instances'. It returns where its body is judged: the judged Instance's index, -1 for the run, or false for a reply that is not judged at all (a later
// Instance's, or one the run could not tell). A reply of an Instance that is not judged tells the world that the deployment has more than one ready Instance now.
func (w *attachWorld) note(so *SpreadObs, a answer) (int, bool) {
	if a.owner == ownerLater || a.owner == ownerUntold {
		w.laterSeen = true
	}
	return so.note(a)
}

// note is the counting of attachWorld's note.
func (so *SpreadObs) note(a answer) (int, bool) {
	switch a.owner {
	case ownerJudged:
		in := &so.Instances[a.index]
		if !a.heard {
			in.Unjudged++
			return a.index, true
		}
		in.Responses++
		in.ReplyIDs = append(in.ReplyIDs, a.id)
		if a.attributed {
			in.Attributed++
		}
		return a.index, true
	case ownerLater:
		so.addLater(a.later, a.uid)
		return 0, false
	case ownerUntold:
		so.Run.Untold++
		return 0, false
	}
	if !a.heard {
		so.Run.Unjudged++
	} else {
		so.Run.Responses++
		so.Run.ReplyIDs = append(so.Run.ReplyIDs, a.id)
	}
	return -1, true
}

// attempt makes one check's attempts: each sends the bodies, in order, under one session header (sessionFor), and hands each reply to keep with where it is judged (the
// judged Instance's index, or -1 for the run's) and the body's index. It stops once every judged Instance has answered every body; after an attempt, with all its
// bodies sent, that the front refused (no HTTP response, or the front's own 401 or 403: unknown for the run, since such a front answers the next attempt no better;
// an Instance's own 401 or 403 is unknown for it, and the attempts go on); when the run's deadline cuts it (the check is then cut: SpreadObs.Cut); or after
// AttachMostAttempts. It returns the attempts made.
func (w *attachWorld) attempt(ctx context.Context, so *SpreadObs, name string, bodies []string, keep func(i, k int, r Reply)) int {
	answered := make([][]bool, len(w.judged))
	for i := range answered {
		answered[i] = make([]bool, len(bodies))
	}
	all := func() bool {
		for i := range answered {
			for _, ok := range answered[i] {
				if !ok {
					return false
				}
			}
		}
		return true
	}
	made, refused := 0, false
	for made < AttachMostAttempts && !all() && !refused {
		if ctx.Err() != nil {
			so.cut(name)
			break
		}
		made++
		session := w.sessionFor()
		for k, b := range bodies {
			r, a := w.chatAs(ctx, b, session)
			if a.cut {
				so.cut(name)
				return made
			}
			refused = refused || a.refused // applied once the attempt is whole: the pair's second request is sent too
			i, judgedHere := w.note(so, a)
			if !judgedHere {
				continue
			}
			if i >= 0 {
				answered[i][k] = true
			}
			keep(i, k, r)
		}
	}
	return made
}

// runSpread runs the flow over every judged Instance: the text, the tool call and (with Settings.Images) the image pair, each in attempts; each Instance's verification
// record and KV cache from its own status; the stream, in attempts until one reaches a judged Instance; and each Instance's throughput. It judges nothing (JudgeSpread
// does).
func (w *attachWorld) runSpread(ctx context.Context, st Started, s Settings) *SpreadObs {
	so := &SpreadObs{MostAttempts: AttachMostAttempts, Attempts: map[string]int{}, Display: w.display, StreamTo: -1}
	for _, j := range w.judged {
		so.Instances = append(so.Instances, InstanceObs{Name: j.name(), UID: string(j.in.UID), Provider: w.provider, DeploymentID: string(j.in.Spec.DeploymentID),
			Identity: j.identity, IDRecomputed: j.recomputed})
		if j.recomputed && so.DeploymentID == "" {
			so.DeploymentID = string(j.in.Spec.DeploymentID)
		}
	}
	s.logf("%d Instances are ready; sending the text request in attempts", len(w.judged))
	so.Attempts[NameText] = w.attempt(ctx, so, NameText, []string{TextBody(st.Model)}, func(i, _ int, r Reply) {
		if i < 0 {
			so.Run.Text = append(so.Run.Text, r)
			return
		}
		so.Instances[i].Text = append(so.Instances[i].Text, r)
	})
	if !st.ToolNotApplicable {
		s.logf("sending the tool-call request in attempts")
		so.Attempts[NameTool] = w.attempt(ctx, so, NameTool, []string{ToolBody(st.Model)}, func(i, _ int, r Reply) {
			if i < 0 {
				so.Run.Tool = append(so.Run.Tool, r)
				return
			}
			so.Instances[i].Tool = append(so.Instances[i].Tool, r)
		})
	}
	if s.Images {
		s.logf("sending the image pair in attempts")
		var bodies []string
		for _, c := range Colours {
			bodies = append(bodies, ImageBody(st.Model, SolidPNG(c.RGBA)))
		}
		so.Attempts[NameImage] = w.attempt(ctx, so, NameImage, bodies, func(i, k int, r Reply) {
			im := ImageObs{Colour: Colours[k].Word, Reply: r}
			if i < 0 {
				so.Run.Images = append(so.Run.Images, im)
				return
			}
			so.Instances[i].Images = append(so.Instances[i].Images, im)
		})
	}
	if ctx.Err() != nil {
		so.cut(NameKV)
	} else {
		for i := range w.judged {
			in := &so.Instances[i]
			in.Record, in.UnreadRecord = w.recordOf(ctx, w.judged[i].in.Name)
			now, ok := w.instanceNamed(ctx, w.judged[i].in.Name)
			in.UnreadKV = !ok
			if ok {
				in.KVCacheTokens = now.Status.KVCacheTokens
			}
		}
		if ctx.Err() != nil {
			so.cut(NameKV) // a read the deadline cut says nothing of the Instance
		}
	}
	s.logf("sending the throughput stream in attempts")
	made := 0
	for made < AttachMostAttempts && so.StreamTo < 0 {
		if ctx.Err() != nil {
			so.cut(NameStream)
			break
		}
		made++
		str, a := w.streamAs(ctx, StreamBody(st.Model), w.sessionFor())
		if a.cut {
			so.cut(NameStream)
			break
		}
		i, judgedHere := w.note(so, a)
		switch {
		case judgedHere && i >= 0 && (a.heard || w.lone()):
			so.Instances[i].Stream, so.StreamTo = &str, i
		case judgedHere && i >= 0:
			// An Instance's own 401 or 403 (it refused the Instance key): unknown for it, and the attempts go on to reach another judged Instance.
			if so.Instances[i].Stream == nil {
				so.Instances[i].Stream = &str
			}
		case judgedHere:
			so.Run.Streams = append(so.Run.Streams, str)
		}
		if a.refused {
			break
		}
	}
	so.Attempts[NameStream] = made
	for i := range w.judged {
		if ctx.Err() != nil {
			break // information only: the deadline cut it
		}
		now, ok := w.instanceNamed(ctx, w.judged[i].in.Name)
		if ok && now.Status.Throughput != nil {
			t := now.Status.Throughput
			so.Instances[i].InstanceThroughput = &ThroughputObs{TimePerOutputToken: string(t.TimePerOutputToken), TimeToFirstToken: string(t.TimeToFirstToken), TargetSessions: t.TargetSessions}
		}
	}
	return so
}
