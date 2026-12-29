package modelcheck

// The judgement of a run that judged more than one Instance (attach_spread.go; HBEP-10, Operator checks, "Which Instances it checks", amended 2026-12-29): each check for
// each judged Instance, from the replies that named it and from its own objects; the checks of the run, from the replies that were the run's (no HTTP response, a reply the
// front emitted, a reply that named another deployment's Instance), judged as with one Instance; and each check's worst over the Instances and the run, which the
// verdict reads. A check of replies that no reply naming an Instance reached is unknown for it, "not reached in 6 attempts", never a pass.

import (
	"fmt"
	"strings"
)

// SpreadObs is what a run that judged more than one Instance saw.
type SpreadObs struct {
	// MostAttempts is the bound of each check's attempts, and Attempts the attempts each check made, by the check's name.
	MostAttempts int
	Attempts     map[string]int
	// Display is the display form of the deployment ID every judged Instance has (the pinned name's), and DeploymentID the ID recomputed from the deployment's current
	// spec, which equals theirs ("" when no Instance had an identity record to recompute it from).
	Display      string
	DeploymentID string
	// Instances are the judged Instances, by name; Run the replies that were the run's; Later the Instances of the deployment's own that became ready during the run
	// and answered a request, listed and not judged.
	Instances []InstanceObs
	Run       RunObs
	Later     []LaterInstance
	// StreamTo is the judged Instance the stream reached, whose result it is; -1 when it reached none.
	StreamTo int
	// Cut are the checks, by name, that the run's deadline cut (--timeout; a rider of 29 Dec 2026): the check under way when it passed, and every one after it. CutBy
	// is what cut them, in words, as the report names it ("the run's deadline of 15m0s (--timeout) passed"); the command's report sets it.
	Cut   map[string]bool
	CutBy string
}

// cut records that the run's deadline cut the check of that name.
func (so *SpreadObs) cut(name string) {
	if so.Cut == nil {
		so.Cut = map[string]bool{}
	}
	so.Cut[name] = true
}

// cutWords is what cut the run, in words.
func (so *SpreadObs) cutWords() string {
	if so.CutBy != "" {
		return so.CutBy
	}
	return "the run's deadline passed"
}

// InstanceObs is what a spread run saw of one judged Instance: its own objects, and the replies that named it.
type InstanceObs struct {
	// Name is <namespace>/<name>; UID, Provider and DeploymentID (the full ID) are its own.
	Name, UID, Provider, DeploymentID string
	// Identity is its deployment ID as the API holds it, and IDRecomputed says the ID recomputed with its own identity record equals it.
	Identity     Identity
	IDRecomputed bool
	// Text, Tool and Images are the replies that named it, in the order they came.
	Text   []Reply
	Tool   []Reply
	Images []ImageObs
	// Record is its verification record, KVCacheTokens its status.kvCacheTokens, and UnreadRecord and UnreadKV say their own read failed.
	Record        RecordObs
	UnreadRecord  bool
	KVCacheTokens *int64
	UnreadKV      bool
	// Stream is the stream, when it reached this Instance; InstanceThroughput its status.throughput.
	Stream             *Stream
	InstanceThroughput *ThroughputObs
	// ReplyIDs are the Hpcburst-Deployment-Id headers of the judged replies that named it; Responses counts them, Attributed those that carried its attribution, and
	// Unjudged the replies that named it with a 401 or 403.
	ReplyIDs   []string
	Responses  int
	Attributed int
	Unjudged   int
}

// RunObs are the replies that were the run's: judged as with one Instance, for the run.
type RunObs struct {
	Text    []Reply
	Tool    []Reply
	Images  []ImageObs
	Streams []Stream
	// ReplyIDs are the Hpcburst-Deployment-Id headers of the judged ones; Responses counts them (none is attributed: a reply the front emitted is not, nor is one that
	// names another deployment's Instance); Unjudged counts the requests with no HTTP response, or answered 401 or 403; Untold the Instances' replies the run could not
	// tell, the Instances not being readable again.
	ReplyIDs  []string
	Responses int
	Unjudged  int
	Untold    int
}

// LaterInstance is an Instance of the deployment's own that was not ready at the start and answered a request: <namespace>/<name>, its UID, and the replies that named it.
type LaterInstance struct {
	Name, UID string
	Replies   int
}

// addLater counts a reply of a later Instance.
func (so *SpreadObs) addLater(name, uid string) {
	for i := range so.Later {
		if so.Later[i].UID == uid {
			so.Later[i].Replies++
			return
		}
	}
	so.Later = append(so.Later, LaterInstance{Name: name, UID: uid, Replies: 1})
}

// notReached is the unknown of a check that no reply naming the Instance reached: in its attempts, or before the run's deadline cut the check (check is its name).
func (so *SpreadObs) notReached(what string, check string) Finding {
	if so.Cut[check] {
		return Finding{Text: fmt.Sprintf("%s: not run: %s", what, so.cutWords()), Unknown: true}
	}
	return Finding{Text: fmt.Sprintf("%s: not reached in %d attempts", what, so.MostAttempts), Unknown: true}
}

// noReplyNamed is how a run that heard nothing from an Instance says so: in the attempts of each check, or before the run's deadline cut it.
func (so *SpreadObs) noReplyNamed() string {
	if len(so.Cut) > 0 {
		return "no reply named the Instance before " + so.cutWords()
	}
	return fmt.Sprintf("no reply named the Instance in %d attempts of each check", so.MostAttempts)
}

// eachReply judges every reply that named an Instance with the check's own function, and is unknown when none did.
func (so *SpreadObs) eachReply(what, check string, rs []Reply, judge func(Reply) ([]Finding, string)) ([]Finding, string) {
	if len(rs) == 0 {
		return []Finding{so.notReached(what, check)}, ""
	}
	var f []Finding
	var facts []string
	for _, r := range rs {
		g, fact := judge(r)
		f = append(f, g...)
		facts = append(facts, fact)
	}
	facts = dedupe(facts)
	s := strings.Join(facts, " | ")
	if len(rs) > 1 {
		s = fmt.Sprintf("%d replies: %s", len(rs), s)
	}
	return dedupeFindings(f), s
}

// fingerprintOf is the fingerprint check of one text reply.
func fingerprintOf(r Reply) ([]Finding, string) {
	f, _ := fingerprintCheck(r)
	return f, ""
}

// imagesOf judges the image replies that named an Instance: each colour must have reached it, and each reply is judged on its own.
func (so *SpreadObs) imagesOf(imgs []ImageObs) ([]Finding, string) {
	var f []Finding
	var parts []string
	for _, c := range Colours {
		reached := false
		for _, im := range imgs {
			if im.Colour != c.Word {
				continue
			}
			reached = true
			g, part := imageReply(im)
			f = append(f, g...)
			parts = append(parts, part)
		}
		if !reached {
			f = append(f, so.notReached("the image check, the "+c.Word+" image", NameImage))
		}
	}
	return dedupeFindings(f), strings.Join(dedupe(parts), "; ")
}

// lone says the run judged one Instance: every reply that is no later Instance's was judged against it, as always.
func (so *SpreadObs) lone() bool { return len(so.Instances) == 1 }

// instanceChecks are the checks of the judged Instance i, in the order Checks lists them.
func (so *SpreadObs) instanceChecks(o Obs, i int, opt Options) []Check {
	in := so.Instances[i]
	var cs []Check
	add := func(name string, f []Finding, facts string) { cs = append(cs, NewCheck(name, f, facts)) }
	named := in.Responses + in.Unjudged
	// The deployment ID: its own objects, the ID recomputed with its own record, and the replies that named it; with none, what they name is unknown.
	f, facts := AttachIdentityChecks(Obs{Identity: in.Identity, Attach: &AttachObs{ReplyIDs: in.ReplyIDs, Unjudged: in.Unjudged, IDRecomputed: in.IDRecomputed}})
	if named == 0 {
		f = append(f, Finding{Text: so.noReplyNamed() + ", so the deployment ID its replies name is unknown", Unknown: true})
	}
	c := NewCheck(NameIdentity, f, facts)
	c.NotRead = IdentityNotRead
	cs = append(cs, c)
	f, facts = so.eachReply("the text check", NameText, in.Text, textCheck)
	add(NameText, f, facts)
	if o.ToolNotApplicable {
		cs = append(cs, Check{Name: NameTool, Result: ResultNotApplicable, Facts: "the deployment's flags do not turn on auto tool choice (enable-auto-tool-choice true with a tool-call-parser), so no tool request was sent"})
	} else {
		f, facts = so.eachReply("the tool check", NameTool, in.Tool, toolCheck)
		add(NameTool, f, facts)
	}
	switch {
	case opt.Images:
		f, facts = so.imagesOf(in.Images)
		add(NameImage, f, facts)
	case opt.ListNotApplicable:
		cs = append(cs, Check{Name: NameImage, Result: ResultNotApplicable, Facts: "the image check is made only with --images"})
	}
	f, _ = so.eachReply("the fingerprint check", NameText, in.Text, fingerprintOf)
	add(NameFingerprint, f, "")
	if so.Cut[NameKV] {
		add(NameKV, []Finding{{Text: "the KV check: not run: " + so.cutWords(), Unknown: true}}, "")
	} else {
		add(NameKV, kvCheck(Obs{AskedMaxModelLen: o.AskedMaxModelLen, NoMaxModelLenFlag: o.NoMaxModelLenFlag, KVCacheTokens: in.KVCacheTokens, Record: in.Record,
			Attach: &AttachObs{UnreadKV: in.UnreadKV, UnreadRecord: in.UnreadRecord}}), "")
	}
	switch {
	case so.StreamTo == i:
		add(NameStream, throughputCheck(*in.Stream), "")
	case in.Stream != nil:
		// Its own 401 or 403 (it refused the Instance key): unknown for it, never a failure, and the stream went on to the others.
		add(NameStream, []Finding{{Text: "the throughput stream: the Instance answered 401 or 403", Unknown: true}}, "")
	case so.lone():
		// The one Instance: every stream attempt went to a later Instance, or one the run could not tell, or the deadline cut the stream.
		add(NameStream, []Finding{so.notReached("the throughput stream", NameStream)}, "")
	case so.StreamTo >= 0:
		cs = append(cs, Check{Name: NameStream, Result: ResultNotApplicable, Facts: "the stream is judged once, and it reached " + so.Instances[so.StreamTo].Name})
	default:
		cs = append(cs, Check{Name: NameStream, Result: ResultNotApplicable, Facts: "the stream is judged once, for the run: it reached no judged Instance"})
	}
	if named == 0 {
		add(NameAttribution, []Finding{{Text: so.noReplyNamed() + ", so its attribution is unknown", Unknown: true}}, "no reply named it")
	} else {
		facts := fmt.Sprintf("%d of %d responses that named it carried it", in.Attributed, in.Responses)
		if so.lone() {
			facts = fmt.Sprintf("%d of %d responses carried it", in.Attributed, in.Responses) // every reply but a later Instance's, as always
		}
		add(NameAttribution, attributionChecks(in.Responses, in.Attributed, in.Unjudged), facts)
	}
	return cs
}

// runChecks are the checks of the run's own replies, by name, judged as with one Instance: a check with no reply of the run's is not among them. The stream that reached no
// judged Instance is unknown for the run.
func (so *SpreadObs) runChecks(opt Options) map[string]Check {
	r := so.Run
	out := map[string]Check{}
	each := func(name string, rs []Reply, judge func(Reply) ([]Finding, string)) {
		if len(rs) == 0 {
			return
		}
		var f []Finding
		for _, x := range rs {
			g, _ := judge(x)
			f = append(f, g...)
		}
		out[name] = NewCheck(name, dedupeFindings(f), fmt.Sprintf("%d replies of the run's", len(rs)))
	}
	if len(r.ReplyIDs) > 0 || r.Unjudged > 0 {
		f := failing(dedupe(replyIDProblems(r.ReplyIDs, so.Display))...)
		if r.Unjudged > 0 {
			f = append(f, Finding{Text: "a request got no HTTP response, or was answered 401 or 403, so the deployment ID its reply names is unknown", Unknown: true})
		}
		out[NameIdentity] = NewCheck(NameIdentity, f, "")
	}
	each(NameText, r.Text, textCheck)
	each(NameTool, r.Tool, toolCheck)
	if opt.Images && len(r.Images) > 0 {
		var f []Finding
		for _, im := range r.Images {
			g, _ := imageReply(im)
			f = append(f, g...)
		}
		out[NameImage] = NewCheck(NameImage, dedupeFindings(f), fmt.Sprintf("%d replies of the run's", len(r.Images)))
	}
	each(NameFingerprint, r.Text, fingerprintOf)
	var sf []Finding
	for _, s := range r.Streams {
		sf = append(sf, throughputCheck(s)...)
	}
	answered := false
	for _, in := range so.Instances {
		answered = answered || in.Stream != nil
	}
	switch {
	case so.StreamTo >= 0 || so.lone() || answered:
		// Judged on an Instance, or unknown for the one that answered it 401 or 403.
	case so.Cut[NameStream]:
		sf = append(sf, Finding{Text: "the throughput stream: not run: " + so.cutWords(), Unknown: true})
	default:
		sf = append(sf, Finding{Text: fmt.Sprintf("the throughput stream reached no judged Instance in %d attempts", so.MostAttempts), Unknown: true})
	}
	if len(sf) > 0 {
		out[NameStream] = NewCheck(NameStream, dedupeFindings(sf), "")
	}
	if r.Responses > 0 || r.Unjudged > 0 || r.Untold > 0 {
		var f []Finding
		if r.Responses > 0 || r.Unjudged > 0 {
			f = attributionChecks(r.Responses, 0, r.Unjudged)
		}
		if r.Untold > 0 {
			f = append(f, Finding{Text: "an Instance's reply named an Instance that is not judged, and the Instances could not be read again to tell whose it is, so its attribution is unknown", Unknown: true})
		}
		out[NameAttribution] = NewCheck(NameAttribution, f, fmt.Sprintf("0 of %d responses of the run's carried it", r.Responses))
	}
	return out
}

// JudgeSpread judges a spread run: each judged Instance's checks (each, in the order of so.Instances), and each check's worst over the Instances and the run (worst, in
// the order Checks lists them), whose failures and reasons name the Instance or the run they are of. A check is fail when it failed for the run or for any judged
// Instance, else unknown when it is unknown for one, else ok; notApplicable when it applies to none. o holds what Start read of the deployment: the flags.
func JudgeSpread(o Obs, so *SpreadObs, opt Options) (each [][]Check, worst []Check) {
	for i := range so.Instances {
		each = append(each, so.instanceChecks(o, i, opt))
	}
	run := so.runChecks(opt)
	if len(each) == 0 {
		return nil, nil
	}
	for k, first := range each[0] {
		var fs []Finding
		var parts []string
		applies := false
		for i := range each {
			c := each[i][k]
			applies = applies || c.Result != ResultNotApplicable
			for _, f := range c.Findings {
				fs = append(fs, Finding{Text: so.Instances[i].Name + ": " + f.Text, Unknown: f.Unknown})
			}
			parts = append(parts, so.Instances[i].Name+" "+string(c.Result))
		}
		if rc, ok := run[first.Name]; ok {
			applies = true
			for _, f := range rc.Findings {
				fs = append(fs, Finding{Text: "the run: " + f.Text, Unknown: f.Unknown})
			}
			parts = append(parts, "the run "+string(rc.Result))
		}
		if !applies {
			worst = append(worst, Check{Name: first.Name, Result: ResultNotApplicable, Facts: first.Facts})
			continue
		}
		attempts := first.Name
		if attempts == NameFingerprint {
			attempts = NameText
		}
		facts := "over the Instances and the run: " + strings.Join(parts, ", ")
		if n, ok := so.Attempts[attempts]; ok {
			facts += fmt.Sprintf("; %d attempt(s)", n)
		}
		c := NewCheck(first.Name, fs, facts)
		c.NotRead = first.NotRead
		worst = append(worst, c)
	}
	return each, worst
}

// JudgeLone judges the command's run of a deployment with one ready Instance (lone): its checks, as they always were, with what is the run's alone, a reply that named an
// Instance the run could not tell, said after them as the run's.
func JudgeLone(o Obs, so *SpreadObs, opt Options) []Check {
	cs := so.instanceChecks(o, 0, opt)
	run := so.runChecks(opt)
	for k, c := range cs {
		rc, ok := run[c.Name]
		if !ok {
			continue
		}
		fs := append([]Finding(nil), c.Findings...)
		for _, f := range rc.Findings {
			fs = append(fs, Finding{Text: "the run: " + f.Text, Unknown: f.Unknown})
		}
		m := NewCheck(c.Name, fs, c.Facts)
		m.NotRead = c.NotRead
		cs[k] = m
	}
	return cs
}

// readingsObs is an Instance's observation as the report's readings read it: its first text reply's fingerprint, its verification record, its KV cache, its stream and
// its throughput, with the deployment's flags from o.
func (in InstanceObs) readingsObs(o Obs) Obs {
	r := Obs{AskedMaxModelLen: o.AskedMaxModelLen, NoMaxModelLenFlag: o.NoMaxModelLenFlag, Record: in.Record, KVCacheTokens: in.KVCacheTokens, InstanceThroughput: in.InstanceThroughput}
	if len(in.Text) > 0 {
		r.Text = in.Text[0]
	}
	if in.Stream != nil {
		r.Stream = *in.Stream
	}
	return r
}
