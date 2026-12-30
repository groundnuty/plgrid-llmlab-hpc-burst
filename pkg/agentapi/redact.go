package agentapi

// RedactedValue replaces a secret in a desired state or report that is logged.
const RedactedValue = "[redacted]"

// Redacted returns a copy of d that is safe to log: DesiredInstance.HubToken,
// the one secret a desired state carries, is RedactedValue when it was not
// empty. The Version is left as it is, so the copy still names the state it
// came from. Redacted changes nothing d points to; the copy shares d's other
// slices, which it does not write.
func (d DesiredState) Redacted() DesiredState {
	if d.Instance != nil {
		inst := *d.Instance
		if inst.HubToken != "" {
			inst.HubToken = RedactedValue
		}
		d.Instance = &inst
	}
	if d.Instances != nil {
		// The several-Instance list (HBEP-259, phase 1): each Instance's Hub token, in a copy of the list, so the
		// caller's list is never written.
		insts := make([]DesiredInstance, len(d.Instances))
		copy(insts, d.Instances)
		for i := range insts {
			if insts[i].HubToken != "" {
				insts[i].HubToken = RedactedValue
			}
		}
		d.Instances = insts
	}
	return d
}

// Redacted returns a copy of r that is safe to log: InstanceReport.Key, the one
// secret a report carries, is RedactedValue when it was not empty. Redacted
// changes nothing r points to; the copy shares r's other slices, which it does
// not write.
func (r Report) Redacted() Report {
	if r.Instance != nil {
		inst := *r.Instance
		if inst.Key != "" {
			inst.Key = RedactedValue
		}
		r.Instance = &inst
	}
	if r.Instances != nil {
		// Each Instance's key, in a copy of the list (HBEP-259, phase 1).
		insts := make([]InstanceReport, len(r.Instances))
		copy(insts, r.Instances)
		for i := range insts {
			if insts[i].Key != "" {
				insts[i].Key = RedactedValue
			}
		}
		r.Instances = insts
	}
	return r
}
