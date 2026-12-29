package slurm

import (
	"strings"
	"testing"
)

// The estimate carries the stack's marker too, from the same words (stable; HBEP-4, The Slurm dialect: every sbatch,
// the estimate job's included); with no stack id it carries none.
func TestEstimateLineCarriesTheStackMarker(t *testing.T) {
	s := exampleSubmission()
	s.stackID = "0123456789ab"
	line, err := estimateLine(s)
	if err != nil || !strings.Contains(line, " --comment=hpcburst:0123456789ab ") {
		t.Errorf("estimateLine with a stack id = %q, %v; want the marker", line, err)
	}
	s.stackID = ""
	if line, err := estimateLine(s); err != nil || strings.Contains(line, "--comment") {
		t.Errorf("estimateLine with no stack id = %q, %v; want no --comment", line, err)
	}
}

// The queue listing's comment is read leniently: a string is itself, and null, a number or an object is "", never a
// failed listing (a field the plugin reads only to tell the framework's jobs apart). A listing with no comment field
// at all, as the real captures (kept to the keys read before), reads "" too.
func TestQueueCommentIsReadLenientlyAndNeverFailsAListing(t *testing.T) {
	for _, v := range dialects {
		for _, c := range []struct {
			name string
			val  any
			want string
		}{
			{"a marker", "hpcburst:0123456789ab", "hpcburst:0123456789ab"},
			{"empty", "", ""},
			{"null", nil, ""},
			{"a number", 7, ""},
			{"an object", map[string]any{"x": 1}, ""},
		} {
			doc := onlyJob(t, readTestdata(t, v, "squeue-running.json"), 4242, func(j map[string]any) { j["comment"] = c.val })
			recs, _, err := parseQueue(doc, v)
			if err != nil {
				t.Fatalf("%s, %s: parseQueue failed: %v", v, c.name, err)
			}
			if got := string(recs[0].Comment); got != c.want {
				t.Errorf("%s, %s: comment %q, want %q", v, c.name, got, c.want)
			}
		}
		doc := onlyJob(t, readTestdata(t, v, "squeue-running.json"), 4242, func(j map[string]any) { delete(j, "comment") })
		recs, _, err := parseQueue(doc, v)
		if err != nil || string(recs[0].Comment) != "" {
			t.Errorf("%s, no comment field: %v, %q; want a read listing and \"\"", v, err, recs[0].Comment)
		}
	}
}

// A Batch with no stack id refuses nothing; one with a malformed id refuses the submission before any call.
func TestCheckedStackID(t *testing.T) {
	for id, ok := range map[string]bool{"": true, "0123456789ab": true, "0123456789AB": false, "hpcburst": false} {
		b := &Batch{stackID: id}
		got, err := b.checkedStackID()
		if (err == nil) != ok || (ok && got != id) {
			t.Errorf("checkedStackID(%q) = %q, %v; want ok=%v", id, got, err, ok)
		}
	}
}
