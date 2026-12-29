package v1alpha1

import "testing"

// A stack id is 12 lowercase hex characters, and a marker is exactly hpcburst: and one; any other comment, a site's
// own included, is no marker (stable; HBEP-4, The Slurm dialect).
func TestStackIDAndItsMarker(t *testing.T) {
	for id, want := range map[string]bool{
		"0123456789ab": true, "abcdef012345": true,
		"0123456789AB": false, "0123456789a": false, "0123456789abc": false, "0123456789ag": false, "": false,
	} {
		if got := ValidStackID(id); got != want {
			t.Errorf("ValidStackID(%q) = %v, want %v", id, got, want)
		}
	}
	if m := StackMarker("0123456789ab"); m != "hpcburst:0123456789ab" {
		t.Errorf("StackMarker = %q", m)
	}
	for comment, want := range map[string]string{
		"hpcburst:0123456789ab":  "0123456789ab",
		"hpcburst:0123456789AB":  "",
		"hpcburst:0123456789ab ": "",
		"hpcburst:":              "",
		"0123456789ab":           "",
		"project x":              "",
		"":                       "",
	} {
		id, marked := StackIDOfComment(comment)
		if id != want || marked != (want != "") {
			t.Errorf("StackIDOfComment(%q) = %q, %v; want %q", comment, id, marked, want)
		}
	}
}
