package agentcli

// hpcburst check across a handover (HBEP-10, Operator checks, "Which Instances it checks", amended 2026-12-29), through the command, against the fake API and a fake
// front that serves several Instances. The front picks the Instance of each request from the request alone (modelchecktest's Front.pick: a session id it has not seen
// takes the next Instance in turn), so the spread is the run's own doing; and every count of requests here is the FRONT's record of what it took, never the command's.

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"sort"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelchecktest"
)

// The requests of a run with one ready Instance, as the command sent them before a run could judge more than one (main at ac72d553), typed here: the bodies' SHA-256,
// in order, and the headers each request carried. With one Instance the command sends exactly these: no session header, no attempt beyond the one of each check,
// whatever the front answers (HBEP-10: "with one, as before"; HBEP-5, Conversation key: the session header is sent while a deployment has more than one ready Instance).
var (
	oneInstanceText   = "d08ec8c7a50a5aa466286624cdf1d5c45eac5c8a5a3ce18291e681adbec9c271"
	oneInstanceTool   = "e38647bd2bfdcd70460290b456b95f7acb779bc6507b9f02b05c84fa6609490c"
	oneInstanceRed    = "5d7e891cd692f5ff2dd89397ac2193987202ba6b97fa2d156b463ef6f5814fd6"
	oneInstanceBlue   = "59d1fd9d5d516e864e75b346f40e72e3f2d7645d883761037c01b77b41f833e7"
	oneInstanceStream = "555fea8d81aa79e61a20d2948212602a9b9161d3ffbcf0d3a5c943e441fb8b57"
	oneInstanceHeader = []string{"Accept-Encoding", "Authorization", "Content-Length", "Content-Type", "User-Agent"}
)

// bodySums are the SHA-256 of each request's body, in order, and fails the test on a request whose headers are not oneInstanceHeader.
func bodySums(t *testing.T, reqs []modelchecktest.Seen) []string {
	t.Helper()
	var out []string
	for _, r := range reqs {
		var names []string
		for k := range r.Header {
			names = append(names, k)
		}
		sort.Strings(names)
		if !slices.Equal(names, oneInstanceHeader) || r.Method != "POST" || r.Path != "/v1/chat/completions" {
			t.Errorf("a request %s %s carried the headers %q, want %q", r.Method, r.Path, names, oneInstanceHeader)
		}
		sum := sha256.Sum256([]byte(r.Body))
		out = append(out, hex.EncodeToString(sum[:]))
	}
	return out
}

// With one ready Instance the command sends the requests it always sent, the same bodies with the same headers and no session header, and makes no second attempt
// of a check whatever the front answers: a refused key, no answer, a reply the front emitted, a reply naming another Instance. The verdicts are the existing tests'.
func TestCheckWithOneInstanceSendsTheRequestsItAlwaysSent(t *testing.T) {
	plain := []string{oneInstanceText, oneInstanceTool, oneInstanceStream}
	for _, c := range []struct {
		fault  string
		images bool
		want   []string
	}{
		{"", false, plain},
		{"", true, []string{oneInstanceText, oneInstanceTool, oneInstanceRed, oneInstanceBlue, oneInstanceStream}},
		{"all-401", false, plain},
		{"all-no-response", false, plain},
		{"reply-from-front", false, plain},
		{"reply-other-instance", false, plain},
		{"text-503", false, plain},
	} {
		t.Run(c.fault, func(t *testing.T) {
			w := newCheckWorld(t, modelchecktest.Opts{Fault: c.fault})
			var args []string
			if c.images {
				args = append(args, "--images")
			}
			w.run(args...)
			if got := bodySums(t, w.rig.Front.Requests()); !slices.Equal(got, c.want) {
				t.Errorf("the front took the bodies %q, want %q", got, c.want)
			}
		})
	}
}
