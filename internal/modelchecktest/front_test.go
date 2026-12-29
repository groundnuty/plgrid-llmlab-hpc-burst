package modelchecktest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The front with several backends picks one from the request alone: distinct session ids spread over the backends in turn, one id keeps its backend, a request with
// none is keyed by its body (the same body, the same backend), and a backend serves only its kinds. What the test expects is never told to the front.
func TestTheFrontPicksABackendFromTheRequest(t *testing.T) {
	f := &Front{T: t, Backends: []Backend{{Name: "a", UID: "uid-a", Kinds: []string{"text"}}, {Name: "b", UID: "uid-b", Kinds: []string{"text"}}, {Name: "c", UID: "uid-c", Kinds: []string{"stream"}}}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	text := `{"model":"` + Pinned + `","messages":[{"role":"user","content":"What is 17 times 23?"}],"max_tokens":8192}`
	stream := `{"model":"` + Pinned + `","stream":true,"messages":[{"role":"user","content":"x"}]}`
	send := func(body, session string) string {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if session != "" {
			req.Header.Set("X-Session-Id", session)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.Header.Get("Hpcburst-Instance-Uid")
	}
	got := []string{send(text, "s-1"), send(text, "s-2"), send(text, "s-1"), send(text, "s-3"), send(text, ""), send(text, ""), send(stream, "s-4"), send(stream, "s-1")}
	want := []string{"uid-a", "uid-b", "uid-a", "uid-a", "uid-b", "uid-b", "uid-c", "uid-c"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("the backends were %q, want %q", got, want)
	}
	reqs := f.Requests()
	if len(reqs) != 8 || reqs[0].Header.Get("X-Session-Id") != "s-1" || reqs[4].Header.Get("X-Session-Id") != "" {
		t.Errorf("the front recorded %d requests, the first with session %q", len(reqs), reqs[0].Header.Get("X-Session-Id"))
	}
}

// A backend with a status answers in the front's own name: a 503 names its Instance, as the front's errors about a target do, and a 401 names nothing.
func TestTheFrontAnswersInItsOwnNameForABackendWithAStatus(t *testing.T) {
	f := &Front{T: t, Backends: []Backend{{Name: "a", UID: "uid-a", Status: 503}, {Name: "b", UID: "uid-b", Status: 401}}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	for _, c := range []struct {
		session, uid string
		status       int
	}{{"s-1", "uid-a", 503}, {"s-2", "", 401}} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"`+Pinned+`"}`))
		req.Header.Set("X-Session-Id", c.session)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.status || resp.Header.Get("Hpcburst-Emitter") != "front" || resp.Header.Get("Hpcburst-Instance-Uid") != c.uid {
			t.Errorf("%s: status %d, emitter %q, uid %q", c.session, resp.StatusCode, resp.Header.Get("Hpcburst-Emitter"), resp.Header.Get("Hpcburst-Instance-Uid"))
		}
	}
}
