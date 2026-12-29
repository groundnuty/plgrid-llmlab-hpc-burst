package modelchecktest

// The fake front: it answers a chat completion as the fake engine does, behind the attribution headers of an Instance's reply (HBEP-5), and writes down every request it
// took, whatever it was, so that a request of another kind or to another path is seen. Its faults are the front's own (a reply that names another deployment, a 401, a
// reply that is cut) and, besides them, those of the Engine.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Seen is one request the front took, with its headers as they came.
type Seen struct {
	Method, Path, Auth string
	Body               string
	Header             http.Header
}

// Front is the fake front, an http.Handler.
//
// Fault names what it gets wrong. Of the engine's: every fault of Engine (text-wrong-answer, tool-http-only, stream-short, ...). Of its own: redirect;
// unattributed (the first reply lacks the Instance's UID); reply-other-deployment, reply-other-provider, reply-from-front, reply-provider-emitter,
// reply-other-instance, reply-other-instance-name, reply-no-deployment-id, reply-malformed-deployment-id; and, for a request of one kind (text, tool, image or
// stream, or all of them), <kind>-401, <kind>-403 (the key refused, with the front's own headers), <kind>-no-response (the connection ends with no reply) and
// <kind>-body-cut (the headers come, and the body ends short).
//
// With Backends it serves several Instances, as a front does while a deployment has more than one ready (a handover): each request goes to one of them by its
// conversation key (pick), and its reply names that one. Requests records each request's headers as they came, so a test reads the session header a run sent.
type Front struct {
	T     *testing.T
	Fault string
	// Other is a second server a "redirect" fault points at: it must take nothing.
	Other string
	// Display is the display form of the deployment ID the Instance serves, which every reply names: Standard's when empty.
	Display string
	// Backends, when set, are what the front routes to in place of the one Instance of the fixtures: several Instances (a handover), or the front answering in its
	// own name. A request goes to one of those that serve its kind, chosen from the request alone (pick).
	Backends []Backend
	// Hold are the kinds of request the front holds unanswered, a front that is slow: until the request is cut, or for HoldFor (30 s when zero), after which it answers
	// 503 in its own name.
	Hold    []string
	HoldFor time.Duration

	mu       sync.Mutex
	seen     []Seen
	hdrs     []http.Header
	n        int
	assigned map[string]int
	next     int
}

// Backend is one target of a front with several (Front.Backends): an Instance whose replies name it, or the front itself answering about it.
type Backend struct {
	// Name and UID are the Instance's: Name in Namespace, and the UID every reply names.
	Name string
	UID  string
	// Display is the display form of the deployment ID its replies name: the front's when empty. Provider is the Provider they name: the fixtures' when empty.
	Display  string
	Provider string
	// Fault is the engine's fault for its replies (Engine's names), else the front's own Fault.
	Fault string
	// Status, when set, makes the front answer in its own name (Hpcburst-Emitter: front) with that status and an error body: a 503 names the Instance as its
	// target, as the front's errors about a target do (HBEP-5, Attribution); a 401 or a 403 names nothing. OwnStatus makes the Instance itself answer with that
	// status (Hpcburst-Emitter: instance, its own headers), as an engine that refuses the Instance key would.
	Status    int
	OwnStatus int
	// Kinds are the kinds of request it serves (text, tool, image, stream); empty serves every kind.
	Kinds []string
}

// serves says the backend takes a request of this kind.
func (b Backend) serves(kind string) bool { return len(b.Kinds) == 0 || slices.Contains(b.Kinds, kind) }

// pick is the backend a request goes to, by its conversation key as the front computes one (HBEP-5, Conversation key): the x-session-id header when the request
// carries one, else the body (the same opening, the same key). A key the front has seen keeps its backend; a new key takes the next backend that serves the
// request's kind, in turn. So requests that carry distinct session ids spread over the backends, and requests with none, or with one id, all reach one: the spread
// comes from the keys the run sends, never from what a test expects. -1 when no backend serves the kind.
func (f *Front) pick(r *http.Request, kind string, body []byte) int {
	key := r.Header.Get("X-Session-Id")
	if key == "" {
		key = "body:" + string(body)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if i, ok := f.assigned[key]; ok && f.Backends[i].serves(kind) {
		return i
	}
	var eligible []int
	for i, b := range f.Backends {
		if b.serves(kind) {
			eligible = append(eligible, i)
		}
	}
	if len(eligible) == 0 {
		return -1
	}
	i := eligible[f.next%len(eligible)]
	f.next++
	if f.assigned == nil {
		f.assigned = map[string]int{}
	}
	f.assigned[key] = i
	return i
}

// Requests are the requests the front took, in order.
func (f *Front) Requests() []Seen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

// ResponseHeaders are the headers of the replies the front answered, as it finished them, in order: what a world keeps of each reply.
func (f *Front) ResponseHeaders() []http.Header {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.hdrs)
}

// KindOf is the kind of a request, by its body: the stream, the image request, the tool call or the arithmetic text.
func KindOf(body []byte) string {
	var req struct {
		Stream bool              `json:"stream"`
		Tools  []json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &req)
	switch {
	case req.Stream:
		return "stream"
	case strings.Contains(string(body), "image_url"):
		return "image"
	case len(req.Tools) > 0:
		return "tool"
	}
	return "text"
}

// faultFor is the front's fault, of the fault named, for a request of this kind: "401", "403", "no-response" or "body-cut", or "" for none.
func faultFor(fault, kind string) string {
	for _, k := range []string{kind, "all"} {
		for _, e := range []string{"401", "403", "no-response", "body-cut"} {
			if fault == k+"-"+e {
				return e
			}
		}
	}
	return ""
}

func (f *Front) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.seen = append(f.seen, Seen{Method: r.Method, Path: r.URL.Path, Auth: r.Header.Get("Authorization"), Body: string(b), Header: r.Header.Clone()})
	f.n++
	n := f.n
	f.mu.Unlock()
	if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
		http.NotFound(w, r)
		return
	}
	if f.Fault == "redirect" {
		http.Redirect(w, r, f.Other+"/v1/chat/completions", http.StatusTemporaryRedirect)
		return
	}
	h := w.Header()
	f.mu.Lock()
	f.hdrs = append(f.hdrs, h) // the live map: the handler finishes it before it writes, and a reader looks once the run is over
	f.mu.Unlock()
	h.Set("Hpcburst-Request-Id", fmt.Sprintf("req-%d", n))
	h.Set("Hpcburst-Emitter", "instance")
	h.Set("Hpcburst-Provider", Provider)
	display := f.Display
	if display == "" {
		display = Display
	}
	pinned := Model + "@" + Provider + "/" + display
	kind := KindOf(b)
	target := Backend{Name: InstanceName, UID: string(InstanceUID), Display: display, Fault: f.Fault}
	if len(f.Backends) > 0 {
		i := f.pick(r, kind, b)
		if i < 0 {
			f.T.Errorf("the front has no backend for a request of kind %s", kind)
			http.Error(w, "no backend", http.StatusBadGateway)
			return
		}
		target = f.Backends[i]
		if target.Display == "" {
			target.Display = display
		}
		if target.Fault == "" {
			target.Fault = f.Fault
		}
	}
	if target.Provider != "" {
		h.Set("Hpcburst-Provider", target.Provider)
	}
	h.Set("Hpcburst-Deployment-Id", target.Display)
	h.Set("Hpcburst-Instance", Namespace+"/"+target.Name)
	h.Set("Hpcburst-Instance-Uid", target.UID)
	if slices.Contains(f.Hold, kind) {
		hold := f.HoldFor
		if hold == 0 {
			hold = 30 * time.Second
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(hold):
		}
		target.Status = http.StatusServiceUnavailable
	}
	if target.OwnStatus != 0 {
		h.Set("Content-Type", "application/json")
		w.WriteHeader(target.OwnStatus)
		_, _ = fmt.Fprintf(w, `{"error":{"code":"instance_%d"}}`, target.OwnStatus)
		return
	}
	if target.Status != 0 {
		// The front answers in its own name: about the Instance it names (a 503 when it cannot reach it), or, for a key it refuses, about nothing.
		h.Set("Hpcburst-Emitter", "front")
		if target.Status == http.StatusUnauthorized || target.Status == http.StatusForbidden {
			for _, k := range []string{"Hpcburst-Provider", "Hpcburst-Deployment-Id", "Hpcburst-Instance", "Hpcburst-Instance-Uid"} {
				h.Del(k)
			}
		}
		h.Set("Content-Type", "application/json")
		w.WriteHeader(target.Status)
		_, _ = fmt.Fprintf(w, `{"error":{"code":"front_%d"}}`, target.Status)
		return
	}
	fault := target.Fault
	switch faultFor(fault, kind) {
	case "401", "403":
		// The key is refused: the front answers in its own name, with no deployment's headers.
		h.Del("Hpcburst-Provider")
		h.Del("Hpcburst-Deployment-Id")
		h.Del("Hpcburst-Instance")
		h.Del("Hpcburst-Instance-Uid")
		h.Set("Hpcburst-Emitter", "front")
		h.Set("Content-Type", "application/json")
		code := 401
		if faultFor(fault, kind) == "403" {
			code = 403
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, `{"error":{"code":"unauthorized"}}`)
		return
	case "no-response":
		panic(http.ErrAbortHandler) // the connection ends with no reply
	case "body-cut":
		h.Set("Content-Type", "application/json")
		h.Set("Content-Length", "100000")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"chatcmpl-dry","choices":[{"index":0,"mess`)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		panic(http.ErrAbortHandler)
	}
	switch fault {
	case "unattributed":
		if n == 1 {
			h.Del("Hpcburst-Instance-Uid")
		}
	case "reply-other-deployment":
		h.Set("Hpcburst-Deployment-Id", OtherDisplay)
	case "reply-other-provider":
		h.Set("Hpcburst-Provider", "other-provider")
	case "reply-from-front":
		h.Set("Hpcburst-Emitter", "front")
	case "reply-provider-emitter":
		// What a managed Provider's reply holds: the other rows' rule of attribution takes it as attributed, whatever it names.
		h.Set("Hpcburst-Emitter", "provider")
		h.Del("Hpcburst-Instance")
		h.Del("Hpcburst-Instance-Uid")
	case "reply-other-instance":
		h.Set("Hpcburst-Instance-Uid", "00000000-0000-4000-8000-0000000000e9")
	case "reply-other-instance-name":
		h.Set("Hpcburst-Instance", Namespace+"/another-instance")
	case "reply-no-deployment-id":
		h.Del("Hpcburst-Deployment-Id")
	case "reply-malformed-deployment-id":
		h.Set("Hpcburst-Deployment-Id", "xyz")
	}
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(b, &req); err != nil {
		f.T.Errorf("the run sent a body that is not JSON: %v", err)
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	switch req.Model {
	case pinned:
	case Model:
		// The plain model name: the front routes it by its own policy, here to a managed overflow that answers as well as the engine does, under a deployment
		// ID that is not the attached one's, and with no Instance. A run that sends the plain name gets healthy bodies and the wrong deployment's headers.
		h.Set("Hpcburst-Emitter", "provider")
		h.Set("Hpcburst-Provider", "managed-overflow")
		h.Set("Hpcburst-Deployment-Id", OtherDisplay)
		h.Del("Hpcburst-Instance")
		h.Del("Hpcburst-Instance-Uid")
	default:
		h.Set("Hpcburst-Emitter", "front")
		h.Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":{"code":"unknown_model"}}`)
		return
	}
	eng := Engine{Fault: func(name string) bool { return name == fault }}
	if req.Stream {
		tokens, err := eng.StreamTokens(string(b))
		if err != nil {
			f.T.Errorf("%v", err)
		}
		f.stream(w, tokens, fault)
		return
	}
	rep, err := eng.Chat(string(b))
	if err != nil {
		f.T.Errorf("%v", err)
	}
	if rep.NoAnswer {
		panic(http.ErrAbortHandler) // the connection ends with no reply
	}
	h.Set("Content-Type", "application/json")
	w.WriteHeader(rep.Status)
	_, _ = io.WriteString(w, rep.Body)
}

// stream writes the throughput stream as an engine behind the front would: a few token chunks, a finish, the usage chunk and [DONE].
func (f *Front) stream(w http.ResponseWriter, tokens int, fault string) {
	if fault == "stream-short" {
		tokens = 1000
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	send := func(s string) {
		_, _ = io.WriteString(w, "data: "+s+"\n\n")
		if fl != nil {
			fl.Flush()
		}
	}
	send(`{"choices":[{"index":0,"delta":{"role":"assistant"}}]}`)
	for i := 0; i < 3; i++ {
		send(`{"choices":[{"index":0,"delta":{"content":"tok"}}]}`)
	}
	if fault == "stream-cut" {
		send(`{"error":{"code":"stream_cut"}}`)
		return // no usage chunk and no [DONE]: the stream is cut
	}
	if fault != "stream-incomplete" {
		send(`{"choices":[{"index":0,"delta":{},"finish_reason":"length"}]}`)
	}
	send(fmt.Sprintf(`{"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":%d,"total_tokens":%d}}`, tokens, tokens+20))
	send("[DONE]")
}
