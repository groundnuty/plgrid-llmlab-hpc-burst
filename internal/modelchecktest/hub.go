package modelchecktest

// The fake Hub: an httptest stand-in for the two endpoints pkg/hubfiles reads, the tree listing of a revision and the download of one file, with a record of every
// request it took. It serves the files of one checkpoint, none of them in LFS: the entries carry the git blob id the client checks each download against.

import (
	"crypto/sha1" //nolint:gosec // the Hub's blob ids are SHA-1s
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
)

// Hub is the fake Hub. URL is its origin, which a hubfiles client takes as its BaseURL (http is allowed for a loopback host).
type Hub struct {
	URL string

	repo, rev string
	files     map[string][]byte
	mu        sync.Mutex
	tree      []string
	resolves  []string
	// Fail makes a download of the path answer with the status (a 500 is a transient failure, a 401 a refusal): the listing still names it.
	Fail map[string]int
}

// NewHub serves files (path to content) as the checkpoint repo at revision rev. It is closed when the test ends.
func NewHub(t *testing.T, repo, rev string, files map[string]string) *Hub {
	t.Helper()
	h := &Hub{repo: repo, rev: rev, files: map[string][]byte{}, Fail: map[string]int{}}
	for p, c := range files {
		h.files[p] = []byte(c)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	h.URL = srv.URL
	return h
}

// Requests are the requests the Hub took: the tree listings (their request URIs) and the downloads (the paths).
func (h *Hub) Requests() (tree, resolves []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.tree...), append([]string(nil), h.resolves...)
}

// blobID is the git blob id of content: the SHA-1 of "blob <size>\0" and the content.
func blobID(b []byte) string {
	s := sha1.Sum(append([]byte(fmt.Sprintf("blob %d\x00", len(b))), b...)) //nolint:gosec // the Hub's blob ids are SHA-1s
	return hex.EncodeToString(s[:])
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/api/models/"+h.repo+"/tree/"+h.rev:
		h.mu.Lock()
		h.tree = append(h.tree, r.RequestURI)
		h.mu.Unlock()
		var paths []string
		for p := range h.files {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		var out []map[string]any
		for _, p := range paths {
			out = append(out, map[string]any{"type": "file", "oid": blobID(h.files[p]), "size": len(h.files[p]), "path": p})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	case strings.HasPrefix(r.URL.Path, "/"+h.repo+"/resolve/"+h.rev+"/"):
		p := strings.TrimPrefix(r.URL.Path, "/"+h.repo+"/resolve/"+h.rev+"/")
		h.mu.Lock()
		h.resolves = append(h.resolves, p)
		h.mu.Unlock()
		if st := h.Fail[p]; st != 0 {
			http.Error(w, "the fake Hub fails this file", st)
			return
		}
		b, ok := h.files[p]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(b)
	default:
		http.NotFound(w, r)
	}
}
