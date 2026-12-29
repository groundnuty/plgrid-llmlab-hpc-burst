package launcher

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

// The current builds are hashed from the agent-builds directory, a symbolic link followed as the controllers follow
// it; other files are not builds. It fails a reader that skips a linked build (then pruned as not current).
func TestCurrentBuildsFollowLinks(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(t.TempDir(), "hb-agent-real")
	if err := os.WriteFile(real, []byte("agent"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "hb-agent-x86_64")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "frpc-x86_64"), []byte("frpc"), 0o755); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "README"), []byte("x"), 0o644)
	got, err := currentBuildsIn(dir)
	if err != nil {
		t.Fatal(err)
	}
	sum := func(b string) string { s := sha256.Sum256([]byte(b)); return hex.EncodeToString(s[:]) }
	if len(got) != 2 || !got["agent/"+sum("agent")] || !got["frpc/"+sum("frpc")] {
		t.Errorf("builds %v, want the linked agent and the frpc", got)
	}
	if _, err := currentBuildsIn(filepath.Join(dir, "missing")); err == nil {
		t.Error("a missing directory gave builds")
	}
}
