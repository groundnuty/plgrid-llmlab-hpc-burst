package launcher

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"
)

// The stack id is written only after up's LAST refusal, the check that the block's ports are free, which comes after
// the k3s binary is resolved: an up refused there writes none (stackid.go). It needs the pinned binary only to resolve
// it (no k3s runs), so it skips without HPCBURST_BIN_DIR. The block is the preflight tests' own, 29840-29859.
func TestAnUpRefusedAtItsLastCheckWritesNoStackID(t *testing.T) {
	bins := k3sBinDir(t)
	held, err := net.Listen("tcp", "127.0.0.1:29840")
	if err != nil {
		t.Fatalf("hold the block's first port: %v", err)
	}
	defer held.Close()
	dir := shortDir(t)
	_, err = Up(context.Background(), UpOptions{StateDir: dir, BinDir: bins, PortBase: 29840})
	if err == nil || !strings.Contains(err.Error(), "refusing to start") {
		t.Fatalf("up with a port of its block held: %v; want the port refusal", err)
	}
	l, _ := newLayout(dir)
	if _, err := os.Stat(l.stackIDFile()); !os.IsNotExist(err) {
		t.Errorf("a refused up wrote %s: %v", l.stackIDFile(), err)
	}
}
