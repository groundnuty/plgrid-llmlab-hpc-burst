package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The transport serves the list mode's Instances (HBEP-259, phase 1; HBEP-6 counts frpc per Instance): the tunnel
// the agent's loop talks to takes the listed Instances, with or without the bulk path, and each listed Instance gets
// a token frpc of its own and, with the bulk path, a bulk frpc of its own, each serving the Instance's own socket.
// The rig's clean-up checks that none outlives the transport. Fails a transport whose tunnel cannot take them, a
// bulk path left out of them, and one frpc for several Instances.
func TestTheTransportServesEachListedInstance(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bulk     bool
		bulkCert string
	}{{"token only", false, "none"}, {"with the bulk path", true, ""}} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTRig(t, rigOptions{mode: agentapi.DialHomeDirect, bulk: tc.bulk, bulkCert: tc.bulkCert})
			it, ok := r.tr.tunnel().(agent.InstanceTunnel)
			if !ok {
				t.Fatalf("the agent's tunnel %T does not serve listed Instances", r.tr.tunnel())
			}
			want := map[string]string{} // UID -> its serving socket
			var list []agent.TunnelInstance
			for _, u := range []string{"a1a1a1a1-0000-4000-8000-00000000000a", "b2b2b2b2-0000-4000-8000-00000000000b"} {
				dir := filepath.Join(r.root, u)
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				want[u] = filepath.Join(dir, "serve.sock")
				list = append(list, agent.TunnelInstance{UID: u, Socket: want[u], Dir: dir})
			}
			it.ServeInstances(list)
			per := 1
			if tc.bulk {
				per = 2
			}
			waitUntil(t, 20*time.Second, "a frpc per listed Instance and path", func() bool {
				return r.tokenSt.count() >= 2 && r.bulkSt.count() >= 2*(per-1)
			})
			r.waitStubs(2 * per)
			_, configs, _ := frpcStarts(t, r.j)
			if len(configs) != 2*per {
				t.Fatalf("%d frpc started, want %d", len(configs), 2*per)
			}
			name := regexp.MustCompile(`(?m)^name = "([^"]*)"$`)
			unixPath := regexp.MustCompile(`(?m)^unixPath = "([^"]*)"$`)
			seen := map[string]int{}
			for _, cfg := range configs {
				n, p := name.FindStringSubmatch(cfg), unixPath.FindStringSubmatch(cfg)
				if n == nil || p == nil || want[n[1]] == "" || p[1] != want[n[1]] {
					t.Fatalf("a frpc configuration that serves no listed Instance from its own socket:\n%s", cfg)
				}
				kind := "token"
				if strings.Contains(cfg, "transport.tcpMux = false") {
					kind = "bulk"
				}
				seen[n[1]+" "+kind]++
			}
			for u := range want {
				if seen[u+" token"] != 1 || (tc.bulk && seen[u+" bulk"] != 1) {
					t.Errorf("%s's frpc: %v, want one token frpc and, with the bulk path, one bulk frpc", u, seen)
				}
			}
			r.stop()
		})
	}
}

// The agent declares the instances capability when it registers (HBEP-259, phase 1, The agent: Shareable, and mixed
// versions), so a controller may list several Instances for it. B1's build ran several but did not declare it, since
// two engines on one device could not yet share it safely; this build does (PR B2): it caps each engine that has a
// share at it, builds the images one at a time before any engine starts, and starts the engines of one device one
// at a time, each after the one before answers its health check. The registration the endpoint received carries
// the node and the CPU architecture (the control: it is the agent's own registration), and the capability. Fails an
// agent that leaves the capability out, which no controller would ever list several Instances for.
func TestTheAgentDeclaresTheInstancesCapability(t *testing.T) {
	root := shortRoot(t)
	ep := startEndpoint(t, root)
	j := newJob(t, root, agentapi.AgentConfig{
		ProtocolVersion: agentapi.ProtocolVersion, Tag: eTag, Mode: agentapi.DialHomeDirect,
		Endpoint: ep.addr, CertSPKISHA256: ep.pin, FrpcDigest: strings.Repeat("d", 64),
	})
	exercise(t, ep, j)
	regs := ep.backend.Registrations(eUID)
	if len(regs) != 1 || regs[0].Request.Node == "" || regs[0].Request.CPUArch == "" {
		t.Fatalf("the registrations %+v: want one with the node and the CPU architecture", regs)
	}
	if !regs[0].Request.Instances {
		t.Error("the agent did not declare the instances capability at registration; the build that caps and serialises its engines (B2) declares it")
	}
}
