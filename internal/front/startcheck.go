package front

import (
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// startAddrs are the addresses the start-time checks resolve, which Run goes on with.
type startAddrs struct {
	// frpsBind and frpsMux are frps's addresses; frpsErr is why they are unknown, which stops a
	// start only in a dial-home mode (with none, no job dials home and nothing is passed to frps).
	frpsBind, frpsMux string
	frpsErr           error
	// bulkBind and bulkMux are the second frps's, with the bulk path on.
	bulkBind, bulkMux string
}

// checkStart is the front's start-time checks of its configuration, short of binding its ports:
// frps's addresses in a dial-home mode, the bulk path's settings, and the dial-home address for its
// mode, unless the caller hands Run a dial-home listener of its own (dialHomeGiven, tests only).
// Run starts with it, and hpcburst restart front runs it through CheckStart before it stops the
// running front (HBEP-10, Client keys and the front's restart), so the two never drift.
func checkStart(cfg Config, host agentapi.Host, mode string, bulkPath, dialHomeGiven bool) (startAddrs, error) {
	var a startAddrs
	// With no dial-home mode recorded no job dials home, so frps's addresses may be unknown; then
	// no Instance can be reached and nothing is passed to frps, as dialHomeTLS allows a plain
	// listener then.
	a.frpsBind, a.frpsMux, a.frpsErr = cfg.FrpsAddrs(host)
	if a.frpsErr != nil && ValidMode(mode) {
		return a, a.frpsErr
	}
	if bulkPath {
		if err := checkBulkMode(mode); err != nil {
			return a, err
		}
		var err error
		if a.bulkBind, a.bulkMux, err = cfg.FrpsBulkAddrs(host); err != nil {
			return a, err
		}
	}
	if !dialHomeGiven {
		if _, err := cfg.DialHomeAddr(mode, host); err != nil {
			return a, err
		}
	}
	return a, nil
}

// CheckStart runs the front's own start-time checks of a configuration that LoadConfig accepted,
// for the host, the dial-home mode and the bulk path choice it would start with, without binding
// anything. It does not read the client keys file: the caller reads that with LoadClientKeys.
func CheckStart(cfg Config, host agentapi.Host, mode string, bulkPath bool) error {
	_, err := checkStart(cfg, host, mode, bulkPath, false)
	return err
}
