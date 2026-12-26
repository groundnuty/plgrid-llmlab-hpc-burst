package modelcheck

import "net/http"

// AttributedToAttached is the attach-mode rule of attribution (issue #735, the review of PR 829): a reply counts only when it names THE deployment the run attached
// to, on its Provider, and the one Instance it read. internal/alpha's Attributed is the other rows' rule and is left as it is: it takes a reply a Provider or the
// front emitted, and any deployment's, so a request that was routed to another deployment (a managed overflow, another deployment of the model's name) would
// still count. Here every one of these must hold: an emitter that is the Instance (not the front, which also names a target in an error it raises about it, and
// not a Provider), the Provider the Instance runs on, the deployment ID in its display form, the Instance's namespace/name and its UID.
func AttributedToAttached(h http.Header, provider, displayID, instance, instanceUID string) bool {
	return h.Get("Hpcburst-Request-Id") != "" && h.Get("Hpcburst-Emitter") == "instance" &&
		provider != "" && h.Get("Hpcburst-Provider") == provider &&
		DisplayIDRE.MatchString(displayID) && h.Get("Hpcburst-Deployment-Id") == displayID &&
		instance != "" && h.Get("Hpcburst-Instance") == instance &&
		instanceUID != "" && h.Get("Hpcburst-Instance-Uid") == instanceUID
}
