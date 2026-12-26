package modelcheck

// Why a deployment has no ready Instance (HBEP-10, Operator checks, "None"): from the ModelDeployment and the Instances the command
// has already read, and nothing else. The verdict stays UNKNOWN and no request is sent; this only says why.

import (
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// instanceConditionInTheWay says whether an Instance condition stands in the way of its being ready, by that condition's own polarity
// (api/v1alpha1/conditions.go, the Instance condition types): Verified, Qualified, WarmedUp, Healthy and TunnelConnected when they are
// not True (False or Unknown), and AgentUnreachable when it is True. A type the API does not list for an Instance is not judged.
func instanceConditionInTheWay(c metav1.Condition) bool {
	switch c.Type {
	case v1alpha1.ConditionVerified, v1alpha1.ConditionQualified, v1alpha1.ConditionWarmedUp, v1alpha1.ConditionHealthy,
		v1alpha1.ConditionTunnelConnected:
		return c.Status != metav1.ConditionTrue
	case v1alpha1.ConditionAgentUnreachable:
		return c.Status == metav1.ConditionTrue
	}
	return false
}

// whyNoReadyInstance is the UNKNOWN reason of a deployment with no ready Instance: that it has none (0 of its own when it has no Instance at all), its
// Degraded condition's reason and message when it is True, and each of its own Instances with its phase and every condition in its
// way, with the reason and message as the controller wrote them. The Instances come sorted by name, and their conditions in the
// order the controller keeps them.
func whyNoReadyInstance(md *v1alpha1.ModelDeployment, own []v1alpha1.Instance) []string {
	// The first line is the one the rows and the command have always given; with no Instance at all it says "0 of its own".
	why := []string{fmt.Sprintf("the deployment has no ready Instance (%d of its own, none ready), so no request was sent", len(own))}
	for _, c := range md.Status.Conditions {
		if c.Type == v1alpha1.ConditionDegraded && c.Status == metav1.ConditionTrue {
			why = append(why, fmt.Sprintf("the deployment is degraded: %s: %s", c.Reason, c.Message))
		}
	}
	sorted := append([]v1alpha1.Instance(nil), own...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	for i := range sorted {
		in := &sorted[i]
		phase := string(in.Status.Phase)
		if phase == "" {
			phase = "no phase yet"
		}
		var inTheWay []string
		for _, c := range in.Status.Conditions {
			if instanceConditionInTheWay(c) {
				inTheWay = append(inTheWay, fmt.Sprintf("%s=%s %s: %s", c.Type, c.Status, c.Reason, c.Message))
			}
		}
		line := fmt.Sprintf("Instance %s/%s is %s", in.Namespace, in.Name, phase)
		if len(inTheWay) > 0 {
			line += "; in its way: " + strings.Join(inTheWay, "; ")
		}
		why = append(why, line)
	}
	return why
}
