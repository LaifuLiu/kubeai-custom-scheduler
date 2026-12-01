package cpuratio

import (
	"context"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/names"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kube-scheduler/framework"
	fwk "k8s.io/kube-scheduler/framework"

	"k8s.io/klog/v2"
)

const (
	Name = names.CPURatio
)

type CPURatio struct {
	handle fwk.Handle
}

// Compile-time interface assertion.
var _ framework.ScorePlugin = &CPURatio{}

// New creates a new CPURatio plugin.
func New(_ context.Context, _ runtime.Object, fh framework.Handle) (fwk.Plugin, error) {
	return &CPURatio{
		handle: fh,
	}, nil
}

// Name returns the plugin name.
func (pl *CPURatio) Name() string {
	return Name
}

// Score calculates a Node's free CPU ratio.
func (pl *CPURatio) Score(
	ctx context.Context,
	state fwk.CycleState,
	pod *v1.Pod,
	nodeInfo fwk.NodeInfo,
) (int64, *framework.Status) {
	// Get allocatable and requested CPU in millicores.
	allocatableCPU := nodeInfo.GetAllocatable().GetMilliCPU()
	requestedCPU := nodeInfo.GetRequested().GetMilliCPU()

	// Avoid division by zero.
	if allocatableCPU <= 0 {
		return 0, nil
	}

	freeCPU := allocatableCPU - requestedCPU

	// Defensive handling.
	if freeCPU < 0 {
		freeCPU = 0
	}

	// Calculate the free CPU ratio (0-100).
	score := freeCPU * 100 / allocatableCPU
	klog.Infof("Node %s: allocatable CPU = %d, requested CPU = %d, free CPU = %d, score = %d", nodeInfo.Node().Name, allocatableCPU, requestedCPU, freeCPU, score)

	return score, nil
}

// ScoreExtensions returns nil because this plugin doesn't implement NormalizeScore.
func (pl *CPURatio) ScoreExtensions() framework.ScoreExtensions {
	return nil
}
