package postfilter

import (
	"context"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/names"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

const (
	Name = names.CustomPostFilter
)

type CustomPostFilter struct {
	handle fwk.Handle
}

// Compile-time interface check.
var _ fwk.PostFilterPlugin = &CustomPostFilter{}

func New(
	_ context.Context,
	_ runtime.Object,
	handle fwk.Handle,
) (fwk.Plugin, error) {
	return &CustomPostFilter{
		handle: handle,
	}, nil
}

func (p *CustomPostFilter) Name() string {
	return Name
}

func (p *CustomPostFilter) PostFilter(
	ctx context.Context,
	state fwk.CycleState,
	pod *v1.Pod,
	filteredNodeStatusMap fwk.NodeToStatusReader,
) (*fwk.PostFilterResult, *fwk.Status) {

	klog.Infof(
		"CustomPostFilter: Pod %s/%s is unschedulable. "+
			"Starting PostFilter processing.",
		pod.Namespace,
		pod.Name,
	)

	// TODO:
	// 1. Inspect why candidate Nodes failed Filter.
	// 2. Identify potentially preemptible Pods.
	// 3. Evaluate possible victim sets.
	// 4. Select a suitable Node for preemption.

	return nil, fwk.NewStatus(
		fwk.Unschedulable,
		"CustomPostFilter: no preemption implementation available",
	)
}
