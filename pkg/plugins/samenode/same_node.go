package samenode

import (
	"context"
	"fmt"
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/kube-scheduler/framework"
)

const (
	PluginName = "SameNode"

	RequiredSameNodeLabel = "kubeai.io/required-same-node"
	TrainingJobLabel      = "kubeai.io/training-job"
)

type SameNodePlugin struct {
	mu sync.RWMutex

	// placement stores the selected Node for each training Job.
	// Key format: namespace/job-name
	placement map[string]string

	// reservations tracks Pods that have reserved a Node for each Job.
	// It allows us to undo a reservation without accidentally removing
	// a placement decision still used by other Pods.
	reservations map[string]map[string]struct{}
}

// Verify that SameNodePlugin implements the required interfaces.
var (
	_ framework.FilterPlugin  = (*SameNodePlugin)(nil)
	_ framework.ReservePlugin = (*SameNodePlugin)(nil)
)

// New creates a new SameNodePlugin.
func New(
	_ context.Context,
	_ runtime.Object,
	_ framework.Handle,
) (framework.Plugin, error) {
	return &SameNodePlugin{
		placement:    make(map[string]string),
		reservations: make(map[string]map[string]struct{}),
	}, nil
}

// Name returns the name of this plugin.
func (p *SameNodePlugin) Name() string {
	return PluginName
}

// Filter checks whether a Node is allowed for a training Pod.
func (p *SameNodePlugin) Filter(
	_ context.Context,
	_ framework.CycleState,
	pod *v1.Pod,
	nodeInfo framework.NodeInfo,
) *framework.Status {

	// Only enforce same-node placement for opted-in Pods.
	if pod.Labels[RequiredSameNodeLabel] != "true" {
		return nil
	}

	jobKey, err := getJobKey(pod)
	if err != nil {
		return framework.NewStatus(
			framework.UnschedulableAndUnresolvable,
			err.Error(),
		)
	}

	node := nodeInfo.Node()
	if node == nil {
		return framework.NewStatus(
			framework.Error,
			"node information is unavailable",
		)
	}

	p.mu.RLock()
	selectedNode, exists := p.placement[jobKey]
	p.mu.RUnlock()

	// No Node has been selected for this Job yet.
	if !exists {
		return nil
	}

	// All Pods in this Job must use the same Node.
	if selectedNode != node.Name {
		return framework.NewStatus(
			framework.Unschedulable,
			fmt.Sprintf(
				"training Job %s is already assigned to Node %s",
				jobKey,
				selectedNode,
			),
		)
	}

	return nil
}

// Reserve records the selected Node for a training Job.
func (p *SameNodePlugin) Reserve(
	_ context.Context,
	_ framework.CycleState,
	pod *v1.Pod,
	nodeName string,
) *framework.Status {

	if pod.Labels[RequiredSameNodeLabel] != "true" {
		return nil
	}

	jobKey, err := getJobKey(pod)
	if err != nil {
		return framework.NewStatus(
			framework.UnschedulableAndUnresolvable,
			err.Error(),
		)
	}

	podKey := getPodKey(pod)

	p.mu.Lock()
	defer p.mu.Unlock()

	// Check whether another Pod from this Job has already selected
	// a different Node.
	if selectedNode, exists := p.placement[jobKey]; exists {
		if selectedNode != nodeName {
			return framework.NewStatus(
				framework.Unschedulable,
				fmt.Sprintf(
					"training Job %s is assigned to Node %s, not %s",
					jobKey,
					selectedNode,
					nodeName,
				),
			)
		}
	} else {
		// This is the first Pod from this Job.
		p.placement[jobKey] = nodeName
	}

	if p.reservations[jobKey] == nil {
		p.reservations[jobKey] = make(map[string]struct{})
	}

	p.reservations[jobKey][podKey] = struct{}{}

	return nil
}

// Unreserve removes the reservation made by a Pod when a later
// scheduling stage fails.
func (p *SameNodePlugin) Unreserve(
	_ context.Context,
	_ framework.CycleState,
	pod *v1.Pod,
	nodeName string,
) {
	if pod.Labels[RequiredSameNodeLabel] != "true" {
		return
	}

	jobKey, err := getJobKey(pod)
	if err != nil {
		return
	}

	podKey := getPodKey(pod)

	p.mu.Lock()
	defer p.mu.Unlock()

	delete(p.reservations[jobKey], podKey)

	// Only remove the Job placement if no other Pod still holds
	// a reservation for this Job.
	if len(p.reservations[jobKey]) == 0 {
		delete(p.reservations, jobKey)
		delete(p.placement, jobKey)
	}
}

func getJobKey(pod *v1.Pod) (string, error) {
	if pod == nil {
		return "", fmt.Errorf("pod is nil")
	}

	jobName := pod.Labels[TrainingJobLabel]
	if jobName == "" {
		return "", fmt.Errorf(
			"missing required label %s",
			TrainingJobLabel,
		)
	}

	return pod.Namespace + "/" + jobName, nil
}

func getPodKey(pod *v1.Pod) string {
	if pod.UID != "" {
		return string(pod.UID)
	}

	return pod.Namespace + "/" + pod.Name
}
