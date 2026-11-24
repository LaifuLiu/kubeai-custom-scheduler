package samenode

import (
	"context"
	"fmt"
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/names"
)

const (
	Name = names.SameNode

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
	_ fwk.FilterPlugin  = (*SameNodePlugin)(nil)
	_ fwk.ReservePlugin = (*SameNodePlugin)(nil)
)

// New creates a new SameNodePlugin.
func New(
	_ context.Context,
	_ runtime.Object,
	_ fwk.Handle,
) (fwk.Plugin, error) {
	return &SameNodePlugin{
		placement:    make(map[string]string),
		reservations: make(map[string]map[string]struct{}),
	}, nil
}

// Name returns the name of this plugin.
func (pl *SameNodePlugin) Name() string {
	return Name
}

// Filter checks whether a Node is allowed for a training Pod.
func (pl *SameNodePlugin) Filter(
	_ context.Context,
	_ fwk.CycleState,
	pod *v1.Pod,
	nodeInfo fwk.NodeInfo,
) *fwk.Status {

	// Only enforce same-node placement for opted-in Pods.
	if pod.Labels[RequiredSameNodeLabel] != "true" {
		return nil
	}

	jobKey, err := getJobKey(pod)
	if err != nil {
		return fwk.NewStatus(
			fwk.UnschedulableAndUnresolvable,
			err.Error(),
		)
	}

	node := nodeInfo.Node()
	if node == nil {
		return fwk.NewStatus(
			fwk.Error,
			"node information is unavailable",
		)
	}

	pl.mu.RLock()
	selectedNode, exists := pl.placement[jobKey]
	pl.mu.RUnlock()

	// No Node has been selected for this Job yet.
	if !exists {
		return nil
	}

	// All Pods in this Job must use the same Node.
	if selectedNode != node.Name {
		return fwk.NewStatus(
			fwk.Unschedulable,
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
func (pl *SameNodePlugin) Reserve(
	_ context.Context,
	_ fwk.CycleState,
	pod *v1.Pod,
	nodeName string,
) *fwk.Status {

	if pod.Labels[RequiredSameNodeLabel] != "true" {
		return nil
	}

	jobKey, err := getJobKey(pod)
	if err != nil {
		return fwk.NewStatus(
			fwk.UnschedulableAndUnresolvable,
			err.Error(),
		)
	}

	podKey := getPodKey(pod)

	pl.mu.Lock()
	defer pl.mu.Unlock()

	// Check whether another Pod from this Job has already selected
	// a different Node.
	if selectedNode, exists := pl.placement[jobKey]; exists {
		if selectedNode != nodeName {
			return fwk.NewStatus(
				fwk.Unschedulable,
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
		pl.placement[jobKey] = nodeName
	}

	if pl.reservations[jobKey] == nil {
		pl.reservations[jobKey] = make(map[string]struct{})
	}

	pl.reservations[jobKey][podKey] = struct{}{}

	return nil
}

// Unreserve removes the reservation made by a Pod when a later
// scheduling stage fails.
func (pl *SameNodePlugin) Unreserve(
	_ context.Context,
	_ fwk.CycleState,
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

	pl.mu.Lock()
	defer pl.mu.Unlock()

	delete(pl.reservations[jobKey], podKey)

	// Only remove the Job placement if no other Pod still holds
	// a reservation for this Job.
	if len(pl.reservations[jobKey]) == 0 {
		delete(pl.reservations, jobKey)
		delete(pl.placement, jobKey)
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
