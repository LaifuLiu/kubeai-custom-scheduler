package postfilter

import (
	"context"
	"fmt"
	"sort"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/names"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	listersv1 "k8s.io/client-go/listers/policy/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

const (
	Name = names.CustomPostFilter
)

type CustomPostFilter struct {
	handle    fwk.Handle
	client    kubernetes.Interface
	pdbLister listersv1.PodDisruptionBudgetLister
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

func (pl *CustomPostFilter) Name() string {
	return Name
}

func (pl *CustomPostFilter) PostFilter(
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

	// Get all Nodes from the scheduler's snapshot.
	nodeInfos, err := pl.handle.SnapshotSharedLister().
		NodeInfos().
		List()

	if err != nil {
		return nil, fwk.NewStatus(
			fwk.Error,
			"failed to list Nodes: "+err.Error(),
		)
	}

	for _, nodeInfo := range nodeInfos {
		node := nodeInfo.Node()
		if node == nil {
			continue
		}

		status := filteredNodeStatusMap.Get(node.Name)

		// Only consider potentially recoverable Nodes.
		if status == nil || status.Code() != fwk.Unschedulable {
			continue
		}

		klog.Infof(
			"CustomPostFilter: Examining potential victim Pods on Node %s",
			node.Name,
		)

		pdbs, err := getAllPDBs(pl.pdbLister)

		if err != nil {
			klog.Errorf(
				"CustomPostFilter: Failed to list PDBs in namespace %s: %v",
				pod.Namespace,
				err,
			)

			return nil, fwk.NewStatus(
				fwk.Error,
				"failed to list PDBs: "+err.Error(),
			)
		}

		selectedVictims, simulationStatus := pl.simulatePreemption(
			ctx,
			state,
			pod,
			nodeInfo,
			pdbs,
		)

		if simulationStatus.IsSuccess() {
			klog.Infof(
				"CustomPostFilter: Node %s is a potential preemption candidate",
				node.Name,
			)
		}

		if _, err := pl.evictVictims(ctx, selectedVictims); err != nil {
			klog.Errorf(
				"CustomPostFilter: Failed to evict victims on Node %s: %v",
				node.Name,
				err,
			)

			return nil, fwk.NewStatus(
				fwk.Error,
				"failed to evict victims: "+err.Error(),
			)
		}

		return &fwk.PostFilterResult{NominatingInfo: &fwk.NominatingInfo{
			NominatedNodeName: node.Name,
		}}, fwk.NewStatus(fwk.Success)
	}

	return nil, fwk.NewStatus(
		fwk.Unschedulable,
		"CustomPostFilter: no preemption implementation available",
	)
}

func getPodPriority(pod *v1.Pod) int32 {
	if pod.Spec.Priority == nil {
		return 0
	}
	return *pod.Spec.Priority
}

func canFitAfterRemovingVictims(
	nodeInfo fwk.NodeInfo,
	pendingPod *v1.Pod,
	victims []*v1.Pod,
) bool {
	allocatable := nodeInfo.GetAllocatable()
	requested := nodeInfo.GetRequested()

	// Calculate resources that would be released.
	var releasedCPU int64
	var releasedMemory int64

	for _, victim := range victims {
		releasedCPU += victim.Spec.Resources.Requests.Cpu().MilliValue()
		releasedMemory += victim.Spec.Resources.Requests.Memory().Value()
	}

	freeCPU := allocatable.GetMilliCPU() - requested.GetMilliCPU()
	freeMemory := allocatable.GetMemory() - requested.GetMemory()

	availableCPU := freeCPU + releasedCPU
	availableMemory := freeMemory + releasedMemory

	pendingCPU := pendingPod.Spec.Resources.Requests.Cpu().MilliValue()
	pendingMemory := pendingPod.Spec.Resources.Requests.Memory().Value()

	return availableCPU >= pendingCPU &&
		availableMemory >= pendingMemory
}

func (pl *CustomPostFilter) simulatePreemption(
	ctx context.Context,
	state fwk.CycleState,
	pendingPod *v1.Pod,
	originalNodeInfo fwk.NodeInfo,
	pdbs []*policyv1.PodDisruptionBudget,
) ([]*v1.Pod, *fwk.Status) {
	pendingPriority := getPodPriority(pendingPod)

	// Collect eligible victims.
	var victims []*v1.Pod

	for _, podInfo := range originalNodeInfo.GetPods() {
		victim := podInfo.GetPod()

		if victim == nil || victim.DeletionTimestamp != nil {
			continue
		}

		if getPodPriority(victim) < pendingPriority {
			victims = append(victims, victim)
		}
	}

	if len(victims) == 0 {
		return nil, fwk.NewStatus(
			fwk.Unschedulable,
			"no lower-priority Pods available",
		)
	}

	// Sort victims by priority, lowest first.
	sort.Slice(victims, func(i, j int) bool {
		return getPodPriority(victims[i]) <
			getPodPriority(victims[j])
	})

	var bestVictims []*v1.Pod

	// Build candidate victim sets incrementally.
	for i := range victims {
		candidate := append([]*v1.Pod(nil), victims[:i+1]...)

		// Every candidate gets an independent simulation.
		simulatedNode := originalNodeInfo.Snapshot()
		simulatedState := state.Clone()

		feasible := true

		for _, victim := range candidate {
			var victimInfo fwk.PodInfo

			for _, info := range simulatedNode.GetPods() {
				if info.GetPod().UID == victim.UID {
					victimInfo = info
					break
				}
			}

			if victimInfo == nil {
				feasible = false
				break
			}

			removeStatus := pl.handle.RunPreFilterExtensionRemovePod(
				ctx,
				simulatedState,
				pendingPod,
				victimInfo,
				simulatedNode,
			)

			if !removeStatus.IsSuccess() {
				feasible = false
				break
			}

			if err := simulatedNode.RemovePod(klog.Logger{}, victim); err != nil {
				feasible = false
				break
			}
		}

		if !feasible {
			continue
		}

		filterStatus := pl.handle.RunFilterPlugins(
			ctx,
			simulatedState,
			pendingPod,
			simulatedNode,
		)

		if !filterStatus.IsSuccess() {
			continue
		}

		if !canFitAfterRemovingVictims(originalNodeInfo, pendingPod, candidate) {
			continue
		}

		// Compare this feasible set with the current best.
		if isBetterVictimSet(candidate, bestVictims, pdbs) {
			bestVictims = candidate
		}
	}

	if bestVictims == nil {
		return nil, fwk.NewStatus(
			fwk.Unschedulable,
			"no feasible victim set found",
		)
	}

	klog.Infof(
		"CustomPostFilter: Selected %d victims on Node %s; PDB violations=%d",
		len(bestVictims),
		originalNodeInfo.Node().Name,
		countPDBViolations(bestVictims, pdbs),
	)

	return bestVictims, nil
}

func countPDBViolations(
	victims []*v1.Pod,
	pdbs []*policyv1.PodDisruptionBudget,
) int {
	violations := 0

	for _, pdb := range pdbs {
		selector, err := metav1.LabelSelectorAsSelector(
			pdb.Spec.Selector,
		)
		if err != nil {
			continue
		}

		matchedVictims := 0

		for _, victim := range victims {
			if victim.Namespace != pdb.Namespace {
				continue
			}

			if selector.Matches(labels.Set(victim.Labels)) {
				matchedVictims++
			}
		}

		excess := matchedVictims - int(pdb.Status.DisruptionsAllowed)

		if excess > 0 {
			violations += excess
		}
	}

	return violations
}

func isBetterVictimSet(
	candidate []*v1.Pod,
	current []*v1.Pod,
	pdbs []*policyv1.PodDisruptionBudget,
) bool {

	if current == nil {
		return true
	}

	candidateViolations := countPDBViolations(candidate, pdbs)
	currentViolations := countPDBViolations(current, pdbs)

	if candidateViolations != currentViolations {
		return candidateViolations < currentViolations
	}

	if len(candidate) != len(current) {
		return len(candidate) < len(current)
	}

	candidatePriority := int64(0)
	currentPriority := int64(0)

	for _, pod := range candidate {
		candidatePriority += int64(getPodPriority(pod))
	}

	for _, pod := range current {
		currentPriority += int64(getPodPriority(pod))
	}

	return candidatePriority < currentPriority
}

func (pl *CustomPostFilter) evictVictims(
	ctx context.Context,
	victims []*v1.Pod,
) ([]*v1.Pod, error) {

	var evicted []*v1.Pod

	for _, victim := range victims {
		eviction := &policyv1.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Name:      victim.Name,
				Namespace: victim.Namespace,
			},
		}

		err := pl.client.CoreV1().
			Pods(victim.Namespace).
			EvictV1(ctx, eviction)

		if err != nil {
			klog.Errorf(
				"Failed to evict Pod %s/%s: %v",
				victim.Namespace,
				victim.Name,
				err,
			)

			return evicted, fmt.Errorf(
				"eviction partially failed: %w", err,
			)
		}

		evicted = append(evicted, victim)

		klog.Infof(
			"Successfully requested eviction of Pod %s/%s",
			victim.Namespace,
			victim.Name,
		)
	}

	return evicted, nil
}

func getAllPDBs(lister listersv1.PodDisruptionBudgetLister) ([]*policyv1.PodDisruptionBudget, error) {
	return lister.List(labels.Everything())
}
