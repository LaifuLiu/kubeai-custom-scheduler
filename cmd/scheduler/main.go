package main

import (
	"os"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/cpuratio"
	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/samenode"
	schedulerapp "k8s.io/kubernetes/cmd/kube-scheduler/app"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/names"
)

func main() {
	command := schedulerapp.NewSchedulerCommand(
		schedulerapp.WithPlugin(
			names.SameNode,
			samenode.New,
		),
		schedulerapp.WithPlugin(
			names.CPURatio,
			cpuratio.New,
		),
	)

	if err := command.Execute(); err != nil {
		os.Exit(1)
	}
}
