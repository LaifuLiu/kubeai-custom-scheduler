package main

import (
	"os"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/postfilter"
	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/samenode"
	schedulerapp "k8s.io/kubernetes/cmd/kube-scheduler/app"
)

func main() {
	command := schedulerapp.NewSchedulerCommand(
		schedulerapp.WithPlugin(
			samenode.Name,
			samenode.New,
		),
		schedulerapp.WithPlugin(
			postfilter.Name,
			postfilter.New,
		),
	)

	if err := command.Execute(); err != nil {
		os.Exit(1)
	}
}
