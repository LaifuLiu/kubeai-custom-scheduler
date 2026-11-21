package main

import (
	"os"

	"github.com/laifuliu/kubeai-custom-scheduler/pkg/plugins/samenode"
	schedulerapp "k8s.io/kubernetes/cmd/kube-scheduler/app"
)

func main() {
	command := schedulerapp.NewSchedulerCommand(
		schedulerapp.WithPlugin(
			samenode.PluginName,
			samenode.New,
		),
	)

	if err := command.Execute(); err != nil {
		os.Exit(1)
	}
}
