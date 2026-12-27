package config

import (
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
)

type Config struct {
	DiagnosticsAddress string
	Client             kubernetes.Interface
	ReschedulerConfig  config.GodelReschedulerConfiguration
}

type CompletedConfig struct {
	Config
	InformerFactory informers.SharedInformerFactory
}

func (c Config) Complete() CompletedConfig {
	// Pods outside the policy namespace still consume node resources.
	return CompletedConfig{Config: c, InformerFactory: informers.NewSharedInformerFactory(c.Client, 0)}
}
