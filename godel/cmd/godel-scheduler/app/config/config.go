package config

import (
	"mini-scheduler/godel/pkg/godel-scheduler/apis/config"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
)

type Config struct {
	config.GodelSchedulerConfiguration
	Client kubernetes.Interface
	Demo   bool
}

type CompletedConfig struct {
	Config
	InformerFactory informers.SharedInformerFactory
}

func (c Config) Complete() CompletedConfig {
	if c.Demo {
		return CompletedConfig{Config: c}
	}
	return CompletedConfig{Config: c, InformerFactory: informers.NewSharedInformerFactory(c.Client, 0)}
}
