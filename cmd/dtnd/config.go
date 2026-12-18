package main

import (
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/BurntSushi/toml"
	log "github.com/sirupsen/logrus"

	"github.com/dtn7/dtn7-go/pkg/bpv7"
	"github.com/dtn7/dtn7-go/pkg/cla"
	"github.com/dtn7/dtn7-go/pkg/discovery"
	"github.com/dtn7/dtn7-go/pkg/routing"
)

type ConfigError struct {
	message string
	cause   error
}

func NewConfigError(message string, cause error) *ConfigError {
	return &ConfigError{message: message, cause: cause}
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("Error during config parsing: %v", e.message)
}

func (e *ConfigError) Unwrap() error { return e.cause }

type config struct {
	NodeID          bpv7.EndpointID
	LogLevel        log.Level
	Store           storeConfig
	Routing         routingConfig
	Listener        []ListenerConfig
	Peer            []peerConfig
	Agents          agentsConfig
	Discovery       []discovery.Announcement
	DiscoveryConfig discoveryConfig
	Cron            cronConfig
	Resource        resourceConfig
}

type tomlConfig struct {
	NodeID    string `toml:"node_id"`
	LogLevel  string `toml:"log_level"`
	Store     storeConfig
	Routing   tomlRoutingConfig
	Listener  []listenerTomlConfig
	Peer      []peerTomlConfig
	Discovery tomlDiscoveryConfig
	Agents    agentsConfig
	Cron      cronTomlConfig
	Resource  tomlResourceConfig
}

type discoveryConfig struct {
	UseBroadcast    bool
	BroadcastAddr   string
	RestartInterval int
}

type tomlDiscoveryConfig struct {
	UseBroadcast    bool   `toml:"use_broadcast"`
	BroadcastAddr   string `toml:"broadcast_address"`
	RestartInterval int    `toml:"restart_interval"`
}

type storeConfig struct {
	Path             string
	ValueLogFileSize int64
	MemTableSize     int64
	NumMemtables     int
	BlockCacheSize   int64
	IndexCacheSize   int64
	ValueThreshold   int64
}

type tomlRoutingConfig struct {
	Algorithm string
	Spray     RoutingSprayConfig
}

type routingConfig struct {
	Algorithm routing.AlgorithmEnum
	Spray     RoutingSprayConfig
}

type RoutingSprayConfig struct {
	Binary bool
	Copies uint64
}

type ListenerConfig struct {
	Type       cla.CLAType
	Address    string
	EndpointId bpv7.EndpointID
}

type listenerTomlConfig struct {
	Type    string
	Address string
}

type peerConfig struct {
	Type       cla.CLAType
	Address    string
	EndpointID bpv7.EndpointID
}

type peerTomlConfig struct {
	Type       string `toml:"type"`
	Address    string `toml:"address"`
	EndpointID string `toml:"endpoint_id"`
}

// agentsConfig describes the ApplicationAgents/Agent-configuration block.
type agentsConfig struct {
	REST agentsRESTConfig
	UNIX agentsUNIXConfig
}

// agentsWebserverConfig describes the nested "Webserver" configuration for agents.
type agentsRESTConfig struct {
	Address string
}

type agentsUNIXConfig struct {
	Socket string
}

type cronConfig struct {
	Dispatch time.Duration
	GC       time.Duration
}

type cronTomlConfig struct {
	Dispatch string
	GC       string
}

type resourceConfig struct {
	MemoryLimit int64
}

type tomlResourceConfig struct {
	MemoryLimit int64 `toml:"memory_limit"`
}

func parseListenPort(endpoint string) (port int, err error) {
	var portStr string
	_, portStr, err = net.SplitHostPort(endpoint)
	if err != nil {
		return
	}
	port, err = strconv.Atoi(portStr)
	return
}

func parse(filename string) (config, error) {
	var tomlConf tomlConfig
	if _, err := toml.DecodeFile(filename, &tomlConf); err != nil {
		return config{}, NewConfigError("Error parsing toml", err)
	}

	conf := config{
		Listener: make([]ListenerConfig, 0, len(tomlConf.Listener)),
		Peer:     make([]peerConfig, 0, len(tomlConf.Peer)),
	}

	// Parse and set NodeID
	nodeID, err := bpv7.NewEndpointID(tomlConf.NodeID)
	if err != nil {
		return config{}, NewConfigError("Error parsing NodeID", err)
	}
	conf.NodeID = nodeID

	// Parse and set log level
	logLevel, err := log.ParseLevel(tomlConf.LogLevel)
	if err != nil {
		return config{}, NewConfigError("Error parsing log level", err)
	}
	conf.LogLevel = logLevel

	// Store configuration needs no parsing
	conf.Store = tomlConf.Store

	// Parse routing configuration
	algorithm, err := routing.AlgorithmEnumFromString(tomlConf.Routing.Algorithm)
	if err != nil {
		return config{}, NewConfigError("Error parsing routing Algorithm", err)
	}
	conf.Routing = routingConfig{
		Algorithm: algorithm,
		Spray:     tomlConf.Routing.Spray,
	}

	// Parse listener configuration
	for _, listener := range tomlConf.Listener {
		claType, err := cla.TypeFromString(listener.Type)
		if err != nil {
			return config{}, NewConfigError("Error parsing Listener Type", err)
		}
		conf.Listener = append(conf.Listener, ListenerConfig{Type: claType, Address: listener.Address, EndpointId: nodeID})

		port, err := parseListenPort(listener.Address)
		if err != nil {
			return config{}, NewConfigError("Error parsing listener port", err)
		}
		conf.Discovery = append(conf.Discovery, discovery.Announcement{Type: claType, Port: uint(port), Endpoint: nodeID})
	}

	// Parse peer configuration
	for _, peer := range tomlConf.Peer {
		claType, err := cla.TypeFromString(peer.Type)
		if err != nil {
			return config{}, NewConfigError("Error parsing Peer Type", err)
		}
		peerEndpointID, err := bpv7.NewEndpointID(peer.EndpointID)
		if err != nil {
			return config{}, NewConfigError("Error parsing Peer EndpointID", err)
		}
		conf.Peer = append(conf.Peer, peerConfig{Type: claType, Address: peer.Address, EndpointID: peerEndpointID})
	}

	// Agents config needs no parsing
	conf.Agents = tomlConf.Agents

	// Parse discovery config
	conf.DiscoveryConfig = discoveryConfig{
		UseBroadcast:    tomlConf.Discovery.UseBroadcast,
		BroadcastAddr:   tomlConf.Discovery.BroadcastAddr,
		RestartInterval: tomlConf.Discovery.RestartInterval,
	}

	// Parse cron config
	dispatchTime, err := time.ParseDuration(tomlConf.Cron.Dispatch)
	if err != nil {
		return config{}, NewConfigError("Error parsing dispatch period", err)
	}
	conf.Cron.Dispatch = dispatchTime
	gcTime, err := time.ParseDuration(tomlConf.Cron.GC)
	if err != nil {
		return config{}, NewConfigError("Error parsing gc period", err)
	}
	conf.Cron.GC = gcTime

	// Parse resource config
	conf.Resource = resourceConfig{
		MemoryLimit: tomlConf.Resource.MemoryLimit,
	}
	if conf.Resource.MemoryLimit < 0 {
		return config{}, NewConfigError("Memory limit must be non-negative (0 = unlimited)", nil)
	}

	return conf, nil
}
