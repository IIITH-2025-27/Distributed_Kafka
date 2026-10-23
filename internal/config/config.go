// Package config loads broker configuration from YAML.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
)

// Config is a broker's full configuration. Durations use Go syntax ("500ms").
type Config struct {
	Broker      BrokerSection      `yaml:"broker"`
	Controller  ControllerSection  `yaml:"controller"`
	Log         LogSection         `yaml:"log"`
	Replication ReplicationSection `yaml:"replication"`
	Topics      TopicsSection      `yaml:"topics"`
	Group       GroupSection       `yaml:"group"`
}

type BrokerSection struct {
	ID             int32  `yaml:"id"`
	Addr           string `yaml:"addr"`             // advertised gRPC address
	ListenAddr     string `yaml:"listen_addr"`      // defaults to addr
	RaftAddr       string `yaml:"raft_addr"`        // advertised Raft address
	RaftListenAddr string `yaml:"raft_listen_addr"` // defaults to raft_addr
	DataDir        string `yaml:"data_dir"`
	MetricsAddr    string `yaml:"metrics_addr"` // empty disables the HTTP metrics endpoint
}

type ControllerSection struct {
	Voters               []metadata.Voter `yaml:"voters"`
	HeartbeatInterval    time.Duration    `yaml:"heartbeat_interval"`     // broker -> controller
	BrokerSessionTimeout time.Duration    `yaml:"broker_session_timeout"` // broker failure detection
	RaftHeartbeatTimeout time.Duration    `yaml:"raft_heartbeat_timeout"`
	RaftElectionTimeout  time.Duration    `yaml:"raft_election_timeout"`
	RaftLeaderLease      time.Duration    `yaml:"raft_leader_lease"`
}

type LogSection struct {
	SegmentBytes   int64         `yaml:"segment_bytes"`
	RetentionBytes int64         `yaml:"retention_bytes"`
	RetentionTime  time.Duration `yaml:"retention_time"`
	Fsync          string        `yaml:"fsync"` // every-write | interval | os
	FsyncInterval  time.Duration `yaml:"fsync_interval"`
}

type ReplicationSection struct {
	MinInsyncReplicas int           `yaml:"min_insync_replicas"`
	ReplicaLagTimeMax time.Duration `yaml:"replica_lag_time_max"`
	AppendQueueSize   int           `yaml:"append_queue_size"`
	AppendDelay       time.Duration `yaml:"append_delay"` // fault injection: slow disk
	FetchMaxBytes     int32         `yaml:"fetch_max_bytes"`
	RequestTimeout    time.Duration `yaml:"request_timeout"`
}

type TopicsSection struct {
	DefaultPartitions        int32 `yaml:"default_partitions"`
	DefaultReplicationFactor int32 `yaml:"default_replication_factor"`
	OffsetsPartitions        int32 `yaml:"offsets_partitions"`
	OffsetsReplication       int32 `yaml:"offsets_replication_factor"`
}

type GroupSection struct {
	RebalanceDelay        time.Duration `yaml:"rebalance_delay"`
	RebalanceTimeout      time.Duration `yaml:"rebalance_timeout"`
	DefaultSessionTimeout time.Duration `yaml:"default_session_timeout"`
	DefaultAssignor       string        `yaml:"default_assignor"`
}

// Load reads and validates a YAML file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := Default()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	cfg.fill()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

// Default returns a configuration with every default set.
func Default() *Config {
	c := &Config{
		Controller: ControllerSection{
			HeartbeatInterval:    500 * time.Millisecond,
			BrokerSessionTimeout: 3 * time.Second,
			RaftHeartbeatTimeout: 1000 * time.Millisecond,
			RaftElectionTimeout:  1000 * time.Millisecond,
			RaftLeaderLease:      500 * time.Millisecond,
		},
		Log: LogSection{
			SegmentBytes:  16 << 20,
			Fsync:         "interval",
			FsyncInterval: time.Second,
		},
		Replication: ReplicationSection{
			MinInsyncReplicas: 2,
			ReplicaLagTimeMax: 2 * time.Second,
			AppendQueueSize:   1000,
			FetchMaxBytes:     1 << 20,
			RequestTimeout:    5 * time.Second,
		},
		Topics: TopicsSection{
			DefaultPartitions:        6,
			DefaultReplicationFactor: 3,
			OffsetsPartitions:        3,
			OffsetsReplication:       3,
		},
		Group: GroupSection{
			RebalanceDelay:        300 * time.Millisecond,
			RebalanceTimeout:      10 * time.Second,
			DefaultSessionTimeout: 3 * time.Second,
			DefaultAssignor:       "sticky",
		},
	}
	return c
}

func (c *Config) fill() {
	if c.Broker.ListenAddr == "" {
		c.Broker.ListenAddr = c.Broker.Addr
	}
	if c.Broker.RaftListenAddr == "" {
		c.Broker.RaftListenAddr = c.Broker.RaftAddr
	}
	if c.Broker.DataDir == "" {
		c.Broker.DataDir = fmt.Sprintf("data/broker-%d", c.Broker.ID)
	}
}

// Validate checks required fields.
func (c *Config) Validate() error {
	if c.Broker.Addr == "" {
		return fmt.Errorf("broker.addr is required")
	}
	if c.Broker.RaftAddr == "" {
		return fmt.Errorf("broker.raft_addr is required")
	}
	if len(c.Controller.Voters) == 0 {
		return fmt.Errorf("controller.voters must list the controller quorum")
	}
	if len(c.Controller.Voters)%2 == 0 {
		return fmt.Errorf("controller.voters should have an odd number of members")
	}
	if c.Replication.MinInsyncReplicas < 1 {
		return fmt.Errorf("replication.min_insync_replicas must be >= 1")
	}
	if c.Replication.AppendQueueSize < 1 {
		return fmt.Errorf("replication.append_queue_size must be >= 1")
	}
	return nil
}
