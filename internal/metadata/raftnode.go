package metadata

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/faults"
)

// Voter is a member of the controller quorum.
type Voter struct {
	ID       int32  `yaml:"id"`
	RaftAddr string `yaml:"raft_addr"`
}

// NodeConfig configures the local Raft node.
type NodeConfig struct {
	ID               int32
	BindAddr         string // Raft listen address
	AdvertiseAddr    string // Raft address peers use (defaults to BindAddr)
	DataDir          string
	Voters           []Voter
	HeartbeatTimeout time.Duration
	ElectionTimeout  time.Duration
	LeaderLease      time.Duration
	Logger           *slog.Logger
}

// Node wraps a hashicorp/raft instance running the metadata FSM.
type Node struct {
	id     int32
	raft   *raft.Raft
	fsm    *FSM
	store  *raftboltdb.BoltStore
	trans  *raft.NetworkTransport
	notify chan bool
	log    *slog.Logger
}

// ErrNotLeader is returned when a write is attempted on a non-leader node.
var ErrNotLeader = errors.New("metadata: not the active controller")

// NewNode starts Raft. A voter with no existing state bootstraps the quorum
// with the configured voter list (every voter uses the same list, which Raft
// allows). Non-voters wait to be added by the controller.
func NewNode(cfg NodeConfig, fsm *FSM) (*Node, error) {
	dir := filepath.Join(cfg.DataDir, "raft")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	hlog := hclog.New(&hclog.LoggerOptions{
		Name: fmt.Sprintf("raft-%d", cfg.ID), Level: hclog.Warn, JSONFormat: true, Output: os.Stderr,
	})

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(strconv.Itoa(int(cfg.ID)))
	rc.Logger = hlog
	if cfg.HeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.LeaderLease > 0 {
		rc.LeaderLeaseTimeout = cfg.LeaderLease
	}
	if rc.LeaderLeaseTimeout > rc.HeartbeatTimeout {
		rc.LeaderLeaseTimeout = rc.HeartbeatTimeout
	}
	rc.CommitTimeout = 20 * time.Millisecond
	rc.SnapshotThreshold = 1024
	rc.SnapshotInterval = 30 * time.Second
	notify := make(chan bool, 16)
	rc.NotifyCh = notify

	store, err := raftboltdb.NewBoltStore(filepath.Join(dir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("raft store: %w", err)
	}
	snaps, err := raft.NewFileSnapshotStoreWithLogger(dir, 2, hlog)
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("raft snapshots: %w", err)
	}
	advertise := cfg.AdvertiseAddr
	if advertise == "" {
		advertise = cfg.BindAddr
	}
	stream, err := faults.NewStreamLayer(cfg.BindAddr, advertise)
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("raft listen: %w", err)
	}
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream: stream, MaxPool: 3, Timeout: 5 * time.Second, Logger: hlog,
	})

	r, err := raft.NewRaft(rc, fsm, store, store, snaps, trans)
	if err != nil {
		trans.Close()
		store.Close()
		return nil, fmt.Errorf("raft: %w", err)
	}

	isVoter := false
	for _, v := range cfg.Voters {
		if v.ID == cfg.ID {
			isVoter = true
		}
	}
	hasState, err := raft.HasExistingState(store, store, snaps)
	if err != nil {
		r.Shutdown()
		store.Close()
		return nil, err
	}
	if isVoter && !hasState {
		var servers []raft.Server
		for _, v := range cfg.Voters {
			servers = append(servers, raft.Server{
				Suffrage: raft.Voter,
				ID:       raft.ServerID(strconv.Itoa(int(v.ID))),
				Address:  raft.ServerAddress(v.RaftAddr),
			})
		}
		if err := r.BootstrapCluster(raft.Configuration{Servers: servers}).Error(); err != nil &&
			!errors.Is(err, raft.ErrCantBootstrap) {
			r.Shutdown()
			store.Close()
			return nil, fmt.Errorf("raft bootstrap: %w", err)
		}
	}

	return &Node{id: cfg.ID, raft: r, fsm: fsm, store: store, trans: trans, notify: notify, log: logger}, nil
}

// Apply replicates cmd through Raft and waits until it is committed by a
// majority and applied locally (FR-33).
func (n *Node) Apply(cmd Command, timeout time.Duration) error {
	if n.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	f := n.raft.Apply(data, timeout)
	if err := f.Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return ErrNotLeader
		}
		return err
	}
	if resp := f.Response(); resp != nil {
		if e, ok := resp.(error); ok {
			return e
		}
	}
	return nil
}

// IsLeader reports whether this node is the Raft leader.
func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// LeaderNotify delivers true when this node becomes leader and false when it
// stops being leader.
func (n *Node) LeaderNotify() <-chan bool { return n.notify }

// Barrier waits until every committed entry is applied to the local FSM.
func (n *Node) Barrier(timeout time.Duration) error { return n.raft.Barrier(timeout).Error() }

// VerifyLeader confirms with a majority that this node is still leader
// (FR-37).
func (n *Node) VerifyLeader() error {
	if err := n.raft.VerifyLeader().Error(); err != nil {
		return ErrNotLeader
	}
	return nil
}

// Term returns the current Raft term, used as the controller epoch.
func (n *Node) Term() uint64 {
	t, _ := strconv.ParseUint(n.raft.Stats()["term"], 10, 64)
	return t
}

// AddNonvoter adds a broker that is not a configured voter, so it receives
// the metadata log too.
func (n *Node) AddNonvoter(id int32, raftAddr string) error {
	if n.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	sid := raft.ServerID(strconv.Itoa(int(id)))
	cf := n.raft.GetConfiguration()
	if err := cf.Error(); err != nil {
		return err
	}
	for _, s := range cf.Configuration().Servers {
		if s.ID == sid {
			return nil
		}
	}
	return n.raft.AddNonvoter(sid, raft.ServerAddress(raftAddr), 0, 10*time.Second).Error()
}

// Shutdown stops Raft and closes the store.
func (n *Node) Shutdown() error {
	err := n.raft.Shutdown().Error()
	n.store.Close()
	return err
}
