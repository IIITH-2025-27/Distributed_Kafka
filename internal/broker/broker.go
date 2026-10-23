// Package broker wires a broker process together: storage and replication,
// the Raft metadata node, and the controller and group coordinator that run
// while this broker is the Raft leader.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/config"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/controller"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/coordinator"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/faults"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/replication"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/rpc"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/storage"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// Broker is one broker process.
type Broker struct {
	cfg     *config.Config
	log     *slog.Logger
	metrics *metrics.Registry

	fsm      *metadata.FSM
	node     *metadata.Node
	pool     *rpc.Pool
	replicas *ReplicaManager
	ctrl     *controller.Controller
	coord    *coordinator.Coordinator

	grpcServer *grpc.Server
	listener   net.Listener
	httpServer *http.Server

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	ctlMu     sync.Mutex
	ctlCancel context.CancelFunc
}

// New builds a broker from its configuration. Call Start to run it.
func New(cfg *config.Config, log *slog.Logger) (*Broker, error) {
	m := metrics.NewRegistry()
	b := &Broker{cfg: cfg, log: log, metrics: m, fsm: metadata.NewFSM(), pool: rpc.NewPool()}

	logOpts := storage.Options{
		SegmentBytes: cfg.Log.SegmentBytes, RetentionBytes: cfg.Log.RetentionBytes,
		RetentionTime: cfg.Log.RetentionTime, FsyncPolicy: cfg.Log.Fsync,
	}
	repCfg := replication.Config{
		BrokerID: cfg.Broker.ID, MinInsyncReplicas: cfg.Replication.MinInsyncReplicas,
		ReplicaLagTimeMax: cfg.Replication.ReplicaLagTimeMax, AppendQueueSize: cfg.Replication.AppendQueueSize,
		AppendDelay: cfg.Replication.AppendDelay, FetchMaxBytes: cfg.Replication.FetchMaxBytes,
	}
	deps := replication.Deps{
		BrokerAddr: func(id int32) (string, bool) {
			bi, ok := b.fsm.Broker(id)
			return bi.Addr, ok
		},
		Client:   b.pool.Broker,
		AlterISR: b.alterISR,
		Logger:   log,
		Metrics:  m,
	}
	b.replicas = newReplicaManager(cfg.Broker.ID, cfg.Broker.DataDir, logOpts, cfg.Log.FsyncInterval, repCfg, deps, b.fsm, log)
	return b, nil
}

// Start opens the network listeners and starts Raft and all loops.
func (b *Broker) Start() error {
	b.ctx, b.cancel = context.WithCancel(context.Background())
	cfg := b.cfg

	node, err := metadata.NewNode(metadata.NodeConfig{
		ID: cfg.Broker.ID, BindAddr: cfg.Broker.RaftListenAddr, AdvertiseAddr: cfg.Broker.RaftAddr,
		DataDir: cfg.Broker.DataDir, Voters: cfg.Controller.Voters,
		HeartbeatTimeout: cfg.Controller.RaftHeartbeatTimeout, ElectionTimeout: cfg.Controller.RaftElectionTimeout,
		LeaderLease: cfg.Controller.RaftLeaderLease, Logger: b.log,
	}, b.fsm)
	if err != nil {
		return err
	}
	b.node = node

	b.ctrl = controller.New(controller.Config{
		BrokerID: cfg.Broker.ID, BrokerSessionTimeout: cfg.Controller.BrokerSessionTimeout,
		DefaultPartitions: cfg.Topics.DefaultPartitions, DefaultRF: cfg.Topics.DefaultReplicationFactor,
		OffsetsPartitions: cfg.Topics.OffsetsPartitions, OffsetsRF: cfg.Topics.OffsetsReplication,
	}, b.fsm, node, b.log, b.metrics)
	b.coord = coordinator.New(coordinator.Config{
		RebalanceDelay: cfg.Group.RebalanceDelay, RebalanceTimeout: cfg.Group.RebalanceTimeout,
		DefaultSessionTimeout: cfg.Group.DefaultSessionTimeout, DefaultAssignor: cfg.Group.DefaultAssignor,
	}, b.fsm, node, &offsetStore{fsm: b.fsm, pool: b.pool}, b.log, b.metrics)

	ln, err := net.Listen("tcp", cfg.Broker.ListenAddr)
	if err != nil {
		node.Shutdown()
		return fmt.Errorf("listen %s: %w", cfg.Broker.ListenAddr, err)
	}
	b.listener = ln
	b.grpcServer = grpc.NewServer(
		grpc.ChainUnaryInterceptor(faults.UnaryServerInterceptor()),
		grpc.MaxRecvMsgSize(rpc.MaxMessageSize), grpc.MaxSendMsgSize(rpc.MaxMessageSize),
	)
	pb.RegisterBrokerServer(b.grpcServer, &dataServer{b: b})
	pb.RegisterControllerServer(b.grpcServer, b.ctrl)
	pb.RegisterGroupCoordinatorServer(b.grpcServer, b.coord)
	pb.RegisterAdminServer(b.grpcServer, &adminServer{b: b})
	b.goRun(func() {
		if err := b.grpcServer.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			b.log.Error("grpc server stopped", "err", err)
		}
	})

	if cfg.Broker.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", b.metrics.Handler())
		b.httpServer = &http.Server{Addr: cfg.Broker.MetricsAddr, Handler: mux}
		b.goRun(func() {
			if err := b.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				b.log.Error("metrics server stopped", "err", err)
			}
		})
	}

	b.goRun(func() { b.replicas.Run(b.ctx) })
	b.goRun(b.watchLeadership)
	b.goRun(b.heartbeatLoop)
	b.log.Info("broker started", "id", cfg.Broker.ID, "addr", cfg.Broker.Addr, "raft_addr", cfg.Broker.RaftAddr)
	return nil
}

func (b *Broker) goRun(fn func()) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		fn()
	}()
}

// Stop shuts the broker down cleanly.
func (b *Broker) Stop() {
	b.log.Info("broker stopping")
	b.resignController()
	b.cancel()
	if b.grpcServer != nil {
		b.grpcServer.Stop()
	}
	if b.httpServer != nil {
		b.httpServer.Close()
	}
	if b.node != nil {
		b.node.Shutdown()
	}
	b.wg.Wait()
	b.replicas.Close()
	b.pool.Close()
}

// watchLeadership turns the controller and coordinator on and off as this
// broker gains and loses Raft leadership.
func (b *Broker) watchLeadership() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case leader := <-b.node.LeaderNotify():
			if leader {
				b.becomeController()
			} else {
				b.resignController()
			}
		}
	}
}

// becomeController runs when this broker wins a Raft election (FR-35). It
// waits until every committed metadata entry is applied, records the new
// controller epoch in the metadata log, and only then starts serving.
func (b *Broker) becomeController() {
	b.ctlMu.Lock()
	if b.ctlCancel != nil {
		b.ctlMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(b.ctx)
	b.ctlCancel = cancel
	b.ctlMu.Unlock()

	go func() {
		start := time.Now()
		for {
			if ctx.Err() != nil {
				return
			}
			if err := b.node.Barrier(10 * time.Second); err != nil {
				b.log.Warn("barrier failed", "err", err)
				if !b.node.IsLeader() {
					return
				}
				continue
			}
			break
		}
		_, prevController := b.fsm.Controller()
		epoch := b.node.Term()
		err := b.node.Apply(metadata.Command{Type: metadata.CmdControllerElected,
			Controller: &metadata.ControllerElected{Epoch: epoch, ControllerID: b.cfg.Broker.ID}}, 10*time.Second)
		if err != nil {
			b.log.Error("could not record controller epoch", "err", err)
			return
		}
		self := metadata.BrokerInfo{ID: b.cfg.Broker.ID, Addr: b.cfg.Broker.Addr, RaftAddr: b.cfg.Broker.RaftAddr}
		if cur, ok := b.fsm.Broker(self.ID); !ok || cur != self {
			if err := b.node.Apply(metadata.Command{Type: metadata.CmdRegisterBroker, Broker: &self}, 10*time.Second); err != nil {
				b.log.Error("self registration failed", "err", err)
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		b.metrics.Counter("controller_elections").Inc()
		b.metrics.Gauge("controller_epoch").Set(int64(epoch))
		b.log.Info("became active controller", "epoch", epoch, "previous_controller", prevController,
			"takeover_ms", time.Since(start).Milliseconds())
		b.ctrl.Start(ctx, epoch, prevController)
		b.coord.Start(ctx, epoch)
	}()
}

// resignController stops the controller and coordinator at once.
func (b *Broker) resignController() {
	b.ctlMu.Lock()
	cancel := b.ctlCancel
	b.ctlCancel = nil
	b.ctlMu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	b.ctrl.Stop()
	b.coord.Stop()
	b.log.Warn("no longer the active controller")
}

func (b *Broker) controllerClient() (pb.ControllerClient, error) {
	_, cid := b.fsm.Controller()
	if cid < 0 {
		return nil, errors.New("no controller elected yet")
	}
	bi, ok := b.fsm.Broker(cid)
	if !ok {
		return nil, fmt.Errorf("controller %d not registered yet", cid)
	}
	return b.pool.Controller(bi.Addr)
}

// heartbeatLoop reports liveness to the active controller.
func (b *Broker) heartbeatLoop() {
	interval := b.cfg.Controller.HeartbeatInterval
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		}
		cli, err := b.controllerClient()
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(b.ctx, interval*2)
		_, err = cli.BrokerHeartbeat(ctx, &pb.BrokerHeartbeatRequest{
			BrokerId: b.cfg.Broker.ID, Addr: b.cfg.Broker.Addr, RaftAddr: b.cfg.Broker.RaftAddr,
		})
		cancel()
		if err != nil {
			b.log.Debug("controller heartbeat failed", "err", err)
		}
	}
}

func (b *Broker) alterISR(ctx context.Context, topic string, partition, leaderEpoch int32, isr []int32) error {
	cli, err := b.controllerClient()
	if err != nil {
		return err
	}
	resp, err := cli.AlterISR(ctx, &pb.AlterISRRequest{
		Topic: topic, Partition: partition, LeaderId: b.cfg.Broker.ID, LeaderEpoch: leaderEpoch, NewIsr: isr,
	})
	if err != nil {
		return err
	}
	if resp.Code != pb.ErrorCode_OK {
		return &rpc.CodeError{Code: resp.Code}
	}
	return nil
}
