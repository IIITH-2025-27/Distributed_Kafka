package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// ProducerConfig configures a Producer.
type ProducerConfig struct {
	Brokers         string
	Acks            int32         // -1 (all ISR, default) or 1 (leader only)
	BatchSize       int           // max records per request
	Linger          time.Duration // wait this long to fill a batch
	BufferSize      int           // pending records per partition before Send blocks
	RequestTimeout  time.Duration
	DeliveryTimeout time.Duration // give up on a batch after this long
	RetryBackoff    time.Duration
	MaxBackoff      time.Duration
	// DisableIdempotence turns off producer ids and sequence numbers. By
	// default every producer is idempotent, so a batch retried after a lost
	// acknowledgement (timeout, leader change) is not appended twice.
	DisableIdempotence bool
	Logger             *slog.Logger
	Metrics            *metrics.Registry
}

func (c *ProducerConfig) defaults() {
	if c.Acks == 0 {
		c.Acks = -1
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 200
	}
	if c.Linger <= 0 {
		c.Linger = 5 * time.Millisecond
	}
	if c.BufferSize <= 0 {
		c.BufferSize = 5000
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if c.DeliveryTimeout <= 0 {
		c.DeliveryTimeout = 2 * time.Minute
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 50 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 2 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = metrics.Default
	}
}

// RecordMetadata describes an acknowledged record.
type RecordMetadata struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Callback receives the result of one Send.
type Callback func(RecordMetadata, error)

type pending struct {
	key, value []byte
	cb         Callback
}

type batcher struct {
	topic     string
	partition int32
	ch        chan pending
	nextSeq   int64 // next sequence number for this partition (idempotence)
}

// Producer sends records to partition leaders. Records with the same key go
// to the same partition (hash(key) % N) and, because each partition has one
// batch in flight at a time, stay in order (FR-2).
type Producer struct {
	cfg     ProducerConfig
	cluster *Cluster
	ctx     context.Context
	cancel  context.CancelFunc

	mu       sync.Mutex
	batchers map[string]*batcher
	rr       atomic.Uint64
	inflight sync.WaitGroup
	wg       sync.WaitGroup

	// Throttled counts batches that were delayed by broker backpressure.
	Throttled atomic.Int64
	// Duplicates counts records the broker reported as already appended
	// (retries that idempotence prevented from being written twice).
	Duplicates atomic.Int64

	producerID int64
}

// NewProducer creates a producer.
func NewProducer(cfg ProducerConfig) *Producer {
	cfg.defaults()
	ctx, cancel := context.WithCancel(context.Background())
	p := &Producer{cfg: cfg, cluster: NewCluster(cfg.Brokers), ctx: ctx, cancel: cancel,
		batchers: map[string]*batcher{}}
	if !cfg.DisableIdempotence {
		p.producerID = newProducerID()
	}
	return p
}

// newProducerID returns a random positive 62-bit id. It must come from a
// cryptographic source: producers that share an id would have each other's
// records de-duplicated, i.e. silently dropped, by the brokers.
func newProducerID() int64 {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		panic(err)
	}
	return int64(binary.BigEndian.Uint64(b[:])>>2) + 1
}

// ProducerID returns the idempotent producer id (0 when disabled).
func (p *Producer) ProducerID() int64 { return p.producerID }

// Cluster exposes the producer's metadata cache.
func (p *Producer) Cluster() *Cluster { return p.cluster }

func partitionFor(key []byte, n int32) int32 {
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(n))
}

// Send queues a record. It blocks while the partition's buffer is full,
// which is client-side backpressure. cb is called once with the result.
func (p *Producer) Send(ctx context.Context, topic string, key, value []byte, cb Callback) error {
	n, err := p.cluster.Partitions(ctx, topic)
	if err != nil {
		return err
	}
	var part int32
	if len(key) > 0 {
		part = partitionFor(key, n)
	} else {
		part = int32(p.rr.Add(1) % uint64(n))
	}
	b := p.batcherFor(topic, part)
	p.inflight.Add(1)
	select {
	case b.ch <- pending{key: key, value: value, cb: cb}:
		return nil
	case <-ctx.Done():
		p.inflight.Done()
		return ctx.Err()
	case <-p.ctx.Done():
		p.inflight.Done()
		return errors.New("producer closed")
	}
}

// SendSync sends one record and waits for its acknowledgement.
func (p *Producer) SendSync(ctx context.Context, topic string, key, value []byte) (RecordMetadata, error) {
	type result struct {
		md  RecordMetadata
		err error
	}
	ch := make(chan result, 1)
	if err := p.Send(ctx, topic, key, value, func(md RecordMetadata, err error) { ch <- result{md, err} }); err != nil {
		return RecordMetadata{}, err
	}
	select {
	case r := <-ch:
		return r.md, r.err
	case <-ctx.Done():
		return RecordMetadata{}, ctx.Err()
	}
}

func (p *Producer) batcherFor(topic string, partition int32) *batcher {
	key := fmt.Sprintf("%s/%d", topic, partition)
	p.mu.Lock()
	defer p.mu.Unlock()
	if b, ok := p.batchers[key]; ok {
		return b
	}
	b := &batcher{topic: topic, partition: partition, ch: make(chan pending, p.cfg.BufferSize)}
	p.batchers[key] = b
	p.wg.Add(1)
	go p.runBatcher(b)
	return b
}

func (p *Producer) runBatcher(b *batcher) {
	defer p.wg.Done()
	for {
		var batch []pending
		select {
		case <-p.ctx.Done():
			return
		case first := <-b.ch:
			batch = append(batch, first)
		}
		linger := time.NewTimer(p.cfg.Linger)
	fill:
		for len(batch) < p.cfg.BatchSize {
			select {
			case r := <-b.ch:
				batch = append(batch, r)
			case <-linger.C:
				break fill
			}
		}
		linger.Stop()
		base, err := p.sendBatch(b, batch)
		for i, r := range batch {
			md := RecordMetadata{Topic: b.topic, Partition: b.partition, Offset: -1}
			if err == nil {
				md.Offset = base + int64(i)
			}
			if r.cb != nil {
				r.cb(md, err)
			}
			p.inflight.Done()
		}
	}
}

// sendBatch delivers one batch, retrying on leader changes and backing off
// exponentially (with jitter) when the broker reports backpressure (FR-23).
func (p *Producer) sendBatch(b *batcher, batch []pending) (int64, error) {
	recs := make([]*pb.Record, len(batch))
	now := time.Now().UnixMilli()
	for i, r := range batch {
		recs[i] = &pb.Record{Key: r.key, Value: r.value, Timestamp: now}
	}
	req := &pb.ProduceRequest{Topic: b.topic, Partition: b.partition, Records: recs, Acks: p.cfg.Acks,
		TimeoutMs: p.cfg.RequestTimeout.Milliseconds()}
	if p.producerID != 0 {
		// The sequence numbers are fixed before the first attempt, so every
		// retry of this batch carries the same ones.
		req.ProducerId = p.producerID
		req.BaseSequence = b.nextSeq
		b.nextSeq += int64(len(batch))
	}
	deadline := time.Now().Add(p.cfg.DeliveryTimeout)
	backoff := p.cfg.RetryBackoff
	m := p.cfg.Metrics
	var lastErr error
	for attempt := 0; time.Now().Before(deadline); attempt++ {
		if p.ctx.Err() != nil {
			return -1, errors.New("producer closed")
		}
		wait := backoff
		addr, err := p.cluster.Leader(p.ctx, b.topic, b.partition)
		if err == nil {
			var cli pb.BrokerClient
			cli, err = p.cluster.Pool.Broker(addr)
			if err == nil {
				ctx, cancel := context.WithTimeout(p.ctx, p.cfg.RequestTimeout+2*time.Second)
				var resp *pb.ProduceResponse
				resp, err = cli.Produce(ctx, req)
				cancel()
				if err == nil {
					switch resp.Code {
					case pb.ErrorCode_OK:
						m.Counter("producer_records_acked").Add(int64(len(batch)))
						if resp.Duplicate {
							p.Duplicates.Add(int64(len(batch)))
							m.Counter("producer_duplicate_acks").Add(int64(len(batch)))
						}
						return resp.BaseOffset, nil
					case pb.ErrorCode_ERR_BACKPRESSURE:
						p.Throttled.Add(1)
						m.Counter("producer_backpressure").Inc()
						if ra := time.Duration(resp.RetryAfterMs) * time.Millisecond; ra > wait {
							wait = ra
						}
						err = fmt.Errorf("backpressure")
					case pb.ErrorCode_NOT_LEADER, pb.ErrorCode_UNKNOWN_TOPIC:
						p.cluster.Refresh(p.ctx)
						err = fmt.Errorf("%s", resp.Code)
					default:
						err = fmt.Errorf("%s %s", resp.Code, resp.Message)
					}
				} else {
					p.cluster.Refresh(p.ctx)
				}
			}
		} else {
			p.cluster.Refresh(p.ctx)
		}
		lastErr = err
		m.Counter("producer_retries").Inc()
		jitter := time.Duration(rand.Int63n(int64(wait)/2 + 1))
		if !sleepCtx(p.ctx, wait+jitter) {
			return -1, errors.New("producer closed")
		}
		backoff *= 2
		if backoff > p.cfg.MaxBackoff {
			backoff = p.cfg.MaxBackoff
		}
	}
	return -1, fmt.Errorf("delivery timed out: %v", lastErr)
}

// Flush waits until every sent record has been acknowledged or failed.
func (p *Producer) Flush() { p.inflight.Wait() }

// Close flushes and stops the producer.
func (p *Producer) Close() {
	p.Flush()
	p.cancel()
	p.wg.Wait()
	p.cluster.Close()
}
