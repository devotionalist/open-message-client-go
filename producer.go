package om

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

// ProducerOptions is retained for API compatibility. Partition routing is done by Proxy.
type ProducerOptions struct {
	RoutingMode   MessageRoutingMode
	CustomRouter  MessageRouter
	NumPartitions int
}

// Producer publishes to a logical topic over a single Proxy session (design/14).
type Producer struct {
	logical string
	writers []*topicWriter
}

type batchWaiter struct {
	seq     uint64
	header  MessageHeader
	payload []byte
	res     chan batchOutcome
}

type batchOutcome struct {
	id  MessageID
	err error
}

// topicWriter is one physical-topic wire producer.
type topicWriter struct {
	c          *Client
	topic      string
	name       string
	id         uint64
	idempotent      bool
	requireExisting bool
	seq             atomic.Uint64
	pending    chan struct{}
	batching   bool
	maxMsgs    int
	maxBytes   int
	linger     time.Duration

	batchMu    sync.Mutex
	batchBuf   []batchWaiter
	batchBytes int
	batchTimer *time.Timer
	flushing   bool
}

func (c *Client) openTopicWriter(ctx context.Context, topic, name string, idempotent bool) (*topicWriter, error) {
	return c.openTopicWriterExisting(ctx, topic, name, idempotent, false)
}

func (c *Client) openTopicWriterExisting(ctx context.Context, topic, name string, idempotent, requireExisting bool) (*topicWriter, error) {
	pid := c.producerIDGen.Add(1)
	var last error
	deadline := c.retryDeadline()
	for i := 0; c.retryPending(deadline); i++ {
		body, _ := wire.EncodeBody(wire.ProducerBody{
			Topic: topic, ProducerName: name, ProducerID: pid, EnableIdempotency: idempotent,
			RequireExisting: requireExisting,
		})
		fr, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeProducer, Body: body}, nil)
		if err != nil {
			last = err
			time.Sleep(retryBackoff(i))
			continue
		}
		if fr.Header.BrokerErr.Retryable() {
			last = fmt.Errorf("%s", fr.Header.BrokerErr)
			if fr.Header.BrokerErr == wire.NotOwner {
				c.connDead.Store(true)
				_ = c.reconnectAndRestore(ctx)
			}
			time.Sleep(retryBackoff(i))
			continue
		}
		if fr.Header.BrokerErr != "" && fr.Header.BrokerErr != wire.OK {
			return nil, fmt.Errorf("producer: %s", fr.Header.BrokerErr)
		}
		sb, _ := wire.DecodeBody[wire.ProducerSuccessBody](fr.Header)
		id := sb.ProducerID
		if id == 0 {
			id = pid
		}
		w := &topicWriter{
			c: c, topic: topic, name: name, id: id,
			idempotent: idempotent, requireExisting: requireExisting,
			pending: make(chan struct{}, c.cfg.MaxPending),
			batching: c.cfg.batching(), maxMsgs: c.cfg.BatchMaxMessages,
			maxBytes: c.cfg.BatchMaxBytes, linger: c.cfg.BatchLinger,
		}
		c.rememberProducer(w)
		return w, nil
	}
	return nil, last
}

// Send publishes one message without a routing key.
func (p *topicWriter) Send(ctx context.Context, payload []byte) (MessageID, error) {
	return p.SendKeyed(ctx, "", payload)
}

// SendKeyed publishes with optional partitionKey (Proxy routes; keyed skips local batching).
func (p *topicWriter) SendKeyed(ctx context.Context, key string, payload []byte) (MessageID, error) {
	return p.SendHeader(ctx, MessageHeader{PartitionKey: key}, payload)
}

// SendHeader publishes payload with a durable message header.
//
// Steps: keyed messages (non-empty partitionKey) or batching-off use a single Send;
// otherwise the message joins the linger BatchSend buffer with its per-message header.
func (p *topicWriter) SendHeader(ctx context.Context, hdr MessageHeader, payload []byte) (MessageID, error) {
	if hdr.PartitionKey != "" || !p.batching {
		return p.sendOne(ctx, hdr, payload)
	}
	res := make(chan batchOutcome, 1)
	seq := p.seq.Add(1)
	p.batchMu.Lock()
	p.batchBuf = append(p.batchBuf, batchWaiter{seq: seq, header: hdr, payload: append([]byte(nil), payload...), res: res})
	p.batchBytes += len(payload)
	full := len(p.batchBuf) >= p.maxMsgs ||
		(p.maxBytes > 0 && p.batchBytes >= p.maxBytes)
	if full {
		p.armFlushLocked()
	} else if p.linger > 0 && p.batchTimer == nil && !p.flushing {
		p.batchTimer = time.AfterFunc(p.linger, func() {
			p.batchMu.Lock()
			p.armFlushLocked()
			p.batchMu.Unlock()
		})
	}
	p.batchMu.Unlock()

	select {
	case <-ctx.Done():
		return MessageID{}, ctx.Err()
	case out := <-res:
		return out.id, out.err
	}
}

// Flush sends any linger-buffered messages immediately (no-op when batching is off).
func (p *topicWriter) Flush() {
	if !p.batching {
		return
	}
	p.batchMu.Lock()
	p.armFlushLocked()
	p.batchMu.Unlock()
}

// armFlushLocked takes the current batch buffer and starts an async BatchSend flush.
// Caller must hold batchMu.
func (p *topicWriter) armFlushLocked() {
	if p.batchTimer != nil {
		p.batchTimer.Stop()
		p.batchTimer = nil
	}
	if len(p.batchBuf) == 0 || p.flushing {
		return
	}
	items := p.batchBuf
	p.batchBuf = nil
	p.batchBytes = 0
	p.flushing = true
	go p.flushBatch(items)
}

func (p *topicWriter) flushBatch(items []batchWaiter) {
	defer func() {
		p.batchMu.Lock()
		p.flushing = false
		if len(p.batchBuf) > 0 {
			full := len(p.batchBuf) >= p.maxMsgs ||
				(p.maxBytes > 0 && p.batchBytes >= p.maxBytes)
			if full || p.linger == 0 {
				p.armFlushLocked()
			} else if p.batchTimer == nil {
				p.batchTimer = time.AfterFunc(p.linger, func() {
					p.batchMu.Lock()
					p.armFlushLocked()
					p.batchMu.Unlock()
				})
			}
		}
		p.batchMu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), p.c.cfg.RetryTimeout)
	defer cancel()
	select {
	case p.pending <- struct{}{}:
		defer func() { <-p.pending }()
	case <-ctx.Done():
		for _, it := range items {
			it.res <- batchOutcome{err: ctx.Err()}
		}
		return
	}

	results, err := p.batchSendRoundTrip(ctx, items)
	if err != nil {
		for _, it := range items {
			it.res <- batchOutcome{err: err}
		}
		return
	}
	bySeq := make(map[uint64]wire.BatchSendResult, len(results))
	for _, r := range results {
		bySeq[r.SequenceID] = r
	}
	for i, it := range items {
		if r, ok := bySeq[it.seq]; ok {
			it.res <- batchOutcome{id: MessageID{LedgerID: r.LedgerID, EntryID: r.EntryID, BatchIndex: r.BatchIndex}}
		} else {
			it.res <- batchOutcome{id: MessageID{BatchIndex: uint32(i)}, err: fmt.Errorf("batch: missing result for seq %d", it.seq)}
		}
	}
}

func (p *topicWriter) batchSendRoundTrip(ctx context.Context, items []batchWaiter) ([]wire.BatchSendResult, error) {
	var last error
	deadline := p.c.retryDeadline()
	for attempt := 0; p.c.retryPending(deadline); attempt++ {
		msgs := make([]wire.BatchSendItem, len(items))
		bodies := make([][]byte, len(items))
		for i, it := range items {
			msgs[i] = wire.BatchSendItem{
				SequenceID:   it.seq,
				PayloadLen:   uint32(len(it.payload)),
				PartitionKey: it.header.PartitionKey,
				OrderingKey:  it.header.OrderingKey,
				Properties:   it.header.Properties,
			}
			bodies[i] = it.payload
		}
		h, payload, err := wire.BatchSendFrame(p.id, msgs, bodies)
		if err != nil {
			return nil, err
		}
		fr, err := p.c.roundTrip(ctx, h, payload)
		if err != nil {
			last = err
			time.Sleep(retryBackoff(attempt))
			continue
		}
		if fr.Header.Type == wire.TypeBatchSendReceipt {
			rb, _ := wire.DecodeBody[wire.BatchSendReceiptBody](fr.Header)
			return rb.Results, nil
		}
		eb, _ := wire.DecodeBody[wire.BatchSendErrorBody](fr.Header)
		code := eb.Code
		if code == "" {
			code = fr.Header.BrokerErr
		}
		if code.Retryable() {
			last = fmt.Errorf("%s: %s", code, eb.Message)
			if code == wire.NotOwner {
				p.c.connDead.Store(true)
				_ = p.c.reconnectAndRestore(ctx)
			}
			time.Sleep(retryBackoff(attempt))
			continue
		}
		return nil, fmt.Errorf("batch send: %s %s", code, eb.Message)
	}
	return nil, last
}

func (p *topicWriter) sendOne(ctx context.Context, hdr MessageHeader, payload []byte) (MessageID, error) {
	select {
	case p.pending <- struct{}{}:
		defer func() { <-p.pending }()
	case <-ctx.Done():
		return MessageID{}, ctx.Err()
	}
	seq := p.seq.Add(1)
	var last error
	deadline := p.c.retryDeadline()
	for i := 0; p.c.retryPending(deadline); i++ {
		body, _ := wire.EncodeBody(wire.SendBody{
			ProducerID:   p.id,
			SequenceID:   seq,
			PartitionKey: hdr.PartitionKey,
			OrderingKey:  hdr.OrderingKey,
			Properties:   hdr.Properties,
		})
		fr, err := p.c.roundTrip(ctx, wire.Header{Type: wire.TypeSend, Body: body}, payload)
		if err != nil {
			last = err
			time.Sleep(retryBackoff(i))
			continue
		}
		if fr.Header.Type == wire.TypeSendReceipt {
			rb, _ := wire.DecodeBody[wire.SendReceiptBody](fr.Header)
			return MessageID{LedgerID: rb.LedgerID, EntryID: rb.EntryID}, nil
		}
		eb, _ := wire.DecodeBody[wire.SendErrorBody](fr.Header)
		if eb.Code.Retryable() || fr.Header.BrokerErr.Retryable() {
			last = fmt.Errorf("%s: %s", eb.Code, eb.Message)
			if eb.Code == wire.NotOwner || fr.Header.BrokerErr == wire.NotOwner {
				p.c.connDead.Store(true)
				_ = p.c.reconnectAndRestore(ctx)
			}
			time.Sleep(retryBackoff(i))
			continue
		}
		return MessageID{}, fmt.Errorf("send: %s %s", eb.Code, eb.Message)
	}
	return MessageID{}, last
}

// CreateProducer opens a producer on a logical topic via Proxy (design/14).
//
// Steps:
// 1. Open one wire Producer on the logical name (Proxy fans out to physical partitions).
// 2. Ignore client-side NumPartitions / CustomRouter for the data path (routing is Proxy-side).
func (c *Client) CreateProducer(
	ctx context.Context,
	topic, name string,
	idempotent bool,
	opts *ProducerOptions,
) (*Producer, error) {
	_ = opts // retained for API compat; partition routing lives in Proxy
	w, err := c.openTopicWriter(ctx, topic, name, idempotent)
	if err != nil {
		return nil, err
	}
	return &Producer{logical: topic, writers: []*topicWriter{w}}, nil
}

// NumPartitions returns 1 for the client session (Proxy owns physical N).
func (p *Producer) NumPartitions() int {
	if len(p.writers) == 0 {
		return 0
	}
	return 1
}

// Send publishes without a routing key (Proxy RR / sticky).
func (p *Producer) Send(ctx context.Context, payload []byte) (MessageID, error) {
	return p.SendWithKey(ctx, "", payload)
}

// SendWithKey sets partitionKey on the wire; Proxy hashes to a physical partition.
func (p *Producer) SendWithKey(ctx context.Context, key string, payload []byte) (MessageID, error) {
	return p.SendWithHeader(ctx, MessageHeader{PartitionKey: key}, payload)
}

// SendWithHeader publishes payload with partitionKey / orderingKey / properties.
// The header is persisted and returned on consume / redelivery / DLQ.
func (p *Producer) SendWithHeader(ctx context.Context, hdr MessageHeader, payload []byte) (MessageID, error) {
	if len(p.writers) == 0 {
		return MessageID{}, fmt.Errorf("producer closed")
	}
	return p.writers[0].SendHeader(ctx, hdr, payload)
}

// Flush drains linger buffers.
func (p *Producer) Flush() {
	for _, w := range p.writers {
		w.Flush()
	}
}

// Close sends CloseProducer for this producer and drops the local writer.
//
// Steps: flush linger buffer → CloseProducer on the Client session → clear writers.
// The Client TCP stays open for other producers/consumers.
func (p *Producer) Close() {
	p.Flush()
	ctx := context.Background()
	for _, w := range p.writers {
		_ = w.c.closeProducerWire(ctx, w.id)
	}
	p.writers = nil
}
