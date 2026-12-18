package om

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

// Config for the application-facing SDK.
type Config struct {
	// ServiceURL is Proxy (prod) or Broker (dev). Prefer absolute om://host:port; bare host:port also ok.
	ServiceURL     string
	AuthToken      string
	MaxPending     int
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	MaxRetries     int
	ClientVersion  string
	// BatchLinger >0 enables auto BatchSend coalesce (N messages → one ledger entry).
	BatchLinger time.Duration
	// BatchMaxMessages caps messages per BatchSend (default 32 when batching).
	BatchMaxMessages int
	// BatchMaxBytes caps total payload bytes per BatchSend (0 = unlimited).
	BatchMaxBytes int
}

func (c *Config) defaults() {
	if c.MaxPending == 0 {
		c.MaxPending = 1000
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if c.MaxRetries == 0 {
		c.MaxRetries = 8
	}
	if c.ClientVersion == "" {
		c.ClientVersion = "open-message-client-go/0.1"
	}
	if c.batching() && c.BatchMaxMessages <= 0 {
		c.BatchMaxMessages = 32
	}
	c.ServiceURL = dialAddr(c.ServiceURL)
}

func (c *Config) batching() bool {
	return c.BatchLinger > 0 || c.BatchMaxMessages > 1
}

// MessageID is the durable identity of a produced or consumed message.
type MessageID struct {
	LedgerID   uint64
	EntryID    uint64
	BatchIndex uint32
}

// dialAddr normalizes ServiceURL / Lookup brokerUrl to a TCP dial target.
func dialAddr(raw string) string {
	s := strings.TrimSpace(raw)
	for _, p := range []string{"om://", "OM://", "tcp://", "TCP://"} {
		if strings.HasPrefix(s, p) {
			s = s[len(p):]
			break
		}
	}
	return strings.TrimSuffix(s, "/")
}

// Client is the open-message SDK entrypoint.
type Client struct {
	cfg    Config
	conn   net.Conn
	mu     sync.Mutex
	req    atomic.Uint64
	// Pulsar-style: client-generated producer/consumer ids (unique within this Client).
	producerIDGen atomic.Uint64
	consumerIDGen atomic.Uint64
	wait   map[uint64]chan wire.Frame
	inbox  chan wire.Frame
	closed chan struct{}
}

// Connect dials ServiceURL and completes Connect handshake.
func Connect(ctx context.Context, cfg Config) (*Client, error) {
	cfg.defaults()
	if cfg.ServiceURL == "" {
		return nil, errors.New("ServiceURL required (Proxy host:port)")
	}
	d := net.Dialer{Timeout: cfg.DialTimeout}
	conn, err := d.DialContext(ctx, "tcp", cfg.ServiceURL)
	if err != nil {
		return nil, err
	}
	c := &Client{
		cfg: cfg, conn: conn,
		wait:   map[uint64]chan wire.Frame{},
		inbox:  make(chan wire.Frame, 256),
		closed: make(chan struct{}),
	}
	go c.readLoop()
	body, _ := wire.EncodeBody(wire.ConnectBody{
		ProtocolVersion: 1,
		ClientVersion:   cfg.ClientVersion,
		AuthToken:       cfg.AuthToken,
	})
	fr, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeConnect, Body: body}, nil)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	if fr.Header.BrokerErr == wire.AuthFailed {
		_ = c.Close()
		return nil, errors.New("auth failed")
	}
	return c, nil
}

func (c *Client) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return c.conn.Close()
}

func (c *Client) readLoop() {
	for {
		fr, err := wire.Decode(c.conn)
		if err != nil {
			return
		}
		if fr.Header.Type == wire.TypeMessage {
			select {
			case c.inbox <- fr:
			case <-c.closed:
				return
			}
			continue
		}
		c.mu.Lock()
		ch, ok := c.wait[fr.Header.RequestID]
		c.mu.Unlock()
		if ok {
			select {
			case ch <- fr:
			default:
			}
		}
	}
}

func (c *Client) roundTrip(ctx context.Context, h wire.Header, payload []byte) (wire.Frame, error) {
	id := c.req.Add(1)
	h.RequestID = id
	ch := make(chan wire.Frame, 1)
	c.mu.Lock()
	c.wait[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.wait, id)
		c.mu.Unlock()
	}()
	buf, err := wire.Encode(h, payload)
	if err != nil {
		return wire.Frame{}, err
	}
	c.mu.Lock()
	_, err = c.conn.Write(buf)
	c.mu.Unlock()
	if err != nil {
		return wire.Frame{}, err
	}
	timer := time.NewTimer(c.cfg.RequestTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return wire.Frame{}, ctx.Err()
	case <-timer.C:
		return wire.Frame{}, context.DeadlineExceeded
	case fr := <-ch:
		return fr, nil
	}
}

func (c *Client) Lookup(ctx context.Context, topic string) (string, error) {
	body, _ := wire.EncodeBody(wire.LookupBody{Topic: topic})
	fr, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeLookup, Body: body}, nil)
	if err != nil {
		return "", err
	}
	rb, err := wire.DecodeBody[wire.LookupResponseBody](fr.Header)
	return rb.BrokerURL, err
}

func (c *Client) reconnect(ctx context.Context, addr string) error {
	addr = dialAddr(addr)
	d := net.Dialer{Timeout: c.cfg.DialTimeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	c.mu.Lock()
	_ = c.conn.Close()
	c.conn = conn
	c.cfg.ServiceURL = addr
	c.mu.Unlock()
	go c.readLoop()
	body, _ := wire.EncodeBody(wire.ConnectBody{
		ProtocolVersion: 1,
		ClientVersion:   c.cfg.ClientVersion,
		AuthToken:       c.cfg.AuthToken,
	})
	_, err = c.roundTrip(ctx, wire.Header{Type: wire.TypeConnect, Body: body}, nil)
	return err
}

type batchWaiter struct {
	seq     uint64
	payload []byte
	res     chan batchOutcome
}

type batchOutcome struct {
	id  MessageID
	err error
}

// Producer sends messages with optional idempotency and BatchSend linger.
type Producer struct {
	c          *Client
	topic      string
	name       string
	id         uint64
	idempotent bool
	seq        atomic.Uint64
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

func (c *Client) CreateProducer(ctx context.Context, topic, name string, idempotent bool) (*Producer, error) {
	pid := c.producerIDGen.Add(1)
	var last error
	for i := 0; i < c.cfg.MaxRetries; i++ {
		body, _ := wire.EncodeBody(wire.ProducerBody{
			Topic: topic, ProducerName: name, ProducerID: pid, EnableIdempotency: idempotent,
		})
		fr, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeProducer, Body: body}, nil)
		if err != nil {
			last = err
			time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
			continue
		}
		if fr.Header.BrokerErr.Retryable() {
			last = fmt.Errorf("%s", fr.Header.BrokerErr)
			if fr.Header.BrokerErr == wire.NotOwner {
				if url, lerr := c.Lookup(ctx, topic); lerr == nil && url != "" && url != c.cfg.ServiceURL {
					_ = c.reconnect(ctx, url)
				}
			}
			time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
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
		return &Producer{
			c: c, topic: topic, name: name, id: id,
			idempotent: idempotent, pending: make(chan struct{}, c.cfg.MaxPending),
			batching: c.cfg.batching(), maxMsgs: c.cfg.BatchMaxMessages,
			maxBytes: c.cfg.BatchMaxBytes, linger: c.cfg.BatchLinger,
		}, nil
	}
	return nil, last
}

// Send publishes one message. With BatchLinger / BatchMaxMessages set, messages are
// coalesced into BatchSend (one ledger entry) and MessageID.BatchIndex is set.
func (p *Producer) Send(ctx context.Context, payload []byte) (MessageID, error) {
	if !p.batching {
		return p.sendOne(ctx, payload)
	}
	res := make(chan batchOutcome, 1)
	seq := p.seq.Add(1)
	p.batchMu.Lock()
	p.batchBuf = append(p.batchBuf, batchWaiter{seq: seq, payload: append([]byte(nil), payload...), res: res})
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
func (p *Producer) Flush() {
	if !p.batching {
		return
	}
	p.batchMu.Lock()
	p.armFlushLocked()
	p.batchMu.Unlock()
}

// armFlushLocked takes the current batch buffer and starts an async BatchSend flush.
// Caller must hold batchMu.
func (p *Producer) armFlushLocked() {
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

func (p *Producer) flushBatch(items []batchWaiter) {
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

	ctx, cancel := context.WithTimeout(context.Background(), p.c.cfg.RequestTimeout)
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

func (p *Producer) batchSendRoundTrip(ctx context.Context, items []batchWaiter) ([]wire.BatchSendResult, error) {
	var last error
	for attempt := 0; attempt < p.c.cfg.MaxRetries; attempt++ {
		msgs := make([]wire.BatchSendItem, len(items))
		var payload []byte
		for i, it := range items {
			msgs[i] = wire.BatchSendItem{SequenceID: it.seq, PayloadLen: uint32(len(it.payload))}
			payload = append(payload, it.payload...)
		}
		body, _ := wire.EncodeBody(wire.BatchSendBody{ProducerID: p.id, Messages: msgs})
		fr, err := p.c.roundTrip(ctx, wire.Header{Type: wire.TypeBatchSend, Body: body}, payload)
		if err != nil {
			last = err
			time.Sleep(time.Duration(attempt+1) * 50 * time.Millisecond)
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
				if url, lerr := p.c.Lookup(ctx, p.topic); lerr == nil && url != "" {
					_ = p.c.reconnect(ctx, url)
					np, perr := p.c.CreateProducer(ctx, p.topic, p.name, p.idempotent)
					if perr == nil {
						p.id = np.id
					}
				}
			}
			time.Sleep(time.Duration(attempt+1) * 50 * time.Millisecond)
			continue
		}
		return nil, fmt.Errorf("batch send: %s %s", code, eb.Message)
	}
	return nil, last
}

func (p *Producer) sendOne(ctx context.Context, payload []byte) (MessageID, error) {
	select {
	case p.pending <- struct{}{}:
		defer func() { <-p.pending }()
	case <-ctx.Done():
		return MessageID{}, ctx.Err()
	}
	seq := p.seq.Add(1)
	var last error
	for i := 0; i < p.c.cfg.MaxRetries; i++ {
		body, _ := wire.EncodeBody(wire.SendBody{ProducerID: p.id, SequenceID: seq})
		fr, err := p.c.roundTrip(ctx, wire.Header{Type: wire.TypeSend, Body: body}, payload)
		if err != nil {
			last = err
			time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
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
				if url, lerr := p.c.Lookup(ctx, p.topic); lerr == nil && url != "" {
					_ = p.c.reconnect(ctx, url)
					np, perr := p.c.CreateProducer(ctx, p.topic, p.name, p.idempotent)
					if perr == nil {
						p.id = np.id
					}
				}
			}
			time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
			continue
		}
		return MessageID{}, fmt.Errorf("send: %s %s", eb.Code, eb.Message)
	}
	return MessageID{}, last
}

// Consumer receives messages with Flow permits.
type Consumer struct {
	c     *Client
	id    uint64
	topic string
	sub   string
}

func (c *Client) Subscribe(ctx context.Context, topic, sub, mode string) (*Consumer, error) {
	if mode == "" {
		mode = "Exclusive"
	}
	cid := c.consumerIDGen.Add(1)
	var last error
	for i := 0; i < c.cfg.MaxRetries; i++ {
		body, _ := wire.EncodeBody(wire.SubscribeBody{
			Topic: topic, Subscription: sub, Mode: mode, InitialPosition: "Earliest", ConsumerID: cid,
		})
		fr, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeSubscribe, Body: body}, nil)
		if err != nil {
			last = err
			time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
			continue
		}
		if fr.Header.BrokerErr.Retryable() {
			last = fmt.Errorf("subscribe: %s", fr.Header.BrokerErr)
			if fr.Header.BrokerErr == wire.NotOwner {
				if url, lerr := c.Lookup(ctx, topic); lerr == nil && url != "" && url != c.cfg.ServiceURL {
					_ = c.reconnect(ctx, url)
				}
			}
			time.Sleep(time.Duration(i+1) * 50 * time.Millisecond)
			continue
		}
		if fr.Header.BrokerErr != "" && fr.Header.BrokerErr != wire.OK {
			return nil, fmt.Errorf("subscribe: %s", fr.Header.BrokerErr)
		}
		sb, _ := wire.DecodeBody[wire.SubscribeSuccessBody](fr.Header)
		id := sb.ConsumerID
		if id == 0 {
			id = cid
		}
		return &Consumer{c: c, id: id, topic: topic, sub: sub}, nil
	}
	return nil, last
}

func (co *Consumer) Flow(ctx context.Context, permits int32) error {
	_ = ctx
	body, _ := wire.EncodeBody(wire.FlowBody{ConsumerID: co.id, Permits: permits})
	buf, err := wire.Encode(wire.Header{Type: wire.TypeFlow, RequestID: co.c.req.Add(1), Body: body}, nil)
	if err != nil {
		return err
	}
	co.c.mu.Lock()
	_, err = co.c.conn.Write(buf)
	co.c.mu.Unlock()
	return err
}

// Message is a delivered payload with MessageID (ledgerId, entryId[, batchIndex]).
type Message struct {
	LedgerID   uint64
	EntryID    uint64
	BatchIndex uint32
	HasBatch   bool
	Payload    []byte
}

func (co *Consumer) Receive(ctx context.Context) (Message, error) {
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case fr := <-co.c.inbox:
		mb, _ := wire.DecodeBody[wire.MessageBody](fr.Header)
		msg := Message{LedgerID: mb.LedgerID, EntryID: mb.EntryID, Payload: fr.Payload}
		if mb.BatchIndex != nil {
			msg.BatchIndex = *mb.BatchIndex
			msg.HasBatch = true
		}
		return msg, nil
	}
}

func (co *Consumer) AckCumulative(ctx context.Context, ledgerID uint64, entryID int64) error {
	body, _ := wire.EncodeBody(wire.AckBody{ConsumerID: co.id, Cumulative: &struct {
		LedgerID uint64 `json:"ledgerId"`
		EntryID  int64  `json:"entryId"`
	}{LedgerID: ledgerID, EntryID: entryID}})
	_, err := co.c.roundTrip(ctx, wire.Header{Type: wire.TypeAck, Body: body}, nil)
	return err
}
