package om

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

// Config for the application-facing SDK.
type Config struct {
	// ServiceURL must be the Proxy absolute address (om://host:port or bare host:port).
	// User apps must not dial Broker data-plane ports and do not set an Admin URL.
	ServiceURL     string
	AuthToken      string
	MaxPending     int
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	MaxRetries     int
	// RetryTimeout caps how long Send/Subscribe/Ack retry retryable failures (default 45s).
	RetryTimeout  time.Duration
	ClientVersion string
	// DisableBatching forces single Send frames. Default false → BatchSend is on.
	DisableBatching bool
	// BatchLinger is the auto-flush window when batching (default 10ms).
	BatchLinger time.Duration
	// BatchMaxMessages caps messages per BatchSend (Pulsar default 1000 when batching).
	BatchMaxMessages int
	// BatchMaxBytes caps total payload bytes per BatchSend (Pulsar default 128 KiB).
	// `0` is replaced with that default when batching is on.
	BatchMaxBytes int
}

const defaultBatchLinger = 10 * time.Millisecond
const defaultBatchMaxMessages = 1000
const defaultBatchMaxBytes = 128 * 1024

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
	if c.RetryTimeout == 0 {
		c.RetryTimeout = 45 * time.Second
	}
	if c.ClientVersion == "" {
		c.ClientVersion = "open-message-client-go/0.1"
	}
	if !c.DisableBatching {
		if c.BatchLinger == 0 {
			c.BatchLinger = defaultBatchLinger
		}
		if c.BatchMaxMessages <= 0 {
			c.BatchMaxMessages = defaultBatchMaxMessages
		}
		if c.BatchMaxBytes <= 0 {
			c.BatchMaxBytes = defaultBatchMaxBytes
		}
	}
	c.ServiceURL = dialAddr(c.ServiceURL)
}

func (c *Config) batching() bool {
	return !c.DisableBatching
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

// consumerInboxSize is the per-consumer Message queue depth on one Client session
// (Pulsar `receiverQueueSize` default).
const consumerInboxSize = 1000

// Client is the open-message SDK entrypoint.
type Client struct {
	cfg  Config
	conn net.Conn
	mu   sync.Mutex
	req  atomic.Uint64
	// Pulsar-style: client-generated producer/consumer ids (unique within this Client).
	producerIDGen atomic.Uint64
	consumerIDGen atomic.Uint64
	wait          map[uint64]chan wire.Frame
	inboxMu       sync.Mutex
	// inboxes maps consumerId → Message frames for that consumer on this connection.
	inboxes map[uint64]chan wire.Frame
	closed  chan struct{}
	// proxyURL is the original Proxy address; reconnect always returns here.
	proxyURL      string
	liveMu        sync.Mutex
	liveProducers map[uint64]*producerReg
	liveConsumers map[uint64]*consumerReg
	connDead      atomic.Bool
	connGen       atomic.Uint64
	reconnectMu   sync.Mutex
	restoring     atomic.Bool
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
		wait:          map[uint64]chan wire.Frame{},
		inboxes:       map[uint64]chan wire.Frame{},
		closed:        make(chan struct{}),
		proxyURL:      cfg.ServiceURL,
		liveProducers: map[uint64]*producerReg{},
		liveConsumers: map[uint64]*consumerReg{},
	}
	c.connGen.Store(1)
	go c.readLoop(1)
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

func (c *Client) readLoop(gen uint64) {
	for {
		c.mu.Lock()
		conn := c.conn
		c.mu.Unlock()
		fr, err := wire.Decode(conn)
		if err != nil {
			if c.connGen.Load() == gen {
				c.connDead.Store(true)
				go c.recoverLoop()
			}
			return
		}
		if fr.Header.Type == wire.TypeMessage {
			if !c.deliverMessage(fr) {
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
	if err := c.ensureSession(ctx); err != nil {
		return wire.Frame{}, err
	}
	fr, err := c.roundTripOnce(ctx, h, payload)
	if err == nil {
		return fr, nil
	}
	if c.restoring.Load() {
		return wire.Frame{}, err
	}
	c.connDead.Store(true)
	if rerr := c.ensureSession(ctx); rerr != nil {
		return wire.Frame{}, err
	}
	return c.roundTripOnce(ctx, h, payload)
}

func (c *Client) roundTripOnce(ctx context.Context, h wire.Header, payload []byte) (wire.Frame, error) {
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

// registerConsumer allocates the Message queue for consumerId on this connection.
//
// Steps:
// 1. Create a bounded inbox when id is new.
// 2. Return the existing inbox when id is already registered (Subscribe retry).
//
// Call this before sending Subscribe so a Message that arrives with SubscribeSuccess
// cannot land before the queue exists.
func (c *Client) registerConsumer(id uint64) chan wire.Frame {
	c.inboxMu.Lock()
	defer c.inboxMu.Unlock()
	if ch, ok := c.inboxes[id]; ok {
		return ch
	}
	ch := make(chan wire.Frame, consumerInboxSize)
	c.inboxes[id] = ch
	return ch
}

// rebindConsumer moves the Message queue from oldID to newID when the broker echoes a different id.
//
// Steps: if ids match or newID is 0, return; otherwise point newID at the old inbox and drop oldID.
func (c *Client) rebindConsumer(oldID, newID uint64) {
	if newID == 0 || newID == oldID {
		return
	}
	c.inboxMu.Lock()
	defer c.inboxMu.Unlock()
	ch, ok := c.inboxes[oldID]
	if !ok {
		return
	}
	delete(c.inboxes, oldID)
	c.inboxes[newID] = ch
}

// unregisterConsumer drops the Message queue for consumerId after Subscribe fails or the consumer closes.
func (c *Client) unregisterConsumer(id uint64) {
	c.inboxMu.Lock()
	delete(c.inboxes, id)
	c.inboxMu.Unlock()
}

// deliverMessage routes one Message frame to the inbox registered for body.consumerId.
//
// Steps:
// 1. Decode consumerId from the frame body.
// 2. Look up that consumer's inbox; drop the frame when no consumer is registered.
// 3. Block until the inbox accepts the frame or the Client is closed.
//
// Returns false when the Client is closed so the read loop can exit.
func (c *Client) deliverMessage(fr wire.Frame) bool {
	mb, _ := wire.DecodeBody[wire.MessageBody](fr.Header)
	c.inboxMu.Lock()
	ch := c.inboxes[mb.ConsumerID]
	c.inboxMu.Unlock()
	if ch == nil {
		return true
	}
	select {
	case ch <- fr:
		return true
	case <-c.closed:
		return false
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

// reconnect dials addr, replaces the TCP session, and completes Connect.
// Callers that need producer/consumer restore must use reconnectAndRestore.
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
	gen := c.connGen.Add(1)
	c.connDead.Store(false)
	go c.readLoop(gen)
	body, _ := wire.EncodeBody(wire.ConnectBody{
		ProtocolVersion: 1,
		ClientVersion:   c.cfg.ClientVersion,
		AuthToken:       c.cfg.AuthToken,
	})
	_, err = c.roundTripOnce(ctx, wire.Header{Type: wire.TypeConnect, Body: body}, nil)
	if err != nil {
		c.connDead.Store(true)
	}
	return err
}

func retryBackoff(attempt int) time.Duration {
	d := time.Duration(attempt+1) * 100 * time.Millisecond
	if d > 2*time.Second {
		return 2 * time.Second
	}
	return d
}

func (c *Client) retryDeadline() time.Time {
	return time.Now().Add(c.cfg.RetryTimeout)
}

func (c *Client) retryPending(deadline time.Time) bool {
	return time.Now().Before(deadline)
}

// recoverLoop restores the Proxy session after the read loop marks it dead.
//
// Steps:
// 1. Exit when the Client is closed or the session is live again.
// 2. Call reconnectAndRestore; on failure sleep with backoff and retry until restore succeeds.
//
// Background restore continues for the Client lifetime so a consume-only Receive can resume after a rolling restart. User-facing Send/Subscribe/Ack still bound retries with RetryTimeout.
func (c *Client) recoverLoop() {
	ctx := context.Background()
	for attempt := 0; ; attempt++ {
		select {
		case <-c.closed:
			return
		default:
		}
		if !c.connDead.Load() {
			return
		}
		if err := c.reconnectAndRestore(ctx); err == nil {
			return
		}
		time.Sleep(retryBackoff(attempt))
	}
}

// MessageHeader is the durable header carried with a business message (design 21 §4.2.1).
// Frame requestId is hop-local and is not part of this header.
type MessageHeader struct {
	PartitionKey string
	OrderingKey  string
	Properties   map[string]string
}

// Message is a delivered payload with MessageID (ledgerId, entryId[, batchIndex]).
type Message struct {
	LedgerID    uint64
	EntryID     uint64
	BatchIndex  uint32
	HasBatch    bool
	NumMessages uint32
	Payload     []byte
	// Header is the persisted message header (empty when the producer sent none).
	Header MessageHeader
	// Topic is the physical topic that delivered this message.
	Topic string
	// Partition is the shard index within the logical topic (0 when single-shard).
	Partition int
	// Redelivery is the Broker count after Nack / ackTimeout (0 on first delivery).
	Redelivery uint32
}

// DeadLetterPolicy enables client-side DLQ (off when nil / unused).
//
// Topic and Subscription are required. Topic must already exist; the SDK Subscribes
// it first so a durable cursor remains, then writes overflow there.
type DeadLetterPolicy struct {
	Topic             string
	Subscription      string
	MaxRedeliverCount uint32
}

const defaultMaxRedeliverCount uint32 = 16

func (p *DeadLetterPolicy) maxRedeliver() uint32 {
	if p == nil || p.MaxRedeliverCount == 0 {
		return defaultMaxRedeliverCount
	}
	return p.MaxRedeliverCount
}
