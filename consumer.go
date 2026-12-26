package om

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

const (
	ackGroupTime        = 100 * time.Millisecond
	ackGroupMaxMessages = 1000
)

// Consumer receives from a logical topic. The client opens one wire session per
// physical shard and merges deliveries into a single Receive stream.
type Consumer struct {
	logical   string
	sub       string
	mode      string
	dlq       *DeadLetterPolicy
	dlqProd   *Producer
	clients   []*Client
	readers   []*topicReader
	inbox     chan inboxMsg
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closed    chan struct{}
	closeOnce sync.Once
	ackMu     sync.Mutex
	ackInd    []wire.AckIndividual
	ackCum    *Message
	ackOpened time.Time
}

type inboxMsg struct {
	msg Message
	err error
}

// topicReader is one physical-topic wire consumer.
type topicReader struct {
	c       *Client
	id      uint64
	topic   string
	sub     string
	inbox   <-chan wire.Frame
	mu      sync.Mutex
	pending []Message
}

func (c *Client) openTopicReader(ctx context.Context, topic, sub, mode string) (*topicReader, error) {
	return c.openTopicReaderExisting(ctx, topic, sub, mode, false)
}

func (c *Client) openTopicReaderExisting(ctx context.Context, topic, sub, mode string, requireExisting bool) (*topicReader, error) {
	if mode == "" {
		mode = "Exclusive"
	}
	cid := c.consumerIDGen.Add(1)
	inbox := c.registerConsumer(cid)
	var last error
	deadline := c.retryDeadline()
	for i := 0; c.retryPending(deadline); i++ {
		body, _ := wire.EncodeBody(wire.SubscribeBody{
			Topic: topic, Subscription: sub, Mode: mode, InitialPosition: "Earliest", ConsumerID: cid,
			RequireExisting: requireExisting,
		})
		fr, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeSubscribe, Body: body}, nil)
		if err != nil {
			last = err
			time.Sleep(retryBackoff(i))
			continue
		}
		if fr.Header.BrokerErr.Retryable() {
			last = fmt.Errorf("subscribe: %s", fr.Header.BrokerErr)
			if fr.Header.BrokerErr == wire.NotOwner {
				c.connDead.Store(true)
				_ = c.reconnectAndRestore(ctx)
			}
			time.Sleep(retryBackoff(i))
			continue
		}
		if fr.Header.BrokerErr != "" && fr.Header.BrokerErr != wire.OK {
			c.unregisterConsumer(cid)
			return nil, fmt.Errorf("subscribe: %s", fr.Header.BrokerErr)
		}
		sb, _ := wire.DecodeBody[wire.SubscribeSuccessBody](fr.Header)
		id := sb.ConsumerID
		if id == 0 {
			id = cid
		}
		c.rebindConsumer(cid, id)
		rd := &topicReader{c: c, id: id, topic: topic, sub: sub, inbox: inbox}
		c.rememberConsumer(rd, mode)
		return rd, nil
	}
	c.unregisterConsumer(cid)
	return nil, last
}

func (co *topicReader) Flow(ctx context.Context, permits int32) error {
	if err := co.c.ensureSession(ctx); err != nil {
		return err
	}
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

// Receive waits for the next business message addressed to this consumerId.
//
// Steps:
// 1. Return a queued unpacked message when pending is non-empty.
// 2. Wait on this reader's inbox or ctx/Client close.
// 3. Packed OMB1/OMB2: unpack locally, skip ackSet indexes, queue the rest.
// 4. Singles: return one Message with header + payload.
func (co *topicReader) Receive(ctx context.Context) (Message, error) {
	for {
		co.mu.Lock()
		if len(co.pending) > 0 {
			msg := co.pending[0]
			co.pending = co.pending[1:]
			co.mu.Unlock()
			return msg, nil
		}
		co.mu.Unlock()
		select {
		case <-ctx.Done():
			return Message{}, ctx.Err()
		case <-co.c.closed:
			return Message{}, fmt.Errorf("client closed")
		case fr := <-co.inbox:
			mb, _ := wire.DecodeBody[wire.MessageBody](fr.Header)
			if wire.IsPackedBatchPayload(fr.Payload) {
				msgs, err := wire.UnpackStoredEntry(fr.Payload)
				if err != nil {
					return Message{}, err
				}
				skip := map[uint32]struct{}{}
				for _, i := range mb.AckSet {
					skip[i] = struct{}{}
				}
				n := uint32(len(msgs))
				if n == 0 {
					n = 1
				}
				co.mu.Lock()
				for i, stored := range msgs {
					idx := uint32(i)
					if _, ok := skip[idx]; ok {
						continue
					}
					hdr := MessageHeader{
						PartitionKey: stored.Header.PartitionKey,
						OrderingKey:  stored.Header.OrderingKey,
						Properties:   stored.Header.Properties,
					}
					co.pending = append(co.pending, Message{
						LedgerID:    mb.LedgerID,
						EntryID:     mb.EntryID,
						BatchIndex:  idx,
						HasBatch:    true,
						NumMessages: n,
						Payload:     stored.Payload,
						Redelivery:  mb.Redelivery,
						Header:      hdr,
					})
				}
				co.mu.Unlock()
				continue
			}
			msg := Message{
				LedgerID:    mb.LedgerID,
				EntryID:     mb.EntryID,
				NumMessages: 1,
				Payload:     fr.Payload,
				Redelivery:  mb.Redelivery,
				Header: MessageHeader{
					PartitionKey: mb.PartitionKey,
					OrderingKey:  mb.OrderingKey,
					Properties:   mb.Properties,
				},
			}
			if mb.BatchIndex != nil {
				msg.BatchIndex = *mb.BatchIndex
				msg.HasBatch = true
			}
			return msg, nil
		}
	}
}

func (co *topicReader) AckCumulative(ctx context.Context, ledgerID uint64, entryID int64) error {
	body, _ := wire.EncodeBody(wire.AckBody{ConsumerID: co.id, Cumulative: &struct {
		LedgerID uint64 `json:"ledgerId"`
		EntryID  int64  `json:"entryId"`
	}{LedgerID: ledgerID, EntryID: entryID}})
	var last error
	deadline := co.c.retryDeadline()
	for i := 0; co.c.retryPending(deadline); i++ {
		_, err := co.c.roundTrip(ctx, wire.Header{Type: wire.TypeAck, Body: body}, nil)
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(retryBackoff(i))
	}
	return last
}

func (co *topicReader) AckIndividual(ctx context.Context, items []wire.AckIndividual) error {
	body, _ := wire.EncodeBody(wire.AckBody{ConsumerID: co.id, Individual: items})
	var last error
	deadline := co.c.retryDeadline()
	for i := 0; co.c.retryPending(deadline); i++ {
		_, err := co.c.roundTrip(ctx, wire.Header{Type: wire.TypeAck, Body: body}, nil)
		if err == nil {
			return nil
		}
		last = err
		time.Sleep(retryBackoff(i))
	}
	return last
}

func (co *topicReader) Nack(ctx context.Context, ledgerID uint64, entryID uint64, redelivery uint32, batchIndex *uint32) error {
	body, _ := wire.EncodeBody(wire.NackBody{
		ConsumerID: co.id, LedgerID: ledgerID, EntryID: entryID, Redelivery: redelivery, BatchIndex: batchIndex,
	})
	buf, err := wire.Encode(wire.Header{Type: wire.TypeNack, RequestID: co.c.req.Add(1), Body: body}, nil)
	if err != nil {
		return err
	}
	co.c.mu.Lock()
	_, err = co.c.conn.Write(buf)
	co.c.mu.Unlock()
	return err
}

// Subscribe opens a consumer on a logical topic via Proxy (design/14). DLQ stays off.
//
// Steps: open one wire Subscribe on the logical name; Proxy fans out, merges Message,
// splits Flow, and routes Ack.
func (c *Client) Subscribe(ctx context.Context, topic, sub, mode string) (*Consumer, error) {
	return c.subscribeOpts(ctx, topic, sub, mode, nil)
}

// SubscribeWithDeadLetter enables client-side DLQ (design 18 §5.1).
//
// Steps:
//  1. Require policy.Topic and policy.Subscription.
//  2. Subscribe the DLQ topic with requireExisting (fail TopicNotFound if missing), then Close
//     that pin consumer so Exclusive later consume is not busy; the durable cursor remains.
//  3. Open a DLQ Producer with requireExisting.
//  4. Subscribe the original topic. Receive writes overflow to DLQ then Acks the original.
func (c *Client) SubscribeWithDeadLetter(ctx context.Context, topic, sub, mode string, policy *DeadLetterPolicy) (*Consumer, error) {
	if policy == nil || policy.Topic == "" || policy.Subscription == "" {
		return nil, fmt.Errorf("dlq requires topic and subscription")
	}
	pin, err := c.openTopicReaderExisting(ctx, policy.Topic, policy.Subscription, "Exclusive", true)
	if err != nil {
		return nil, err
	}
	_ = c.closeConsumerWire(ctx, pin.id)
	w, err := c.openTopicWriterExisting(ctx, policy.Topic, "dlq-"+policy.Subscription, false, true)
	if err != nil {
		return nil, err
	}
	co, err := c.subscribeOpts(ctx, topic, sub, mode, policy)
	if err != nil {
		_ = w.c.closeProducerWire(ctx, w.id)
		return nil, err
	}
	co.dlqProd = &Producer{logical: policy.Topic, writers: []*topicWriter{w}}
	return co, nil
}

func (c *Client) subscribeOpts(ctx context.Context, topic, sub, mode string, policy *DeadLetterPolicy) (*Consumer, error) {
	if mode == "" {
		mode = "Exclusive"
	}
	co := &Consumer{
		logical: topic,
		sub:     sub,
		mode:    mode,
		dlq:     policy,
		inbox:   make(chan inboxMsg, consumerInboxSize),
		closed:  make(chan struct{}),
	}
	runCtx, cancel := context.WithCancel(ctx)
	co.cancel = cancel

	rd, err := c.openTopicReader(ctx, topic, sub, mode)
	if err != nil {
		cancel()
		return nil, err
	}
	co.readers = append(co.readers, rd)
	co.wg.Add(1)
	go co.pump(runCtx, 0, rd, topic)
	co.wg.Add(1)
	go co.ackFlushLoop(runCtx)
	return co, nil
}

func (c *Consumer) pump(ctx context.Context, shard int, rd *topicReader, topic string) {
	defer c.wg.Done()
	for {
		msg, err := rd.Receive(ctx)
		if err != nil {
			select {
			case <-c.closed:
				return
			case <-ctx.Done():
				return
			case c.inbox <- inboxMsg{err: err}:
				return
			}
		}
		msg.Partition = shard
		msg.Topic = topic
		select {
		case <-c.closed:
			return
		case <-ctx.Done():
			return
		case c.inbox <- inboxMsg{msg: msg}:
		}
	}
}

// Flow fans out permits across shards (remainder to shard 0).
func (c *Consumer) Flow(ctx context.Context, permits int32) error {
	n := int32(len(c.readers))
	if n == 0 {
		return fmt.Errorf("consumer closed")
	}
	if permits <= 0 {
		return nil
	}
	each := permits / n
	rem := permits % n
	for i, rd := range c.readers {
		p := each
		if int32(i) == 0 {
			p += rem
		}
		if p <= 0 {
			continue
		}
		rd.c.noteFlow(rd.id, p)
		if err := rd.Flow(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

// Receive returns the next message from any shard (merged).
//
// When DLQ is enabled and msg.Redelivery > maxRedeliverCount, the original header and
// payload are written to the DLQ topic, the original is Acked, and the next message is returned.
// DLQ send failure Nacks the original and returns the error (does not Ack).
func (c *Consumer) Receive(ctx context.Context) (Message, error) {
	for {
		select {
		case <-ctx.Done():
			return Message{}, ctx.Err()
		case <-c.closed:
			return Message{}, fmt.Errorf("consumer closed")
		case m := <-c.inbox:
			if m.err != nil {
				return Message{}, m.err
			}
			if c.dlq != nil && m.msg.Redelivery > c.dlq.maxRedeliver() {
				if err := c.publishDeadLetter(ctx, m.msg); err != nil {
					_ = c.Nack(ctx, m.msg)
					return Message{}, err
				}
				if err := c.ackAfterDeadLetter(ctx, m.msg); err != nil {
					return Message{}, err
				}
				if err := c.flushAcks(ctx, true); err != nil {
					return Message{}, err
				}
				continue
			}
			return m.msg, nil
		}
	}
}

func (c *Consumer) publishDeadLetter(ctx context.Context, msg Message) error {
	if c.dlqProd == nil {
		return fmt.Errorf("dlq producer missing")
	}
	hdr := msg.Header
	if hdr.Properties == nil {
		hdr.Properties = map[string]string{}
	} else {
		cp := make(map[string]string, len(hdr.Properties)+2)
		for k, v := range hdr.Properties {
			cp[k] = v
		}
		hdr.Properties = cp
	}
	if len(hdr.Properties) < 64 {
		hdr.Properties[wire.OriginTopic] = msg.Topic
		if msg.HasBatch {
			hdr.Properties[wire.OriginMessageID] = fmt.Sprintf("%d:%d:%d", msg.LedgerID, msg.EntryID, msg.BatchIndex)
		} else {
			hdr.Properties[wire.OriginMessageID] = fmt.Sprintf("%d:%d", msg.LedgerID, msg.EntryID)
		}
	}
	_, err := c.dlqProd.SendWithHeader(ctx, hdr, msg.Payload)
	return err
}

func (c *Consumer) ackAfterDeadLetter(ctx context.Context, msg Message) error {
	if c.mode == "Shared" || c.mode == "Key_Shared" {
		return c.AckIndividual(ctx, msg)
	}
	return c.AckCumulative(ctx, msg)
}

// AckCumulative acks on the shard that delivered msg (uses msg.Partition).
func (c *Consumer) AckCumulative(ctx context.Context, msg Message) error {
	if msg.Partition < 0 || msg.Partition >= len(c.readers) {
		return fmt.Errorf("message shard %d out of range", msg.Partition)
	}
	// Packed Exclusive: hold the cumulative mark until the last unpacked index.
	if msg.HasBatch && msg.NumMessages > 0 && msg.BatchIndex+1 < msg.NumMessages {
		return nil
	}
	c.ackMu.Lock()
	if c.ackOpened.IsZero() {
		c.ackOpened = time.Now()
	}
	cp := msg
	c.ackCum = &cp
	c.ackMu.Unlock()
	return c.flushAcks(ctx, false)
}

// AckIndividual acks one MessageID (required for Shared / Key_Shared).
func (c *Consumer) AckIndividual(ctx context.Context, msg Message) error {
	if msg.Partition < 0 || msg.Partition >= len(c.readers) {
		return fmt.Errorf("message shard %d out of range", msg.Partition)
	}
	item := wire.AckIndividual{LedgerID: msg.LedgerID, EntryID: int64(msg.EntryID)}
	if msg.HasBatch {
		bi := msg.BatchIndex
		item.BatchIndex = &bi
	}
	c.ackMu.Lock()
	if c.ackOpened.IsZero() {
		c.ackOpened = time.Now()
	}
	c.ackInd = append(c.ackInd, item)
	c.ackMu.Unlock()
	return c.flushAcks(ctx, false)
}

func (c *Consumer) ackFlushLoop(ctx context.Context) {
	defer c.wg.Done()
	t := time.NewTicker(ackGroupTime)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = c.flushAcks(context.Background(), true)
			return
		case <-c.closed:
			_ = c.flushAcks(context.Background(), true)
			return
		case <-t.C:
			_ = c.flushAcks(ctx, false)
		}
	}
}

func (c *Consumer) flushAcks(ctx context.Context, force bool) error {
	c.ackMu.Lock()
	n := len(c.ackInd)
	if c.ackCum != nil {
		n++
	}
	due := force || n >= ackGroupMaxMessages
	if !due && n > 0 && !c.ackOpened.IsZero() && time.Since(c.ackOpened) >= ackGroupTime {
		due = true
	}
	if !due || n == 0 {
		c.ackMu.Unlock()
		return nil
	}
	inds := c.ackInd
	cum := c.ackCum
	c.ackInd = nil
	c.ackCum = nil
	c.ackOpened = time.Time{}
	c.ackMu.Unlock()
	if len(c.readers) == 0 {
		return fmt.Errorf("consumer closed")
	}
	rd := c.readers[0]
	if c.mode == "Shared" || c.mode == "Key_Shared" {
		if len(inds) == 0 {
			return nil
		}
		return rd.AckIndividual(ctx, inds)
	}
	if cum == nil {
		return nil
	}
	return rd.AckCumulative(ctx, cum.LedgerID, int64(cum.EntryID))
}

// Nack asks the Broker to redeliver msg.
func (c *Consumer) Nack(ctx context.Context, msg Message) error {
	if msg.Partition < 0 || msg.Partition >= len(c.readers) {
		return fmt.Errorf("message shard %d out of range", msg.Partition)
	}
	var bi *uint32
	if msg.HasBatch {
		v := msg.BatchIndex
		bi = &v
	}
	return c.readers[msg.Partition].Nack(ctx, msg.LedgerID, msg.EntryID, msg.Redelivery, bi)
}

// Close stops pumps and closes shard sessions.
func (c *Consumer) Close() {
	c.closeOnce.Do(func() {
		close(c.closed)
		if c.cancel != nil {
			c.cancel()
		}
		done := make(chan struct{})
		go func() {
			c.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		ctx := context.Background()
		_ = c.flushAcks(ctx, true)
		for _, rd := range c.readers {
			_ = rd.c.closeConsumerWire(ctx, rd.id)
		}
		if c.dlqProd != nil {
			c.dlqProd.Close()
		}
		for _, cli := range c.clients {
			cli.Close()
		}
		c.clients = nil
		c.readers = nil
	})
}

// NumPartitions returns underlying shard count (at least 1).
func (c *Consumer) NumPartitions() int { return len(c.readers) }
