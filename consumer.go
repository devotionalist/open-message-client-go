package om

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

// Consumer receives from a logical topic. The client opens one wire session per
// physical shard and merges deliveries into a single Receive stream.
type Consumer struct {
	logical   string
	sub       string
	clients   []*Client
	readers   []*topicReader
	inbox     chan inboxMsg
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closed    chan struct{}
	closeOnce sync.Once
}

type inboxMsg struct {
	msg Message
	err error
}

// topicReader is one physical-topic wire consumer.
type topicReader struct {
	c     *Client
	id    uint64
	topic string
	sub   string
	inbox <-chan wire.Frame
}

func (c *Client) openTopicReader(ctx context.Context, topic, sub, mode string) (*topicReader, error) {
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

// Receive waits for the next Message addressed to this consumerId.
//
// Steps: wait on this reader's inbox or ctx/Client close; decode ledger/entry/batchIndex.
func (co *topicReader) Receive(ctx context.Context) (Message, error) {
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case <-co.c.closed:
		return Message{}, fmt.Errorf("client closed")
	case fr := <-co.inbox:
		mb, _ := wire.DecodeBody[wire.MessageBody](fr.Header)
		msg := Message{LedgerID: mb.LedgerID, EntryID: mb.EntryID, Payload: fr.Payload}
		if mb.BatchIndex != nil {
			msg.BatchIndex = *mb.BatchIndex
			msg.HasBatch = true
		}
		return msg, nil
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

// Subscribe opens a consumer on a logical topic via Proxy (design/14).
//
// Steps: open one wire Subscribe on the logical name; Proxy fans out, merges Message,
// splits Flow, and routes Ack.
func (c *Client) Subscribe(ctx context.Context, topic, sub, mode string) (*Consumer, error) {
	co := &Consumer{
		logical: topic,
		sub:     sub,
		inbox:   make(chan inboxMsg, 64),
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
func (c *Consumer) Receive(ctx context.Context) (Message, error) {
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case <-c.closed:
		return Message{}, fmt.Errorf("consumer closed")
	case m := <-c.inbox:
		return m.msg, m.err
	}
}

// AckCumulative acks on the shard that delivered msg (uses msg.Partition).
func (c *Consumer) AckCumulative(ctx context.Context, msg Message) error {
	if msg.Partition < 0 || msg.Partition >= len(c.readers) {
		return fmt.Errorf("message shard %d out of range", msg.Partition)
	}
	return c.readers[msg.Partition].AckCumulative(ctx, msg.LedgerID, int64(msg.EntryID))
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
		for _, rd := range c.readers {
			_ = rd.c.closeConsumerWire(ctx, rd.id)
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
