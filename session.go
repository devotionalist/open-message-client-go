package om

import (
	"context"
	"fmt"

	"github.com/devotionalist/open-message-client-go/wire"
)

// producerReg is one live producer on this Client, restored after reconnect.
type producerReg struct {
	id         uint64
	topic      string
	name       string
	idempotent      bool
	requireExisting bool
	w               *topicWriter
}

// consumerReg is one live consumer on this Client, restored after reconnect.
type consumerReg struct {
	id       uint64
	topic    string
	sub      string
	mode     string
	lastFlow int32
	rd       *topicReader
}

func (c *Client) rememberProducer(w *topicWriter) {
	c.liveMu.Lock()
	c.liveProducers[w.id] = &producerReg{
		id: w.id, topic: w.topic, name: w.name, idempotent: w.idempotent, requireExisting: w.requireExisting, w: w,
	}
	c.liveMu.Unlock()
}

func (c *Client) forgetProducer(id uint64) {
	c.liveMu.Lock()
	delete(c.liveProducers, id)
	c.liveMu.Unlock()
}

func (c *Client) rememberConsumer(rd *topicReader, mode string) {
	c.liveMu.Lock()
	c.liveConsumers[rd.id] = &consumerReg{
		id: rd.id, topic: rd.topic, sub: rd.sub, mode: mode, rd: rd,
	}
	c.liveMu.Unlock()
}

func (c *Client) forgetConsumer(id uint64) {
	c.liveMu.Lock()
	delete(c.liveConsumers, id)
	c.liveMu.Unlock()
}

func (c *Client) noteFlow(id uint64, permits int32) {
	if permits <= 0 {
		return
	}
	c.liveMu.Lock()
	if reg, ok := c.liveConsumers[id]; ok {
		reg.lastFlow += permits
	}
	c.liveMu.Unlock()
}

// ensureSession reconnects to Proxy and restores producers/consumers when the TCP session is dead.
func (c *Client) ensureSession(ctx context.Context) error {
	select {
	case <-c.closed:
		return fmt.Errorf("client closed")
	default:
	}
	if c.restoring.Load() || !c.connDead.Load() {
		return nil
	}
	return c.reconnectAndRestore(ctx)
}

// reconnectAndRestore dials the original Proxy URL, Connects, then re-opens every live producer and consumer.
//
// Steps:
// 1. Serialize reconnect so concurrent Send/Subscribe retries share one restore.
// 2. Dial proxyURL and Connect on the new socket.
// 3. Re-register each live producer with its original producerId.
// 4. Re-subscribe each live consumer with its original consumerId and re-issue accumulated Flow.
func (c *Client) reconnectAndRestore(ctx context.Context) error {
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()
	if !c.connDead.Load() {
		return nil
	}
	if err := c.reconnect(ctx, c.proxyURL); err != nil {
		return err
	}
	c.restoring.Store(true)
	defer c.restoring.Store(false)
	if err := c.restoreSession(ctx); err != nil {
		c.connDead.Store(true)
		return err
	}
	return nil
}

// restoreSession re-opens remembered producers and consumers on the current connection.
func (c *Client) restoreSession(ctx context.Context) error {
	c.liveMu.Lock()
	producers := make([]*producerReg, 0, len(c.liveProducers))
	for _, p := range c.liveProducers {
		producers = append(producers, p)
	}
	consumers := make([]*consumerReg, 0, len(c.liveConsumers))
	for _, co := range c.liveConsumers {
		consumers = append(consumers, co)
	}
	c.liveMu.Unlock()

	for _, p := range producers {
		body, _ := wire.EncodeBody(wire.ProducerBody{
			Topic: p.topic, ProducerName: p.name, ProducerID: p.id, EnableIdempotency: p.idempotent,
			RequireExisting: p.requireExisting,
		})
		fr, err := c.roundTripOnce(ctx, wire.Header{Type: wire.TypeProducer, Body: body}, nil)
		if err != nil {
			return err
		}
		if fr.Header.BrokerErr != "" && fr.Header.BrokerErr != wire.OK {
			return fmt.Errorf("restore producer: %s", fr.Header.BrokerErr)
		}
		sb, _ := wire.DecodeBody[wire.ProducerSuccessBody](fr.Header)
		if sb.ProducerID != 0 && p.w != nil {
			p.w.id = sb.ProducerID
		}
	}
	for _, co := range consumers {
		c.registerConsumer(co.id)
		body, _ := wire.EncodeBody(wire.SubscribeBody{
			Topic: co.topic, Subscription: co.sub, Mode: co.mode,
			InitialPosition: "Earliest", ConsumerID: co.id,
		})
		fr, err := c.roundTripOnce(ctx, wire.Header{Type: wire.TypeSubscribe, Body: body}, nil)
		if err != nil {
			return err
		}
		if fr.Header.BrokerErr != "" && fr.Header.BrokerErr != wire.OK {
			return fmt.Errorf("restore consumer: %s", fr.Header.BrokerErr)
		}
		if co.lastFlow > 0 && co.rd != nil {
			if err := co.rd.Flow(ctx, co.lastFlow); err != nil {
				return err
			}
		}
	}
	return nil
}

// closeProducerWire sends CloseProducer for id and drops the live registration.
func (c *Client) closeProducerWire(ctx context.Context, id uint64) error {
	body, _ := wire.EncodeBody(wire.CloseProducerBody{ProducerID: id})
	_, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeCloseProducer, Body: body}, nil)
	c.forgetProducer(id)
	return err
}

// closeConsumerWire sends CloseConsumer for id, drops the live registration, and unregisters the inbox.
func (c *Client) closeConsumerWire(ctx context.Context, id uint64) error {
	body, _ := wire.EncodeBody(wire.CloseConsumerBody{ConsumerID: id})
	_, err := c.roundTrip(ctx, wire.Header{Type: wire.TypeCloseConsumer, Body: body}, nil)
	c.forgetConsumer(id)
	c.unregisterConsumer(id)
	return err
}
