package om

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

// reconnectBroker drops the first client TCP after Subscribe, then accepts a restored session.
type reconnectBroker struct {
	ln net.Listener

	mu            sync.Mutex
	connects      int
	subscribeIDs  []uint64
	producerIDs   []uint64
	flowPermits   []int32
	closeConsumer int
	closeProducer int
}

func startReconnectBroker(t *testing.T) *reconnectBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rb := &reconnectBroker{ln: ln}
	go rb.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return rb
}

func (rb *reconnectBroker) addr() string { return rb.ln.Addr().String() }

func (rb *reconnectBroker) serve() {
	for {
		conn, err := rb.ln.Accept()
		if err != nil {
			return
		}
		go rb.handle(conn)
	}
}

func (rb *reconnectBroker) handle(conn net.Conn) {
	defer conn.Close()
	rb.mu.Lock()
	rb.connects++
	gen := rb.connects
	rb.mu.Unlock()

	for {
		fr, err := wire.Decode(conn)
		if err != nil {
			return
		}
		switch fr.Header.Type {
		case wire.TypeConnect:
			writeReply(conn, wire.TypeConnected, fr.Header.RequestID, nil)
		case wire.TypeProducer:
			pb, _ := wire.DecodeBody[wire.ProducerBody](fr.Header)
			rb.mu.Lock()
			rb.producerIDs = append(rb.producerIDs, pb.ProducerID)
			rb.mu.Unlock()
			body, _ := wire.EncodeBody(wire.ProducerSuccessBody{ProducerID: pb.ProducerID})
			writeReply(conn, wire.TypeProducerSuccess, fr.Header.RequestID, body)
		case wire.TypeSubscribe:
			sb, _ := wire.DecodeBody[wire.SubscribeBody](fr.Header)
			rb.mu.Lock()
			rb.subscribeIDs = append(rb.subscribeIDs, sb.ConsumerID)
			rb.mu.Unlock()
			body, _ := wire.EncodeBody(wire.SubscribeSuccessBody{ConsumerID: sb.ConsumerID})
			writeReply(conn, wire.TypeSubscribeSuccess, fr.Header.RequestID, body)
			if gen == 1 {
				// Drop the first session so the Client must reconnect to Proxy.
				_ = conn.Close()
				return
			}
		case wire.TypeFlow:
			fb, _ := wire.DecodeBody[wire.FlowBody](fr.Header)
			rb.mu.Lock()
			rb.flowPermits = append(rb.flowPermits, fb.Permits)
			rb.mu.Unlock()
		case wire.TypeCloseConsumer:
			rb.mu.Lock()
			rb.closeConsumer++
			rb.mu.Unlock()
			writeReply(conn, wire.TypeCloseConsumerSuccess, fr.Header.RequestID, nil)
		case wire.TypeCloseProducer:
			rb.mu.Lock()
			rb.closeProducer++
			rb.mu.Unlock()
			writeReply(conn, wire.TypeCloseProducerSuccess, fr.Header.RequestID, nil)
		case wire.TypeLookup:
			body, _ := wire.EncodeBody(wire.LookupResponseBody{BrokerURL: rb.addr()})
			writeReply(conn, wire.TypeLookupResponse, fr.Header.RequestID, body)
		}
	}
}

func TestReconnectRestoresProducerAndConsumer(t *testing.T) {
	rb := startReconnectBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	c, err := Connect(ctx, Config{ServiceURL: rb.addr(), RequestTimeout: 2 * time.Second, RetryTimeout: 6 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	p, err := c.CreateProducer(ctx, "tenant/ns/reconnect", "p-reconnect", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	co, err := c.Subscribe(ctx, "tenant/ns/reconnect", "sub-reconnect", "Exclusive")
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := co.Flow(ctx, 5); err == nil {
			rb.mu.Lock()
			n := rb.connects
			subs := append([]uint64(nil), rb.subscribeIDs...)
			prods := append([]uint64(nil), rb.producerIDs...)
			flows := append([]int32(nil), rb.flowPermits...)
			rb.mu.Unlock()
			if n >= 2 && len(subs) >= 2 && len(prods) >= 2 && len(flows) >= 1 {
				if subs[0] != subs[1] {
					t.Fatalf("consumer id changed on restore: %v", subs)
				}
				if prods[0] != prods[1] {
					t.Fatalf("producer id changed on restore: %v", prods)
				}
				p.Close()
				co.Close()
				rb.mu.Lock()
				defer rb.mu.Unlock()
				if rb.closeProducer < 1 || rb.closeConsumer < 1 {
					t.Fatalf("close counts producer=%d consumer=%d", rb.closeProducer, rb.closeConsumer)
				}
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("reconnect restore did not complete")
}
