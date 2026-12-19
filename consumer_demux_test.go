package om

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/devotionalist/open-message-client-go/wire"
)

// fakeBroker is a single-connection OM peer used to prove Message demux by consumerId.
type fakeBroker struct {
	ln net.Listener
}

func startFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fb := &fakeBroker{ln: ln}
	go fb.serve(t)
	t.Cleanup(func() { _ = ln.Close() })
	return fb
}

func (fb *fakeBroker) addr() string { return fb.ln.Addr().String() }

func (fb *fakeBroker) serve(t *testing.T) {
	conn, err := fb.ln.Accept()
	if err != nil {
		return
	}
	defer conn.Close()
	var subIDs []uint64
	for {
		fr, err := wire.Decode(conn)
		if err != nil {
			return
		}
		switch fr.Header.Type {
		case wire.TypeConnect:
			writeReply(conn, wire.TypeConnected, fr.Header.RequestID, nil)
		case wire.TypeSubscribe:
			sb, _ := wire.DecodeBody[wire.SubscribeBody](fr.Header)
			subIDs = append(subIDs, sb.ConsumerID)
			body, _ := wire.EncodeBody(wire.SubscribeSuccessBody{ConsumerID: sb.ConsumerID})
			writeReply(conn, wire.TypeSubscribeSuccess, fr.Header.RequestID, body)
			if len(subIDs) == 2 {
				// Interleave: consumer 2 first, then consumer 1, then consumer 2 again.
				pushMessage(conn, subIDs[1], 20, []byte("for-two-a"))
				pushMessage(conn, subIDs[0], 10, []byte("for-one"))
				pushMessage(conn, subIDs[1], 21, []byte("for-two-b"))
			}
		case wire.TypeFlow, wire.TypeAck:
			if fr.Header.Type == wire.TypeAck {
				writeReply(conn, wire.TypeAckResponse, fr.Header.RequestID, nil)
			}
		case wire.TypeCloseConsumer:
			writeReply(conn, wire.TypeCloseConsumerSuccess, fr.Header.RequestID, nil)
		case wire.TypeCloseProducer:
			writeReply(conn, wire.TypeCloseProducerSuccess, fr.Header.RequestID, nil)
		}
	}
}

func writeReply(conn net.Conn, typ wire.Type, reqID uint64, body json.RawMessage) {
	buf, err := wire.Encode(wire.Header{Type: typ, RequestID: reqID, Body: body}, nil)
	if err != nil {
		return
	}
	_, _ = conn.Write(buf)
}

func pushMessage(conn net.Conn, consumerID, entryID uint64, payload []byte) {
	body, _ := wire.EncodeBody(wire.MessageBody{
		ConsumerID: consumerID,
		LedgerID:   1,
		EntryID:    entryID,
	})
	buf, err := wire.Encode(wire.Header{Type: wire.TypeMessage, RequestID: 0, Body: body}, payload)
	if err != nil {
		return
	}
	_, _ = conn.Write(buf)
}

func TestSubscribeDemuxByConsumerID(t *testing.T) {
	fb := startFakeBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, err := Connect(ctx, Config{ServiceURL: fb.addr(), RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	c1, err := c.Subscribe(ctx, "tenant/ns/one", "sub-one", "Exclusive")
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := c.Subscribe(ctx, "tenant/ns/two", "sub-two", "Exclusive")
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	if err := c1.Flow(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if err := c2.Flow(ctx, 10); err != nil {
		t.Fatal(err)
	}

	got1 := make(chan Message, 1)
	got2 := make(chan Message, 2)
	errc := make(chan error, 2)
	go func() {
		msg, err := c1.Receive(ctx)
		if err != nil {
			errc <- err
			return
		}
		got1 <- msg
	}()
	go func() {
		for i := 0; i < 2; i++ {
			msg, err := c2.Receive(ctx)
			if err != nil {
				errc <- err
				return
			}
			got2 <- msg
		}
	}()

	var m1 Message
	select {
	case m1 = <-got1:
	case err := <-errc:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("timeout waiting for consumer 1")
	}
	if string(m1.Payload) != "for-one" {
		t.Fatalf("consumer 1 got %q", m1.Payload)
	}

	var payloads []string
	for i := 0; i < 2; i++ {
		select {
		case msg := <-got2:
			payloads = append(payloads, string(msg.Payload))
		case err := <-errc:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal("timeout waiting for consumer 2")
		}
	}
	if len(payloads) != 2 || payloads[0] != "for-two-a" || payloads[1] != "for-two-b" {
		t.Fatalf("consumer 2 got %v", payloads)
	}
}
