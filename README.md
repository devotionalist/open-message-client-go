# open-message-client-go

[![ci](https://github.com/devotionalist/open-message-client-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/devotionalist/open-message-client-go/actions/workflows/ci.yml?query=branch%3Amain)

open-message official **Go** client (OM binary framing over TCP).

Sibling SDK: [rust](https://github.com/devotionalist/open-message-client-rust).

Protocol: [open-message wire](https://github.com/devotionalist/open-message/blob/master/docs/zh/develop/design/21-wire-protocol.md)  
User docs: [produce](https://github.com/devotionalist/open-message/blob/master/docs/zh/usage/user/produce.md).

## Install

```bash
go get github.com/devotionalist/open-message-client-go@latest
```

## Layout

| File | Role |
|---|---|
| `client.go` | Config, Connect, Lookup, Message |
| `producer.go` | `CreateProducer` / `Send` / `SendWithKey` |
| `consumer.go` | `Subscribe` / `Flow` / `Receive` / `Ack` |
| `router.go` | Key / round-robin routing |
| `wire/` | Framing |

`CreateProducer` / `Subscribe` use the **logical topic** on one Proxy session; partition fan-out is handled by Proxy. The same Client may open multiple producers and consumers; Message frames are demuxed by `consumerId`.

## Usage

```go
import om "github.com/devotionalist/open-message-client-go"

c, err := om.Connect(ctx, om.Config{
  ServiceURL: "om://proxy.example:6650", // required: Proxy only (never Broker data plane)
  AuthToken:  os.Getenv("OM_AUTH_TOKEN"),
  // Batching ON by default. Opt out: DisableBatching: true,
})
p, err := c.CreateProducer(ctx, "tenant/ns/topic", "my-producer", true, nil)
mid, err := p.Send(ctx, []byte("payload"))
_, err = p.SendWithKey(ctx, "order-1", []byte("payload"))
p.Flush()

co, err := c.Subscribe(ctx, "tenant/ns/topic", "sub", "Exclusive")
_ = co.Flow(ctx, 10)
msg, err := co.Receive(ctx)
_ = co.AckCumulative(ctx, msg)
```

## API (v0.1)

`Connect` · `Lookup` · `CreateProducer` / `Send` / `SendWithKey` / `Flush` · `Subscribe` / `Flow` / `Receive` / `AckCumulative`

Delivery semantics: at-least-once; idempotent produce only within documented stages. **Do not claim exactly-once.**

## Develop

```bash
go test ./...
go run ./examples/produce-consume
```

## License

Apache-2.0
