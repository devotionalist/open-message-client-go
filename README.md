# open-message-client-go

open-message official **Go** client (OM binary framing over TCP).

Sibling SDK: [rust](https://github.com/devotionalist/open-message-client-rust).

Protocol: [open-message wire](https://github.com/devotionalist/open-message/blob/master/docs/zh/develop/design/21-wire-protocol.md)  
User docs: [produce](https://github.com/devotionalist/open-message/blob/master/docs/zh/usage/user/produce.md).

## Install

```bash
go get github.com/devotionalist/open-message-client-go@latest
```

## Usage

```go
import om "github.com/devotionalist/open-message-client-go"

c, err := om.Connect(ctx, om.Config{
  ServiceURL: "om://proxy.example:6650", // absolute Proxy URL; do not hard-code Broker
  AuthToken:  os.Getenv("OM_AUTH_TOKEN"),
  // Optional client batching (N messages → one ledger entry):
  // BatchLinger: 10 * time.Millisecond,
  // BatchMaxMessages: 32,
})
p, err := c.CreateProducer(ctx, "tenant/ns/topic", "my-producer", true)
mid, err := p.Send(ctx, []byte("payload"))
// mid.LedgerID, mid.EntryID, mid.BatchIndex

co, err := c.Subscribe(ctx, "tenant/ns/topic", "sub", "Exclusive")
_ = co.Flow(ctx, 10)
msg, err := co.Receive(ctx)
_ = co.AckCumulative(ctx, msg.LedgerID, int64(msg.EntryID))
```

## BatchSend

When `BatchLinger > 0` or `BatchMaxMessages > 1`, `Send` coalesces into wire `BatchSend`.
The Broker packs N bodies into **one** ledger entry; receipts share `(ledgerId, entryId)` with `batchIndex`.
Call `Flush()` to drain a partial linger buffer. `MaxPending` counts in-flight BatchSend frames (one slot per pack).

## API (v0.1)

`Connect` · `Lookup` · `CreateProducer` / `Send` / `Flush` · `Subscribe` / `Flow` / `Receive` / `AckCumulative`

Delivery semantics: at-least-once; idempotent produce only within documented stages — see open-message user docs. **Do not claim exactly-once.**

## Develop

```bash
go test ./...
go run ./examples/produce-consume
```

## License

Apache-2.0
