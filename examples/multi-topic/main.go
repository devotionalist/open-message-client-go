package main

import (
	"context"
	"fmt"
	"os"
	"time"

	om "github.com/devotionalist/open-message-client-go"
)

// Same Client produces and consumes two topics (design 33: Message demux by consumerId).
func main() {
	url := env("OM_SERVICE_URL", "127.0.0.1:6650")
	base := env("OM_TOPIC", "public/default/demo")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	c, err := om.Connect(ctx, om.Config{
		ServiceURL: url,
		AdminURL:   env("OM_ADMIN_URL", "http://127.0.0.1:8080"),
		AuthToken:  os.Getenv("OM_AUTH_TOKEN"),
	})
	if err != nil {
		fatal(err)
	}
	defer c.Close()

	t1, t2 := base+"-a", base+"-b"
	p1, err := c.CreateProducer(ctx, t1, "multi-p1", true, nil)
	if err != nil {
		fatal(err)
	}
	p2, err := c.CreateProducer(ctx, t2, "multi-p2", true, nil)
	if err != nil {
		fatal(err)
	}
	if _, err := p1.Send(ctx, []byte("from-a")); err != nil {
		fatal(err)
	}
	if _, err := p2.Send(ctx, []byte("from-b")); err != nil {
		fatal(err)
	}

	c1, err := c.Subscribe(ctx, t1, env("OM_SUB", "multi-sub")+"-a", "Exclusive")
	if err != nil {
		fatal(err)
	}
	defer c1.Close()
	c2, err := c.Subscribe(ctx, t2, env("OM_SUB", "multi-sub")+"-b", "Exclusive")
	if err != nil {
		fatal(err)
	}
	defer c2.Close()
	if err := c1.Flow(ctx, 10); err != nil {
		fatal(err)
	}
	if err := c2.Flow(ctx, 10); err != nil {
		fatal(err)
	}

	m1, err := c1.Receive(ctx)
	if err != nil {
		fatal(err)
	}
	m2, err := c2.Receive(ctx)
	if err != nil {
		fatal(err)
	}
	if string(m1.Payload) != "from-a" || string(m2.Payload) != "from-b" {
		fatal(fmt.Errorf("demux mismatch a=%q b=%q", m1.Payload, m2.Payload))
	}
	if err := c1.AckCumulative(ctx, m1); err != nil {
		fatal(err)
	}
	if err := c2.AckCumulative(ctx, m2); err != nil {
		fatal(err)
	}
	fmt.Println("multi-topic-acceptance: PASS")
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}
