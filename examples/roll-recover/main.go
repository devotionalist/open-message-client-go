package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	om "github.com/devotionalist/open-message-client-go"
)

// Continuous produce/consume against Proxy. SDK retries cover rolling restarts.
func main() {
	url := env("OM_SERVICE_URL", "127.0.0.1:6650")
	topic := env("OM_TOPIC", "public/default/roll-recover")
	sub := env("OM_SUB", "roll-sub")
	seconds, _ := strconv.Atoi(env("ROLL_SECONDS", "180"))
	if seconds <= 0 {
		seconds = 180
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(seconds)*time.Second)
	defer cancel()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		cancel()
	}()

	c, err := om.Connect(ctx, om.Config{
		ServiceURL:     url,
		AuthToken:      os.Getenv("OM_AUTH_TOKEN"),
		RequestTimeout: 10 * time.Second,
		RetryTimeout:   90 * time.Second,
	})
	if err != nil {
		fatal(err)
	}
	defer c.Close()

	p, err := c.CreateProducer(ctx, topic, "roll-producer", true, nil)
	if err != nil {
		fatal(err)
	}
	defer p.Close()

	co, err := c.Subscribe(ctx, topic, sub, "Exclusive")
	if err != nil {
		fatal(err)
	}
	defer co.Close()
	if err := co.Flow(ctx, 64); err != nil {
		fatal(err)
	}

	var produced, consumed atomic.Uint64
	errc := make(chan error, 2)

	go func() {
		var n uint64
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			n++
			payload := []byte(fmt.Sprintf("m-%d", n))
			sendCtx, sendCancel := context.WithTimeout(ctx, 90*time.Second)
			_, err := p.Send(sendCtx, payload)
			sendCancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				errc <- fmt.Errorf("send: %w", err)
				return
			}
			produced.Add(1)
			time.Sleep(50 * time.Millisecond)
		}
	}()

	go func() {
		for {
			recvCtx, recvCancel := context.WithTimeout(ctx, 90*time.Second)
			msg, err := co.Receive(recvCtx)
			recvCancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				errc <- fmt.Errorf("receive: %w", err)
				return
			}
			ackCtx, ackCancel := context.WithTimeout(ctx, 90*time.Second)
			err = co.AckCumulative(ackCtx, msg)
			ackCancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				errc <- fmt.Errorf("ack: %w", err)
				return
			}
			consumed.Add(1)
			if consumed.Load()%16 == 0 {
				flowCtx, flowCancel := context.WithTimeout(ctx, 90*time.Second)
				err = co.Flow(flowCtx, 32)
				flowCancel()
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					errc <- fmt.Errorf("flow: %w", err)
					return
				}
			}
		}
	}()

	tick := time.NewTicker(1 * time.Second)
	defer tick.Stop()
	for {
		select {
		case err := <-errc:
			fatal(err)
		case <-tick.C:
			fmt.Printf("PROGRESS produced=%d consumed=%d\n", produced.Load(), consumed.Load())
		case <-ctx.Done():
			fmt.Printf("DONE produced=%d consumed=%d\n", produced.Load(), consumed.Load())
			if produced.Load() == 0 || consumed.Load() == 0 {
				fatal(fmt.Errorf("no progress"))
			}
			fmt.Println("roll-recover-traffic: PASS")
			return
		}
	}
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
