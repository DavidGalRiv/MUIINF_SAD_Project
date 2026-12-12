// The worker the WorkerPool operator runs. It is COMPLETE: students do not change it.
//
// It binds to an EXISTING durable pull consumer (the operator creates it), takes one
// message at a time, "works" for WORK_MS milliseconds, and acks. It never creates the
// consumer itself: if the consumer is missing it logs and retries, so a broken operator
// shows up as idle workers rather than as workers that hide the bug.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	url := env("NATS_URL", "nats://nats.nats:4222")
	stream := env("STREAM", "")
	consumer := env("CONSUMER", "")
	workMs, _ := strconv.Atoi(env("WORK_MS", "200"))
	if stream == "" || consumer == "" {
		log.Fatal("STREAM and CONSUMER must be set")
	}
	host, _ := os.Hostname()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	nc, err := nats.Connect(url, nats.Name("worker-"+host),
		nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer nc.Drain()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatalf("jetstream: %v", err)
	}
	log.Printf("worker %s: stream=%s consumer=%s work=%dms", host, stream, consumer, workMs)

	for ctx.Err() == nil {
		c, err := js.Consumer(ctx, stream, consumer)
		if err != nil {
			log.Printf("consumer %s/%s not available (%v); retrying in 2s", stream, consumer, err)
			sleep(ctx, 2*time.Second)
			continue
		}
		// One message at a time, so pending work stays visible as num_pending on the
		// consumer instead of being prefetched into this Pod. Short pulls with a 2 s
		// heartbeat: if the consumer is deleted and recreated, Next fails within seconds and
		// the loop below binds to the new one.
		msgs, err := c.Messages(jetstream.PullMaxMessages(1),
			jetstream.PullExpiry(5*time.Second), jetstream.PullHeartbeat(2*time.Second))
		if err != nil {
			log.Printf("messages: %v; retrying in 2s", err)
			sleep(ctx, 2*time.Second)
			continue
		}
		go func() { <-ctx.Done(); msgs.Stop() }()
		for {
			m, err := msgs.Next()
			if err != nil {
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					log.Printf("next: %v", err)
				}
				break
			}
			sleep(ctx, time.Duration(workMs)*time.Millisecond)
			if err := m.Ack(); err != nil {
				log.Printf("ack: %v", err)
				continue
			}
			log.Printf("done %s", m.Subject())
		}
		msgs.Stop()
		sleep(ctx, time.Second)
	}
	log.Printf("worker %s: stopping", host)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
