package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokers := []string{"localhost:9092", "localhost:9093", "localhost:9094"}
	topic := "kafka.learning.orders"

	// Context + graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// ---- Producer options (match Java) ----
	// - RequiredAcks: all replicas must ack
	// - Compression: GZIP
	// - Hash balancer: same key -> same partition
	syncWriter := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Compression:  kafka.Gzip,
		Async:        false, // synchronous (default)
	}
	defer syncWriter.Close()

	asyncWriter := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Compression:  kafka.Gzip,
		Async:        true, // enqueue & return immediately
	}
	defer asyncWriter.Close()

	rand.Seed(time.Now().UnixNano())

	/**************************************************************
	 Publish Asynchronously without any checks (fire-and-forget)
	**************************************************************/
	key1 := fmt.Sprintf("%d", rand.Intn(1000))
	msg1 := kafka.Message{
		Key:   []byte(key1),
		Value: []byte("This is order published asynchronously with NO checks"),
		Time:  time.Now(),
	}
	if err := asyncWriter.WriteMessages(ctx, msg1); err != nil && ctx.Err() == nil {
		log.Printf("Exception Publishing Asynchronously without Checks: %v\n", err)
	} else {
		log.Printf("Sent Asynchronously, with no Checks: key=%s value=%q\n", key1, string(msg1.Value))
	}

	/**************************************************************
	 Publish Synchronously and check for results (partition/offset)
	**************************************************************/
	key2 := fmt.Sprintf("%d", rand.Intn(1000))
	msg2 := kafka.Message{
		Key:   []byte(key2),
		Value: []byte("This is order published synchronously"),
		Time:  time.Now(),
	}

	// Capture metadata via a temporary completion hook.
	done := make(chan struct{}, 1)
	syncWriter.Completion = func(ms []kafka.Message, err error) {
		defer func() { done <- struct{}{} }()
		if err != nil || len(ms) == 0 {
			if err != nil {
				log.Printf("Synchronous publish failed: %v", err)
			}
			return
		}
		// After ack, kafka-go populates Partition/Offset on the messages.
		m := ms[0]
		log.Printf("Sent Synchronously: key=%s value=%q | partition=%d offset=%d",
			string(m.Key), string(m.Value), m.Partition, m.Offset)
	}

	if err := syncWriter.WriteMessages(ctx, msg2); err != nil {
		log.Printf("Exception Publishing Synchronously: %v", err)
	}
	// wait for completion callback (small timeout to avoid hanging on shutdown)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		log.Println("Timed out waiting for synchronous completion")
	}

	/**************************************************************
	 Publish Asynchronously with a callback
	**************************************************************/
	key3 := fmt.Sprintf("%d", rand.Intn(1000))
	msg3 := kafka.Message{
		Key:   []byte(key3),
		Value: []byte("This is order published asynchronously with Callback"),
		Time:  time.Now(),
	}

	// Set a completion callback on the async writer.
	asyncWriter.Completion = func(ms []kafka.Message, err error) {
		if err != nil {
			log.Printf("Async callback error: %v", err)
			return
		}
		for _, m := range ms {
			log.Printf("Async Callback acked: key=%s partition=%d offset=%d",
				string(m.Key), m.Partition, m.Offset)
		}
	}

	if err := asyncWriter.WriteMessages(ctx, msg3); err != nil && ctx.Err() == nil {
		log.Printf("Async with callback send error: %v", err)
	} else {
		log.Printf("Sent Asynchronously with Callback: key=%s value=%q", key3, string(msg3.Value))
	}

	// Give the async callback a moment to run before exit (or block on signals)
	select {
	case <-time.After(2 * time.Second):
	case <-ctx.Done():
	}
}
