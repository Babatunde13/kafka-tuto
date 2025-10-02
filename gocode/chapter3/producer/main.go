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

	// Writer uses Hash balancer so messages with the same key go to the same partition.
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, // similar durability to acks=all
	}
	defer w.Close()

	// Graceful shutdown on Ctrl+C
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rand.Seed(time.Now().UnixNano())
	startKey := rand.Intn(1000)

	for i := startKey; i < startKey+20; i++ {
		key := fmt.Sprintf("%d", i)
		val := "This is order" + key

		msg := kafka.Message{
			Key:   []byte(key),
			Value: []byte(val),
			Time:  time.Now(),
		}

		log.Printf("Sending Message: topic=%s key=%s value=%q", topic, key, val)

		if err := w.WriteMessages(ctx, msg); err != nil {
			// If we're shutting down, exit cleanly; otherwise fail fast.
			if ctx.Err() != nil {
				log.Printf("producer stopping: %v", ctx.Err())
				break
			}
			log.Fatalf("write failed: %v", err)
		}

		time.Sleep(2 * time.Second)
	}
}
