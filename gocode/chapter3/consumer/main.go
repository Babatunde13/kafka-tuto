package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)


func main() {
	// Match Java props: bootstrap servers, group id, topic
	brokers := []string{"localhost:9092", "localhost:9093", "localhost:9094"}
	topic := "kafka.learning.orders"
	groupID := "kafka-go-consumer"

	// Context with graceful shutdown on Ctrl+C
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Reader config:
	// - GroupID => consumer group (like ConsumerConfig.GROUP_ID_CONFIG)
	// - StartOffset FirstOffset => "earliest" when no committed offset exists
	// - MinBytes/MaxBytes control fetch size; tweak as you like
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topic:          topic,
		MinBytes:       1,         // 1B
		MaxBytes:       10e6,      // 10MB
		StartOffset:    kafka.FirstOffset, // analogous to auto.offset.reset=earliest
		CommitInterval: time.Second,       // auto-commit interval
	})
	defer r.Close()

	log.Printf("Consuming from %q as group %q (brokers: %v)", topic, groupID, brokers)

	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			// Exit cleanly on shutdown; otherwise log error and break
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				log.Println("Shutting down consumer...")
				break
			}
			log.Fatalf("read error: %v", err)
		}
		// Keys/values are []byte; print as strings like the Java example
		fmt.Printf("Message fetched: topic=%s partition=%d offset=%d key=%s value=%s\n",
			m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))
	}
}
