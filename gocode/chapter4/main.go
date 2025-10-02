package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

func producer() {
	brokers := []string{"localhost:9092", "localhost:9093", "localhost:9094"}
	topic := "kafka.learning.students"
	producer := &kafka.Writer{
		Addr: kafka.TCP(brokers...),
		Topic: topic,
		Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async: true,
		Completion: func(messages []kafka.Message, err error) {
			if err != nil {
			log.Printf("Async callback error: %v", err)
			return
		}
		for _, message := range messages {
			log.Printf("Async Callback acked: key=%s partition=%d offset=%d",
				string(message.Key), message.Partition, message.Offset)
		}
		},
		BatchSize: 32 * 1024,
	}
	defer producer.Close()

	ctx := context.Background()

	message := kafka.Message{
		Key: []byte("customer_id"),
		Value: []byte("{\"name\":\"babatunde\"}"),
	}
	producer.WriteMessages(ctx, message)
}

func consumer() {
	brokers := []string{"localhost:9092", "localhost:9093", "localhost:9094"}
	topic := "kafka.learning.students"
	consumer := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		GroupID: "kafka-go-consumer",
		Topic: topic,
		MinBytes:       1,         // 1B
		MaxBytes:       10e6,      // 10MB
		StartOffset:    kafka.FirstOffset, // analogous to auto.offset.reset=earliest
		CommitInterval: time.Second,       // auto-commit interval
	})
	defer consumer.Close()

	ctx := context.Background()

	for {
		m, err := consumer.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				log.Println("Shutting down consumer...")
				break
			}
			log.Fatalf("read error: %v", err)
		}

		fmt.Printf("Message fetched: topic=%s partition=%d offset=%d key=%s value=%s\n",
			m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(2)

	go func ()  {
		defer wg.Done()
		producer()
	}()

	go func ()  {
		defer wg.Done()
		consumer()
	}()

	<-ctx.Done()
	log.Println("shutting down....")

	grace, cancel := context.WithTimeout(context.Background(), 10 * time.Second)
	defer cancel()

	done := make(chan struct{})

	go func ()  { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-grace.Done():
		log.Println("shutdown")
	}
}