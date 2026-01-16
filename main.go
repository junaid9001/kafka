package main

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	go producer(context.Background())

	for i := 1; i <= 3; i++ {
		go consumer(context.Background(), i)
	}
	select {}
}

func producer(ctx context.Context) {
	w := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9093"),
		Topic:    "test-topic",
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for t := range ticker.C {
		str := t.String()
		w.WriteMessages(ctx, kafka.Message{
			Key:       []byte("A"),
			Value:     []byte(str),
			Partition: 3,
		})
	}

}

func consumer(ctx context.Context, i int) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9093"},
		Topic:   "test-topic",
		GroupID: "test-group",
	})
	defer r.Close()

	for {
		m, _ := r.ReadMessage(ctx)
		fmt.Println(string(m.Value), "  ", i)
	}

}
