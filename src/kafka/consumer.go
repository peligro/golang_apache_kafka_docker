package kafka

import (
	"context"
	"encoding/json"
	 
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type Message struct {
	ID        string      `json:"id"`
	Type      string      `json:"type"`
	Data      interface{} `json:"data"`
	Timestamp time.Time   `json:"timestamp"`
}

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, groupID string) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          "test-topic",
		GroupID:        groupID,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	})

	return &Consumer{
		reader: reader,
	}
}

func (c *Consumer) StartConsuming(ctx context.Context, messageHandler func(Message) error) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				log.Println("Stopping consumer...")
				return
			default:
				msg, err := c.reader.ReadMessage(ctx)
				if err != nil {
					log.Printf("Error reading message: %v", err)
					continue
				}

				var message Message
				err = json.Unmarshal(msg.Value, &message)
				if err != nil {
					log.Printf("Error unmarshaling message: %v", err)
					continue
				}

				log.Printf("Mensaje recibido - Partition: %d, Offset: %d, Key: %s", 
					msg.Partition, msg.Offset, string(msg.Key))

				// Procesar el mensaje
				err = messageHandler(message)
				if err != nil {
					log.Printf("Error processing message: %v", err)
				}

				// El commit es automático con CommitInterval
			}
		}
	}()
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}