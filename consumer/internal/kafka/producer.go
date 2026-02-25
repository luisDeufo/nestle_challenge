package kafka

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
)

type Producer interface {
	Publish(key string, value []byte) error
}

type KafkaProducer struct {
	writer *kafka.Writer
}

func NewKafkaProducer(broker string, topic string) *KafkaProducer {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireOne,
	}

	return &KafkaProducer{writer: writer}
}

func (p *KafkaProducer) Publish(key string, value []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	msg := kafka.Message{
		Key:   []byte(key),
		Value: value,
		Time:  time.Now(),
	}

	return p.writer.WriteMessages(ctx, msg)
}