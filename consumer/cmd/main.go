package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"example.com/event-driven-kafka/consumer/internal/kafka"
	"example.com/event-driven-kafka/consumer/internal/service"
)

const maxRetries = 3

func main() {
	broker := os.Getenv("KAFKA_BROKER")

	consumer := kafka.NewConsumer(
		broker,
		"order.placed.v1",
		"order-consumer-group",
	)

	dlqProducer := kafka.NewKafkaProducer(broker, "order.placed.dlq.v1")
	processor := service.NewProcessor()

	log.Println("consumer started...")

	ctx := context.Background()

	for {
		msg, err := consumer.Read(ctx)
		if err != nil {
			log.Println("read error:", err)
			continue
		}

		var attempt int
		for attempt < maxRetries {
			err = processor.Process(msg.Value)
			if err == nil {
				break
			}

			attempt++
			fmt.Printf("retrying in %d seconds...\n", attempt)
			time.Sleep(time.Second * time.Duration(attempt))
		}

		if err != nil {
			// ☠️ Fallo definitivo → DLQ
			log.Printf("sending order %s to DLQ", string(msg.Key))
			_ = dlqProducer.Publish(string(msg.Key), msg.Value)

			// ✅ Commit después de enviar a DLQ
			if err := consumer.Commit(ctx, msg); err != nil {
				log.Println("commit failed:", err)
			}

			continue
		}

		// ✅ Éxito → Commit
		if err := consumer.Commit(ctx, msg); err != nil {
			log.Println("commit failed:", err)
		}
	}
}