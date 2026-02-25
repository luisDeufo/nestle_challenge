package main

import (
	"log"
	"net/http"
	"os"

	"example.com/event-driven-kafka/producer/internal/api"
	"example.com/event-driven-kafka/producer/internal/kafka"
)

func main() {
	broker := os.Getenv("KAFKA_BROKER")

	producer := kafka.NewKafkaProducer(broker, "order.placed.v1",)
	handler := &api.Handler{Producer: producer}

	http.HandleFunc("/", handler.ServeForm)
	http.HandleFunc("/orders", handler.CreateOrder)

	log.Println("Connecting to Kafka broker at", broker)
	log.Println("Producer running on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
	
}