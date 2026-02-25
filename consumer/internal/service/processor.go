package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"strconv"
	"strings"
	"sync"

	"example.com/event-driven-kafka/consumer/internal/domain"
)

type Processor struct {
	mu        sync.Mutex
	processed map[int]bool
}

func NewProcessor() *Processor {
	return &Processor{
		processed: make(map[int]bool),
	}
}

func (p *Processor) Process(payload []byte) error {
	var event domain.OrderPlacedEvent

	if err := json.Unmarshal(payload, &event); err != nil {
		return err
	}

	// 🛑 Idempotencia
	p.mu.Lock()
	if p.processed[event.OrderID] {
		p.mu.Unlock()
		log.Printf("order %d already processed", event.OrderID)
		return nil
	}
	p.mu.Unlock()

	// ❌ Simular fallo
	idStr := strconv.Itoa(event.OrderID)
	if rand.Intn(4) == 0 || strings.HasPrefix(idStr, "9") {
		fmt.Printf("simulated error processing order %d\n", event.OrderID)
		return errors.New("simulated processing error")
	}

	log.Printf("processing order %d for %s", event.OrderID, event.CustomerEmail)

	p.mu.Lock()
	p.processed[event.OrderID] = true
	p.mu.Unlock()

	return nil
}