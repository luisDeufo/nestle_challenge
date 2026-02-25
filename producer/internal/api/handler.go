package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"example.com/event-driven-kafka/producer/internal/domain"
	"example.com/event-driven-kafka/producer/internal/kafka"
)

type Handler struct {
	Producer kafka.Producer
}

func (h *Handler) ServeForm(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "internal/api/form.html")
}

func (h *Handler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	err := r.ParseForm()
	if err != nil {
		http.Error(w, "invalid form", http.StatusBadRequest)
		return
	}

	orderID, err := strconv.Atoi(r.FormValue("order_id"))
	if err != nil {
		http.Error(w, "invalid order_id", http.StatusBadRequest)
		return
	}

	createdAt, err := time.Parse("2006-01-02T15:04", r.FormValue("created_at"))
	if err != nil {
		http.Error(w, "invalid created_at", http.StatusBadRequest)
		return
	}

	event := domain.OrderPlacedEvent{
		OrderID:       orderID,
		CustomerEmail: r.FormValue("customer_email"),
		CreatedAt:     createdAt,
	}

	payload, _ := json.Marshal(event)

	err = h.Producer.Publish(strconv.Itoa(orderID), payload)
	if err != nil {
		http.Error(w, "failed to publish event", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
	w.Write([]byte("OrderPlaced event published"))
}