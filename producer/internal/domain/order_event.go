package domain

import "time"

type OrderPlacedEvent struct {
	OrderID       int       `json:"order_id"`
	CreatedAt     time.Time `json:"created_at"`
	CustomerEmail string    `json:"customer_email"`
}