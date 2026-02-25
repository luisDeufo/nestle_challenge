package domain

import "time"

type OrderPlacedEvent struct {
	OrderID       int       `json:"order_id"`
	CustomerEmail string    `json:"customer_email"`
	CreatedAt     time.Time `json:"created_at"`
}