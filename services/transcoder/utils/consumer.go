package utils

import (
	"context"
)

type Message struct {
	ID            string
	Body          string
	Metadata			map[string]string
}

func (m Message) GetMessage() Message {
	return m
}

func (m Message) GetBody() string {
	return m.Body
}

func (m Message) GetID() string {
	return m.ID
}

type Delivery interface {
	GetMessage() Message
	GetBody() string
	GetID() string
	Ack() error
}

type Consumer interface {
	GetMessages(ctx context.Context, queueName string, messageCount int) ([]Delivery, error)
	// Acknowledgment is done on the deliveries.
}
