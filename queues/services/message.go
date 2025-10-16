package services

import "time"

// Message represents a message passed between producer and consumer services.
type Message struct {
	ID        uint64
	Timestamp time.Time
	Data      string
	Metadata  map[string]string
}

// NewMessage creates a new message with the given ID and data.
func NewMessage(id uint64, data string) Message {
	return Message{
		ID:        id,
		Timestamp: time.Now(),
		Data:      data,
		Metadata:  make(map[string]string),
	}
}
