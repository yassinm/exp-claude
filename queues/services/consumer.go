package services

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/yassinm/exp-claude/queues/spsc"
)

// MessageHandler is a function that processes a message.
// It returns an error if the message processing failed.
type MessageHandler func(ctx context.Context, msg Message) error

// ConsumerConfig holds the configuration for the consumer service.
type ConsumerConfig struct {
	// Name is the name of the consumer service
	Name string

	// Queue is the SPSC queue to pop messages from
	Queue *spsc.Queue[Message]

	// Handler is the function to call for each message
	Handler MessageHandler

	// MaxMessages is the maximum number of messages to consume
	// If 0, consumes messages indefinitely
	MaxMessages uint64

	// Logger is the logger for the service
	Logger *slog.Logger
}

// Consumer is a service that consumes messages from an SPSC queue.
type Consumer struct {
	cfg ConsumerConfig

	messagesConsumed  atomic.Uint64
	messagesProcessed atomic.Uint64
	messagesFailed    atomic.Uint64
	running           atomic.Bool
}

// NewConsumer creates a new consumer service.
func NewConsumer(cfg ConsumerConfig) *Consumer {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	if cfg.Name == "" {
		cfg.Name = "consumer"
	}

	if cfg.Handler == nil {
		cfg.Handler = func(ctx context.Context, msg Message) error {
			cfg.Logger.Debug("processing message",
				"id", msg.ID,
				"data", msg.Data,
			)
			return nil
		}
	}

	return &Consumer{
		cfg: cfg,
	}
}

// Run starts the consumer service and runs until the context is cancelled
// or the maximum number of messages have been consumed.
func (c *Consumer) Run(ctx context.Context) error {
	if !c.running.CompareAndSwap(false, true) {
		return fmt.Errorf("consumer already running")
	}
	defer c.running.Store(false)

	c.cfg.Logger.Info("consumer service starting",
		"name", c.cfg.Name,
		"max_messages", c.cfg.MaxMessages,
	)

	for {
		select {
		case <-ctx.Done():
			c.cfg.Logger.Info("consumer service stopping",
				"name", c.cfg.Name,
				"messages_consumed", c.messagesConsumed.Load(),
				"messages_processed", c.messagesProcessed.Load(),
				"messages_failed", c.messagesFailed.Load(),
			)
			return ctx.Err()

		default:
			// Check if we've reached the max message count
			if c.cfg.MaxMessages > 0 && c.messagesConsumed.Load() >= c.cfg.MaxMessages {
				c.cfg.Logger.Info("consumer service completed",
					"name", c.cfg.Name,
					"messages_consumed", c.messagesConsumed.Load(),
					"messages_processed", c.messagesProcessed.Load(),
					"messages_failed", c.messagesFailed.Load(),
				)
				return nil
			}

			// Try to pop a message
			msg, ok := c.cfg.Queue.TryPop()
			if !ok {
				// Queue is empty, check for cancellation and retry
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
					// Small sleep to avoid busy spinning when queue is empty
					time.Sleep(time.Microsecond * 10)
					continue
				}
			}

			// Message received
			count := c.messagesConsumed.Add(1)

			// Process the message
			if err := c.cfg.Handler(ctx, msg); err != nil {
				c.messagesFailed.Add(1)
				c.cfg.Logger.Error("failed to process message",
					"name", c.cfg.Name,
					"message_id", msg.ID,
					"error", err,
				)
			} else {
				c.messagesProcessed.Add(1)
			}

			if count%10000 == 0 {
				c.cfg.Logger.Debug("consumer progress",
					"name", c.cfg.Name,
					"messages_consumed", count,
					"messages_processed", c.messagesProcessed.Load(),
					"messages_failed", c.messagesFailed.Load(),
				)
			}
		}
	}
}

// MessagesConsumed returns the total number of messages consumed from the queue.
func (c *Consumer) MessagesConsumed() uint64 {
	return c.messagesConsumed.Load()
}

// MessagesProcessed returns the total number of messages successfully processed.
func (c *Consumer) MessagesProcessed() uint64 {
	return c.messagesProcessed.Load()
}

// MessagesFailed returns the total number of messages that failed processing.
func (c *Consumer) MessagesFailed() uint64 {
	return c.messagesFailed.Load()
}

// IsRunning returns true if the consumer is currently running.
func (c *Consumer) IsRunning() bool {
	return c.running.Load()
}
