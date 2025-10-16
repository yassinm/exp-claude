package services

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/yassinm/exp-claude/queues/spsc"
)

// ProducerConfig holds the configuration for the producer service.
type ProducerConfig struct {
	// Name is the name of the producer service
	Name string

	// Queue is the SPSC queue to push messages to
	Queue *spsc.Queue[Message]

	// Rate is the number of messages to produce per second
	// If 0, messages are produced as fast as possible
	Rate int

	// MaxMessages is the maximum number of messages to produce
	// If 0, produces messages indefinitely
	MaxMessages uint64

	// Logger is the logger for the service
	Logger *slog.Logger
}

// Producer is a service that produces messages and pushes them to an SPSC queue.
type Producer struct {
	cfg ProducerConfig

	messagesProduced atomic.Uint64
	running          atomic.Bool
}

// NewProducer creates a new producer service.
func NewProducer(cfg ProducerConfig) *Producer {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	if cfg.Name == "" {
		cfg.Name = "producer"
	}

	return &Producer{
		cfg: cfg,
	}
}

// Run starts the producer service and runs until the context is cancelled
// or the maximum number of messages have been produced.
func (p *Producer) Run(ctx context.Context) error {
	if !p.running.CompareAndSwap(false, true) {
		return fmt.Errorf("producer already running")
	}
	defer p.running.Store(false)

	p.cfg.Logger.Info("producer service starting",
		"name", p.cfg.Name,
		"rate", p.cfg.Rate,
		"max_messages", p.cfg.MaxMessages,
	)

	var ticker *time.Ticker
	var tickerChan <-chan time.Time

	if p.cfg.Rate > 0 {
		interval := time.Second / time.Duration(p.cfg.Rate)
		ticker = time.NewTicker(interval)
		tickerChan = ticker.C
		defer ticker.Stop()
	}

	for {
		select {
		case <-ctx.Done():
			p.cfg.Logger.Info("producer service stopping",
				"name", p.cfg.Name,
				"messages_produced", p.messagesProduced.Load(),
			)
			return ctx.Err()

		default:
			// Check if we've reached the max message count
			if p.cfg.MaxMessages > 0 && p.messagesProduced.Load() >= p.cfg.MaxMessages {
				p.cfg.Logger.Info("producer service completed",
					"name", p.cfg.Name,
					"messages_produced", p.messagesProduced.Load(),
				)
				return nil
			}

			// Rate limiting
			if p.cfg.Rate > 0 {
				select {
				case <-tickerChan:
					// Proceed to produce message
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			// Produce and push message
			count := p.messagesProduced.Add(1)
			msg := NewMessage(count, fmt.Sprintf("message-%d", count))
			msg.Metadata["producer"] = p.cfg.Name

			// Try to push with context cancellation support
			pushed := false
			for !pushed {
				if p.cfg.Queue.TryPush(msg) {
					pushed = true
					break
				}

				// Check for cancellation while waiting for queue space
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
					// Small sleep to avoid busy spinning
					time.Sleep(time.Microsecond)
				}
			}

			if count%10000 == 0 {
				p.cfg.Logger.Debug("producer progress",
					"name", p.cfg.Name,
					"messages_produced", count,
				)
			}
		}
	}
}

// MessagesProduced returns the total number of messages produced.
func (p *Producer) MessagesProduced() uint64 {
	return p.messagesProduced.Load()
}

// IsRunning returns true if the producer is currently running.
func (p *Producer) IsRunning() bool {
	return p.running.Load()
}
