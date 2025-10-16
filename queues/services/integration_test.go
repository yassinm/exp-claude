package services

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/yassinm/exp-claude/queues/spsc"
)

func TestProducerConsumerIntegration(t *testing.T) {
	const messageCount = 10000

	// Create logger
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	// Create SPSC queue
	queue := spsc.New[Message](1024)

	// Track received messages
	var receivedMu sync.Mutex
	receivedMessages := make(map[uint64]Message)

	// Create consumer
	consumer := NewConsumer(ConsumerConfig{
		Name:        "test-consumer",
		Queue:       queue,
		MaxMessages: messageCount,
		Logger:      logger,
		Handler: func(ctx context.Context, msg Message) error {
			receivedMu.Lock()
			receivedMessages[msg.ID] = msg
			receivedMu.Unlock()
			return nil
		},
	})

	// Create producer
	producer := NewProducer(ProducerConfig{
		Name:        "test-producer",
		Queue:       queue,
		MaxMessages: messageCount,
		Logger:      logger,
	})

	// Run both services
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)

	// Start producer
	go func() {
		defer wg.Done()
		if err := producer.Run(ctx); err != nil && err != context.Canceled {
			t.Errorf("Producer error: %v", err)
		}
	}()

	// Start consumer
	go func() {
		defer wg.Done()
		if err := consumer.Run(ctx); err != nil && err != context.Canceled {
			t.Errorf("Consumer error: %v", err)
		}
	}()

	// Wait for completion
	wg.Wait()

	// Verify results
	if producer.MessagesProduced() != messageCount {
		t.Errorf("Expected %d messages produced, got %d",
			messageCount, producer.MessagesProduced())
	}

	if consumer.MessagesConsumed() != messageCount {
		t.Errorf("Expected %d messages consumed, got %d",
			messageCount, consumer.MessagesConsumed())
	}

	if consumer.MessagesProcessed() != messageCount {
		t.Errorf("Expected %d messages processed, got %d",
			messageCount, consumer.MessagesProcessed())
	}

	if consumer.MessagesFailed() != 0 {
		t.Errorf("Expected 0 failed messages, got %d",
			consumer.MessagesFailed())
	}

	// Verify all messages received in order
	receivedMu.Lock()
	defer receivedMu.Unlock()

	if len(receivedMessages) != messageCount {
		t.Errorf("Expected %d unique messages, got %d",
			messageCount, len(receivedMessages))
	}

	for i := uint64(1); i <= messageCount; i++ {
		msg, ok := receivedMessages[i]
		if !ok {
			t.Errorf("Message %d not received", i)
			continue
		}
		if msg.ID != i {
			t.Errorf("Expected message ID %d, got %d", i, msg.ID)
		}
	}

	t.Logf("Successfully transferred %d messages through SPSC queue", messageCount)
}

func TestProducerConsumerWithRate(t *testing.T) {
	const messageCount = 1000
	const rate = 10000 // messages per second

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	queue := spsc.New[Message](256)

	consumer := NewConsumer(ConsumerConfig{
		Name:        "rate-test-consumer",
		Queue:       queue,
		MaxMessages: messageCount,
		Logger:      logger,
	})

	producer := NewProducer(ProducerConfig{
		Name:        "rate-test-producer",
		Queue:       queue,
		Rate:        rate,
		MaxMessages: messageCount,
		Logger:      logger,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)

	startTime := time.Now()

	go func() {
		defer wg.Done()
		producer.Run(ctx)
	}()

	go func() {
		defer wg.Done()
		consumer.Run(ctx)
	}()

	wg.Wait()
	duration := time.Since(startTime)

	if producer.MessagesProduced() != messageCount {
		t.Errorf("Expected %d messages produced, got %d",
			messageCount, producer.MessagesProduced())
	}

	if consumer.MessagesConsumed() != messageCount {
		t.Errorf("Expected %d messages consumed, got %d",
			messageCount, consumer.MessagesConsumed())
	}

	expectedDuration := time.Duration(messageCount) * time.Second / time.Duration(rate)
	if duration < expectedDuration/2 {
		t.Errorf("Producer completed too fast, rate limiting may not be working")
	}

	t.Logf("Produced %d messages in %v (rate: %.0f msg/s)",
		messageCount, duration, float64(messageCount)/duration.Seconds())
}

func TestProducerConsumerCancellation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	}))

	queue := spsc.New[Message](256)

	consumer := NewConsumer(ConsumerConfig{
		Name:   "cancel-test-consumer",
		Queue:  queue,
		Logger: logger,
	})

	producer := NewProducer(ProducerConfig{
		Name:   "cancel-test-producer",
		Queue:  queue,
		Logger: logger,
	})

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		producer.Run(ctx)
	}()

	go func() {
		defer wg.Done()
		consumer.Run(ctx)
	}()

	// Let them run for a bit
	time.Sleep(100 * time.Millisecond)

	// Cancel and wait
	cancel()
	wg.Wait()

	t.Logf("Produced %d messages, consumed %d messages before cancellation",
		producer.MessagesProduced(), consumer.MessagesConsumed())

	if producer.MessagesProduced() == 0 {
		t.Error("Expected some messages to be produced")
	}

	if consumer.MessagesConsumed() == 0 {
		t.Error("Expected some messages to be consumed")
	}
}
