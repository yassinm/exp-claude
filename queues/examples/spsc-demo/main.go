package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/yassinm/exp-claude/queues/services"
	"github.com/yassinm/exp-claude/queues/spsc"
)

func main() {
	// Parse command line flags
	messageCount := flag.Uint64("count", 100000, "Number of messages to send")
	queueSize := flag.Uint64("queue-size", 1024, "Size of the SPSC queue")
	rate := flag.Int("rate", 0, "Messages per second (0 = unlimited)")
	debug := flag.Bool("debug", false, "Enable debug logging")
	flag.Parse()

	// Setup logger
	logLevel := slog.LevelInfo
	if *debug {
		logLevel = slog.LevelDebug
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level:     logLevel,
		AddSource: false,
	}))
	slog.SetDefault(logger)

	logger.Info("SPSC Queue Demo Starting",
		"message_count", *messageCount,
		"queue_size", *queueSize,
		"rate", *rate,
	)

	// Create SPSC queue
	queue := spsc.New[services.Message](*queueSize)

	// Track statistics
	var processingTimeTotal time.Duration
	var mu sync.Mutex

	// Create consumer with a handler that simulates some work
	consumer := services.NewConsumer(services.ConsumerConfig{
		Name:        "demo-consumer",
		Queue:       queue,
		MaxMessages: *messageCount,
		Logger:      logger,
		Handler: func(ctx context.Context, msg services.Message) error {
			start := time.Now()

			// Simulate some processing work
			// In a real application, this would be actual business logic
			_ = msg.Data

			processingTime := time.Since(start)
			mu.Lock()
			processingTimeTotal += processingTime
			mu.Unlock()

			return nil
		},
	})

	// Create producer
	producer := services.NewProducer(services.ProducerConfig{
		Name:        "demo-producer",
		Queue:       queue,
		Rate:        *rate,
		MaxMessages: *messageCount,
		Logger:      logger,
	})

	// Setup context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start services
	var wg sync.WaitGroup
	wg.Add(2)

	// Start producer
	go func() {
		defer wg.Done()
		logger.Info("Starting producer service")
		if err := producer.Run(ctx); err != nil && err != context.Canceled {
			logger.Error("Producer error", "error", err)
		}
		logger.Info("Producer service stopped")
	}()

	// Start consumer
	go func() {
		defer wg.Done()
		logger.Info("Starting consumer service")
		if err := consumer.Run(ctx); err != nil && err != context.Canceled {
			logger.Error("Consumer error", "error", err)
		}
		logger.Info("Consumer service stopped")
	}()

	// Monitor progress
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	startTime := time.Now()
	running := true

	for running {
		select {
		case <-ticker.C:
			produced := producer.MessagesProduced()
			consumed := consumer.MessagesConsumed()
			processed := consumer.MessagesProcessed()
			failed := consumer.MessagesFailed()
			queueLen := queue.Len()

			logger.Info("Progress",
				"produced", produced,
				"consumed", consumed,
				"processed", processed,
				"failed", failed,
				"queue_length", queueLen,
				"elapsed", time.Since(startTime).Round(time.Millisecond),
			)

		case <-sigChan:
			logger.Info("Shutdown signal received, stopping...")
			cancel()
			running = false

		case <-ctx.Done():
			running = false
		}

		// Check if both services completed
		if !producer.IsRunning() && !consumer.IsRunning() {
			running = false
		}
	}

	// Wait for services to stop
	wg.Wait()

	// Print final statistics
	duration := time.Since(startTime)
	produced := producer.MessagesProduced()
	consumed := consumer.MessagesConsumed()
	processed := consumer.MessagesProcessed()
	failed := consumer.MessagesFailed()

	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("SPSC Queue Demo - Final Statistics")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("Messages Produced:  %d\n", produced)
	fmt.Printf("Messages Consumed:  %d\n", consumed)
	fmt.Printf("Messages Processed: %d\n", processed)
	fmt.Printf("Messages Failed:    %d\n", failed)
	fmt.Printf("Total Duration:     %v\n", duration.Round(time.Millisecond))

	if duration > 0 {
		throughput := float64(processed) / duration.Seconds()
		fmt.Printf("Throughput:         %.0f msg/sec\n", throughput)
	}

	mu.Lock()
	if processed > 0 {
		avgProcessing := processingTimeTotal / time.Duration(processed)
		fmt.Printf("Avg Processing:     %v\n", avgProcessing)
	}
	mu.Unlock()

	fmt.Println(strings.Repeat("=", 60))

	logger.Info("SPSC Queue Demo Completed")
}
