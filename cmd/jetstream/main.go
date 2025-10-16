package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yassinm/exp-claude/internal/bluesky"
)

func main() {
	outputDir := flag.String("output", "./bluesky_data", "Directory to store Parquet files")
	collections := flag.String("collections", "app.bsky.feed.post", "Comma-separated list of collections to subscribe to")
	filename := flag.String("file", "", "Parquet filename (default: posts_<timestamp>.parquet)")
	flag.Parse()

	// Generate filename if not provided
	if *filename == "" {
		*filename = "posts_" + time.Now().Format("20060102_150405") + ".parquet"
	}

	log.Printf("Starting Jetstream client...")
	log.Printf("Output directory: %s", *outputDir)
	log.Printf("Output file: %s", *filename)
	log.Printf("Collections: %s", *collections)

	// Create Parquet writer
	pw, err := bluesky.NewParquetWriter(*outputDir)
	if err != nil {
		log.Fatalf("Failed to create Parquet writer: %v", err)
	}

	if err := pw.OpenFile(*filename); err != nil {
		log.Fatalf("Failed to open Parquet file: %v", err)
	}
	defer pw.Close()

	postCount := 0
	lastLog := time.Now()

	// Create event handler
	handler := func(event *bluesky.JetstreamEvent) error {
		// Only process commit events
		if event.Commit == nil {
			return nil
		}

		// Try to convert to post
		post, err := event.Commit.ToPost(event.Did, event.TimeUS)
		if err != nil {
			// Not a post or not a create operation, skip
			return nil
		}

		// Write post to Parquet file
		if err := pw.WritePost(post); err != nil {
			log.Printf("Failed to write post: %v", err)
			return err
		}

		postCount++

		// Log progress every 10 seconds
		if time.Since(lastLog) > 10*time.Second {
			log.Printf("Posts saved: %d (latest: %.60s...)", postCount, post.Text)
			lastLog = time.Now()
		}

		return nil
	}

	// Parse collections
	cols := []string{}
	if *collections != "" {
		cols = append(cols, *collections)
	}

	// Create Jetstream client
	client := bluesky.NewJetstreamClient(handler, bluesky.WithCollections(cols...))

	// Set up context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle interrupts
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("\nReceived interrupt, shutting down...")
		cancel()
	}()

	// Connect to Jetstream
	if err := client.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer client.Close()

	log.Println("Connected to Jetstream, listening for events... (Press Ctrl+C to stop)")

	// Listen for events
	if err := client.Listen(ctx); err != nil && err != context.Canceled {
		log.Printf("Listen error: %v", err)
	}

	log.Printf("\nShutdown complete. Total posts saved: %d", postCount)
}
