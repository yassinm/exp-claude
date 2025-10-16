package bluesky_test

import (
	"context"
	"log"
	"time"

	"github.com/yassinm/exp-claude/internal/bluesky"
)

func ExampleJetstreamClient() {
	// Create a Parquet writer to store posts
	pw, err := bluesky.NewParquetWriter("./jetstream_data")
	if err != nil {
		log.Fatal(err)
	}

	if err := pw.OpenFile("live_posts.parquet"); err != nil {
		log.Fatal(err)
	}
	defer pw.Close()

	postCount := 0

	// Create event handler that processes Jetstream events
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
		log.Printf("Saved post %d: %s by %s", postCount, post.Text[:min(50, len(post.Text))], post.Author)

		return nil
	}

	// Create Jetstream client that only listens to posts
	client := bluesky.NewJetstreamClient(
		handler,
		bluesky.WithCollections("app.bsky.feed.post"),
	)

	// Connect to Jetstream
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	log.Println("Connected to Jetstream, listening for posts...")

	// Listen for events (this will block until context is cancelled)
	if err := client.Listen(ctx); err != nil && err != context.DeadlineExceeded {
		log.Printf("Listen error: %v", err)
	}

	log.Printf("Finished. Saved %d posts to Parquet file", postCount)
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
