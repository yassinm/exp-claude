package bluesky_test

import (
	"fmt"
	"log"

	"github.com/yassinm/exp-claude/internal/bluesky"
)

func ExampleParquetWriter() {
	// Create a new ParquetWriter for local directory
	pw, err := bluesky.NewParquetWriter("./bluesky_data")
	if err != nil {
		log.Fatal(err)
	}

	// Open a file for writing
	if err := pw.OpenFile("posts.parquet"); err != nil {
		log.Fatal(err)
	}
	defer pw.Close()

	// Create sample posts
	posts := []*bluesky.Post{
		{
			URI:       "at://did:plc:user1/app.bsky.feed.post/abc123",
			CID:       "bafyreiabc123",
			Author:    "did:plc:user1",
			Text:      "Hello Bluesky!",
			CreatedAt: "2024-01-15T10:30:00Z",
			Likes:     42,
			Reposts:   5,
			Replies:   3,
		},
		{
			URI:       "at://did:plc:user2/app.bsky.feed.post/def456",
			CID:       "bafyreidef456",
			Author:    "did:plc:user2",
			Text:      "Building something cool!",
			CreatedAt: "2024-01-15T11:00:00Z",
			ReplyTo:   "at://did:plc:user1/app.bsky.feed.post/abc123",
			Likes:     15,
			Reposts:   2,
			Replies:   1,
		},
	}

	// Write posts to Parquet file
	if err := pw.WritePosts(posts); err != nil {
		log.Fatal(err)
	}

	fmt.Println("Posts written successfully")
	// Output: Posts written successfully
}
