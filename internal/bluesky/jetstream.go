package bluesky

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/gorilla/websocket"
)

const (
	JetstreamURL = "wss://jetstream2.us-east.bsky.network/subscribe"
)

// JetstreamEvent represents an event from the Jetstream WebSocket
type JetstreamEvent struct {
	Did        string                 `json:"did"`
	TimeUS     int64                  `json:"time_us"`
	Type       string                 `json:"type"`
	Commit     *CommitEvent           `json:"commit,omitempty"`
	Identity   *IdentityEvent         `json:"identity,omitempty"`
	Account    *AccountEvent          `json:"account,omitempty"`
}

// CommitEvent represents a commit event (post, like, follow, etc.)
type CommitEvent struct {
	Rev        string                 `json:"rev"`
	Operation  string                 `json:"operation"` // create, update, delete
	Collection string                 `json:"collection"`
	RKey       string                 `json:"rkey"`
	Record     map[string]interface{} `json:"record,omitempty"`
	CID        string                 `json:"cid,omitempty"`
}

// IdentityEvent represents an identity change event
type IdentityEvent struct {
	Did    string `json:"did"`
	Handle string `json:"handle"`
	Seq    int64  `json:"seq"`
}

// AccountEvent represents an account status event
type AccountEvent struct {
	Active bool   `json:"active"`
	Did    string `json:"did"`
	Seq    int64  `json:"seq"`
	Status string `json:"status"`
}

// JetstreamClient handles WebSocket connection to Bluesky Jetstream
type JetstreamClient struct {
	url          string
	conn         *websocket.Conn
	eventHandler func(*JetstreamEvent) error
	collections  []string // filter by collections
}

// JetstreamOption configures the Jetstream client
type JetstreamOption func(*JetstreamClient)

// WithCollections filters events to only specified collections
func WithCollections(collections ...string) JetstreamOption {
	return func(jc *JetstreamClient) {
		jc.collections = collections
	}
}

// WithURL sets a custom Jetstream URL
func WithURL(url string) JetstreamOption {
	return func(jc *JetstreamClient) {
		jc.url = url
	}
}

// NewJetstreamClient creates a new Jetstream client
func NewJetstreamClient(handler func(*JetstreamEvent) error, opts ...JetstreamOption) *JetstreamClient {
	jc := &JetstreamClient{
		url:          JetstreamURL,
		eventHandler: handler,
	}

	for _, opt := range opts {
		opt(jc)
	}

	return jc
}

// Connect establishes WebSocket connection to Jetstream
func (jc *JetstreamClient) Connect(ctx context.Context) error {
	url := jc.url

	// Add collection filters to URL if specified
	if len(jc.collections) > 0 {
		url += "?wantedCollections="
		for i, col := range jc.collections {
			if i > 0 {
				url += ","
			}
			url += col
		}
	}

	log.Printf("Connecting to Jetstream: %s", url)

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, url, nil)
	if err != nil {
		return fmt.Errorf("failed to connect to Jetstream: %w", err)
	}

	jc.conn = conn
	return nil
}

// Listen starts listening for events from Jetstream
func (jc *JetstreamClient) Listen(ctx context.Context) error {
	if jc.conn == nil {
		return fmt.Errorf("not connected, call Connect() first")
	}

	defer jc.conn.Close()

	// Set up ping/pong to keep connection alive
	jc.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	jc.conn.SetPongHandler(func(string) error {
		jc.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	// Start ping ticker
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	go func() {
		for {
			select {
			case <-ticker.C:
				if err := jc.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					log.Printf("Ping error: %v", err)
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	// Read messages
	for {
		select {
		case <-ctx.Done():
			log.Println("Context cancelled, closing connection")
			return ctx.Err()
		default:
			_, message, err := jc.conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					return fmt.Errorf("websocket error: %w", err)
				}
				return err
			}

			var event JetstreamEvent
			if err := json.Unmarshal(message, &event); err != nil {
				log.Printf("Failed to unmarshal event: %v", err)
				continue
			}

			if jc.eventHandler != nil {
				if err := jc.eventHandler(&event); err != nil {
					log.Printf("Event handler error: %v", err)
				}
			}
		}
	}
}

// Close closes the WebSocket connection
func (jc *JetstreamClient) Close() error {
	if jc.conn != nil {
		return jc.conn.Close()
	}
	return nil
}

// ToPost converts a Jetstream commit event to a Post struct
func (ce *CommitEvent) ToPost(did string, timeUS int64) (*Post, error) {
	if ce.Collection != "app.bsky.feed.post" {
		return nil, fmt.Errorf("not a post event: %s", ce.Collection)
	}

	if ce.Operation != "create" {
		return nil, fmt.Errorf("not a create operation: %s", ce.Operation)
	}

	record := ce.Record
	if record == nil {
		return nil, fmt.Errorf("no record in commit")
	}

	post := &Post{
		URI:    fmt.Sprintf("at://%s/%s/%s", did, ce.Collection, ce.RKey),
		CID:    ce.CID,
		Author: did,
	}

	if text, ok := record["text"].(string); ok {
		post.Text = text
	}

	if createdAt, ok := record["createdAt"].(string); ok {
		post.CreatedAt = createdAt
	}

	if reply, ok := record["reply"].(map[string]interface{}); ok {
		if parent, ok := reply["parent"].(map[string]interface{}); ok {
			if uri, ok := parent["uri"].(string); ok {
				post.ReplyTo = uri
			}
		}
	}

	return post, nil
}
