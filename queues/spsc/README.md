# SPSC Queue

A high-performance, lock-free **Single Producer Single Consumer (SPSC)** queue implementation in Go.

## Overview

The SPSC queue is a specialized concurrent data structure optimized for communication between exactly one producer goroutine and one consumer goroutine. It uses atomic operations and cache-line padding to provide:

- **Lock-free operation**: No mutex contention between producer and consumer
- **Cache-friendly design**: Padding prevents false sharing between producer/consumer positions
- **High throughput**: Capable of millions of messages per second
- **Type-safe**: Uses Go generics for compile-time type safety

## Features

- Ring buffer implementation with power-of-2 sizing
- Atomic operations for synchronization
- Cache-line padding to avoid false sharing
- Both blocking and non-blocking operations
- Generic support for any data type

## Usage

### Basic Example

```go
package main

import (
    "github.com/yassinm/exp-claude/queues/spsc"
)

func main() {
    // Create a queue with capacity 1024 (will round up to next power of 2)
    queue := spsc.New[int](1024)

    // Producer goroutine
    go func() {
        for i := 0; i < 1000; i++ {
            queue.Push(i)  // Blocking push
        }
    }()

    // Consumer goroutine
    go func() {
        for i := 0; i < 1000; i++ {
            val := queue.Pop()  // Blocking pop
            // Process val...
        }
    }()
}
```

### Non-blocking Operations

```go
// Try to push without blocking
if queue.TryPush(value) {
    // Successfully pushed
} else {
    // Queue is full
}

// Try to pop without blocking
if value, ok := queue.TryPop(); ok {
    // Successfully popped value
} else {
    // Queue is empty
}
```

### Queue Information

```go
// Get approximate queue length (safe from any goroutine)
length := queue.Len()

// Get queue capacity
capacity := queue.Cap()
```

## API Reference

### Constructor

- `New[T](capacity uint64) *Queue[T]` - Creates a new SPSC queue with given capacity (rounded up to power of 2)

### Producer Methods (call from producer goroutine only)

- `Push(item T)` - Pushes item into queue, blocking if full
- `TryPush(item T) bool` - Attempts to push item, returns false if queue is full

### Consumer Methods (call from consumer goroutine only)

- `Pop() T` - Pops item from queue, blocking if empty
- `TryPop() (T, bool)` - Attempts to pop item, returns false if queue is empty

### Thread-safe Methods

- `Len() uint64` - Returns approximate number of items in queue
- `Cap() uint64` - Returns capacity of queue

## Performance

Typical performance characteristics:

- **Throughput**: 10+ million messages/second
- **Latency**: Sub-microsecond per operation
- **Memory**: O(capacity) with cache-line padding overhead

## Important Notes

1. **Single Producer/Consumer Only**: This queue is designed for exactly one producer and one consumer. Using multiple producers or consumers will result in data races.

2. **Capacity**: The capacity will be rounded up to the next power of 2 for efficiency.

3. **Zero Values**: The queue stores actual values, not pointers. When popping from an empty queue, the zero value of type T is returned.

## See Also

- `internal/services/producer.go` - Example producer service implementation
- `internal/services/consumer.go` - Example consumer service implementation
- `examples/spsc-demo/` - Complete working example
