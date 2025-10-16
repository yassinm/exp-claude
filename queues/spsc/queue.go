package spsc

import (
	"runtime"
	"sync/atomic"
)

// Queue is a lock-free single producer single consumer (SPSC) queue.
// It uses a ring buffer with atomic operations for high-performance communication
// between exactly one producer goroutine and one consumer goroutine.
//
// This implementation uses padding to avoid false sharing between the producer
// and consumer positions which would cause cache line bouncing.
type Queue[T any] struct {
	// Producer-owned cache line
	_pad0    [8]uint64
	writePos uint64
	_pad1    [7]uint64

	// Consumer-owned cache line
	readPos uint64
	_pad2   [7]uint64

	// Shared read-only data
	buffer []T
	mask   uint64
}

// New creates a new SPSC queue with the given capacity.
// The capacity will be rounded up to the next power of 2 for efficiency.
func New[T any](capacity uint64) *Queue[T] {
	// Round up to next power of 2
	capacity = roundUpPowerOf2(capacity)

	return &Queue[T]{
		buffer: make([]T, capacity),
		mask:   capacity - 1,
	}
}

// TryPush attempts to push an item into the queue.
// Returns true if successful, false if the queue is full.
// This method should only be called by the producer goroutine.
func (q *Queue[T]) TryPush(item T) bool {
	writePos := q.writePos
	readPos := atomic.LoadUint64(&q.readPos)

	// Check if queue is full
	if writePos-readPos > q.mask {
		return false
	}

	// Write the item
	q.buffer[writePos&q.mask] = item

	// Update write position with release semantics
	atomic.StoreUint64(&q.writePos, writePos+1)

	return true
}

// Push pushes an item into the queue, spinning until space is available.
// This method should only be called by the producer goroutine.
func (q *Queue[T]) Push(item T) {
	for !q.TryPush(item) {
		runtime.Gosched()
	}
}

// TryPop attempts to pop an item from the queue.
// Returns the item and true if successful, or the zero value and false if empty.
// This method should only be called by the consumer goroutine.
func (q *Queue[T]) TryPop() (T, bool) {
	readPos := q.readPos
	writePos := atomic.LoadUint64(&q.writePos)

	// Check if queue is empty
	if readPos == writePos {
		var zero T
		return zero, false
	}

	// Read the item
	item := q.buffer[readPos&q.mask]

	// Update read position with release semantics
	atomic.StoreUint64(&q.readPos, readPos+1)

	return item, true
}

// Pop pops an item from the queue, spinning until an item is available.
// This method should only be called by the consumer goroutine.
func (q *Queue[T]) Pop() T {
	for {
		if item, ok := q.TryPop(); ok {
			return item
		}
		runtime.Gosched()
	}
}

// Len returns the approximate number of items in the queue.
// This is safe to call from any goroutine but the value may be stale.
func (q *Queue[T]) Len() uint64 {
	writePos := atomic.LoadUint64(&q.writePos)
	readPos := atomic.LoadUint64(&q.readPos)
	return writePos - readPos
}

// Cap returns the capacity of the queue.
func (q *Queue[T]) Cap() uint64 {
	return q.mask + 1
}

// roundUpPowerOf2 rounds up to the next power of 2
func roundUpPowerOf2(v uint64) uint64 {
	if v == 0 {
		return 1
	}
	v--
	v |= v >> 1
	v |= v >> 2
	v |= v >> 4
	v |= v >> 8
	v |= v >> 16
	v |= v >> 32
	v++
	return v
}
