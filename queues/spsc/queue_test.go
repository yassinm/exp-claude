package spsc

import (
	"sync"
	"testing"
)

func TestQueueBasic(t *testing.T) {
	q := New[int](4)

	// Test empty queue
	if _, ok := q.TryPop(); ok {
		t.Fatal("Expected TryPop to fail on empty queue")
	}

	// Test push and pop
	if !q.TryPush(1) {
		t.Fatal("Failed to push to empty queue")
	}

	val, ok := q.TryPop()
	if !ok || val != 1 {
		t.Fatalf("Expected to pop 1, got %v, %v", val, ok)
	}
}

func TestQueueCapacity(t *testing.T) {
	q := New[int](4)

	// Fill the queue
	for i := 0; i < 4; i++ {
		if !q.TryPush(i) {
			t.Fatalf("Failed to push item %d", i)
		}
	}

	// Try to push one more (should fail)
	if q.TryPush(999) {
		t.Fatal("Should not be able to push to full queue")
	}

	// Pop all items
	for i := 0; i < 4; i++ {
		val, ok := q.TryPop()
		if !ok || val != i {
			t.Fatalf("Expected to pop %d, got %v, %v", i, val, ok)
		}
	}
}

func TestQueueConcurrent(t *testing.T) {
	const iterations = 100000
	q := New[int](1024)

	var wg sync.WaitGroup
	wg.Add(2)

	// Producer
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			q.Push(i)
		}
	}()

	// Consumer
	received := make([]int, 0, iterations)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			val := q.Pop()
			received = append(received, val)
		}
	}()

	wg.Wait()

	// Verify all values received in order
	if len(received) != iterations {
		t.Fatalf("Expected %d items, got %d", iterations, len(received))
	}

	for i := 0; i < iterations; i++ {
		if received[i] != i {
			t.Fatalf("Expected value %d at index %d, got %d", i, i, received[i])
		}
	}
}

func TestQueueLen(t *testing.T) {
	q := New[int](8)

	if q.Len() != 0 {
		t.Fatalf("Expected length 0, got %d", q.Len())
	}

	q.TryPush(1)
	q.TryPush(2)
	q.TryPush(3)

	if q.Len() != 3 {
		t.Fatalf("Expected length 3, got %d", q.Len())
	}

	q.TryPop()

	if q.Len() != 2 {
		t.Fatalf("Expected length 2, got %d", q.Len())
	}
}

func TestQueueCap(t *testing.T) {
	q := New[int](5) // Should round up to 8

	if q.Cap() != 8 {
		t.Fatalf("Expected capacity 8, got %d", q.Cap())
	}
}

func BenchmarkQueuePushPop(b *testing.B) {
	q := New[int](1024)

	var wg sync.WaitGroup
	wg.Add(2)

	// Producer
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			q.Push(i)
		}
	}()

	// Consumer
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			_ = q.Pop()
		}
	}()

	wg.Wait()
}
