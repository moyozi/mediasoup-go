package mediasoupgo

import (
	"testing"
)

// TestSctpStreamIdAllocatorSequentialAllocation verifies that stream ids are
// handed out sequentially from 0, as the Node.js allocateSctpStreamId() does
// with its default nextSctpStreamId = 0.
func TestSctpStreamIdAllocatorSequentialAllocation(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	for i := uint16(0); i < 5; i++ {
		id, err := allocator.allocate()
		if err != nil {
			t.Fatalf("allocate() #%d returned error: %v", i, err)
		}

		if id != i {
			t.Fatalf("allocate() #%d returned %d, want %d", i, id, i)
		}
	}
}

// TestSctpStreamIdAllocatorReuseAfterRelease verifies that a released stream id
// can be allocated again.
func TestSctpStreamIdAllocatorReuseAfterRelease(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	first, err := allocator.allocate()
	if err != nil {
		t.Fatalf("allocate() returned error: %v", err)
	}

	second, err := allocator.allocate()
	if err != nil {
		t.Fatalf("allocate() returned error: %v", err)
	}

	if first != 0 || second != 1 {
		t.Fatalf("allocate() returned %d and %d, want 0 and 1", first, second)
	}

	// Release the first id and allocate again. nextSctpStreamId is now 2, so
	// the scan starts at 2 (which is free) and returns it. This matches the
	// Node.js allocateSctpStreamId() scan order.
	allocator.release(first)

	third, err := allocator.allocate()
	if err != nil {
		t.Fatalf("allocate() returned error: %v", err)
	}

	if third != 2 {
		t.Fatalf("allocate() returned %d after releasing %d, want 2", third, first)
	}

	// Release id 1 and keep allocating until the scan wraps around the whole
	// buffer and reuses it (nextSctpStreamId only wraps at maxSctpStreams).
	allocator.release(second)

	var reused bool

	for i := 0; i < maxSctpStreams; i++ {
		id, err := allocator.allocate()
		if err != nil {
			t.Fatalf("allocate() returned error: %v", err)
		}

		if id == first || id == second {
			reused = true

			break
		}
	}

	if !reused {
		t.Fatal("allocate() never reused a released stream id")
	}
}

// TestSctpStreamIdAllocatorResetOnNegotiatedMaxOutboundStreams mirrors the
// Node.js behaviour: when the negotiated max outbound streams is lower than
// nextSctpStreamId + 1, nextSctpStreamId is reset to 0.
func TestSctpStreamIdAllocatorResetOnNegotiatedMaxOutboundStreams(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	// Allocate ids 0 and 1, so nextSctpStreamId becomes 2.
	for i := 0; i < 2; i++ {
		if _, err := allocator.allocate(); err != nil {
			t.Fatalf("allocate() returned error: %v", err)
		}
	}

	// Negotiate only 2 outbound streams: nextSctpStreamId + 1 (3) > 2, so it
	// must be reset to 0 and the allocation restarts from id 0 (already used)
	// then id 2, which is free.
	allocator.setNegotiatedMaxOutboundStreams(2)

	id, err := allocator.allocate()
	if err != nil {
		t.Fatalf("allocate() returned error: %v", err)
	}

	if id != 2 {
		t.Fatalf("allocate() returned %d, want 2", id)
	}
}

// TestSctpStreamIdAllocatorNegotiatedMaxOutboundStreamsGetter verifies the
// value stored by setNegotiatedMaxOutboundStreams().
func TestSctpStreamIdAllocatorNegotiatedMaxOutboundStreamsGetter(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	if got := allocator.negotiatedMaxOutbound(); got != 0 {
		t.Fatalf("negotiatedMaxOutbound() returned %d, want 0 (unset)", got)
	}

	allocator.setNegotiatedMaxOutboundStreams(1024)

	if got := allocator.negotiatedMaxOutbound(); got != 1024 {
		t.Fatalf("negotiatedMaxOutbound() returned %d, want 1024", got)
	}
}

// TestSctpStreamIdAllocatorExhaustion verifies that allocating more than
// maxSctpStreams ids returns the same error message as Node.js.
func TestSctpStreamIdAllocatorExhaustion(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	// Allocate every available stream id.
	for i := 0; i < maxSctpStreams; i++ {
		if _, err := allocator.allocate(); err != nil {
			t.Fatalf("allocate() #%d returned error: %v", i, err)
		}
	}

	if _, err := allocator.allocate(); err != errNoSctpStreamIdAvailable {
		t.Fatalf("allocate() returned error %v, want %v", err, errNoSctpStreamIdAvailable)
	}
}

// TestSctpStreamIdAllocatorReleaseWithoutAllocateIsNoop verifies that releasing
// an id before any allocation does not panic (the buffer is lazily created).
func TestSctpStreamIdAllocatorReleaseWithoutAllocateIsNoop(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	allocator.release(42)
}

// TestSctpStreamIdAllocatorConcurrentAccess verifies that concurrent
// allocations never return the same stream id.
func TestSctpStreamIdAllocatorConcurrentAccess(t *testing.T) {
	allocator := &sctpStreamIdAllocator{}

	const goroutines = 100

	results := make(chan uint16, goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			id, err := allocator.allocate()
			if err != nil {
				t.Errorf("allocate() returned error: %v", err)

				return
			}

			results <- id
		}()
	}

	seen := make(map[uint16]bool, goroutines)

	for i := 0; i < goroutines; i++ {
		id := <-results

		if seen[id] {
			t.Fatalf("stream id %d allocated more than once", id)
		}

		seen[id] = true
	}
}
