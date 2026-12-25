package mediasoup

import (
	"errors"
	"sync"
)

// maxSctpStreams is the maximum number of streams in a SCTP association.
const maxSctpStreams = 65535

// errNoSctpStreamIdAvailable mirrors the Node.js
// `new Error('no sctpStreamId available')` thrown by allocateSctpStreamId().
var errNoSctpStreamIdAvailable = errors.New("no sctpStreamId available")

// sctpStreamIdAllocator allocates and releases SCTP stream ids of a Transport.
// It mirrors the `#sctpStreamIds` Buffer plus the `#nextSctpStreamId` and
// `#sctpNegotiatedMaxOutboundStreams` fields of the Node.js Transport class.
type sctpStreamIdAllocator struct {
	mu sync.Mutex

	// used marks, for every allocated stream id, whether it is in use. It's
	// lazily created (as in Node.js) when the first id is allocated.
	used []byte

	// negotiatedMaxOutboundStreams is the max number of negotiated outbound
	// SCTP streams. Zero means "unknown" (undefined in Node.js).
	negotiatedMaxOutboundStreams uint16

	// nextSctpStreamId is the candidate id for the next allocation.
	nextSctpStreamId int
}

// ensureLocked lazily allocates the buffer of stream ids, mirroring
// `Buffer.alloc(65535, 0)`.
func (a *sctpStreamIdAllocator) ensureLocked() {
	if a.used == nil {
		a.used = make([]byte, maxSctpStreams)
	}
}

// setNegotiatedMaxOutboundStreams stores the negotiated max outbound streams
// announced by the worker. Mirrors handleSctpNegotiatedCapabilities().
func (a *sctpStreamIdAllocator) setNegotiatedMaxOutboundStreams(count uint16) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.negotiatedMaxOutboundStreams = count
}

// negotiatedMaxOutbound mirrors reading `#sctpNegotiatedMaxOutboundStreams`.
func (a *sctpStreamIdAllocator) negotiatedMaxOutbound() uint16 {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.negotiatedMaxOutboundStreams
}

// allocate returns a free SCTP stream id.
func (a *sctpStreamIdAllocator) allocate() (uint16, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.ensureLocked()

	// It may happen that the SCTP association is connected after having created
	// many DataConsumers and hence some of them could have exceeded the max
	// number of SCTP outgoing streams.
	if a.negotiatedMaxOutboundStreams != 0 &&
		a.nextSctpStreamId+1 > int(a.negotiatedMaxOutboundStreams) {
		a.nextSctpStreamId = 0
	}

	length := len(a.used)

	for idx := 0; idx < length; idx++ {
		sctpStreamId := (a.nextSctpStreamId + idx) % length

		if a.used[sctpStreamId] == 0 {
			a.used[sctpStreamId] = 1
			a.nextSctpStreamId = sctpStreamId + 1

			return uint16(sctpStreamId), nil
		}
	}

	return 0, errNoSctpStreamIdAvailable
}

// release marks the given stream id as free again.
func (a *sctpStreamIdAllocator) release(sctpStreamId uint16) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.used == nil {
		return
	}

	// Bounds guard: 65535 is the largest uint16 yet the used slice has 65535
	// entries (index 0..65534), so an out of range id (for example the
	// "no id allocated" sentinel) would panic while holding the lock.
	if int(sctpStreamId) >= len(a.used) {
		return
	}

	a.used[sctpStreamId] = 0
}
