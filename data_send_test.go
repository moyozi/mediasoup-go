package mediasoupgo

import (
	"testing"
)

// TestResolveDataPpid verifies the SCTP PPID resolution and the payload
// replacement of the empty messages, mirroring the Node.js DataConsumer.send()
// and DataProducer.send().
func TestResolveDataPpid(t *testing.T) {
	cases := []struct {
		name        string
		message     []byte
		isString    bool
		ppid        *uint32
		wantPpid    uint32
		wantMessage []byte
	}{
		{
			name:        "non empty string",
			message:     []byte("hello"),
			isString:    true,
			wantPpid:    ppidWebRTCString,
			wantMessage: []byte("hello"),
		},
		{
			name:        "empty string",
			message:     []byte{},
			isString:    true,
			wantPpid:    ppidWebRTCStringEmpty,
			wantMessage: []byte(" "),
		},
		{
			name:        "non empty binary",
			message:     []byte{1, 2, 3},
			isString:    false,
			wantPpid:    ppidWebRTCBinary,
			wantMessage: []byte{1, 2, 3},
		},
		{
			name:        "empty binary",
			message:     []byte{},
			isString:    false,
			wantPpid:    ppidWebRTCBinaryEmpty,
			wantMessage: []byte{0},
		},
		{
			name:        "explicit ppid is honoured",
			message:     []byte("hello"),
			isString:    true,
			ppid:        new(uint32(99)),
			wantPpid:    99,
			wantMessage: []byte("hello"),
		},
		{
			name:        "explicit empty string ppid replaces the payload",
			message:     []byte("hello"),
			isString:    true,
			ppid:        new(ppidWebRTCStringEmpty),
			wantPpid:    ppidWebRTCStringEmpty,
			wantMessage: []byte(" "),
		},
		{
			name:        "explicit empty binary ppid replaces the payload",
			message:     []byte("hello"),
			isString:    false,
			ppid:        new(ppidWebRTCBinaryEmpty),
			wantPpid:    ppidWebRTCBinaryEmpty,
			wantMessage: []byte{0},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ppid, message := resolveDataPpid(c.message, c.isString, c.ppid)

			if ppid != c.wantPpid {
				t.Errorf("ppid = %d, want %d", ppid, c.wantPpid)
			}

			if len(message) != len(c.wantMessage) {
				t.Fatalf(
					"message = %v (len %d), want %v (len %d)",
					message,
					len(message),
					c.wantMessage,
					len(c.wantMessage),
				)
			}

			for i := range message {
				if message[i] != c.wantMessage[i] {
					t.Errorf(
						"message = %v, want %v",
						message,
						c.wantMessage,
					)

					break
				}
			}
		})
	}
}

// TestDataPpidConstants verifies the PPID values documented by the WebRTC data
// channel specification and used by the Node.js implementation.
func TestDataPpidConstants(t *testing.T) {
	if ppidWebRTCString != 51 {
		t.Errorf("ppidWebRTCString = %d, want 51", ppidWebRTCString)
	}

	if ppidWebRTCBinary != 53 {
		t.Errorf("ppidWebRTCBinary = %d, want 53", ppidWebRTCBinary)
	}

	if ppidWebRTCStringEmpty != 56 {
		t.Errorf("ppidWebRTCStringEmpty = %d, want 56", ppidWebRTCStringEmpty)
	}

	if ppidWebRTCBinaryEmpty != 57 {
		t.Errorf("ppidWebRTCBinaryEmpty = %d, want 57", ppidWebRTCBinaryEmpty)
	}
}
