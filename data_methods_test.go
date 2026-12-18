package mediasoup

import (
	"testing"

	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	fbswebrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
	"github.com/moyozi/mediasoup/internal/events"
)

// TestConsumerDumpGetType verifies the GetType() method of each ConsumerDump
// flavour: it is the union discriminator the callers use to type switch, and it
// mirrors the Node.js dump "type" field.
func TestConsumerDumpGetType(t *testing.T) {
	tests := []struct {
		name string
		dump ConsumerDump
		want string
	}{
		{name: "simple", dump: SimpleConsumerDump{Type: "simple"}, want: "simple"},
		{name: "simulcast", dump: SimulcastConsumerDump{Type: "simulcast"}, want: "simulcast"},
		{name: "svc", dump: SvcConsumerDump{Type: "svc"}, want: "svc"},
		{name: "pipe", dump: PipeConsumerDump{Type: "pipe"}, want: "pipe"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.dump.GetType(); got != tc.want {
				t.Errorf("GetType() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDataConsumerPauseResumeRequiresTheWorker verifies that a Pause()/Resume()
// whose worker request fails returns the error and does not emit any observer
// event nor change the paused state.
//
// Node.js awaits channel.request() and therefore rejects on failure; the Go SDK
// must not swallow that error (it used to, and the paused state was recorded
// anyway — the caller believed the DataConsumer was paused while the worker
// kept sending).
func TestDataConsumerPauseResumeRequiresTheWorker(t *testing.T) {
	channel := lifecycleChannel() // its writer is closed, so requests fail
	dc := NewDataConsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	observerPauses, observerResumes := 0, 0
	dc.Observer().On("pause", func(DataConsumerObserverEvents) { observerPauses++ })
	dc.Observer().On("resume", func(DataConsumerObserverEvents) { observerResumes++ })

	if err := dc.Pause(); err == nil {
		t.Error("Pause() error = nil, want the channel error (request failed)")
	}
	if observerPauses != 0 {
		t.Errorf("observer pause emitted %d times, want 0 (the request failed)", observerPauses)
	}
	if dc.Paused() {
		t.Error("Paused() = true, want false (the failed Pause() must not change state)")
	}

	if err := dc.Resume(); err == nil {
		t.Error("Resume() error = nil, want the channel error (request failed)")
	}
	if observerResumes != 0 {
		t.Errorf("observer resume emitted %d times, want 0 (the request failed)", observerResumes)
	}
}

// TestDataConsumerPausedGetters verifies the Paused() and DataProducerPaused()
// getters, which the worker fills when the DataConsumer is created.
func TestDataConsumerPausedGetters(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		true,
		true,
		nil,
		AppData{},
	)

	if !dc.Paused() {
		t.Error("Paused() = false, want true")
	}

	if !dc.DataProducerPaused() {
		t.Error("DataProducerPaused() = false, want true")
	}
}

// TestDataConsumerDataProducerPauseSkipsTheObserverEvent verifies that a
// DataProducer pause does not emit the DataConsumer observer pause event when
// the DataConsumer itself is paused, like the Node.js implementation.
func TestDataConsumerDataProducerPauseSkipsTheObserverEvent(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		true,
		false,
		nil,
		AppData{},
	)

	observerPauses := 0
	dc.Observer().On("pause", func(DataConsumerObserverEvents) { observerPauses++ })

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_DATAPRODUCER_PAUSE,
	})

	if observerPauses != 0 {
		t.Errorf(
			"observer pause emitted %d times, want 0 when the DataConsumer is already paused",
			observerPauses,
		)
	}

	if !dc.DataProducerPaused() {
		t.Error("DataProducerPaused() = false, want true after the pause notification")
	}
}

// TestDataProducerSendReturnsThePpid verifies that Send() notifies the worker
// with the resolved PPID and the payload, mirroring DataProducer.send() in Node.
func TestDataProducerSendResolvesThePpid(t *testing.T) {
	cases := []struct {
		name     string
		message  []byte
		isString bool
		ppid     *uint32
		wantPpid uint32
	}{
		{name: "string", message: []byte("hello"), isString: true, wantPpid: ppidWebRTCString},
		{name: "empty string", message: []byte{}, isString: true, wantPpid: ppidWebRTCStringEmpty},
		{name: "binary", message: []byte{1, 2}, wantPpid: ppidWebRTCBinary},
		{name: "empty binary", message: []byte{}, wantPpid: ppidWebRTCBinaryEmpty},
		{
			name:     "explicit ppid wins",
			message:  []byte("hello"),
			isString: true,
			ppid:     new(uint32(52)),
			wantPpid: 52,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ppid, message := resolveDataPpid(tc.message, tc.isString, tc.ppid)

			if ppid != tc.wantPpid {
				t.Errorf("ppid = %d, want %d", ppid, tc.wantPpid)
			}

			// An empty message is replaced by a 1 byte payload, as the SCTP
			// stack requires.
			if tc.wantPpid == ppidWebRTCStringEmpty && string(message) != " " {
				t.Errorf("message = %q, want a single space", message)
			}

			if tc.wantPpid == ppidWebRTCBinaryEmpty && len(message) != 1 {
				t.Errorf("message = %v, want 1 byte", message)
			}
		})
	}
}

// TestToFbsDtlsFingerprint verifies the DtlsFingerprint conversion used when
// connecting a WebRtcTransport: the algorithm name is mapped to the FlatBuffers
// enum and an empty value is replaced, since the worker would crash on it.
func TestToFbsDtlsFingerprint(t *testing.T) {
	cases := []struct {
		algorithm FingerprintAlgorithm
		want      fbswebrtctransport.FingerprintAlgorithm
	}{
		{algorithm: SHA1FingerprintAlgorithm, want: fbswebrtctransport.FingerprintAlgorithmSHA1},
		{algorithm: SHA224FingerprintAlgorithm, want: fbswebrtctransport.FingerprintAlgorithmSHA224},
		{algorithm: SHA256FingerprintAlgorithm, want: fbswebrtctransport.FingerprintAlgorithmSHA256},
		{algorithm: SHA384FingerprintAlgorithm, want: fbswebrtctransport.FingerprintAlgorithmSHA384},
		{algorithm: SHA512FingerprintAlgorithm, want: fbswebrtctransport.FingerprintAlgorithmSHA512},
	}

	for _, tc := range cases {
		t.Run(string(tc.algorithm), func(t *testing.T) {
			got := ToFbsDtlsFingerprint(DtlsFingerprint{
				Algorithm: tc.algorithm,
				Value:     "AA:BB:CC",
			})

			if got.Algorithm != tc.want {
				t.Errorf("Algorithm = %v, want %v", got.Algorithm, tc.want)
			}

			if got.Value != "AA:BB:CC" {
				t.Errorf("Value = %q, want AA:BB:CC", got.Value)
			}
		})
	}

	// An empty value would make the worker crash, so it is replaced.
	got := ToFbsDtlsFingerprint(DtlsFingerprint{Algorithm: SHA256FingerprintAlgorithm})
	if got.Value == "" {
		t.Error("Value = the empty string, want a placeholder for the worker")
	}
}

// TestToDtlsFingerprint verifies the reverse conversion, used when parsing the
// DTLS parameters the worker sends back.
func TestToDtlsFingerprint(t *testing.T) {
	got := ToDtlsFingerprint(&fbswebrtctransport.FingerprintT{
		Algorithm: fbswebrtctransport.FingerprintAlgorithmSHA256,
		Value:     "AA:BB:CC",
	})

	if got.Algorithm != SHA256FingerprintAlgorithm {
		t.Errorf("Algorithm = %q, want %q", got.Algorithm, SHA256FingerprintAlgorithm)
	}

	if got.Value != "AA:BB:CC" {
		t.Errorf("Value = %q, want AA:BB:CC", got.Value)
	}
}
