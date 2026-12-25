package mediasoup

import (
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
)

// TestParseRouterDumpResponse verifies parseRouterDumpResponse() against the
// Node.js one.
func TestParseRouterDumpResponse(t *testing.T) {
	dump := parseRouterDumpResponse(&rtc.RouterDumpT{
		Id:             "router-id",
		TransportIds:   []string{"transport-1"},
		RtpObserverIds: []string{"observer-1"},
		MapProducerIdConsumerIds: []*rtc.RouterProducerIdConsumerIdsEntryT{
			{ProducerId: "producer-1", ConsumerIds: []string{"consumer-1"}},
		},
		MapConsumerIdProducerId: []*rtc.RouterConsumerIdProducerIdEntryT{
			{ConsumerId: "consumer-1", ProducerId: "producer-1"},
		},
		MapProducerIdObserverIds: []*rtc.RouterProducerIdObserverIdsEntryT{
			{ProducerId: "producer-1", ObserverIds: []string{"observer-1"}},
		},
		MapDataProducerIdDataConsumerIds: []*rtc.RouterDataProducerIdDataConsumerIdsEntryT{
			{DataProducerId: "data-producer-1", DataConsumerIds: []string{"data-consumer-1"}},
		},
		MapDataConsumerIdDataProducerId: []*rtc.RouterDataConsumerIdDataProducerIdEntryT{
			{DataConsumerId: "data-consumer-1", DataProducerId: "data-producer-1"},
		},
	})

	if dump.ID != "router-id" {
		t.Errorf("ID = %q, want router-id", dump.ID)
	}

	if len(dump.TransportIDs) != 1 || dump.TransportIDs[0] != "transport-1" {
		t.Errorf("TransportIDs = %v, want [transport-1]", dump.TransportIDs)
	}

	if len(dump.RTPObserverIDs) != 1 || dump.RTPObserverIDs[0] != "observer-1" {
		t.Errorf("RTPObserverIDs = %v, want [observer-1]", dump.RTPObserverIDs)
	}

	if len(dump.MapProducerIDConsumerIDs) != 1 ||
		dump.MapProducerIDConsumerIDs[0].Key != "producer-1" ||
		len(dump.MapProducerIDConsumerIDs[0].Values) != 1 ||
		dump.MapProducerIDConsumerIDs[0].Values[0] != "consumer-1" {
		t.Errorf(
			"MapProducerIDConsumerIDs = %+v, want producer-1 -> [consumer-1]",
			dump.MapProducerIDConsumerIDs,
		)
	}

	if len(dump.MapConsumerIDProducerID) != 1 ||
		dump.MapConsumerIDProducerID[0].Key != "consumer-1" ||
		dump.MapConsumerIDProducerID[0].Value != "producer-1" {
		t.Errorf(
			"MapConsumerIDProducerID = %+v, want consumer-1 -> producer-1",
			dump.MapConsumerIDProducerID,
		)
	}

	if len(dump.MapProducerIDObserverIDs) != 1 ||
		dump.MapProducerIDObserverIDs[0].Key != "producer-1" {
		t.Errorf("MapProducerIDObserverIDs = %+v", dump.MapProducerIDObserverIDs)
	}

	if len(dump.MapDataProducerIDDataConsumerIDs) != 1 ||
		dump.MapDataProducerIDDataConsumerIDs[0].Key != "data-producer-1" {
		t.Errorf(
			"MapDataProducerIDDataConsumerIDs = %+v",
			dump.MapDataProducerIDDataConsumerIDs,
		)
	}

	if len(dump.MapDataConsumerIDDataProducerID) != 1 ||
		dump.MapDataConsumerIDDataProducerID[0].Value != "data-producer-1" {
		t.Errorf(
			"MapDataConsumerIDDataProducerID = %+v",
			dump.MapDataConsumerIDDataProducerID,
		)
	}
}

// TestParseRouterDumpResponseNilSafety verifies that nil entries in the
// response do not panic.
func TestParseRouterDumpResponseNilSafety(t *testing.T) {
	dump := parseRouterDumpResponse(&rtc.RouterDumpT{
		Id:                               "router-id",
		MapProducerIdConsumerIds:         []*rtc.RouterProducerIdConsumerIdsEntryT{nil},
		MapConsumerIdProducerId:          []*rtc.RouterConsumerIdProducerIdEntryT{nil},
		MapProducerIdObserverIds:         []*rtc.RouterProducerIdObserverIdsEntryT{nil},
		MapDataProducerIdDataConsumerIds: []*rtc.RouterDataProducerIdDataConsumerIdsEntryT{nil},
		MapDataConsumerIdDataProducerId:  []*rtc.RouterDataConsumerIdDataProducerIdEntryT{nil},
	})

	if len(dump.MapProducerIDConsumerIDs) != 0 {
		t.Errorf("MapProducerIDConsumerIDs = %+v, want empty", dump.MapProducerIDConsumerIDs)
	}
}

// TestClone verifies the Clone() helper used as the counterpart of the Node.js
// utils.clone().
func TestClone(t *testing.T) {
	source := RtpParameters{
		MID: new("0"),
		Codecs: []*RtpCodecParameters{
			{
				MimeType:    "audio/opus",
				PayloadType: 111,
				ClockRate:   48000,
				Parameters:  map[string]any{"minptime": 10},
			},
		},
	}

	cloned := Clone(source)

	if len(cloned.Codecs) != 1 {
		t.Fatalf("cloned codecs = %d, want 1", len(cloned.Codecs))
	}

	// A deep copy must not share the inner pointers.
	cloned.Codecs[0].MimeType = "video/VP8"

	if source.Codecs[0].MimeType != "audio/opus" {
		t.Errorf(
			"source MimeType = %q, want audio/opus (the source was mutated)",
			source.Codecs[0].MimeType,
		)
	}
}

// TestCloneSlice verifies the CloneSlice() helper, including the nil input
// handling.
func TestCloneSlice(t *testing.T) {
	if got := CloneSlice[RtpEncodingParameters](nil); got != nil {
		t.Errorf("CloneSlice(nil) = %v, want nil", got)
	}

	source := []*RtpEncodingParameters{
		{
			SSRC:       new(uint32(1111)),
			RTX:        &RTX{SSRC: 2222},
			MaxBitrate: new(uint64(3000000)),
		},
	}

	cloned := CloneSlice(source)

	if len(cloned) != 1 {
		t.Fatalf("cloned encodings = %d, want 1", len(cloned))
	}

	if cloned[0].RTX == nil || cloned[0].RTX.SSRC != 2222 {
		t.Fatalf("cloned RTX = %+v, want ssrc 2222", cloned[0].RTX)
	}

	cloned[0].RTX.SSRC = 9999

	if source[0].RTX.SSRC != 2222 {
		t.Error("the source RTX was mutated, so the slice was not deep copied")
	}
}
