package mediasoupgo

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestSctpStreamParametersJSONOmitsUnsetOptionals verifies nil optional
// pointers are omitted instead of marshalled as null, which mediasoup-client
// rejects when it validates the sctpStreamParameters of a DataConsumer.
func TestSctpStreamParametersJSONOmitsUnsetOptionals(t *testing.T) {
	data, err := json.Marshal(&SctpStreamParameters{
		StreamID: 0,
		Ordered:  new(true),
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	got := string(data)
	if !strings.Contains(got, `"streamId":0`) || !strings.Contains(got, `"ordered":true`) {
		t.Errorf("marshalled params = %s, want streamId and ordered", got)
	}
	if strings.Contains(got, "maxPacketLifeTime") || strings.Contains(got, "maxRetransmits") {
		t.Errorf("marshalled params = %s, want unset optional fields omitted", got)
	}
}

// TestSctpParametersJSONTags verifies the camelCase wire field names expected
// by mediasoup-client for transport sctpParameters.
func TestSctpParametersJSONTags(t *testing.T) {
	data, err := json.Marshal(&SctpParameters{
		Port:                        5000,
		MaxSendMessageSize:          262144,
		MaxReceiveMessageSize:       262144,
		SendBufferSize:              1048576,
		PerStreamSendQueueLimit:     1048576,
		MaxReceiverWindowBufferSize: 1048576,
		IsDataChannel:               true,
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	got := string(data)
	for _, field := range []string{
		`"port":5000`,
		`"maxSendMessageSize":262144`,
		`"maxReceiveMessageSize":262144`,
		`"sendBufferSize":1048576`,
		`"perStreamSendQueueLimit":1048576`,
		`"maxReceiverWindowBufferSize":1048576`,
		`"isDataChannel":true`,
	} {
		if !strings.Contains(got, field) {
			t.Errorf("marshalled sctp parameters = %s, missing %s", got, field)
		}
	}
}
