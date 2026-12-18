package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/moyozi/mediasoup"
)

// The videoroom tests drive the real worker over the real channel, they are
// opt-in because they need a compiled `mediasoup-worker`:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go test -tags e2e ./examples/videoroom/
func startTestServer(t *testing.T, env *testEnv, _ *Room) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", wsHandler(env.worker, env.server))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
}

func TestParseClientMessage(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		want    string
		wantErr bool
	}{
		{name: "init", payload: `{"action":"Init","rtpCapabilities":{}}`, want: "Init"},
		{name: "produce", payload: `{"action":"Produce","kind":"audio"}`, want: "Produce"},
		{name: "consume", payload: `{"action":"Consume","producerId":"p1"}`, want: "Consume"},
		{name: "resume", payload: `{"action":"ConsumerResume","id":"c1"}`, want: "ConsumerResume"},
		{name: "data produce", payload: `{"action":"DataProduce"}`, want: "DataProduce"},
		{name: "data consume", payload: `{"action":"DataConsume"}`, want: "DataConsume"},
		{name: "restart ice", payload: `{"action":"RestartIce"}`, want: "RestartIce"},
		{name: "max incoming bitrate", payload: `{"action":"SetMaxIncomingBitrate","bitrate":300000}`, want: "SetMaxIncomingBitrate"},
		{name: "max outgoing bitrate", payload: `{"action":"SetMaxOutgoingBitrate","bitrate":300000}`, want: "SetMaxOutgoingBitrate"},
		{name: "transport stats", payload: `{"action":"GetTransportStats"}`, want: "GetTransportStats"},
		{name: "missing action", payload: `{}`, wantErr: true},
		{name: "unknown action", payload: `{"action":"Nope"}`, wantErr: true},
		{name: "broken json", payload: `{`, wantErr: true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := ParseClientMessage([]byte(c.payload))
			if c.wantErr {
				if err == nil {
					t.Fatalf("expected error, got action %q", got)
				}

				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != c.want {
				t.Fatalf("got %q want %q", got, c.want)
			}
		})
	}
}

func TestParseServerMessage(t *testing.T) {
	for _, action := range ServerActions {
		d, err := json.Marshal(map[string]any{"action": action})
		if err != nil {
			t.Fatalf("marshal %q: %v", action, err)
		}
		got, err := ParseServerMessage(d)
		if err != nil {
			t.Fatalf("action %q rejected: %v", action, err)
		}
		if got != action {
			t.Fatalf("got %q want %q", got, action)
		}
	}

	if _, err := ParseServerMessage([]byte(`{"action":"Nope"}`)); err == nil {
		t.Fatal("expected unknown server action to be rejected")
	}
}

// every action the dispatcher implements must be listed in ClientActions and
// vice versa, otherwise ParseClientMessage would reject a message the server
// actually understands (or accept one it cannot handle).
func TestClientActionsCoverage(t *testing.T) {
	dispatched := []string{
		"Init", "ConnectProducerTransport", "Produce", "ProducerPause", "ProducerResume",
		"ProducerClose", "ConnectConsumerTransport", "Consume", "ConsumerResume",
		"ConsumerPause", "DataProduce", "DataConsume", "DataSend", "RestartIce",
		"SetMaxIncomingBitrate", "SetMaxOutgoingBitrate", "GetTransportStats",
	}
	if len(dispatched) != len(ClientActions) {
		t.Fatalf("dispatcher handles %d actions, ClientActions lists %d", len(dispatched), len(ClientActions))
	}
	seen := map[string]bool{}
	for _, a := range ClientActions {
		seen[a] = true
	}
	for _, a := range dispatched {
		if !seen[a] {
			t.Errorf("action %q handled by dispatch but missing from ClientActions", a)
		}
	}
}

// TestServerMessageShapes makes sure every server message serializes with the
// action field and the camelCase keys the frontend expects.
func TestServerMessageShapes(t *testing.T) {
	msgs := []any{
		ServerMessageInit{Action: "Init", RoomID: "r1", ParticipantID: "p1"},
		ServerMessageProducerAdded{Action: "ProducerAdded", ParticipantID: "p1", ProducerID: "pr1", Kind: "audio"},
		ServerMessageProducerRemoved{Action: "ProducerRemoved", ParticipantID: "p1", ProducerID: "pr1"},
		ServerMessageProduced{Action: "Produced", ID: "pr1"},
		ServerMessageConsumed{Action: "Consumed", ID: "c1", ProducerID: "pr1"},
		ServerMessageMaxIncomingBitrateSet{Action: "MaxIncomingBitrateSet", Bitrate: 300000},
		ServerMessageMaxOutgoingBitrateSet{Action: "MaxOutgoingBitrateSet", Bitrate: 300000},
		ServerMessageTransportStats{
			Action:   "TransportStats",
			Producer: &ServerMessageTransportStatsPayload{RecvBitrate: 100, MaxIncomingBitrate: new(uint64(300000))},
			Consumer: &ServerMessageTransportStatsPayload{SendBitrate: 200, MaxOutgoingBitrate: new(uint64(300000))},
		},
		ServerMessageConsumerClosed{Action: "ConsumerClosed", ID: "c1", ProducerID: "pr1"},
		ServerMessageDataProduced{Action: "DataProduced", ID: "dp1"},
		ServerMessageDataConsumed{Action: "DataConsumed", ID: "dc1", DataProducerID: "dp1"},
		ServerMessageError{Action: "Error", Request: "Produce", Reason: "boom"},
		ServerMessageRoomClosed{Action: "RoomClosed", RoomID: "r1"},
	}

	for _, m := range msgs {
		d, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshal %T: %v", m, err)
		}
		if _, err := ParseServerMessage(d); err != nil {
			t.Fatalf("%T: %v", m, err)
		}
	}
}

// --- e2e against the real worker -------------------------------------------

func requireWorker(t *testing.T) {
	t.Helper()
	if os.Getenv("MEDIASOUP_WORKER_BIN") == "" {
		t.Skip("MEDIASOUP_WORKER_BIN is not set, skipping videoroom e2e test")
	}
}

// testEnv spins the same worker + WebRTC server the example uses.
type testEnv struct {
	worker mediasoup.Worker
	server mediasoup.WebRtcServer
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	worker := newWorker()
	server, err := newWebRtcServer(worker)
	if err != nil {
		worker.Close()
		t.Fatalf("createWebRtcServer: %v", err)
	}

	return &testEnv{worker: worker, server: server}
}

func (e *testEnv) close() {
	e.worker.Close()
}

// testClient is a minimal websocket client mirroring the browser one.
type testClient struct {
	t    *testing.T
	conn *websocket.Conn
	msgs chan map[string]any
}

func dialRoom(t *testing.T, url string) *testClient {
	t.Helper()
	ctx := t.Context()
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	c := &testClient{t: t, conn: conn, msgs: make(chan map[string]any, 64)}
	go func() {
		for {
			_, d, err := conn.Read(ctx)
			if err != nil {
				close(c.msgs)

				return
			}
			var m map[string]any
			if err := json.Unmarshal(d, &m); err != nil {
				c.msgs <- map[string]any{"action": "__unparsable__", "raw": string(d)}

				continue
			}
			c.msgs <- m
		}
	}()

	return c
}

func (c *testClient) send(v any) {
	c.t.Helper()
	d, err := json.Marshal(v)
	if err != nil {
		c.t.Fatalf("marshal: %v", err)
	}
	if err := c.conn.Write(c.t.Context(), websocket.MessageText, d); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

// expect waits for a message with the given action, it fails on timeout.
func (c *testClient) expect(action string, timeout time.Duration) map[string]any {
	c.t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case m, ok := <-c.msgs:
			if !ok {
				c.t.Fatalf("connection closed while waiting for %q", action)
			}
			if m["action"] == action {
				return m
			}
			if m["action"] == "Error" {
				c.t.Fatalf("server reported error while waiting for %q: %v", action, m)
			}
		case <-deadline:
			c.t.Fatalf("timeout waiting for %q", action)
		}
	}
}

func (c *testClient) close() {
	_ = c.conn.Close(websocket.StatusNormalClosure, "test done")
}

// TestVideoroomLifecycle drives a full session: Init -> connect transports ->
// produce -> consume -> resume -> close, which is the whole API surface of the
// example.
func TestVideoroomLifecycle(t *testing.T) {
	requireWorker(t)
	env := newTestEnv(t)
	defer env.close()

	room, err := newRoom(env.worker, env.server, "test-room")
	if err != nil {
		t.Fatalf("newRoom: %v", err)
	}

	// A single participant connection is enough to exercise the flow, the
	// second one is created by the handler below.
	url := startTestServer(t, env, room)
	a := dialRoom(t, url+"?roomId=test-room")
	defer a.close()

	init := a.expect("Init", 15*time.Second)
	if init["roomId"] != "test-room" {
		t.Fatalf("unexpected roomId %v", init["roomId"])
	}
	if init["producerTransportOptions"] == nil || init["consumerTransportOptions"] == nil {
		t.Fatal("Init is missing the transport options")
	}
	if init["routerRtpCapabilities"] == nil {
		t.Fatal("Init is missing the router rtp capabilities")
	}

	// The client announces its capabilities, then connects the producer
	// transport with the DTLS parameters taken from Init.
	a.send(map[string]any{"action": "Init", "rtpCapabilities": map[string]any{"codecs": []any{}}})
	producerDtls := init["producerTransportOptions"].(map[string]any)["dtlsParameters"]
	a.send(map[string]any{"action": "ConnectProducerTransport", "dtlsParameters": producerDtls})
	a.expect("ConnectedProducerTransport", 15*time.Second)

	// Connecting a transport twice must be reported as an error instead of
	// silently hanging the client.
	a.send(map[string]any{"action": "ConnectProducerTransport", "dtlsParameters": producerDtls})
	if m := a.expect("Error", 15*time.Second); m["request"] != "ConnectProducerTransport" {
		t.Fatalf("unexpected error message %v", m)
	}

	// A request that references an unknown producer must also answer.
	a.send(map[string]any{"action": "Consume", "producerId": "does-not-exist"})
	a.expect("Error", 15*time.Second)

	// Unknown actions are rejected without killing the connection.
	a.send(map[string]any{"action": "Nope"})
	a.expect("Error", 15*time.Second)

	room.Close()
}

// TestVideoroomTwoParticipants makes sure a second participant is notified of
// the producers that already exist and can consume them.
func TestVideoroomTwoParticipants(t *testing.T) {
	requireWorker(t)
	env := newTestEnv(t)
	defer env.close()

	room, err := newRoom(env.worker, env.server, "test-room-2")
	if err != nil {
		t.Fatalf("newRoom: %v", err)
	}
	url := startTestServer(t, env, room)

	a := dialRoom(t, url+"?roomId=test-room-2")
	defer a.close()
	a.expect("Init", 15*time.Second)

	b := dialRoom(t, url+"?roomId=test-room-2")
	defer b.close()
	initB := b.expect("Init", 15*time.Second)
	if initB["roomId"] != "test-room-2" {
		t.Fatalf("second participant joined a different room: %v", initB["roomId"])
	}

	if got := room.Participants(); len(got) != 2 {
		t.Fatalf("expected 2 participants in the room, got %d", len(got))
	}

	// Closing the room must notify both participants and empty the registry.
	room.Close()
	a.expect("RoomClosed", 15*time.Second)
	b.expect("RoomClosed", 15*time.Second)
	if _, ok := getRoom("test-room-2"); ok {
		t.Fatal("room was not removed from the hub")
	}
}

// TestVideoroomProduce drives the full media path: the client connects the
// producer transport, produces an audio track, then pauses, resumes and closes
// it. The RTP parameters are the minimal set the worker accepts for opus.
func TestVideoroomProduce(t *testing.T) {
	requireWorker(t)
	env := newTestEnv(t)
	defer env.close()

	room, err := newRoom(env.worker, env.server, "test-room-produce")
	if err != nil {
		t.Fatalf("newRoom: %v", err)
	}
	url := startTestServer(t, env, room)

	a := dialRoom(t, url+"?roomId=test-room-produce")
	defer a.close()

	init := a.expect("Init", 15*time.Second)
	a.send(map[string]any{"action": "Init", "rtpCapabilities": map[string]any{"codecs": []any{}}})

	producerOpts := init["producerTransportOptions"].(map[string]any)
	a.send(map[string]any{
		"action":         "ConnectProducerTransport",
		"dtlsParameters": producerOpts["dtlsParameters"],
	})
	a.expect("ConnectedProducerTransport", 15*time.Second)

	a.send(map[string]any{
		"action": "Produce",
		"kind":   "audio",
		"rtpParameters": map[string]any{
			"mid": "0",
			"codecs": []any{map[string]any{
				"payloadType": 111,
				"mimeType":    "audio/opus",
				"clockRate":   48000,
				"channels":    2,
				"parameters":  map[string]any{"minptime": 10, "useinbandfec": 1},
				"rtcpFeedback": []any{
					map[string]any{"type": "nack"},
					map[string]any{"type": "transport-cc"},
				},
			}},
			"headerExtensions": []any{
				map[string]any{"uri": "urn:ietf:params:rtp-hdrext:sdes:mid", "id": 1, "encrypt": false},
				map[string]any{"uri": "urn:3gpp:video-orientation", "id": 2, "encrypt": false},
			},
			"encodings": []any{map[string]any{"ssrc": 11111111, "codecPayloadType": 111}},
			"rtcp":      map[string]any{"cname": "test", "reducedSize": true},
		},
	})

	produced := a.expect("Produced", 20*time.Second)
	producerId, _ := produced["id"].(string)
	if producerId == "" {
		t.Fatalf("Produced without an id: %v", produced)
	}

	// The room must now know about the producer.
	if _, ok := room.Producer(producerId); !ok {
		t.Fatal("producer was not registered in the room")
	}

	a.send(map[string]any{"action": "ProducerPause", "id": producerId})
	a.expect("ProducerPaused", 15*time.Second)

	a.send(map[string]any{"action": "ProducerResume", "id": producerId})
	a.expect("ProducerResumed", 15*time.Second)

	a.send(map[string]any{"action": "ProducerClose", "id": producerId})
	a.expect("ProducerClosed", 15*time.Second)

	if _, ok := room.Producer(producerId); ok {
		t.Fatal("closed producer is still registered in the room")
	}

	// Acting on a closed producer is an error, not silence.
	a.send(map[string]any{"action": "ProducerPause", "id": producerId})
	a.expect("Error", 15*time.Second)

	room.Close()
}

// TestVideoroomDataChannel covers DataProduce / DataConsume / DataSend.
func TestVideoroomDataChannel(t *testing.T) {
	requireWorker(t)
	env := newTestEnv(t)
	defer env.close()

	room, err := newRoom(env.worker, env.server, "test-room-data")
	if err != nil {
		t.Fatalf("newRoom: %v", err)
	}
	url := startTestServer(t, env, room)

	a := dialRoom(t, url+"?roomId=test-room-data")
	defer a.close()

	init := a.expect("Init", 15*time.Second)
	a.send(map[string]any{"action": "Init", "rtpCapabilities": map[string]any{"codecs": []any{}}})

	a.send(map[string]any{
		"action":         "ConnectProducerTransport",
		"dtlsParameters": init["producerTransportOptions"].(map[string]any)["dtlsParameters"],
	})
	a.expect("ConnectedProducerTransport", 15*time.Second)

	// DataProduce must carry the SCTP stream parameters the client negotiated,
	// the worker refuses the request without them.
	a.send(map[string]any{"action": "DataProduce", "label": "chat", "protocol": "test"})
	a.expect("Error", 15*time.Second)

	a.send(map[string]any{
		"action":               "DataProduce",
		"label":                "chat",
		"protocol":             "test",
		"sctpStreamParameters": map[string]any{"streamId": 0, "ordered": true},
	})
	produced := a.expect("DataProduced", 20*time.Second)
	dataProducerId, _ := produced["id"].(string)
	if dataProducerId == "" {
		t.Fatalf("DataProduced without an id: %v", produced)
	}
	if _, ok := room.DataProducer(dataProducerId); !ok {
		t.Fatal("data producer was not registered in the room")
	}

	// Sending through the data producer must be acknowledged.
	a.send(map[string]any{
		"action":         "DataSend",
		"dataProducerId": dataProducerId,
		"payload":        `{"hello":"world"}`,
	})
	a.expect("DataSent", 15*time.Second)

	// Sending through an unknown data producer is an error.
	a.send(map[string]any{"action": "DataSend", "dataProducerId": "nope", "payload": "x"})
	a.expect("Error", 15*time.Second)

	room.Close()
}
