package mediasoup

import (
	"testing"

	fbswebrtcserver "github.com/moyozi/mediasoup/internal/FBS/WebRtcServer"
)

// TestParseWebRtcServerDump verifies the WebRtcServer dump parsing, mirroring
// parseWebRtcServerDump() of the Node.js WebRtcServer module.
func TestParseWebRtcServerDump(t *testing.T) {
	dump := parseWebRtcServerDump(&fbswebrtcserver.DumpResponseT{
		Id: "webrtc-server-id",
		UdpSockets: []*fbswebrtcserver.IpPortT{
			{Ip: "0.0.0.0", Port: 44444},
		},
		TcpServers: []*fbswebrtcserver.IpPortT{
			{Ip: "0.0.0.0", Port: 44445},
		},
		WebRtcTransportIds: []string{"transport-1", "transport-2"},
		LocalIceUsernameFragments: []*fbswebrtcserver.IceUserNameFragmentT{
			{LocalIceUsernameFragment: "ufrag", WebRtcTransportId: "transport-1"},
		},
	})

	if dump.ID != "webrtc-server-id" {
		t.Errorf("ID = %q, want webrtc-server-id", dump.ID)
	}

	if len(dump.UDPSockets) != 1 || dump.UDPSockets[0].Port != 44444 {
		t.Errorf("UDPSockets = %+v, want one socket on port 44444", dump.UDPSockets)
	}

	if dump.UDPSockets[0].IP != "0.0.0.0" {
		t.Errorf("UDPSockets[0].IP = %q, want 0.0.0.0", dump.UDPSockets[0].IP)
	}

	if len(dump.TCPServers) != 1 || dump.TCPServers[0].Port != 44445 {
		t.Errorf("TCPServers = %+v, want one server on port 44445", dump.TCPServers)
	}

	if len(dump.WebRtcTransportIDs) != 2 {
		t.Errorf("WebRtcTransportIDs = %v, want 2 entries", dump.WebRtcTransportIDs)
	}

	if len(dump.LocalIceUsernameFragments) != 1 {
		t.Fatalf(
			"LocalIceUsernameFragments = %d entries, want 1",
			len(dump.LocalIceUsernameFragments),
		)
	}

	fragment := dump.LocalIceUsernameFragments[0]
	if fragment.LocalIceUsernameFragment != "ufrag" {
		t.Errorf("LocalIceUsernameFragment = %q, want ufrag", fragment.LocalIceUsernameFragment)
	}

	if fragment.WebRtcTransportID != "transport-1" {
		t.Errorf("WebRtcTransportID = %q, want transport-1", fragment.WebRtcTransportID)
	}
}

// TestParseWebRtcServerDumpSkipsNilEntries verifies that the parser tolerates
// nil entries in the lists, which the FlatBuffers decoder can produce for a
// partially filled vector.
func TestParseWebRtcServerDumpSkipsNilEntries(t *testing.T) {
	dump := parseWebRtcServerDump(&fbswebrtcserver.DumpResponseT{
		Id:                        "webrtc-server-id",
		UdpSockets:                []*fbswebrtcserver.IpPortT{nil},
		TcpServers:                []*fbswebrtcserver.IpPortT{nil},
		LocalIceUsernameFragments: []*fbswebrtcserver.IceUserNameFragmentT{nil},
	})

	if len(dump.UDPSockets) != 0 {
		t.Errorf("UDPSockets = %+v, want no entry for a nil socket", dump.UDPSockets)
	}

	if len(dump.TCPServers) != 0 {
		t.Errorf("TCPServers = %+v, want no entry for a nil server", dump.TCPServers)
	}

	if len(dump.LocalIceUsernameFragments) != 0 {
		t.Errorf(
			"LocalIceUsernameFragments = %+v, want no entry for a nil fragment",
			dump.LocalIceUsernameFragments,
		)
	}
}

// TestWebRtcServerDumpRequiresTheWorker verifies that Dump() reports the error
// of the channel instead of returning an empty dump, so that a caller cannot
// mistake a dead worker for an empty server.
func TestWebRtcServerDumpRequiresTheWorker(t *testing.T) {
	channel := lifecycleChannel()
	server := NewWebRtcServer("webrtc-server-id", channel, WebRtcServerAppData{})

	if _, err := server.Dump(); err == nil {
		t.Error("Dump() error = nil, want the channel error")
	}
}
