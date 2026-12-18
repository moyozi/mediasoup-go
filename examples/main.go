package main

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/moyozi/mediasoup"
)

func main() {
	w := mediasoup.NewWorker(&mediasoup.WorkerSettings{
		LogLevel:             new(mediasoup.Debug),
		LogTags:              mediasoup.DefaultLogTags(),
		RTCMinPort:           nil,
		RTCMaxPort:           nil,
		DTLSCertificateFile:  nil,
		DTLSPrivateKeyFile:   nil,
		LibwebrtcFieldTrials: nil,
	})
	defer w.Close()
	dumpresp, err := w.Dump()
	slog.Info("dump", "resp", dumpresp, "err", err)
	usage, err := w.GetResourceUsage()
	slog.Info("GetResourceUsage", "resp", usage, "err", err)

	w.UpdateSettings(
		&mediasoup.WorkerUpdateableSettings{
			LogLevel: string(mediasoup.Debug),
			LogTags:  []string{string(mediasoup.Message)},
		},
	)
	server, err := w.CreateWebRtcServer(
		&mediasoup.WebRtcServerOption{
			ListenInfos: []*mediasoup.TransportListenInfo{
				{
					Protocol:         mediasoup.UDPTransportProtocol,
					IP:               "0.0.0.0",
					AnnouncedAddress: new("127.0.0.1"),
					Port:             new(uint16(2233)),
					PortRange:        nil,
					Flags:            nil,
					SendBufferSize:   new(uint32(1024 * 100)),
					RecvBufferSize:   new(uint32(1024 * 100)),
				},
			},
		})

	slog.Info("createWebrtcserver", "server", server, "error", err)
	router, err := w.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: []*mediasoup.RtpCodecCapability{
			{
				PreferredPayloadType: nil,
				Kind:                 mediasoup.AudioMediaKind,
				MimeType:             "audio/opus",
				ClockRate:            48000,
				Channels:             new(byte(2)),
				RTCPFeedback: []*mediasoup.RtcpFeedback{
					{Type: "nack"},
					{Type: "transport-cc"},
				},
			},
		},
		AppData: mediasoup.RouterAppData{},
	})
	slog.Info("createRouter", "router", router, "err", err)
	// router
	webrtcTrans, err := router.CreateWebRtcTransport(
		&mediasoup.WebRtcTransportOptions{
			EnableUdp:                       new(true),
			EnableTcp:                       new(true),
			PreferUdp:                       nil,
			PreferTcp:                       nil,
			IceConsentTimeout:               nil,
			InitialAvailableOutgoingBitrate: nil,
			EnableSctp:                      new(true),
			MaxSendMessageSize:              nil,
			MaxReceiveMessageSize:           nil,
			SctpSendBufferSize:              nil,
			AppData:                         map[string]any{},
			WebRtcTransportListen: &mediasoup.WebRtcTransportListen{
				WebRtcServer: server,
			},
		},
	)

	fmt.Println(webrtcTrans, err)

	e := webrtcTrans.Connect(mediasoup.DtlsParameters{
		Role: new(mediasoup.ClientDtlsRole),
		Fingerprints: []mediasoup.DtlsFingerprint{{
			Algorithm: mediasoup.SHA256FingerprintAlgorithm,
			Value:     "A3:31:B9:80:7C:DD:36:0C:E3:8A:10:7C:D9:F0:40:33:80:EA:78:68:54:63:D4:6D:DA:42:05:CC:A7:B3:56:E8",
		}},
	})
	fmt.Println(e)
	producer, err := webrtcTrans.Produce(&mediasoup.ProducerOptions{
		ID:   nil,
		Kind: mediasoup.AudioMediaKind,
		RTPParameters: mediasoup.RtpParameters{
			MID: new("0"),
			Codecs: []*mediasoup.RtpCodecParameters{
				{
					PayloadType: 111,
					MimeType:    "audio/opus",
					ClockRate:   48000,
					Channels:    new(byte(2)),
					Parameters: map[string]any{
						"minptime":     10,
						"useinbandfec": 1,
					},
					RTCPFeedback: []*mediasoup.RtcpFeedback{
						{Type: "nack"},
						{Type: "transport-cc"},
					},
				},
			},
			HeaderExtensions: []*mediasoup.RtpHeaderExtensionParameters{
				{
					URI:     mediasoup.SSRCAudioLevelRtpHeaderExtensionUri,
					ID:      1,
					Encrypt: new(false),
				},
				{
					URI:     mediasoup.TransportWideCC01RtpHeaderExtensionUri,
					ID:      2,
					Encrypt: new(false),
				},
				{
					URI:     mediasoup.AbsSendTimeRtpHeaderExtensionUri,
					ID:      3,
					Encrypt: new(false),
				},
				{
					URI:     mediasoup.MIDRtpHeaderExtensionUri,
					ID:      4,
					Encrypt: new(false),
				},
			},
			Encodings: []*mediasoup.RtpEncodingParameters{
				{
					SSRC:                  new(uint32(1320542560)),
					RID:                   new("0"),
					CodecPayloadType:      new(byte(111)),
					RTX:                   &mediasoup.RTX{SSRC: 1320542560},
					DTX:                   new(false),
					ScalabilityMode:       nil,
					ScaleResolutionDownBy: nil,
					MaxBitrate:            new(uint64(2312312312)),
				},
			},
			RTCP: &mediasoup.RtcpParameters{
				CNAME:       new("0vcOi94DjwS/4A/x"),
				ReducedSize: new(true),
			},
		},
		AppData: map[string]any{},
	})
	fmt.Println(producer, err)
	time.Sleep(time.Hour)
}
