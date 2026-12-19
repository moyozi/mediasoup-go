// Stress / capacity test tool for one mediasoup-worker process.
//
// Scenarios:
//
//	streams    - maximum Producer streams (alternating audio/video) on one transport
//	conference - N participants, each publishing audio+video and consuming all others
//	fanout     - 1 audio+video publisher, N subscribers each consuming both streams
//	media      - real sustained RTP bitrate load over PlainTransport UDP fanout
//	pipe-fanout- 2 workers, PipeTransport(SRTP) relay from 1 publisher to N subscribers
//	pipe-bidir - 2 workers, bidirectional audio+video PipeTransport media exchange
//
// Run all scenarios:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress
//
// Run one scenario with custom limits:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress \
//	  -mode=fanout -fanout=5000 -parallel=8
package main

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moyozi/mediasoup"
)

var (
	mode             = flag.String("mode", "all", "scenario to run: all, streams, conference, fanout, media")
	maxStreams       = flag.Int("streams", 20000, "max Producer streams to create in streams mode")
	maxParticipants  = flag.Int("conference", 100, "participants to create in conference mode")
	maxSubscribers   = flag.Int("fanout", 5000, "subscribers to create in fanout mode")
	parallelism      = flag.Int("parallel", 8, "parallel object-creation workers")
	verifyFanout     = flag.Bool("verify", true, "send one audio and one video RTP packet and verify fanout delivery")
	mediaSubscribers = flag.Int("media-subscribers", 10, "PlainTransport subscribers in media mode")
	audioBitrate     = flag.Int("audio-bitrate", 48000, "target audio bitrate in bits/s in media mode")
	videoBitrate     = flag.Int("video-bitrate", 1500000, "target video bitrate in bits/s in media mode")
	audioPPS         = flag.Int("audio-pps", 50, "audio RTP packets per second in media mode")
	videoPPS         = flag.Int("video-pps", 300, "video RTP packets per second in media mode")
	mediaDuration    = flag.Duration("duration", 5*time.Second, "media send duration in media mode")
	pipeSubscribers  = flag.Int("pipe-subscribers", 20, "subscribers in pipe-fanout mode")
	pipeSRTP         = flag.Bool("pipe-srtp", true, "enable SRTP on PipeTransport in pipe modes")
	pipeBidirStreams = flag.Int("pipe-bidir-streams", 1, "audio+video stream pairs per worker in pipe-bidir mode")
)

const (
	audioPayloadType byte   = 111
	videoPayloadType byte   = 96
	fanoutAudioSSRC  uint32 = 0x0a0a0a0a
	fanoutVideoSSRC  uint32 = 0x0b0b0b0b
	mediaAudioSSRC   uint32 = 0x12121212
	mediaVideoSSRC   uint32 = 0x13131313
)

type report struct {
	mode        string
	target      int
	elapsed     time.Duration
	err         error
	workerPID   int
	workerRSS   int64
	workerRSS0  int64
	workerCPU   float64
	workerCPU0  float64
	parentCPU   float64
	parentCPU0  float64
	parentRSS   int64
	producers   int
	audioProd   int
	videoProd   int
	consumers   int
	participant int
	subscribers int

	verifyAudio int64
	verifyVideo int64

	worker2PID       int
	worker2RSS0      int64
	worker2RSS       int64
	worker2CPU0      float64
	worker2CPU       float64
	recvMultiplier   int
	pipeSRTP         bool
	pipeBidirStreams int

	mediaAudioBitrate    int
	mediaVideoBitrate    int
	mediaAudioPPS        int
	mediaVideoPPS        int
	mediaAudioPayloadLen int
	mediaVideoPayloadLen int
	sentAudioPackets     int64
	sentVideoPackets     int64
	sentBytes            int64
	recvAudioPackets     int64
	recvVideoPackets     int64
	recvBytes            int64
}

func (r report) String() string {
	status := "OK"
	if r.err != nil {
		status = "FAILED"
	}
	rssDelta := r.workerRSS - r.workerRSS0
	cpuDelta := r.workerCPU - r.workerCPU0
	rate := 0.0
	if r.elapsed > 0 {
		rate = float64(r.producers+r.consumers) / r.elapsed.Seconds()
	}
	parts := []string{
		fmt.Sprintf("mode=%s status=%s", r.mode, status),
		fmt.Sprintf("elapsed=%s", r.elapsed.Round(time.Millisecond)),
		fmt.Sprintf("producers=%d(audio=%d video=%d)", r.producers, r.audioProd, r.videoProd),
		fmt.Sprintf("consumers=%d", r.consumers),
		fmt.Sprintf("objects/s=%.0f", rate),
		fmt.Sprintf("worker_rss=%.1fMB(delta=%.1fMB)", float64(r.workerRSS)/1024, float64(rssDelta)/1024),
		fmt.Sprintf("worker_cpu=%.2fs", cpuDelta),
		fmt.Sprintf("parent_rss=%.1fMB", float64(r.parentRSS)/1024),
	}
	if r.mode == "conference" {
		parts = append(parts, fmt.Sprintf("participants=%d", r.participant))
	}
	if r.mode == "fanout" {
		parts = append(parts,
			fmt.Sprintf("subscribers=%d", r.subscribers),
			fmt.Sprintf("rtp_verify=audio:%d/%d video:%d/%d",
				r.verifyAudio, r.subscribers, r.verifyVideo, r.subscribers),
		)
	}
	if r.mode == "media" || strings.HasPrefix(r.mode, "pipe-") {
		multiplier := int64(r.recvMultiplier)
		if multiplier == 0 {
			multiplier = int64(r.subscribers)
		}
		expectedAudio := r.sentAudioPackets * multiplier
		expectedVideo := r.sentVideoPackets * multiplier
		audioLoss := percentLoss(r.recvAudioPackets, expectedAudio)
		videoLoss := percentLoss(r.recvVideoPackets, expectedVideo)
		sentMbps := 0.0
		recvMbps := 0.0
		if r.elapsed > 0 {
			sentMbps = float64(r.sentBytes) * 8 / r.elapsed.Seconds() / 1e6
			recvMbps = float64(r.recvBytes) * 8 / r.elapsed.Seconds() / 1e6
		}
		if r.mode == "media" || r.mode == "pipe-fanout" {
			parts = append(parts, fmt.Sprintf("subscribers=%d", r.subscribers))
		}
		if strings.HasPrefix(r.mode, "pipe-") {
			parts = append(parts, fmt.Sprintf("workers=2 pipe_srtp=%v", r.pipeSRTP))
			if r.mode == "pipe-bidir" {
				parts = append(parts, fmt.Sprintf("directions=2 stream_pairs_per_worker=%d", r.pipeBidirStreams))
			}
			if r.worker2PID > 0 {
				parts = append(parts,
					fmt.Sprintf("worker2_rss=%.1fMB(delta=%.1fMB)", float64(r.worker2RSS)/1024, float64(r.worker2RSS-r.worker2RSS0)/1024),
					fmt.Sprintf("worker2_cpu=%.2fs", r.worker2CPU-r.worker2CPU0),
				)
			}
		}
		parts = append(parts,
			fmt.Sprintf("parent_cpu=%.2fs", r.parentCPU-r.parentCPU0),
			fmt.Sprintf("configured=audio:%dkbps@%dpps video:%dkbps@%dpps",
				r.mediaAudioBitrate/1000, r.mediaAudioPPS, r.mediaVideoBitrate/1000, r.mediaVideoPPS),
			fmt.Sprintf("payload=audio:%dB video:%dB (RTP header excluded)",
				r.mediaAudioPayloadLen, r.mediaVideoPayloadLen),
			fmt.Sprintf("sent=audio:%d video:%d bytes=%d ingress=%.2fMbps",
				r.sentAudioPackets, r.sentVideoPackets, r.sentBytes, sentMbps),
			fmt.Sprintf("recv=audio:%d/%d video:%d/%d bytes=%d total_egress=%.2fMbps",
				r.recvAudioPackets, expectedAudio, r.recvVideoPackets, expectedVideo, r.recvBytes, recvMbps),
			fmt.Sprintf("loss=audio:%.4f%% video:%.4f%%", audioLoss, videoLoss),
		)
	}
	if r.err != nil {
		parts = append(parts, fmt.Sprintf("error=%v", r.err))
	}
	return strings.Join(parts, " ")
}

func main() {
	flag.Parse()

	if os.Getenv("MEDIASOUP_WORKER_BIN") == "" {
		fmt.Fprintln(os.Stderr, "MEDIASOUP_WORKER_BIN is required, for example:")
		fmt.Fprintln(os.Stderr, "  MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress")
		os.Exit(1)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelWarn,
	})))

	if *parallelism < 1 {
		*parallelism = 1
	}

	var reports []report
	switch *mode {
	case "streams":
		reports = append(reports, runStreams(*maxStreams))
	case "conference":
		reports = append(reports, runConference(*maxParticipants, *parallelism))
	case "fanout":
		reports = append(reports, runFanout(*maxSubscribers, *parallelism, *verifyFanout))
	case "media":
		reports = append(reports, runMedia(*mediaSubscribers, *audioBitrate, *videoBitrate, *audioPPS, *videoPPS, *mediaDuration, *parallelism))
	case "pipe-fanout":
		reports = append(reports, runPipeFanout(*pipeSubscribers, *pipeSRTP, *parallelism))
	case "pipe-bidir":
		reports = append(reports, runPipeBidir(*pipeBidirStreams, *pipeSRTP, *parallelism))
	case "all":
		reports = append(reports,
			runStreams(*maxStreams),
			runConference(*maxParticipants, *parallelism),
			runFanout(*maxSubscribers, *parallelism, *verifyFanout),
			runMedia(*mediaSubscribers, *audioBitrate, *videoBitrate, *audioPPS, *videoPPS, *mediaDuration, *parallelism),
			runPipeFanout(*pipeSubscribers, *pipeSRTP, *parallelism),
			runPipeBidir(*pipeBidirStreams, *pipeSRTP, *parallelism),
		)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", *mode)
		os.Exit(2)
	}

	fmt.Printf("conditions: worker_log=error parallel=%d codecs=audio/opus(48000Hz,2ch,PT111)+video/VP8(90000Hz,PT96) streams=control-plane-only(no-RTP) conference=control-plane-only(no-real-ICE/DTLS/SRTP-media) fanout=DirectTransport(1-audio+1-video-RTP-packet-per-subscriber,no-sustained-bitrate) media=PlainTransport-UDP(audio:%dbps@%dpps video:%dbps@%dpps subscribers=%d duration=%s;no-DTLS/SRTP/ICE) pipe=2-workers-PipeTransport(KeepID=true,EnableSrtp=%v) source/sinks=PlainTransport-UDP(audio:%dbps@%dpps video:%dbps@%dpps pipe_subscribers=%d pipe_bidir_streams=%d duration=%s)\n",
		*parallelism, *audioBitrate, *audioPPS, *videoBitrate, *videoPPS, *mediaSubscribers, *mediaDuration, *pipeSRTP, *audioBitrate, *audioPPS, *videoBitrate, *videoPPS, *pipeSubscribers, *pipeBidirStreams, *mediaDuration)
	for _, r := range reports {
		fmt.Println(r.String())
	}
	for _, r := range reports {
		if r.err != nil {
			os.Exit(1)
		}
	}
}

func runStreams(max int) report {
	r := report{mode: "streams", target: max}
	worker, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer worker.Close()
	r.workerPID = worker.Pid()
	r.workerRSS0 = readRSSKB(worker.Pid())
	r.workerCPU0 = readProcCPU(worker.Pid())

	router, err := createStressRouter(worker)
	if err != nil {
		r.err = fmt.Errorf("CreateRouter: %w", err)
		return r
	}
	server, err := createStressServer(worker)
	if err != nil {
		r.err = fmt.Errorf("CreateWebRtcServer: %w", err)
		return r
	}
	transport, err := createStressWebRtcTransport(router, server)
	if err != nil {
		r.err = fmt.Errorf("CreateWebRtcTransport: %w", err)
		return r
	}
	if err := connectStressTransport(transport); err != nil {
		r.err = fmt.Errorf("WebRtcTransport.Connect: %w", err)
		return r
	}

	started := time.Now()
	for i := 0; i < max; i++ {
		mid := strconv.Itoa(i)
		ssrc := uint32(0x40000000 + i)
		if i%2 == 0 {
			if _, err := transport.Produce(&mediasoup.ProducerOptions{
				Kind:          mediasoup.AudioMediaKind,
				RTPParameters: audioRTPParameters(mid, ssrc, audioPayloadType),
			}); err != nil {
				r.err = fmt.Errorf("producer #%d (audio): %w", i, err)
				break
			}
			r.audioProd++
		} else {
			if _, err := transport.Produce(&mediasoup.ProducerOptions{
				Kind:          mediasoup.VideoMediaKind,
				RTPParameters: videoRTPParameters(mid, ssrc, videoPayloadType),
			}); err != nil {
				r.err = fmt.Errorf("producer #%d (video): %w", i, err)
				break
			}
			r.videoProd++
		}
		r.producers++
	}
	r.elapsed = time.Since(started)
	r.finish(worker)
	return r
}

type confParticipant struct {
	transport     mediasoup.WebRtcTransport
	audioProducer mediasoup.Producer
	videoProducer mediasoup.Producer
}

func runConference(max int, parallel int) report {
	r := report{mode: "conference", target: max}
	worker, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer worker.Close()
	r.workerPID = worker.Pid()
	r.workerRSS0 = readRSSKB(worker.Pid())
	r.workerCPU0 = readProcCPU(worker.Pid())

	router, err := createStressRouter(worker)
	if err != nil {
		r.err = fmt.Errorf("CreateRouter: %w", err)
		return r
	}
	server, err := createStressServer(worker)
	if err != nil {
		r.err = fmt.Errorf("CreateWebRtcServer: %w", err)
		return r
	}

	started := time.Now()
	participants := make([]*confParticipant, max)
	var partAudio, partVideo atomic.Int64
	_, err = parallelFor(max, parallel, func(i int) error {
		transport, err := createStressWebRtcTransport(router, server)
		if err != nil {
			return fmt.Errorf("participant %d transport: %w", i, err)
		}
		if err := connectStressTransport(transport); err != nil {
			return fmt.Errorf("participant %d connect: %w", i, err)
		}
		audioSSRC := uint32(0x50000000 + i*2)
		videoSSRC := uint32(0x50000000 + i*2 + 1)
		audioProducer, err := transport.Produce(&mediasoup.ProducerOptions{
			Kind:          mediasoup.AudioMediaKind,
			RTPParameters: audioRTPParameters(fmt.Sprintf("a%d", i), audioSSRC, audioPayloadType),
		})
		if err != nil {
			return fmt.Errorf("participant %d audio producer: %w", i, err)
		}
		partAudio.Add(1)
		videoProducer, err := transport.Produce(&mediasoup.ProducerOptions{
			Kind:          mediasoup.VideoMediaKind,
			RTPParameters: videoRTPParameters(fmt.Sprintf("v%d", i), videoSSRC, videoPayloadType),
		})
		if err != nil {
			return fmt.Errorf("participant %d video producer: %w", i, err)
		}
		partVideo.Add(1)
		participants[i] = &confParticipant{
			transport:     transport,
			audioProducer: audioProducer,
			videoProducer: videoProducer,
		}
		return nil
	})
	r.audioProd = int(partAudio.Load())
	r.videoProd = int(partVideo.Load())
	r.producers = r.audioProd + r.videoProd
	r.participant = countNonNil(participants)
	if err != nil {
		r.err = err
		r.elapsed = time.Since(started)
		r.finish(worker)
		return r
	}

	caps := stressConsumerCapabilities()
	var consumers atomic.Int64
	_, err = parallelFor(max, parallel, func(i int) error {
		p := participants[i]
		for j, other := range participants {
			if i == j {
				continue
			}
			for _, producerID := range []string{other.audioProducer.ID(), other.videoProducer.ID()} {
				if _, err := p.transport.Consume(&mediasoup.ConsumerOptions{
					ProducerID:      producerID,
					RTPCapabilities: caps,
					EnableRtx:       new(false),
				}); err != nil {
					return fmt.Errorf("participant %d consume participant %d: %w", i, j, err)
				}
				consumers.Add(1)
			}
		}
		return nil
	})
	r.consumers = int(consumers.Load())
	r.elapsed = time.Since(started)
	if err != nil {
		r.err = err
	}
	r.finish(worker)
	return r
}

type fanoutSubscriber struct {
	transport     mediasoup.DirectTransport
	audioConsumer mediasoup.Consumer
	videoConsumer mediasoup.Consumer
}

func runFanout(max int, parallel int, verify bool) report {
	r := report{mode: "fanout", target: max}
	worker, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer worker.Close()
	r.workerPID = worker.Pid()
	r.workerRSS0 = readRSSKB(worker.Pid())
	r.workerCPU0 = readProcCPU(worker.Pid())

	router, err := createStressRouter(worker)
	if err != nil {
		r.err = fmt.Errorf("CreateRouter: %w", err)
		return r
	}
	publisher, err := router.CreateDirectTransport(&mediasoup.DirectTransportOptions{})
	if err != nil {
		r.err = fmt.Errorf("CreateDirectTransport(publisher): %w", err)
		return r
	}
	audioProducer, err := publisher.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.AudioMediaKind,
		RTPParameters: audioRTPParameters("pub-a", fanoutAudioSSRC, audioPayloadType),
	})
	if err != nil {
		r.err = fmt.Errorf("publisher audio producer: %w", err)
		return r
	}
	r.audioProd = 1
	videoProducer, err := publisher.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.VideoMediaKind,
		RTPParameters: videoRTPParameters("pub-v", fanoutVideoSSRC, videoPayloadType),
	})
	if err != nil {
		r.err = fmt.Errorf("publisher video producer: %w", err)
		return r
	}
	r.videoProd = 1
	r.producers = 2

	caps := stressConsumerCapabilities()
	subscribers := make([]*fanoutSubscriber, max)
	var consumers atomic.Int64
	var receivedAudio, receivedVideo atomic.Int64

	started := time.Now()
	_, err = parallelFor(max, parallel, func(i int) error {
		transport, err := router.CreateDirectTransport(&mediasoup.DirectTransportOptions{})
		if err != nil {
			return fmt.Errorf("subscriber %d transport: %w", i, err)
		}
		audioConsumer, err := transport.Consume(&mediasoup.ConsumerOptions{
			ProducerID:      audioProducer.ID(),
			RTPCapabilities: caps,
			EnableRtx:       new(false),
		})
		if err != nil {
			return fmt.Errorf("subscriber %d audio consumer: %w", i, err)
		}
		consumers.Add(1)
		videoConsumer, err := transport.Consume(&mediasoup.ConsumerOptions{
			ProducerID:      videoProducer.ID(),
			RTPCapabilities: caps,
			EnableRtx:       new(false),
		})
		if err != nil {
			return fmt.Errorf("subscriber %d video consumer: %w", i, err)
		}
		consumers.Add(1)

		audioConsumer.On("rtp", func(mediasoup.ConsumerEvents) { receivedAudio.Add(1) })
		videoConsumer.On("rtp", func(mediasoup.ConsumerEvents) { receivedVideo.Add(1) })
		subscribers[i] = &fanoutSubscriber{
			transport:     transport,
			audioConsumer: audioConsumer,
			videoConsumer: videoConsumer,
		}
		return nil
	})
	r.subscribers = countNonNil(subscribers)
	r.consumers = int(consumers.Load())
	r.elapsed = time.Since(started)
	if err != nil {
		r.err = err
		r.finish(worker)
		return r
	}

	if verify && max > 0 {
		audioProducer.Send(rtpPacket(audioPayloadType, 1, 0, fanoutAudioSSRC, []byte{0xf8, 0xff, 0xfe, 0x01}, false))
		videoProducer.Send(rtpPacket(videoPayloadType, 1, 0, fanoutVideoSSRC, []byte{0x10, 0x00, 0x00, 0x00, 0x9d, 0x01, 0x2a}, true))

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if receivedAudio.Load() >= int64(max) && receivedVideo.Load() >= int64(max) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		r.verifyAudio = receivedAudio.Load()
		r.verifyVideo = receivedVideo.Load()
		if r.verifyAudio < int64(max) || r.verifyVideo < int64(max) {
			r.err = fmt.Errorf(
				"fanout RTP verification incomplete: audio=%d video=%d want=%d",
				r.verifyAudio, r.verifyVideo, max,
			)
		}
	}

	r.finish(worker)
	return r
}

type mediaSubscriber struct {
	transport mediasoup.PlainTransport
	receiver  *net.UDPConn
	audioPT   byte
	videoPT   byte
}

type mediaStream struct {
	packet []byte
	seq    uint16
	ts     uint32
	tsStep uint32
	video  bool
	sent   uint64
}

func (s *mediaStream) next() []byte {
	s.seq++
	s.ts += s.tsStep
	binary.BigEndian.PutUint16(s.packet[2:4], s.seq)
	binary.BigEndian.PutUint32(s.packet[4:8], s.ts)
	if s.video && len(s.packet) >= 14 && s.sent > 0 {
		// VP8 payload header: inverse keyframe bit set means non-keyframe.
		s.packet[13] = 0x01
	}
	s.sent++
	return s.packet
}

func newMediaStream(payloadType byte, ssrc uint32, payloadLen int, tsStep uint32, video bool) *mediaStream {
	packet := make([]byte, 12+payloadLen)
	packet[0] = 0x80
	packet[1] = payloadType & 0x7f
	binary.BigEndian.PutUint32(packet[8:12], ssrc)
	if video && payloadLen >= 1 {
		// VP8 payload descriptor: start of partition, partition index 0.
		packet[12] = 0x10
		if payloadLen >= 2 {
			// Keyframe on the first packet; later packets flip this to 0x01.
			packet[13] = 0x00
		}
	}
	return &mediaStream{packet: packet, tsStep: tsStep, video: video}
}

func runMedia(subscriberCount, audioBps, videoBps, audioPacketsPerSec, videoPacketsPerSec int, duration time.Duration, parallel int) report {
	r := report{
		mode:              "media",
		target:            subscriberCount,
		mediaAudioBitrate: audioBps,
		mediaVideoBitrate: videoBps,
		mediaAudioPPS:     audioPacketsPerSec,
		mediaVideoPPS:     videoPacketsPerSec,
	}
	if subscriberCount <= 0 || audioBps <= 0 || videoBps <= 0 ||
		audioPacketsPerSec <= 0 || videoPacketsPerSec <= 0 || duration <= 0 {
		r.err = errors.New("invalid media mode parameters: subscribers/bitrates/pps/duration must be > 0")
		return r
	}
	audioPayloadLen, err := mediaPayloadLen(audioBps, audioPacketsPerSec)
	if err != nil {
		r.err = fmt.Errorf("audio bitrate configuration: %w", err)
		return r
	}
	videoPayloadLen, err := mediaPayloadLen(videoBps, videoPacketsPerSec)
	if err != nil {
		r.err = fmt.Errorf("video bitrate configuration: %w", err)
		return r
	}
	r.mediaAudioPayloadLen = audioPayloadLen
	r.mediaVideoPayloadLen = videoPayloadLen

	worker, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer worker.Close()
	r.workerPID = worker.Pid()
	r.workerRSS0 = readRSSKB(worker.Pid())
	r.workerCPU0 = readProcCPU(worker.Pid())
	r.parentCPU0 = readProcCPU(os.Getpid())

	router, err := createStressRouter(worker)
	if err != nil {
		r.err = fmt.Errorf("CreateRouter: %w", err)
		return r
	}
	publisher, err := router.CreatePlainTransport(&mediasoup.PlainTransportOptions{
		ListenInfo: &mediasoup.TransportListenInfo{
			Protocol: mediasoup.UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		Comedia:   new(true),
		EnableBwe: new(false),
	})
	if err != nil {
		r.err = fmt.Errorf("CreatePlainTransport(publisher): %w", err)
		return r
	}
	audioProducer, err := publisher.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.AudioMediaKind,
		RTPParameters: audioRTPParameters("media-a", mediaAudioSSRC, audioPayloadType),
	})
	if err != nil {
		r.err = fmt.Errorf("publisher audio producer: %w", err)
		return r
	}
	r.audioProd = 1
	videoProducer, err := publisher.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.VideoMediaKind,
		RTPParameters: videoRTPParameters("media-v", mediaVideoSSRC, videoPayloadType),
	})
	if err != nil {
		r.err = fmt.Errorf("publisher video producer: %w", err)
		return r
	}
	r.videoProd = 1
	r.producers = 2

	caps := stressConsumerCapabilities()
	subscribers := make([]*mediaSubscriber, subscriberCount)
	_, err = parallelFor(subscriberCount, parallel, func(i int) error {
		receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
		if err != nil {
			return fmt.Errorf("subscriber %d udp listener: %w", i, err)
		}
		_ = receiver.SetReadBuffer(4 << 20)
		receiverPort := uint16(receiver.LocalAddr().(*net.UDPAddr).Port)

		transport, err := router.CreatePlainTransport(&mediasoup.PlainTransportOptions{
			ListenInfo: &mediasoup.TransportListenInfo{
				Protocol: mediasoup.UDPTransportProtocol,
				IP:       "127.0.0.1",
				Port:     new(uint16(0)),
			},
			Comedia:   new(false),
			EnableBwe: new(false),
		})
		if err != nil {
			_ = receiver.Close()
			return fmt.Errorf("subscriber %d transport: %w", i, err)
		}
		if err := transport.Connect(&mediasoup.PlainTransportConnectParams{
			IP:   new("127.0.0.1"),
			Port: &receiverPort,
		}); err != nil {
			_ = receiver.Close()
			return fmt.Errorf("subscriber %d connect: %w", i, err)
		}
		audioConsumer, err := transport.Consume(&mediasoup.ConsumerOptions{
			ProducerID:      audioProducer.ID(),
			RTPCapabilities: caps,
			EnableRtx:       new(false),
		})
		if err != nil {
			_ = receiver.Close()
			return fmt.Errorf("subscriber %d audio consumer: %w", i, err)
		}
		videoConsumer, err := transport.Consume(&mediasoup.ConsumerOptions{
			ProducerID:      videoProducer.ID(),
			RTPCapabilities: caps,
			EnableRtx:       new(false),
		})
		if err != nil {
			_ = receiver.Close()
			return fmt.Errorf("subscriber %d video consumer: %w", i, err)
		}
		audioPT := audioConsumer.RTPParameters().Codecs[0].PayloadType
		videoPT := videoConsumer.RTPParameters().Codecs[0].PayloadType
		subscribers[i] = &mediaSubscriber{
			transport: transport,
			receiver:  receiver,
			audioPT:   audioPT,
			videoPT:   videoPT,
		}
		return nil
	})
	if err != nil {
		closeMediaReceivers(subscribers)
		r.err = err
		r.finish(worker)
		return r
	}
	defer closeMediaReceivers(subscribers)
	r.subscribers = subscriberCount
	r.consumers = subscriberCount * 2

	tuple := publisher.Tuple()
	sender, err := net.DialUDP("udp4", nil, &net.UDPAddr{
		IP:   net.IPv4(127, 0, 0, 1),
		Port: int(tuple.LocalPort),
	})
	if err != nil {
		r.err = fmt.Errorf("DialUDP(sender): %w", err)
		r.finish(worker)
		return r
	}
	defer sender.Close()

	audioStream := newMediaStream(
		audioPayloadType,
		mediaAudioSSRC,
		r.mediaAudioPayloadLen,
		mediaTimestampStep(48000, audioPacketsPerSec),
		false,
	)
	videoStream := newMediaStream(
		videoPayloadType,
		mediaVideoSSRC,
		r.mediaVideoPayloadLen,
		mediaTimestampStep(90000, videoPacketsPerSec),
		true,
	)

	var recvAudio, recvVideo, recvBytes atomic.Int64
	recvBufSize := max(2048, max(len(audioStream.packet), len(videoStream.packet))+64)
	var readWG sync.WaitGroup
	for _, sub := range subscribers {
		readWG.Add(1)
		go func(conn *net.UDPConn, audioPT, videoPT byte) {
			defer readWG.Done()
			buf := make([]byte, recvBufSize)
			for {
				n, _, err := conn.ReadFromUDP(buf)
				if err != nil {
					return
				}
				if n >= 2 {
					switch buf[1] & 0x7f {
					case audioPT:
						recvAudio.Add(1)
						recvBytes.Add(int64(n))
					case videoPT:
						recvVideo.Add(1)
						recvBytes.Add(int64(n))
					}
				}
			}
		}(sub.receiver, sub.audioPT, sub.videoPT)
	}

	var sentAudio, sentVideo atomic.Int64
	var sendErrMu sync.Mutex
	var sendErr error
	recordSendErr := func(err error) {
		if err == nil {
			return
		}
		sendErrMu.Lock()
		if sendErr == nil {
			sendErr = err
		}
		sendErrMu.Unlock()
	}

	done := make(chan struct{})
	timer := time.NewTimer(duration)
	go func() {
		<-timer.C
		close(done)
	}()

	started := time.Now()
	var sendWG sync.WaitGroup
	sendStream := func(stream *mediaStream, pps int, counter *atomic.Int64) {
		defer sendWG.Done()
		interval := time.Second / time.Duration(pps)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if _, err := sender.Write(stream.next()); err != nil {
				recordSendErr(err)
				return
			}
			counter.Add(1)
			select {
			case <-done:
				return
			case <-ticker.C:
			}
		}
	}
	sendWG.Add(2)
	go sendStream(audioStream, audioPacketsPerSec, &sentAudio)
	go sendStream(videoStream, videoPacketsPerSec, &sentVideo)
	sendWG.Wait()
	r.elapsed = time.Since(started)
	timer.Stop()

	// Let the worker flush in-flight packets to the UDP receivers.
	time.Sleep(300 * time.Millisecond)
	closeMediaReceivers(subscribers)
	readWG.Wait()

	r.sentAudioPackets = sentAudio.Load()
	r.sentVideoPackets = sentVideo.Load()
	r.sentBytes = r.sentAudioPackets*int64(len(audioStream.packet)) +
		r.sentVideoPackets*int64(len(videoStream.packet))
	r.recvAudioPackets = recvAudio.Load()
	r.recvVideoPackets = recvVideo.Load()
	r.recvBytes = recvBytes.Load()

	if sendErr != nil {
		r.err = fmt.Errorf("send RTP: %w", sendErr)
	} else {
		expectedAudio := r.sentAudioPackets * int64(subscriberCount)
		expectedVideo := r.sentVideoPackets * int64(subscriberCount)
		audioLoss := percentLoss(r.recvAudioPackets, expectedAudio)
		videoLoss := percentLoss(r.recvVideoPackets, expectedVideo)
		if r.recvAudioPackets == 0 || r.recvVideoPackets == 0 {
			r.err = fmt.Errorf("media mode received no RTP packets: audio=%d video=%d",
				r.recvAudioPackets, r.recvVideoPackets)
		} else if audioLoss > 1.0 || videoLoss > 1.0 {
			r.err = fmt.Errorf("media packet loss > 1%%: audio=%.4f%% video=%.4f%%",
				audioLoss, videoLoss)
		}
	}
	r.finish(worker)
	return r
}

func mediaPayloadLen(bitrateBps, pps int) (int, error) {
	if bitrateBps <= 0 || pps <= 0 {
		return 0, errors.New("bitrate and pps must be > 0")
	}
	packetBytes := float64(bitrateBps) / 8 / float64(pps)
	payloadLen := int(math.Round(packetBytes)) - 12
	if payloadLen < 1 {
		return 0, fmt.Errorf("bitrate %d bps at %d pps is too low for a 12-byte RTP header", bitrateBps, pps)
	}
	return payloadLen, nil
}

func mediaTimestampStep(clockRate, pps int) uint32 {
	step := clockRate / pps
	if step < 1 {
		step = 1
	}
	return uint32(step)
}

func closeMediaReceivers(subscribers []*mediaSubscriber) {
	for _, sub := range subscribers {
		if sub != nil && sub.receiver != nil {
			_ = sub.receiver.Close()
		}
	}
}

func percentLoss(received, expected int64) float64 {
	if expected <= 0 {
		return 0
	}
	loss := float64(expected-received) / float64(expected) * 100
	if loss < 0 {
		return 0
	}
	return loss
}

func (r *report) finish(worker mediasoup.Worker) {
	r.workerRSS = readRSSKB(worker.Pid())
	r.workerCPU = readProcCPU(worker.Pid())
	r.parentCPU = readProcCPU(os.Getpid())
	r.parentRSS = readRSSKB(os.Getpid())
}

func newStressWorker() (mediasoup.Worker, error) {
	w := mediasoup.NewWorker(&mediasoup.WorkerSettings{
		LogLevel: new(mediasoup.Error),
	})
	if w == nil {
		return nil, errors.New("failed to start mediasoup-worker")
	}
	return w, nil
}

func createStressRouter(worker mediasoup.Worker) (mediasoup.Router, error) {
	return worker.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: []*mediasoup.RtpCodecCapability{
			audioCodecCapability(),
			videoCodecCapability(),
		},
	})
}

func createStressServer(worker mediasoup.Worker) (mediasoup.WebRtcServer, error) {
	return worker.CreateWebRtcServer(&mediasoup.WebRtcServerOption{
		ListenInfos: []*mediasoup.TransportListenInfo{{
			Protocol:         mediasoup.UDPTransportProtocol,
			IP:               "127.0.0.1",
			AnnouncedAddress: new("127.0.0.1"),
			Port:             new(uint16(0)),
		}},
	})
}

func createStressWebRtcTransport(router mediasoup.Router, server mediasoup.WebRtcServer) (mediasoup.WebRtcTransport, error) {
	return router.CreateWebRtcTransport(&mediasoup.WebRtcTransportOptions{
		EnableUdp:             new(true),
		EnableTcp:             new(false),
		EnableSctp:            new(false),
		WebRtcTransportListen: &mediasoup.WebRtcTransportListen{WebRtcServer: server},
	})
}

func connectStressTransport(transport mediasoup.WebRtcTransport) error {
	return transport.Connect(mediasoup.DtlsParameters{
		Role: new(mediasoup.ClientDtlsRole),
		Fingerprints: []mediasoup.DtlsFingerprint{{
			Algorithm: mediasoup.SHA256FingerprintAlgorithm,
			Value:     "AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99",
		}},
	})
}

func audioCodecCapability() *mediasoup.RtpCodecCapability {
	return &mediasoup.RtpCodecCapability{
		Kind:      mediasoup.AudioMediaKind,
		MimeType:  "audio/opus",
		ClockRate: 48000,
		Channels:  new(byte(2)),
	}
}

func videoCodecCapability() *mediasoup.RtpCodecCapability {
	return &mediasoup.RtpCodecCapability{
		Kind:      mediasoup.VideoMediaKind,
		MimeType:  "video/VP8",
		ClockRate: 90000,
	}
}

func stressConsumerCapabilities() mediasoup.RtpCapabilities {
	return mediasoup.RtpCapabilities{
		Codecs: []*mediasoup.RtpCodecCapability{
			audioCodecCapability(),
			videoCodecCapability(),
		},
	}
}

func audioRTPParameters(mid string, ssrc uint32, payloadType byte) mediasoup.RtpParameters {
	return mediasoup.RtpParameters{
		MID: &mid,
		Codecs: []*mediasoup.RtpCodecParameters{{
			MimeType:    "audio/opus",
			PayloadType: payloadType,
			ClockRate:   48000,
			Channels:    new(byte(2)),
		}},
		Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &ssrc}},
	}
}

func videoRTPParameters(mid string, ssrc uint32, payloadType byte) mediasoup.RtpParameters {
	return mediasoup.RtpParameters{
		MID: &mid,
		Codecs: []*mediasoup.RtpCodecParameters{{
			MimeType:    "video/VP8",
			PayloadType: payloadType,
			ClockRate:   90000,
		}},
		Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &ssrc}},
	}
}

func rtpPacket(payloadType byte, seq uint16, timestamp uint32, ssrc uint32, payload []byte, marker bool) []byte {
	packet := make([]byte, 12+len(payload))
	packet[0] = 0x80
	packet[1] = payloadType & 0x7f
	if marker {
		packet[1] |= 0x80
	}
	binary.BigEndian.PutUint16(packet[2:4], seq)
	binary.BigEndian.PutUint32(packet[4:8], timestamp)
	binary.BigEndian.PutUint32(packet[8:12], ssrc)
	copy(packet[12:], payload)
	return packet
}

func parallelFor(n int, workers int, fn func(i int) error) (completed int64, firstErr error) {
	if n <= 0 {
		return 0, nil
	}
	if workers < 1 {
		workers = 1
	}
	if workers > n {
		workers = n
	}
	var next atomic.Int64
	var done atomic.Int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				stop := firstErr != nil
				mu.Unlock()
				if stop {
					return
				}
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if err := fn(i); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				done.Add(1)
			}
		}()
	}
	wg.Wait()
	return done.Load(), firstErr
}

func countNonNil[T any](values []*T) int {
	count := 0
	for _, v := range values {
		if v != nil {
			count++
		}
	}
	return count
}

func readRSSKB(pid int) int64 {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			v, _ := strconv.ParseInt(fields[1], 10, 64)
			return v
		}
	}
	return 0
}

// readProcCPU returns the worker process user+system CPU time in seconds.
func readProcCPU(pid int) float64 {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	s := string(data)
	end := strings.LastIndexByte(s, ')')
	if end < 0 || end+2 >= len(s) {
		return 0
	}
	// Field 3 is state; utime/stime are fields 14/15, i.e. indexes 11/12 here.
	fields := strings.Fields(s[end+2:])
	if len(fields) < 13 {
		return 0
	}
	utime, _ := strconv.ParseInt(fields[11], 10, 64)
	stime, _ := strconv.ParseInt(fields[12], 10, 64)
	const clockTicks = 100.0 // Linux CLK_TCK
	return math.Round((float64(utime+stime)/clockTicks)*100) / 100
}
