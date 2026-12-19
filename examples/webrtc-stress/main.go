// WebRtcTransport stress test with real Pion WebRTC clients (ICE + DTLS + SRTP).
//
// Scenarios:
//
//	conference - N participants; each publishes audio+video on a WebRtcTransport
//	             and consumes all other participants' audio+video on a second
//	             WebRtcTransport using a real Pion PeerConnection.
//	fanout       - 1 audio+video publisher and N subscribers. Every subscriber
//	               uses its own WebRtcTransport + Pion PeerConnection.
//	two-worker-fanout - 2 workers, 1 publisher on worker A piped to worker B,
//	               N WebRTC subscribers split across both workers.
//	two-worker-multipub - 2 workers, P publishers on worker A piped to worker B,
//	               N WebRTC subscribers (each consuming all P streams) split
//	               across both workers.
//
// Run:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run . \
//	  -mode=conference -conference-participants=5 -duration=5s
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"

	"github.com/moyozi/mediasoup"
)

const (
	audioPayloadType byte   = 111
	videoPayloadType byte   = 96
	audioClockRate   uint32 = 48000
	videoClockRate   uint32 = 90000
	audioChannels    uint16 = 2
)

var (
	mode                 = flag.String("mode", "all", "scenario: all, conference, fanout")
	participants         = flag.Int("conference-participants", 4, "participants in conference mode")
	subscribers          = flag.Int("subscribers", 4, "subscribers in fanout mode")
	audioBitrate         = flag.Int("audio-bitrate", 48000, "target audio bitrate in bits/s")
	videoBitrate         = flag.Int("video-bitrate", 1500000, "target video bitrate in bits/s")
	audioPPS             = flag.Int("audio-pps", 50, "audio RTP packets per second")
	videoPPS             = flag.Int("video-pps", 300, "video RTP packets per second")
	duration             = flag.Duration("duration", 5*time.Second, "media send duration")
	parallelism          = flag.Int("parallel", 4, "parallel peer setup workers")
	twoWorkerSubscribers = flag.Int("two-worker-subscribers", 20, "total subscribers for two-worker modes (split across both workers)")
	twoWorkerPublishers  = flag.Int("two-worker-publishers", 2, "publishers on worker A in two-worker-multipub mode")
	pipeSRTP             = flag.Bool("pipe-srtp", true, "enable SRTP on PipeTransport between workers")
)

type report struct {
	mode         string
	participants int
	publishers   int
	subscribers  int
	workers      int
	pipeSRTP     bool
	transports   int
	producers    int
	consumers    int
	elapsed      time.Duration
	err          error

	workerPID   int
	workerRSS0  int64
	workerRSS   int64
	workerCPU0  float64
	workerCPU   float64
	worker2PID  int
	worker2RSS0 int64
	worker2RSS  int64
	worker2CPU0 float64
	worker2CPU  float64
	parentCPU0  float64
	parentCPU   float64
	parentRSS   int64

	audioBitrate int
	videoBitrate int
	audioPPS     int
	videoPPS     int
	audioPayload int
	videoPayload int

	sentAudio    int64
	sentVideo    int64
	sentBytes    int64
	recvAudio    int64
	recvVideo    int64
	recvBytes    int64
	tracks       int64
	receiveFails int64
}

func (r report) String() string {
	status := "OK"
	if r.err != nil {
		status = "FAILED"
	}
	receiverCount := int64(receiversPerProducer(r))
	audioExpected := r.sentAudio * receiverCount
	videoExpected := r.sentVideo * receiverCount
	audioLoss := percentLoss(r.recvAudio, audioExpected)
	videoLoss := percentLoss(r.recvVideo, videoExpected)
	rssDelta := r.workerRSS - r.workerRSS0
	workerCPU := r.workerCPU - r.workerCPU0
	parentCPU := r.parentCPU - r.parentCPU0
	ingressMbps := 0.0
	egressMbps := 0.0
	if r.elapsed > 0 {
		ingressMbps = float64(r.sentBytes) * 8 / r.elapsed.Seconds() / 1e6
		egressMbps = float64(r.recvBytes) * 8 / r.elapsed.Seconds() / 1e6
	}
	parts := []string{
		fmt.Sprintf("mode=%s status=%s", r.mode, status),
		fmt.Sprintf("elapsed=%s", r.elapsed.Round(time.Millisecond)),
		fmt.Sprintf("participants=%d publishers=%d subscribers=%d", r.participants, r.publishers, r.subscribers),
		fmt.Sprintf("transports=%d producers=%d consumers=%d tracks=%d", r.transports, r.producers, r.consumers, r.tracks),
		fmt.Sprintf("configured=audio:%dkbps@%dpps video:%dkbps@%dpps rtp_payload=audio:%dB video:%dB",
			r.audioBitrate/1000, r.audioPPS, r.videoBitrate/1000, r.videoPPS, r.audioPayload, r.videoPayload),
		fmt.Sprintf("sent=audio:%d video:%d bytes=%d ingress=%.2fMbps", r.sentAudio, r.sentVideo, r.sentBytes, ingressMbps),
		fmt.Sprintf("recv=audio:%d/%d video:%d/%d bytes=%d egress=%.2fMbps loss=audio:%.4f%% video:%.4f%%",
			r.recvAudio, audioExpected, r.recvVideo, videoExpected, r.recvBytes, egressMbps, audioLoss, videoLoss),
		fmt.Sprintf("worker_rss=%.1fMB(delta=%.1fMB) worker_cpu=%.2fs", float64(r.workerRSS)/1024, float64(rssDelta)/1024, workerCPU),
		fmt.Sprintf("parent_rss=%.1fMB parent_cpu=%.2fs", float64(r.parentRSS)/1024, parentCPU),
	}
	if r.worker2PID > 0 {
		parts = append(parts,
			fmt.Sprintf("workers=%d pipe_srtp=%v", r.workers, r.pipeSRTP),
			fmt.Sprintf("worker2_rss=%.1fMB(delta=%.1fMB) worker2_cpu=%.2fs",
				float64(r.worker2RSS)/1024,
				float64(r.worker2RSS-r.worker2RSS0)/1024,
				r.worker2CPU-r.worker2CPU0),
		)
	}
	if r.receiveFails > 0 {
		parts = append(parts, fmt.Sprintf("track_read_errors=%d", r.receiveFails))
	}
	if r.err != nil {
		parts = append(parts, fmt.Sprintf("error=%v", r.err))
	}
	return strings.Join(parts, " ")
}

func receiversPerProducer(r report) int {
	if r.mode == "conference" {
		if r.participants > 1 {
			return r.participants - 1
		}
		return 0
	}
	return r.subscribers
}

func main() {
	flag.Parse()
	if os.Getenv("MEDIASOUP_WORKER_BIN") == "" {
		fmt.Fprintln(os.Stderr, "MEDIASOUP_WORKER_BIN is required, for example:")
		fmt.Fprintln(os.Stderr, "  MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/webrtc-stress")
		os.Exit(1)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))
	if *parallelism < 1 {
		*parallelism = 1
	}

	var reports []report
	switch *mode {
	case "conference":
		reports = append(reports, runConference(*participants, *parallelism))
	case "fanout":
		reports = append(reports, runFanout(*subscribers, *parallelism))
	case "two-worker-fanout":
		reports = append(reports, runTwoWorkerFanout(*twoWorkerSubscribers, *parallelism, *pipeSRTP))
	case "two-worker-multipub":
		reports = append(reports, runTwoWorkerMultipub(*twoWorkerPublishers, *twoWorkerSubscribers, *parallelism, *pipeSRTP))
	case "all":
		reports = append(reports,
			runConference(*participants, *parallelism),
			runFanout(*subscribers, *parallelism),
			runTwoWorkerFanout(*twoWorkerSubscribers, *parallelism, *pipeSRTP),
			runTwoWorkerMultipub(*twoWorkerPublishers, *twoWorkerSubscribers, *parallelism, *pipeSRTP),
		)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", *mode)
		os.Exit(2)
	}

	fmt.Printf("conditions: transport=WebRtcTransport(ICE/DTLS/SRTP,UDP,127.0.0.1) clients=pion/webrtc(v4) worker_log=error parallel=%d codecs=audio/opus(48000Hz,2ch,PT111)+video/VP8(90000Hz,PT96) audio=%dbps@%dpps video=%dbps@%dpps duration=%s workers=2(pipe=PipeTransport KeepID=true EnableSrtp=%v) two_worker_subscribers=%d two_worker_publishers=%d\n",
		*parallelism, *audioBitrate, *audioPPS, *videoBitrate, *videoPPS, *duration, *pipeSRTP, *twoWorkerSubscribers, *twoWorkerPublishers)
	for _, r := range reports {
		fmt.Println(r.String())
	}
	for _, r := range reports {
		if r.err != nil {
			os.Exit(1)
		}
	}
}

type mediaSender struct {
	transport mediasoup.WebRtcTransport
	pc        *webrtc.PeerConnection
	audio     *webrtc.TrackLocalStaticRTP
	video     *webrtc.TrackLocalStaticRTP
	audioOut  *webrtc.RTPSender
	videoOut  *webrtc.RTPSender
	audioSSRC uint32
	videoSSRC uint32
	audioProd mediasoup.Producer
	videoProd mediasoup.Producer
}

type mediaReceiver struct {
	transport mediasoup.WebRtcTransport
	pc        *webrtc.PeerConnection
}

type sendCounters struct {
	audio, video atomic.Int64
	bytes        atomic.Int64
}

func runConference(count int, parallel int) report {
	r := report{
		mode:         "conference",
		participants: count,
		audioBitrate: *audioBitrate,
		videoBitrate: *videoBitrate,
		audioPPS:     *audioPPS,
		videoPPS:     *videoPPS,
	}
	if count < 2 {
		r.err = errors.New("conference-participants must be >= 2")
		return r
	}
	audioPayload, videoPayload, err := payloadSizes()
	if err != nil {
		r.err = err
		return r
	}
	r.audioPayload = audioPayload
	r.videoPayload = videoPayload

	worker, err := newWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer worker.Close()
	r.workerPID = worker.Pid()
	r.snapshotBaseline()

	router, server, err := setupRouterAndServer(worker)
	if err != nil {
		r.err = err
		return r
	}

	senders := make([]*mediaSender, count)
	_, err = parallelFor(count, parallel, func(i int) error {
		sender, err := createSender(router, server, fmt.Sprintf("p%d", i))
		if err != nil {
			return fmt.Errorf("participant %d sender: %w", i, err)
		}
		senders[i] = sender
		return nil
	})
	if err != nil {
		r.err = err
		cleanupSenders(senders)
		r.finish(worker)
		return r
	}
	r.transports += count
	r.producers = count * 2

	var recvAudio, recvVideo, recvBytes, tracks, readFails atomic.Int64
	receivers := make([]*mediaReceiver, count)
	_, err = parallelFor(count, parallel, func(i int) error {
		recvTr, err := createTransport(router, server)
		if err != nil {
			return fmt.Errorf("participant %d recv transport: %w", i, err)
		}
		var recvConsumers []mediasoup.Consumer
		for j, sender := range senders {
			if i == j || sender == nil {
				continue
			}
			for _, producer := range []mediasoup.Producer{sender.audioProd, sender.videoProd} {
				c, err := recvTr.Consume(&mediasoup.ConsumerOptions{
					ProducerID:      producer.ID(),
					RTPCapabilities: stressCaps(),
					EnableRtx:       new(false),
				})
				if err != nil {
					return fmt.Errorf("participant %d consume %s: %w", i, producer.ID(), err)
				}
				recvConsumers = append(recvConsumers, c)
			}
		}
		recv, err := createReceiver(recvTr, recvConsumers, &recvAudio, &recvVideo, &recvBytes, &tracks, &readFails)
		if err != nil {
			return fmt.Errorf("participant %d receiver: %w", i, err)
		}
		receivers[i] = recv
		return nil
	})
	if err != nil {
		r.err = err
		cleanupSenders(senders)
		cleanupReceivers(receivers)
		r.finish(worker)
		return r
	}
	r.transports += count
	r.consumers = count * 2 * (count - 1)

	// Send real RTP from all participant publishers and collect the receives.
	r.sentAudio, r.sentVideo, r.sentBytes, r.elapsed, err = runSenders(senders, durationForMode())
	r.recvAudio = recvAudio.Load()
	r.recvVideo = recvVideo.Load()
	r.recvBytes = recvBytes.Load()
	r.tracks = tracks.Load()
	r.receiveFails = readFails.Load()
	if err != nil {
		r.err = err
	}
	if r.err == nil {
		if loss := percentLoss(r.recvAudio, r.sentAudio*int64(receiversPerProducer(r))); loss > 1.0 {
			r.err = fmt.Errorf("audio loss %.4f%% > 1%%", loss)
		}
		if loss := percentLoss(r.recvVideo, r.sentVideo*int64(receiversPerProducer(r))); loss > 1.0 {
			r.err = fmt.Errorf("video loss %.4f%% > 1%%", loss)
		}
	}
	cleanupSenders(senders)
	cleanupReceivers(receivers)
	r.finish(worker)
	return r
}

func runFanout(count int, parallel int) report {
	r := report{
		mode:         "fanout",
		subscribers:  count,
		audioBitrate: *audioBitrate,
		videoBitrate: *videoBitrate,
		audioPPS:     *audioPPS,
		videoPPS:     *videoPPS,
	}
	if count < 1 {
		r.err = errors.New("subscribers must be >= 1")
		return r
	}
	audioPayload, videoPayload, err := payloadSizes()
	if err != nil {
		r.err = err
		return r
	}
	r.audioPayload = audioPayload
	r.videoPayload = videoPayload

	worker, err := newWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer worker.Close()
	r.workerPID = worker.Pid()
	r.snapshotBaseline()

	router, server, err := setupRouterAndServer(worker)
	if err != nil {
		r.err = err
		return r
	}
	publisher, err := createSender(router, server, "publisher")
	if err != nil {
		r.err = fmt.Errorf("publisher: %w", err)
		r.finish(worker)
		return r
	}
	// Publisher has one transport, two producers, and a Pion sender PC.
	r.transports = 1
	r.producers = 2

	var recvAudio, recvVideo, recvBytes, tracks, readFails atomic.Int64
	receivers := make([]*mediaReceiver, count)
	_, err = parallelFor(count, parallel, func(i int) error {
		recvTr, err := createTransport(router, server)
		if err != nil {
			return fmt.Errorf("subscriber %d transport: %w", i, err)
		}
		var consumers []mediasoup.Consumer
		for _, producer := range []mediasoup.Producer{publisher.audioProd, publisher.videoProd} {
			c, err := recvTr.Consume(&mediasoup.ConsumerOptions{
				ProducerID:      producer.ID(),
				RTPCapabilities: stressCaps(),
				EnableRtx:       new(false),
			})
			if err != nil {
				return fmt.Errorf("subscriber %d consume %s: %w", i, producer.ID(), err)
			}
			consumers = append(consumers, c)
		}
		recv, err := createReceiver(recvTr, consumers, &recvAudio, &recvVideo, &recvBytes, &tracks, &readFails)
		if err != nil {
			return fmt.Errorf("subscriber %d receiver: %w", i, err)
		}
		receivers[i] = recv
		return nil
	})
	if err != nil {
		r.err = err
		cleanupSenders([]*mediaSender{publisher})
		cleanupReceivers(receivers)
		r.finish(worker)
		return r
	}
	r.transports += count
	r.consumers = count * 2
	_ = receivers

	r.sentAudio, r.sentVideo, r.sentBytes, r.elapsed, err = runSenders([]*mediaSender{publisher}, durationForMode())
	r.recvAudio = recvAudio.Load()
	r.recvVideo = recvVideo.Load()
	r.recvBytes = recvBytes.Load()
	r.tracks = tracks.Load()
	r.receiveFails = readFails.Load()
	if err != nil {
		r.err = err
	}
	if r.err == nil {
		if loss := percentLoss(r.recvAudio, r.sentAudio*int64(receiversPerProducer(r))); loss > 1.0 {
			r.err = fmt.Errorf("audio loss %.4f%% > 1%%", loss)
		}
		if loss := percentLoss(r.recvVideo, r.sentVideo*int64(receiversPerProducer(r))); loss > 1.0 {
			r.err = fmt.Errorf("video loss %.4f%% > 1%%", loss)
		}
	}
	cleanupSenders([]*mediaSender{publisher})
	cleanupReceivers(receivers)
	r.finish(worker)
	return r
}

type producerPair struct {
	audioID string
	videoID string
}

func runTwoWorkerFanout(totalSubscribers, parallel int, srtp bool) report {
	return runTwoWorkerScenario("two-worker-fanout", 1, totalSubscribers, parallel, srtp)
}

func runTwoWorkerMultipub(publisherCount, totalSubscribers, parallel int, srtp bool) report {
	return runTwoWorkerScenario("two-worker-multipub", publisherCount, totalSubscribers, parallel, srtp)
}

func runTwoWorkerScenario(modeName string, publisherCount, totalSubscribers, parallel int, srtp bool) report {
	r := report{
		mode:         modeName,
		publishers:   publisherCount,
		subscribers:  totalSubscribers,
		workers:      2,
		pipeSRTP:     srtp,
		audioBitrate: *audioBitrate,
		videoBitrate: *videoBitrate,
		audioPPS:     *audioPPS,
		videoPPS:     *videoPPS,
	}
	if publisherCount < 1 {
		r.err = errors.New("two-worker-publishers must be >= 1")
		return r
	}
	if totalSubscribers < 1 {
		r.err = errors.New("two-worker-subscribers must be >= 1")
		return r
	}
	audioPayload, videoPayload, err := payloadSizes()
	if err != nil {
		r.err = err
		return r
	}
	r.audioPayload = audioPayload
	r.videoPayload = videoPayload

	workerA, err := newWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer workerA.Close()
	workerB, err := newWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer workerB.Close()
	r.workerPID = workerA.Pid()
	r.worker2PID = workerB.Pid()
	r.snapshotBaselineTwo(workerA, workerB)

	routerA, serverA, err := setupRouterAndServer(workerA)
	if err != nil {
		r.err = fmt.Errorf("workerA setup: %w", err)
		return r
	}
	routerB, serverB, err := setupRouterAndServer(workerB)
	if err != nil {
		r.err = fmt.Errorf("workerB setup: %w", err)
		return r
	}

	senders := make([]*mediaSender, publisherCount)
	_, err = parallelFor(publisherCount, parallel, func(i int) error {
		sender, err := createSender(routerA, serverA, fmt.Sprintf("pub%d", i))
		if err != nil {
			return fmt.Errorf("publisher %d: %w", i, err)
		}
		senders[i] = sender
		return nil
	})
	if err != nil {
		r.err = err
		cleanupSenders(senders)
		r.finishTwo(workerA, workerB)
		return r
	}

	localPairs := make([]producerPair, publisherCount)
	pipedPairs := make([]producerPair, publisherCount)
	for i, sender := range senders {
		localPairs[i] = producerPair{
			audioID: sender.audioProd.ID(),
			videoID: sender.videoProd.ID(),
		}
		audioPipeProducer, err := pipeProducerKeepID(routerA, routerB, sender.audioProd.ID(), srtp)
		if err != nil {
			r.err = fmt.Errorf("publisher %d pipe audio: %w", i, err)
			cleanupSenders(senders)
			r.finishTwo(workerA, workerB)
			return r
		}
		videoPipeProducer, err := pipeProducerKeepID(routerA, routerB, sender.videoProd.ID(), srtp)
		if err != nil {
			r.err = fmt.Errorf("publisher %d pipe video: %w", i, err)
			cleanupSenders(senders)
			r.finishTwo(workerA, workerB)
			return r
		}
		pipedPairs[i] = producerPair{
			audioID: audioPipeProducer.ID(),
			videoID: videoPipeProducer.ID(),
		}
	}

	var recvAudio, recvVideo, recvBytes, tracks, readFails atomic.Int64
	receivers := make([]*mediaReceiver, totalSubscribers)
	countA := (totalSubscribers + 1) / 2
	_, err = parallelFor(totalSubscribers, parallel, func(i int) error {
		router, server, pairs := routerA, serverA, localPairs
		if i >= countA {
			router, server, pairs = routerB, serverB, pipedPairs
		}
		recv, err := createSubscriberReceiver(router, server, pairs, &recvAudio, &recvVideo, &recvBytes, &tracks, &readFails)
		if err != nil {
			return fmt.Errorf("subscriber %d (worker %d): %w", i, map[bool]int{true: 2, false: 1}[i >= countA], err)
		}
		receivers[i] = recv
		return nil
	})
	if err != nil {
		r.err = err
		cleanupSenders(senders)
		cleanupReceivers(receivers)
		r.finishTwo(workerA, workerB)
		return r
	}

	r.transports = publisherCount + totalSubscribers + 2 // + two PipeTransports
	r.producers = publisherCount * 2
	r.consumers = totalSubscribers * publisherCount * 2

	r.sentAudio, r.sentVideo, r.sentBytes, r.elapsed, err = runSenders(senders, durationForMode())
	r.recvAudio = recvAudio.Load()
	r.recvVideo = recvVideo.Load()
	r.recvBytes = recvBytes.Load()
	r.tracks = tracks.Load()
	r.receiveFails = readFails.Load()
	if err != nil {
		r.err = err
	}
	if r.err == nil {
		expectedAudio := r.sentAudio * int64(totalSubscribers)
		expectedVideo := r.sentVideo * int64(totalSubscribers)
		if loss := percentLoss(r.recvAudio, expectedAudio); loss > 1.0 {
			r.err = fmt.Errorf("audio loss %.4f%% > 1%%", loss)
		} else if loss := percentLoss(r.recvVideo, expectedVideo); loss > 1.0 {
			r.err = fmt.Errorf("video loss %.4f%% > 1%%", loss)
		}
	}
	cleanupSenders(senders)
	cleanupReceivers(receivers)
	r.finishTwo(workerA, workerB)
	return r
}

func pipeProducerKeepID(from, to mediasoup.Router, producerID string, srtp bool) (mediasoup.Producer, error) {
	result, err := from.PipeToRouter(&mediasoup.PipeToRouterOptions{
		ProducerID: &producerID,
		Router:     to,
		KeepID:     new(true), // Producer IDs are scoped per worker.
		EnableSrtp: new(srtp),
		ListenInfo: &mediasoup.TransportListenInfo{
			Protocol:         mediasoup.UDPTransportProtocol,
			IP:               "127.0.0.1",
			AnnouncedAddress: new("127.0.0.1"),
			Port:             new(uint16(0)),
		},
	})
	if err != nil {
		return nil, err
	}
	if result.PipeConsumer == nil || result.PipeProducer == nil {
		return nil, errors.New("PipeToRouter returned nil consumer/producer")
	}
	return result.PipeProducer, nil
}

func createSubscriberReceiver(
	router mediasoup.Router,
	server mediasoup.WebRtcServer,
	pairs []producerPair,
	recvAudio, recvVideo, recvBytes, tracks, readFails *atomic.Int64,
) (*mediaReceiver, error) {
	tr, err := createTransport(router, server)
	if err != nil {
		return nil, err
	}
	consumers := make([]mediasoup.Consumer, 0, len(pairs)*2)
	for _, pair := range pairs {
		for _, producerID := range []string{pair.audioID, pair.videoID} {
			c, err := tr.Consume(&mediasoup.ConsumerOptions{
				ProducerID:      producerID,
				RTPCapabilities: stressCaps(),
				EnableRtx:       new(false),
			})
			if err != nil {
				return nil, fmt.Errorf("consume %s: %w", producerID, err)
			}
			consumers = append(consumers, c)
		}
	}
	return createReceiver(tr, consumers, recvAudio, recvVideo, recvBytes, tracks, readFails)
}

func (r *report) snapshotBaselineTwo(workerA, workerB mediasoup.Worker) {
	r.workerRSS0 = readRSSKB(workerA.Pid())
	r.workerCPU0 = readProcCPU(workerA.Pid())
	r.worker2RSS0 = readRSSKB(workerB.Pid())
	r.worker2CPU0 = readProcCPU(workerB.Pid())
	r.parentCPU0 = readProcCPU(os.Getpid())
}

func (r *report) finishTwo(workerA, workerB mediasoup.Worker) {
	r.workerRSS = readRSSKB(workerA.Pid())
	r.workerCPU = readProcCPU(workerA.Pid())
	r.worker2RSS = readRSSKB(workerB.Pid())
	r.worker2CPU = readProcCPU(workerB.Pid())
	r.parentCPU = readProcCPU(os.Getpid())
	r.parentRSS = readRSSKB(os.Getpid())
}

func durationForMode() time.Duration {
	return *duration
}

func (r *report) snapshotBaseline() {
	r.workerRSS0 = readRSSKB(r.workerPID)
	r.workerCPU0 = readProcCPU(r.workerPID)
	r.parentCPU0 = readProcCPU(os.Getpid())
}

func (r *report) finish(worker mediasoup.Worker) {
	r.workerRSS = readRSSKB(worker.Pid())
	r.workerCPU = readProcCPU(worker.Pid())
	r.parentCPU = readProcCPU(os.Getpid())
	r.parentRSS = readRSSKB(os.Getpid())
}

func newWorker() (mediasoup.Worker, error) {
	w := mediasoup.NewWorker(&mediasoup.WorkerSettings{LogLevel: new(mediasoup.Error)})
	if w == nil {
		return nil, errors.New("failed to start mediasoup-worker")
	}
	return w, nil
}

func setupRouterAndServer(worker mediasoup.Worker) (mediasoup.Router, mediasoup.WebRtcServer, error) {
	router, err := worker.CreateRouter(&mediasoup.RouterOption{MediaCodecs: []*mediasoup.RtpCodecCapability{
		{Kind: mediasoup.AudioMediaKind, MimeType: "audio/opus", ClockRate: audioClockRate, Channels: new(byte(audioChannels))},
		{Kind: mediasoup.VideoMediaKind, MimeType: "video/VP8", ClockRate: videoClockRate},
	}})
	if err != nil {
		return nil, nil, fmt.Errorf("CreateRouter: %w", err)
	}
	server, err := worker.CreateWebRtcServer(&mediasoup.WebRtcServerOption{ListenInfos: []*mediasoup.TransportListenInfo{{
		Protocol:         mediasoup.UDPTransportProtocol,
		IP:               "127.0.0.1",
		AnnouncedAddress: new("127.0.0.1"),
		Port:             new(uint16(0)),
	}}})
	if err != nil {
		return nil, nil, fmt.Errorf("CreateWebRtcServer: %w", err)
	}
	return router, server, nil
}

func createTransport(router mediasoup.Router, server mediasoup.WebRtcServer) (mediasoup.WebRtcTransport, error) {
	return router.CreateWebRtcTransport(&mediasoup.WebRtcTransportOptions{
		EnableUdp:             new(true),
		EnableTcp:             new(false),
		WebRtcTransportListen: &mediasoup.WebRtcTransportListen{WebRtcServer: server},
	})
}

func createSender(router mediasoup.Router, server mediasoup.WebRtcServer, tag string) (*mediaSender, error) {
	tr, err := createTransport(router, server)
	if err != nil {
		return nil, err
	}
	api := newPionAPI(false)
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	audioTrack, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{
		MimeType: webrtc.MimeTypeOpus, ClockRate: audioClockRate, Channels: audioChannels,
	}, "audio-"+tag, "stream-"+tag)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	audioOut, err := pc.AddTrack(audioTrack)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	go drainRTCP(audioOut)
	videoTrack, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{
		MimeType: webrtc.MimeTypeVP8, ClockRate: videoClockRate,
	}, "video-"+tag, "stream-"+tag)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	videoOut, err := pc.AddTrack(videoTrack)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	go drainRTCP(videoOut)

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		_ = pc.Close()
		return nil, err
	}
	<-gatherComplete
	answerSDP, err := buildSendAnswer(pc.LocalDescription().SDP, tr)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	if err := tr.Connect(pionDtlsParameters(pc.LocalDescription().SDP)); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("WebRtcTransport.Connect: %w", err)
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answerSDP}); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("SetRemoteDescription: %w", err)
	}
	if err := waitConnected(pc, 5*time.Second); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("Pion sender connect: %w", err)
	}

	audioSSRC := uint32(audioOut.GetParameters().Encodings[0].SSRC)
	videoSSRC := uint32(videoOut.GetParameters().Encodings[0].SSRC)
	audioProd, err := tr.Produce(&mediasoup.ProducerOptions{
		Kind: mediasoup.AudioMediaKind,
		RTPParameters: mediasoup.RtpParameters{
			MID:       new("0"),
			Codecs:    []*mediasoup.RtpCodecParameters{{MimeType: "audio/opus", PayloadType: audioPayloadType, ClockRate: audioClockRate, Channels: new(byte(audioChannels))}},
			Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &audioSSRC}},
		},
	})
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("Produce(audio): %w", err)
	}
	videoProd, err := tr.Produce(&mediasoup.ProducerOptions{
		Kind: mediasoup.VideoMediaKind,
		RTPParameters: mediasoup.RtpParameters{
			MID:       new("1"),
			Codecs:    []*mediasoup.RtpCodecParameters{{MimeType: "video/VP8", PayloadType: videoPayloadType, ClockRate: videoClockRate}},
			Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &videoSSRC}},
		},
	})
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("Produce(video): %w", err)
	}
	return &mediaSender{
		transport: tr,
		pc:        pc,
		audio:     audioTrack,
		video:     videoTrack,
		audioOut:  audioOut,
		videoOut:  videoOut,
		audioSSRC: audioSSRC,
		videoSSRC: videoSSRC,
		audioProd: audioProd,
		videoProd: videoProd,
	}, nil
}

func createReceiver(tr mediasoup.WebRtcTransport, consumers []mediasoup.Consumer, recvAudio, recvVideo, recvBytes, tracks, readFails *atomic.Int64) (*mediaReceiver, error) {
	api := newPionAPI(true)
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		tracks.Add(1)
		isAudio := track.Kind() == webrtc.RTPCodecTypeAudio
		go func() {
			for {
				pkt, _, err := track.ReadRTP()
				if err != nil {
					return
				}
				var n int
				if pkt != nil {
					n = pkt.MarshalSize()
				}
				recvBytes.Add(int64(n))
				if isAudio {
					recvAudio.Add(1)
				} else {
					recvVideo.Add(1)
				}
			}
		}()
	})
	remoteOffer, err := buildRecvOffer(tr, consumers)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: remoteOffer}); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("SetRemoteDescription(offer): %w", err)
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("CreateAnswer: %w", err)
	}
	if err := tr.Connect(pionDtlsParameters(answer.SDP)); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("WebRtcTransport.Connect: %w", err)
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("SetLocalDescription(answer): %w", err)
	}
	if err := waitConnected(pc, 5*time.Second); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("Pion receiver connect: %w", err)
	}
	return &mediaReceiver{transport: tr, pc: pc}, nil
}

func runSenders(senders []*mediaSender, sendDuration time.Duration) (sentAudio, sentVideo, sentBytes int64, elapsed time.Duration, err error) {
	audioPayloadLen, videoPayloadLen, err := payloadSizes()
	if err != nil {
		return 0, 0, 0, 0, err
	}
	var totalAudio, totalVideo, totalBytes atomic.Int64
	var sendErrMu sync.Mutex
	var sendErr error
	recordErr := func(e error) {
		if e == nil {
			return
		}
		sendErrMu.Lock()
		if sendErr == nil {
			sendErr = e
		}
		sendErrMu.Unlock()
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, sender := range senders {
		sender := sender
		audioStream := newSenderStream(sender.audio, audioPayloadType, audioPayloadLen, mediaTimestampStep(audioClockRate, *audioPPS), false, &totalAudio, &totalBytes)
		videoStream := newSenderStream(sender.video, videoPayloadType, videoPayloadLen, mediaTimestampStep(videoClockRate, *videoPPS), true, &totalVideo, &totalBytes)
		startStream := func(stream *senderStream, pps int) {
			defer wg.Done()
			<-start
			interval := time.Second / time.Duration(pps)
			if interval <= 0 {
				interval = time.Nanosecond
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			deadline := time.NewTimer(sendDuration)
			defer deadline.Stop()
			for {
				if err := stream.write(); err != nil {
					recordErr(err)
					return
				}
				select {
				case <-deadline.C:
					return
				case <-ticker.C:
				}
			}
		}
		wg.Add(2)
		go startStream(audioStream, *audioPPS)
		go startStream(videoStream, *videoPPS)
	}

	started := time.Now()
	close(start)
	wg.Wait()
	elapsed = time.Since(started)
	// Let receivers drain in-flight SRTP packets.
	time.Sleep(500 * time.Millisecond)
	return totalAudio.Load(), totalVideo.Load(), totalBytes.Load(), elapsed, sendErr
}

type senderStream struct {
	pc           *webrtc.PeerConnection
	track        *webrtc.TrackLocalStaticRTP
	payloadType  byte
	payload      []byte
	seq          uint16
	ts           uint32
	tsStep       uint32
	video        bool
	sent         uint64
	packets      *atomic.Int64
	bytesCounter *atomic.Int64
}

func newSenderStream(track *webrtc.TrackLocalStaticRTP, payloadType byte, payloadLen int, tsStep uint32, video bool, packets, bytesCounter *atomic.Int64) *senderStream {
	payload := make([]byte, payloadLen)
	if video && payloadLen >= 2 {
		payload[0] = 0x10 // VP8 descriptor, start of partition
		payload[1] = 0x00 // keyframe
	}
	return &senderStream{
		track:        track,
		payloadType:  payloadType,
		payload:      payload,
		seq:          1,
		ts:           0,
		tsStep:       tsStep,
		video:        video,
		packets:      packets,
		bytesCounter: bytesCounter,
	}
}

func (s *senderStream) write() error {
	if s.video && len(s.payload) >= 2 && s.sent > 0 {
		s.payload[1] = 0x01 // non-keyframe VP8 payload header
	}
	pkt := &rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    s.payloadType,
			SequenceNumber: s.seq,
			Timestamp:      s.ts,
			Marker:         s.video && s.sent%10 == 9,
		},
		Payload: s.payload,
	}
	if err := s.track.WriteRTP(pkt); err != nil {
		return err
	}
	s.packets.Add(1)
	s.bytesCounter.Add(int64(12 + len(s.payload)))
	s.seq++
	s.ts += s.tsStep
	s.sent++
	return nil
}

func newPionAPI(answering bool) *webrtc.API {
	me := &webrtc.MediaEngine{}
	_ = me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: audioClockRate, Channels: audioChannels},
		PayloadType:        webrtc.PayloadType(audioPayloadType),
	}, webrtc.RTPCodecTypeAudio)
	_ = me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: videoClockRate},
		PayloadType:        webrtc.PayloadType(videoPayloadType),
	}, webrtc.RTPCodecTypeVideo)
	se := webrtc.SettingEngine{}
	if answering {
		_ = se.SetAnsweringDTLSRole(webrtc.DTLSRoleClient)
	}
	return webrtc.NewAPI(webrtc.WithMediaEngine(me), webrtc.WithSettingEngine(se))
}

func drainRTCP(sender *webrtc.RTPSender) {
	for {
		if _, _, err := sender.ReadRTCP(); err != nil {
			return
		}
	}
}

func waitConnected(pc *webrtc.PeerConnection, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pc.ConnectionState() == webrtc.PeerConnectionStateConnected {
			return nil
		}
		if st := pc.ConnectionState(); st == webrtc.PeerConnectionStateFailed || st == webrtc.PeerConnectionStateClosed {
			return fmt.Errorf("connection state %s (ice=%s)", st, pc.ICEConnectionState())
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for connection (state=%s ice=%s)", pc.ConnectionState(), pc.ICEConnectionState())
}

func pionDtlsParameters(localSDP string) mediasoup.DtlsParameters {
	desc := &sdp.SessionDescription{}
	if err := desc.UnmarshalString(localSDP); err != nil {
		panic(err)
	}
	alg, val := "", ""
	if v, ok := desc.Attribute("fingerprint"); ok {
		parts := strings.SplitN(v, " ", 2)
		if len(parts) == 2 {
			alg, val = parts[0], parts[1]
		}
	}
	if alg == "" {
		for _, m := range desc.MediaDescriptions {
			if v, ok := m.Attribute("fingerprint"); ok {
				parts := strings.SplitN(v, " ", 2)
				if len(parts) == 2 {
					alg, val = parts[0], parts[1]
					break
				}
			}
		}
	}
	return mediasoup.DtlsParameters{
		Role:         new(mediasoup.ClientDtlsRole),
		Fingerprints: []mediasoup.DtlsFingerprint{{Algorithm: mediasoup.FingerprintAlgorithm(alg), Value: val}},
	}
}

func buildSendAnswer(localSDP string, tr mediasoup.WebRtcTransport) (string, error) {
	offer := &sdp.SessionDescription{}
	if err := offer.UnmarshalString(localSDP); err != nil {
		return "", err
	}
	ice := tr.IceParameters()
	dtls := tr.DtlsParameters()
	if len(dtls.Fingerprints) == 0 {
		return "", errors.New("missing DTLS fingerprint")
	}
	fp := dtls.Fingerprints[len(dtls.Fingerprints)-1]
	answer := newBaseSDP("mediasoup-stress", ice, dtls, fp)
	var mids []string
	for _, m := range offer.MediaDescriptions {
		if v, ok := m.Attribute("mid"); ok {
			mids = append(mids, v)
		}
	}
	if len(mids) > 0 {
		answer.Attributes = append(answer.Attributes, sdp.Attribute{Key: "group", Value: "BUNDLE " + strings.Join(mids, " ")})
	}
	for _, om := range offer.MediaDescriptions {
		nm := sdp.MediaDescription{MediaName: om.MediaName}
		nm.MediaName.Port = sdp.RangedPort{Value: 7}
		nm.Attributes = append(nm.Attributes,
			sdp.Attribute{Key: "ice-ufrag", Value: ice.UsernameFragment},
			sdp.Attribute{Key: "ice-pwd", Value: ice.Password},
			sdp.Attribute{Key: "fingerprint", Value: string(fp.Algorithm) + " " + fp.Value},
			sdp.Attribute{Key: "setup", Value: "passive"},
		)
		if v, ok := om.Attribute("mid"); ok {
			nm.Attributes = append(nm.Attributes, sdp.Attribute{Key: "mid", Value: v})
		}
		nm.Attributes = append(nm.Attributes,
			sdp.Attribute{Key: "recvonly"},
			sdp.Attribute{Key: "rtcp-mux"},
			sdp.Attribute{Key: "rtcp-rsize"},
		)
		for _, a := range om.Attributes {
			if a.Key == "rtpmap" || a.Key == "fmtp" || a.Key == "rtcp-fb" || a.Key == "extmap" {
				nm.Attributes = append(nm.Attributes, a)
			}
		}
		nm.Attributes = append(nm.Attributes, candidateAttributes(tr)...)
		answer.MediaDescriptions = append(answer.MediaDescriptions, &nm)
	}
	data, err := answer.Marshal()
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func buildRecvOffer(tr mediasoup.WebRtcTransport, consumers []mediasoup.Consumer) (string, error) {
	ice := tr.IceParameters()
	dtls := tr.DtlsParameters()
	if len(dtls.Fingerprints) == 0 {
		return "", errors.New("missing DTLS fingerprint")
	}
	fp := dtls.Fingerprints[len(dtls.Fingerprints)-1]
	offer := newBaseSDP("mediasoup", ice, dtls, fp)
	var mids []string
	for i := range consumers {
		mids = append(mids, strconv.Itoa(i))
	}
	if len(mids) > 0 {
		offer.Attributes = append(offer.Attributes, sdp.Attribute{Key: "group", Value: "BUNDLE " + strings.Join(mids, " ")})
	}
	for i, c := range consumers {
		rp := c.RTPParameters()
		kind := string(c.Kind())
		codecs := rp.Codecs
		var formats []string
		for _, codec := range codecs {
			formats = append(formats, strconv.Itoa(int(codec.PayloadType)))
		}
		md := &sdp.MediaDescription{MediaName: sdp.MediaName{
			Media:   kind,
			Port:    sdp.RangedPort{Value: 7},
			Protos:  []string{"UDP", "TLS", "RTP", "SAVPF"},
			Formats: formats,
		}}
		md.Attributes = append(md.Attributes,
			sdp.Attribute{Key: "ice-ufrag", Value: ice.UsernameFragment},
			sdp.Attribute{Key: "ice-pwd", Value: ice.Password},
			sdp.Attribute{Key: "fingerprint", Value: string(fp.Algorithm) + " " + fp.Value},
			sdp.Attribute{Key: "setup", Value: "passive"},
			sdp.Attribute{Key: "mid", Value: strconv.Itoa(i)},
			sdp.Attribute{Key: "sendonly"},
			sdp.Attribute{Key: "rtcp-mux"},
			sdp.Attribute{Key: "rtcp-rsize"},
		)
		for _, codec := range codecs {
			name := strings.TrimPrefix(strings.ToLower(codec.MimeType), strings.ToLower(kind)+"/")
			rtpmap := fmt.Sprintf("%d %s/%d", codec.PayloadType, name, codec.ClockRate)
			if codec.Channels != nil && *codec.Channels > 1 {
				rtpmap += fmt.Sprintf("/%d", *codec.Channels)
			}
			md.Attributes = append(md.Attributes, sdp.Attribute{Key: "rtpmap", Value: rtpmap})
			if len(codec.Parameters) > 0 {
				keys := make([]string, 0, len(codec.Parameters))
				for key := range codec.Parameters {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				parts := make([]string, 0, len(keys))
				for _, key := range keys {
					parts = append(parts, fmt.Sprintf("%s=%v", key, codec.Parameters[key]))
				}
				md.Attributes = append(md.Attributes, sdp.Attribute{
					Key:   "fmtp",
					Value: fmt.Sprintf("%d %s", codec.PayloadType, strings.Join(parts, ";")),
				})
			}
			for _, fb := range codec.RTCPFeedback {
				v := fmt.Sprintf("%d %s", codec.PayloadType, fb.Type)
				if fb.Parameter != nil && *fb.Parameter != "" {
					v += " " + *fb.Parameter
				}
				md.Attributes = append(md.Attributes, sdp.Attribute{Key: "rtcp-fb", Value: v})
			}
		}
		if len(rp.Encodings) > 0 && rp.Encodings[0].SSRC != nil {
			cname := "mediasoup"
			if rp.RTCP != nil && rp.RTCP.CNAME != nil && *rp.RTCP.CNAME != "" {
				cname = *rp.RTCP.CNAME
			}
			md.Attributes = append(md.Attributes, sdp.Attribute{
				Key:   "ssrc",
				Value: fmt.Sprintf("%d cname:%s", *rp.Encodings[0].SSRC, cname),
			})
		}
		md.Attributes = append(md.Attributes, candidateAttributes(tr)...)
		offer.MediaDescriptions = append(offer.MediaDescriptions, md)
	}
	data, err := offer.Marshal()
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func newBaseSDP(username string, ice mediasoup.IceParameters, dtls mediasoup.DtlsParameters, fp mediasoup.DtlsFingerprint) *sdp.SessionDescription {
	attrs := []sdp.Attribute{
		{Key: "ice-ufrag", Value: ice.UsernameFragment},
		{Key: "ice-pwd", Value: ice.Password},
		{Key: "fingerprint", Value: string(fp.Algorithm) + " " + fp.Value},
		{Key: "setup", Value: "passive"},
		{Key: "msid-semantic", Value: " WMS *"},
	}
	if ice.IceLite != nil && *ice.IceLite {
		attrs = append([]sdp.Attribute{{Key: "ice-lite"}}, attrs...)
	}
	return &sdp.SessionDescription{
		Version:               0,
		Origin:                sdp.Origin{Username: username, SessionID: 1, SessionVersion: 1, NetworkType: "IN", AddressType: "IP4", UnicastAddress: "0.0.0.0"},
		SessionName:           "-",
		TimeDescriptions:      []sdp.TimeDescription{{Timing: sdp.Timing{StartTime: 0, StopTime: 0}}},
		ConnectionInformation: &sdp.ConnectionInformation{NetworkType: "IN", AddressType: "IP4", Address: &sdp.Address{Address: "127.0.0.1"}},
		Attributes:            attrs,
	}
}

func candidateAttributes(tr mediasoup.WebRtcTransport) []sdp.Attribute {
	var attrs []sdp.Attribute
	for _, c := range tr.IceCandidates() {
		if string(c.Protocol) != "udp" {
			continue
		}
		attrs = append(attrs, sdp.Attribute{
			Key:   "candidate",
			Value: fmt.Sprintf("%s 1 udp %d %s %d typ host", c.Foundation, c.Priority, c.IP, c.Port),
		})
	}
	attrs = append(attrs, sdp.Attribute{Key: "end-of-candidates"})
	return attrs
}

func stressCaps() mediasoup.RtpCapabilities {
	return mediasoup.RtpCapabilities{Codecs: []*mediasoup.RtpCodecCapability{
		{Kind: mediasoup.AudioMediaKind, MimeType: "audio/opus", ClockRate: audioClockRate, Channels: new(byte(audioChannels))},
		{Kind: mediasoup.VideoMediaKind, MimeType: "video/VP8", ClockRate: videoClockRate},
	}}
}

func payloadSizes() (int, int, error) {
	audio, err := payloadLen(*audioBitrate, *audioPPS)
	if err != nil {
		return 0, 0, fmt.Errorf("audio: %w", err)
	}
	video, err := payloadLen(*videoBitrate, *videoPPS)
	if err != nil {
		return 0, 0, fmt.Errorf("video: %w", err)
	}
	return audio, video, nil
}

func payloadLen(bitrateBps, pps int) (int, error) {
	if bitrateBps <= 0 || pps <= 0 {
		return 0, errors.New("bitrate and pps must be > 0")
	}
	total := int(math.Round(float64(bitrateBps) / 8 / float64(pps)))
	payload := total - 12
	if payload < 1 {
		return 0, fmt.Errorf("bitrate %d bps at %d pps is too low for RTP header", bitrateBps, pps)
	}
	return payload, nil
}

func mediaTimestampStep(clockRate uint32, pps int) uint32 {
	step := int(clockRate) / pps
	if step < 1 {
		step = 1
	}
	return uint32(step)
}

func cleanupSenders(senders []*mediaSender) {
	for _, sender := range senders {
		if sender != nil && sender.pc != nil {
			_ = sender.pc.Close()
		}
	}
}

func cleanupReceivers(receivers []*mediaReceiver) {
	for _, receiver := range receivers {
		if receiver != nil && receiver.pc != nil {
			_ = receiver.pc.Close()
		}
	}
}

func parallelFor(n int, workers int, fn func(i int) error) (int64, error) {
	if n <= 0 {
		return 0, nil
	}
	if workers < 1 {
		workers = 1
	}
	if workers > n {
		workers = n
	}
	var next, done atomic.Int64
	var mu sync.Mutex
	var firstErr error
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

func readRSSKB(pid int) int64 {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseInt(fields[1], 10, 64)
				return v
			}
		}
	}
	return 0
}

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
	fields := strings.Fields(s[end+2:])
	if len(fields) < 13 {
		return 0
	}
	utime, _ := strconv.ParseInt(fields[11], 10, 64)
	stime, _ := strconv.ParseInt(fields[12], 10, 64)
	return math.Round((float64(utime+stime)/100.0)*100) / 100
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
