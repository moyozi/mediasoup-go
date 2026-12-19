package main

import (
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moyozi/mediasoup"
)

const (
	pipeAudioASSRC uint32 = 0x21212121
	pipeVideoASSRC uint32 = 0x22222222
	pipeAudioBSSRC uint32 = 0x31313131
	pipeVideoBSSRC uint32 = 0x32323232
)

type pipeSource struct {
	transport     mediasoup.PlainTransport
	audioProducer mediasoup.Producer
	videoProducer mediasoup.Producer
	sender        *net.UDPConn
	audioStream   *mediaStream
	videoStream   *mediaStream
}

type pipeRecvStats struct {
	audio atomic.Int64
	video atomic.Int64
	bytes atomic.Int64
}

func runPipeFanout(subscriberCount int, srtp bool, parallel int) report {
	r := report{
		mode:              "pipe-fanout",
		target:            subscriberCount,
		subscribers:       subscriberCount,
		recvMultiplier:    subscriberCount,
		pipeSRTP:          srtp,
		mediaAudioBitrate: *audioBitrate,
		mediaVideoBitrate: *videoBitrate,
		mediaAudioPPS:     *audioPPS,
		mediaVideoPPS:     *videoPPS,
	}
	if subscriberCount < 1 {
		r.err = fmt.Errorf("pipe-subscribers must be >= 1")
		return r
	}
	audioPayloadLen, videoPayloadLen, err := mediaPayloadSizesForPipe()
	if err != nil {
		r.err = err
		return r
	}
	r.mediaAudioPayloadLen = audioPayloadLen
	r.mediaVideoPayloadLen = videoPayloadLen

	workerA, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer workerA.Close()
	workerB, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer workerB.Close()
	r.workerPID = workerA.Pid()
	r.worker2PID = workerB.Pid()
	r.snapshotTwo(workerA, workerB)

	routerA, err := createStressRouter(workerA)
	if err != nil {
		r.err = fmt.Errorf("workerA CreateRouter: %w", err)
		return r
	}
	routerB, err := createStressRouter(workerB)
	if err != nil {
		r.err = fmt.Errorf("workerB CreateRouter: %w", err)
		return r
	}
	source, err := createPipeSource(routerA, "pa", pipeAudioASSRC, pipeVideoASSRC, audioPayloadLen, videoPayloadLen)
	if err != nil {
		r.err = fmt.Errorf("create source: %w", err)
		return r
	}
	defer source.sender.Close()

	audioPiped, err := pipeProducerToRouter(routerA, routerB, source.audioProducer.ID(), srtp)
	if err != nil {
		r.err = fmt.Errorf("pipe audio to workerB: %w", err)
		return r
	}
	videoPiped, err := pipeProducerToRouter(routerA, routerB, source.videoProducer.ID(), srtp)
	if err != nil {
		r.err = fmt.Errorf("pipe video to workerB: %w", err)
		return r
	}
	r.producers = 2
	r.audioProd = 1
	r.videoProd = 1

	subscribers := make([]*mediaSubscriber, subscriberCount)
	_, err = parallelFor(subscriberCount, parallel, func(i int) error {
		sub, err := createPipeSubscriber(routerB, audioPiped.ID(), videoPiped.ID())
		if err != nil {
			return fmt.Errorf("subscriber %d: %w", i, err)
		}
		subscribers[i] = sub
		return nil
	})
	if err != nil {
		closeMediaReceivers(subscribers)
		r.err = err
		r.finishTwo(workerA, workerB)
		return r
	}
	defer closeMediaReceivers(subscribers)
	r.consumers = subscriberCount * 2

	stats, stopReceivers := startPipeReceivers(subscribers, max(2048, max(len(source.audioStream.packet), len(source.videoStream.packet))+64))
	r.sentAudioPackets, r.sentVideoPackets, r.sentBytes, r.elapsed, err = sendPipeSources([]*pipeSource{source}, *mediaDuration)
	if err != nil {
		r.err = fmt.Errorf("send RTP: %w", err)
	}
	time.Sleep(300 * time.Millisecond)
	stopReceivers()
	r.recvAudioPackets = stats.audio.Load()
	r.recvVideoPackets = stats.video.Load()
	r.recvBytes = stats.bytes.Load()
	if r.err == nil {
		expectedAudio := r.sentAudioPackets * int64(subscriberCount)
		expectedVideo := r.sentVideoPackets * int64(subscriberCount)
		if r.recvAudioPackets == 0 || r.recvVideoPackets == 0 {
			r.err = fmt.Errorf("no RTP received through PipeTransport: audio=%d video=%d",
				r.recvAudioPackets, r.recvVideoPackets)
		} else if loss := percentLoss(r.recvAudioPackets, expectedAudio); loss > 1.0 {
			r.err = fmt.Errorf("audio loss %.4f%% > 1%%", loss)
		} else if loss := percentLoss(r.recvVideoPackets, expectedVideo); loss > 1.0 {
			r.err = fmt.Errorf("video loss %.4f%% > 1%%", loss)
		}
	}
	r.finishTwo(workerA, workerB)
	return r
}

type pipePair struct {
	audio mediasoup.Producer
	video mediasoup.Producer
}

func runPipeBidir(streamPairs int, srtp bool, parallel int) report {
	r := report{
		mode:              "pipe-bidir",
		target:            streamPairs,
		subscribers:       2 * streamPairs,
		recvMultiplier:    1,
		pipeSRTP:          srtp,
		pipeBidirStreams:  streamPairs,
		mediaAudioBitrate: *audioBitrate,
		mediaVideoBitrate: *videoBitrate,
		mediaAudioPPS:     *audioPPS,
		mediaVideoPPS:     *videoPPS,
	}
	if streamPairs < 1 {
		r.err = fmt.Errorf("pipe-bidir-streams must be >= 1")
		return r
	}
	audioPayloadLen, videoPayloadLen, err := mediaPayloadSizesForPipe()
	if err != nil {
		r.err = err
		return r
	}
	r.mediaAudioPayloadLen = audioPayloadLen
	r.mediaVideoPayloadLen = videoPayloadLen

	workerA, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer workerA.Close()
	workerB, err := newStressWorker()
	if err != nil {
		r.err = err
		return r
	}
	defer workerB.Close()
	r.workerPID = workerA.Pid()
	r.worker2PID = workerB.Pid()
	r.snapshotTwo(workerA, workerB)

	routerA, err := createStressRouter(workerA)
	if err != nil {
		r.err = fmt.Errorf("workerA CreateRouter: %w", err)
		return r
	}
	routerB, err := createStressRouter(workerB)
	if err != nil {
		r.err = fmt.Errorf("workerB CreateRouter: %w", err)
		return r
	}

	sources := make([]*pipeSource, 0, 2*streamPairs)
	defer func() {
		for _, source := range sources {
			if source != nil && source.sender != nil {
				_ = source.sender.Close()
			}
		}
	}()
	pairsAToB := make([]pipePair, 0, streamPairs)
	pairsBToA := make([]pipePair, 0, streamPairs)

	for i := 0; i < streamPairs; i++ {
		sourceA, err := createPipeSource(
			routerA,
			fmt.Sprintf("ba%d", i),
			pipeAudioASSRC+uint32(i*2),
			pipeVideoASSRC+uint32(i*2),
			audioPayloadLen,
			videoPayloadLen,
		)
		if err != nil {
			r.err = fmt.Errorf("workerA source %d: %w", i, err)
			return r
		}
		sources = append(sources, sourceA)

		sourceB, err := createPipeSource(
			routerB,
			fmt.Sprintf("bb%d", i),
			pipeAudioBSSRC+uint32(i*2),
			pipeVideoBSSRC+uint32(i*2),
			audioPayloadLen,
			videoPayloadLen,
		)
		if err != nil {
			r.err = fmt.Errorf("workerB source %d: %w", i, err)
			return r
		}
		sources = append(sources, sourceB)

		audioAToB, err := pipeProducerToRouter(routerA, routerB, sourceA.audioProducer.ID(), srtp)
		if err != nil {
			r.err = fmt.Errorf("pipe A audio %d to B: %w", i, err)
			return r
		}
		videoAToB, err := pipeProducerToRouter(routerA, routerB, sourceA.videoProducer.ID(), srtp)
		if err != nil {
			r.err = fmt.Errorf("pipe A video %d to B: %w", i, err)
			return r
		}
		audioBToA, err := pipeProducerToRouter(routerB, routerA, sourceB.audioProducer.ID(), srtp)
		if err != nil {
			r.err = fmt.Errorf("pipe B audio %d to A: %w", i, err)
			return r
		}
		videoBToA, err := pipeProducerToRouter(routerB, routerA, sourceB.videoProducer.ID(), srtp)
		if err != nil {
			r.err = fmt.Errorf("pipe B video %d to A: %w", i, err)
			return r
		}
		pairsAToB = append(pairsAToB, pipePair{audio: audioAToB, video: videoAToB})
		pairsBToA = append(pairsBToA, pipePair{audio: audioBToA, video: videoBToA})
	}
	r.producers = 4 * streamPairs
	r.audioProd = 2 * streamPairs
	r.videoProd = 2 * streamPairs

	subscribers := make([]*mediaSubscriber, 0, 2*streamPairs)
	defer func() { closeMediaReceivers(subscribers) }()
	for i := 0; i < streamPairs; i++ {
		// Worker B receives A's stream; Worker A receives B's stream.
		subA, err := createPipeSubscriber(routerA, pairsBToA[i].audio.ID(), pairsBToA[i].video.ID())
		if err != nil {
			r.err = fmt.Errorf("workerA subscriber %d: %w", i, err)
			return r
		}
		subscribers = append(subscribers, subA)

		subB, err := createPipeSubscriber(routerB, pairsAToB[i].audio.ID(), pairsAToB[i].video.ID())
		if err != nil {
			r.err = fmt.Errorf("workerB subscriber %d: %w", i, err)
			return r
		}
		subscribers = append(subscribers, subB)
	}
	r.consumers = 4 * streamPairs

	stats, stopReceivers := startPipeReceivers(subscribers, max(2048, max(len(sources[0].audioStream.packet), len(sources[0].videoStream.packet))+64))
	r.sentAudioPackets, r.sentVideoPackets, r.sentBytes, r.elapsed, err = sendPipeSources(sources, *mediaDuration)
	if err != nil {
		r.err = fmt.Errorf("send RTP: %w", err)
	}
	time.Sleep(300 * time.Millisecond)
	stopReceivers()
	r.recvAudioPackets = stats.audio.Load()
	r.recvVideoPackets = stats.video.Load()
	r.recvBytes = stats.bytes.Load()
	if r.err == nil {
		if r.recvAudioPackets == 0 || r.recvVideoPackets == 0 {
			r.err = fmt.Errorf("no RTP received through bidirectional PipeTransport: audio=%d video=%d",
				r.recvAudioPackets, r.recvVideoPackets)
		} else if loss := percentLoss(r.recvAudioPackets, r.sentAudioPackets); loss > 1.0 {
			r.err = fmt.Errorf("audio loss %.4f%% > 1%%", loss)
		} else if loss := percentLoss(r.recvVideoPackets, r.sentVideoPackets); loss > 1.0 {
			r.err = fmt.Errorf("video loss %.4f%% > 1%%", loss)
		}
	}
	r.finishTwo(workerA, workerB)
	return r
}

func mediaPayloadSizesForPipe() (int, int, error) {
	audio, err := mediaPayloadLen(*audioBitrate, *audioPPS)
	if err != nil {
		return 0, 0, fmt.Errorf("audio: %w", err)
	}
	video, err := mediaPayloadLen(*videoBitrate, *videoPPS)
	if err != nil {
		return 0, 0, fmt.Errorf("video: %w", err)
	}
	return audio, video, nil
}

func createPipeSource(router mediasoup.Router, midPrefix string, audioSSRC, videoSSRC uint32, audioPayloadLen, videoPayloadLen int) (*pipeSource, error) {
	tr, err := router.CreatePlainTransport(&mediasoup.PlainTransportOptions{
		ListenInfo: &mediasoup.TransportListenInfo{
			Protocol: mediasoup.UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		Comedia:   new(true),
		EnableBwe: new(false),
	})
	if err != nil {
		return nil, err
	}
	audioProducer, err := tr.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.AudioMediaKind,
		RTPParameters: audioRTPParameters(midPrefix+"-a", audioSSRC, audioPayloadType),
	})
	if err != nil {
		return nil, err
	}
	videoProducer, err := tr.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.VideoMediaKind,
		RTPParameters: videoRTPParameters(midPrefix+"-v", videoSSRC, videoPayloadType),
	})
	if err != nil {
		return nil, err
	}
	sender, err := net.DialUDP("udp4", nil, &net.UDPAddr{
		IP:   net.IPv4(127, 0, 0, 1),
		Port: int(tr.Tuple().LocalPort),
	})
	if err != nil {
		return nil, err
	}
	return &pipeSource{
		transport:     tr,
		audioProducer: audioProducer,
		videoProducer: videoProducer,
		sender:        sender,
		audioStream:   newMediaStream(audioPayloadType, audioSSRC, audioPayloadLen, mediaTimestampStep(48000, *audioPPS), false),
		videoStream:   newMediaStream(videoPayloadType, videoSSRC, videoPayloadLen, mediaTimestampStep(90000, *videoPPS), true),
	}, nil
}

func pipeProducerToRouter(from, to mediasoup.Router, producerID string, srtp bool) (mediasoup.Producer, error) {
	opts := &mediasoup.PipeToRouterOptions{
		ProducerID: &producerID,
		Router:     to,
		KeepID:     new(true), // ids are scoped per worker
		EnableSrtp: new(srtp),
		ListenInfo: &mediasoup.TransportListenInfo{
			Protocol:         mediasoup.UDPTransportProtocol,
			IP:               "127.0.0.1",
			AnnouncedAddress: new("127.0.0.1"),
			Port:             new(uint16(0)),
		},
	}
	result, err := from.PipeToRouter(opts)
	if err != nil {
		return nil, err
	}
	if result.PipeConsumer == nil || result.PipeProducer == nil {
		return nil, fmt.Errorf("PipeToRouter returned nil consumer/producer")
	}
	return result.PipeProducer, nil
}

func createPipeSubscriber(router mediasoup.Router, audioProducerID, videoProducerID string) (*mediaSubscriber, error) {
	receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		return nil, err
	}
	_ = receiver.SetReadBuffer(4 << 20)
	receiverPort := uint16(receiver.LocalAddr().(*net.UDPAddr).Port)

	tr, err := router.CreatePlainTransport(&mediasoup.PlainTransportOptions{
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
		return nil, err
	}
	if err := tr.Connect(&mediasoup.PlainTransportConnectParams{
		IP:   new("127.0.0.1"),
		Port: &receiverPort,
	}); err != nil {
		_ = receiver.Close()
		return nil, err
	}
	audioConsumer, err := tr.Consume(&mediasoup.ConsumerOptions{
		ProducerID:      audioProducerID,
		RTPCapabilities: stressConsumerCapabilities(),
		EnableRtx:       new(false),
	})
	if err != nil {
		_ = receiver.Close()
		return nil, err
	}
	videoConsumer, err := tr.Consume(&mediasoup.ConsumerOptions{
		ProducerID:      videoProducerID,
		RTPCapabilities: stressConsumerCapabilities(),
		EnableRtx:       new(false),
	})
	if err != nil {
		_ = receiver.Close()
		return nil, err
	}
	return &mediaSubscriber{
		transport: tr,
		receiver:  receiver,
		audioPT:   audioConsumer.RTPParameters().Codecs[0].PayloadType,
		videoPT:   videoConsumer.RTPParameters().Codecs[0].PayloadType,
	}, nil
}

func startPipeReceivers(subscribers []*mediaSubscriber, bufSize int) (*pipeRecvStats, func()) {
	stats := &pipeRecvStats{}
	var wg sync.WaitGroup
	for _, sub := range subscribers {
		if sub == nil || sub.receiver == nil {
			continue
		}
		wg.Add(1)
		go func(conn *net.UDPConn, audioPT, videoPT byte) {
			defer wg.Done()
			buf := make([]byte, bufSize)
			for {
				n, _, err := conn.ReadFromUDP(buf)
				if err != nil {
					return
				}
				if n >= 2 {
					switch buf[1] & 0x7f {
					case audioPT:
						stats.audio.Add(1)
						stats.bytes.Add(int64(n))
					case videoPT:
						stats.video.Add(1)
						stats.bytes.Add(int64(n))
					}
				}
			}
		}(sub.receiver, sub.audioPT, sub.videoPT)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			closeMediaReceivers(subscribers)
			wg.Wait()
		})
	}
	return stats, stop
}

func sendPipeSources(sources []*pipeSource, sendDuration time.Duration) (sentAudio, sentVideo, sentBytes int64, elapsed time.Duration, err error) {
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
	launch := func(conn *net.UDPConn, stream *mediaStream, pps int, packets *atomic.Int64) {
		wg.Add(1)
		go func() {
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
			packetLen := len(stream.packet)
			for {
				if _, writeErr := conn.Write(stream.next()); writeErr != nil {
					recordErr(writeErr)
					return
				}
				packets.Add(1)
				totalBytes.Add(int64(packetLen))
				select {
				case <-deadline.C:
					return
				case <-ticker.C:
				}
			}
		}()
	}
	for _, source := range sources {
		launch(source.sender, source.audioStream, *audioPPS, &totalAudio)
		launch(source.sender, source.videoStream, *videoPPS, &totalVideo)
	}

	started := time.Now()
	close(start)
	wg.Wait()
	elapsed = time.Since(started)
	return totalAudio.Load(), totalVideo.Load(), totalBytes.Load(), elapsed, sendErr
}

func (r *report) snapshotTwo(workerA, workerB mediasoup.Worker) {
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
