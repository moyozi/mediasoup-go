package mediasoup

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ Worker = &workerImpl{}

type workerImpl struct {
	child            *os.Process
	pid              int
	pids             string
	channel          *Channel
	closed           atomic.Bool
	died             atomic.Bool
	subprocessClosed atomic.Bool
	// waitDone is closed once cmd.Wait() has returned, so Close() can wait for
	// the subprocess to be reaped instead of leaving a zombie behind, and so
	// NewWorker() can tell "still starting" from "died during startup".
	waitDone      chan struct{}
	appData       WorkerAppData
	mapsMu        sync.RWMutex
	webRtcServers map[WebRtcServer]struct{}
	routers       map[Router]struct{}
	observer      WorkerObserver
	events.EventEmmiter[WorkerEvents]
}

// NewWorker spawns a mediasoup-worker subprocess.
//
// It returns nil when the subprocess cannot be started or fails during startup,
// mirroring the Node.js Worker which reports those failures through the
// '@failure' event instead of throwing. Use NewWorkerE to get the reason as an
// error instead of a nil Worker.
func NewWorker(settings *WorkerSettings) Worker {
	w, err := NewWorkerE(settings)
	if err != nil {
		slog.Error("NewWorker() failed", slog.Any("error", err))

		return nil
	}

	return w
}

// NewWorkerE spawns a mediasoup-worker subprocess and reports startup failures
// as an error instead of returning a nil Worker.
func NewWorkerE(settings *WorkerSettings) (Worker, error) {
	// The Node.js API is `new Worker(settings = {})`, so an omitted or nil
	// settings must behave like an empty one instead of dereferencing nil.
	if settings == nil {
		settings = &WorkerSettings{}
	}

	logLevel := settings.LogLevel
	logTags := settings.LogTags
	rtcMinPort := settings.RTCMinPort
	rtcMaxPort := settings.RTCMaxPort
	dtlsCertificateFile := settings.DTLSCertificateFile
	dtlsPrivateKeyFile := settings.DTLSPrivateKeyFile
	libwebrtcFieldTrials := settings.LibwebrtcFieldTrials

	workerBin := os.Getenv("MEDIASOUP_WORKER_BIN")
	cmd := exec.Command(workerBin)
	if logLevel != nil {
		cmd.Args = append(cmd.Args, "--logLevel="+string(*logLevel))
	}
	for _, logTag := range logTags {
		cmd.Args = append(cmd.Args, "--logTag="+string(logTag))
	}
	if rtcMinPort != nil {
		cmd.Args = append(cmd.Args, "--rtcMinPort="+fmt.Sprintf("%d", *rtcMinPort))
	}
	if rtcMaxPort != nil {
		cmd.Args = append(cmd.Args, "--rtcMaxPort="+fmt.Sprintf("%d", *rtcMaxPort))
	}
	if dtlsCertificateFile != nil && dtlsPrivateKeyFile != nil {
		cmd.Args = append(
			cmd.Args,
			"--dtlsPrivateKeyFile="+*dtlsPrivateKeyFile,
			"--dtlsCertificateFile="+*dtlsCertificateFile,
		)
	}
	if libwebrtcFieldTrials != nil {
		cmd.Args = append(cmd.Args, "--libwebrtcFieldTrials="+*libwebrtcFieldTrials)
	}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Stdin = nil
	producerReader, producerWriter, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create channel pipe: %w", err)
	}
	consumerReader, consumerWriter, err := os.Pipe()
	if err != nil {
		producerReader.Close()
		producerWriter.Close()

		return nil, fmt.Errorf("create channel pipe: %w", err)
	}
	cmd.ExtraFiles = []*os.File{producerReader, consumerWriter}
	channel, spawnDone := NewChannel(producerWriter, consumerReader, settings.Metrics)

	// The Node.js worker keeps every environment variable so the child can
	// still see LD_LIBRARY_PATH, ASAN options and any other setting the user
	// exported in the parent process. Replacing the environment with a single
	// MEDIASOUP_VERSION entry breaks that: a worker linked against a
	// non-system libstdc++ (or run with a debug allocator) cannot be started
	// from this SDK at all.
	cmd.Env = append(os.Environ(), "MEDIASOUP_VERSION="+os.Getenv("MEDIASOUP_VERSION"))
	slog.Debug("cmd", "args", cmd.Args, "env", cmd.Env)
	if err := cmd.Start(); err != nil {
		channel.recordWorkerEvent(WorkerMetricEvent{State: "start_failed", Err: err})
		channel.Close()
		producerReader.Close()
		consumerWriter.Close()

		return nil, fmt.Errorf("start worker process: %w", err)
	}
	// The child owns its inherited copies now; keeping the parent ends open
	// would leak two descriptors per worker.
	producerReader.Close()
	consumerWriter.Close()

	w := &workerImpl{
		channel:          channel,
		closed:           atomic.Bool{},
		died:             atomic.Bool{},
		subprocessClosed: atomic.Bool{},
		waitDone:         make(chan struct{}),
		appData:          settings.AppData,
		webRtcServers:    make(map[WebRtcServer]struct{}),
		routers:          make(map[Router]struct{}),
		observer:         events.New[WorkerObserverEvents](),
		EventEmmiter:     events.New[WorkerEvents](),
	}
	go func() {
		// cmd.Wait() 一定会返回：worker 子进程退出（不论是崩溃还是被关闭）。
		// 官方 Worker 在 child 的 'close' 事件里发 'subprocessclose'，
		// 在 'exit'/'error' 里走 workerDied()。Go 这边 cmd.Wait() 把两件事
		// 都等到了，所以要区分"自己关的"和"意外挂的"。
		err := cmd.Wait()
		// Signal that the subprocess has been reaped. Close() waits for this so
		// it does not return while the child is still a zombie, and NewWorker()
		// uses it to detect a startup failure.
		close(w.waitDone)
		if w.closed.Load() {
			// 我们主动 Close() 的：只补发 subprocessclose（对齐官方 child
			// 'close' 事件的语义），不要报 died。
			w.markSubprocessClosed()

			return
		}

		code := -1
		if cmd.ProcessState != nil {
			code = cmd.ProcessState.ExitCode()
		}

		if err == nil {
			// 进程正常退出但 hello 没走完 → 属于启动失败。
			w.Close()
			w.Emit("@failure", WorkerEvents{AtFailure: events.NewEvent1(
				fmt.Errorf("worker process exited unexpectedly with code %d", code))})

			return
		}

		// worker 意外退出：带上真实的 exit code / 错误，不要吞掉它
		// —— 排查线上 worker 崩溃时这是唯一的线索。
		w.WorkerDied(fmt.Errorf("worker process died [code:%d]: %w", code, err))
		// 与官方 workerDied() 对齐：子进程真的退出了才发 'subprocessclose'。
		// WorkerDied() 里发这一次，这里不再重复（重复发会让接收方把同一个
		// 子进程退出处理两遍）。
	}()
	select {
	case <-spawnDone:
		if w.closed.Load() {
			// The worker exited before completing startup.
			return nil, errors.New("worker process exited before completing startup")
		}

		channel.SetPid(cmd.Process.Pid)
		w.pid = cmd.Process.Pid
		w.pids = strconv.Itoa(cmd.Process.Pid)
		w.child = cmd.Process
		channel.recordWorkerEvent(WorkerMetricEvent{State: "started", PID: cmd.Process.Pid})
		w.Emit("@success", WorkerEvents{AtSuccess: struct{}{}})
	case <-w.waitDone:
		// The subprocess exited before sending the running notification: this
		// is a startup failure, not a usable worker. The Node.js Worker emits
		// '@failure' and a caller awaiting it rejects; returning a live-looking
		// Worker here would hand out an object whose every request fails.
		if w.closed.Load() {
			return nil, errors.New("worker process exited before completing startup")
		}

		code := -1
		if cmd.ProcessState != nil {
			code = cmd.ProcessState.ExitCode()
		}

		if code == 42 {
			slog.Error(
				"worker process failed due to wrong settings",
				slog.Int("pid", cmd.Process.Pid),
			)
			w.Close()
			w.Emit("@failure", WorkerEvents{AtFailure: events.NewEvent1(
				fmt.Errorf("wrong settings"))})

			return nil, errors.New("wrong settings")
		}

		slog.Error(
			"worker process failed unexpectedly",
			slog.Int("pid", cmd.Process.Pid),
			slog.Int("code", code),
		)
		w.Close()
		w.Emit("@failure", WorkerEvents{AtFailure: events.NewEvent1(
			fmt.Errorf("worker process failed unexpectedly [pid:%d, code:%d]",
				cmd.Process.Pid, code))})

		return nil, fmt.Errorf(
			"worker process failed unexpectedly [pid:%d, code:%d]",
			cmd.Process.Pid, code,
		)
	}
	w.handleListernerError()

	return w, nil
}

func (w *workerImpl) addWebRtcServer(server WebRtcServer) {
	w.mapsMu.Lock()
	w.webRtcServers[server] = struct{}{}
	w.mapsMu.Unlock()
}

func (w *workerImpl) removeWebRtcServer(server WebRtcServer) {
	w.mapsMu.Lock()
	delete(w.webRtcServers, server)
	w.mapsMu.Unlock()
}

func (w *workerImpl) takeWebRtcServers() []WebRtcServer {
	w.mapsMu.Lock()
	defer w.mapsMu.Unlock()

	servers := make([]WebRtcServer, 0, len(w.webRtcServers))
	for server := range w.webRtcServers {
		servers = append(servers, server)
	}
	w.webRtcServers = make(map[WebRtcServer]struct{})

	return servers
}

func (w *workerImpl) addRouter(router Router) {
	w.mapsMu.Lock()
	w.routers[router] = struct{}{}
	w.mapsMu.Unlock()
}

func (w *workerImpl) removeRouter(router Router) {
	w.mapsMu.Lock()
	delete(w.routers, router)
	w.mapsMu.Unlock()
}

func (w *workerImpl) takeRouters() []Router {
	w.mapsMu.Lock()
	defer w.mapsMu.Unlock()

	routers := make([]Router, 0, len(w.routers))
	for router := range w.routers {
		routers = append(routers, router)
	}
	w.routers = make(map[Router]struct{})

	return routers
}

// markSubprocessClosed 置位 subprocessClosed 并发一次 subprocessclose。
// 对齐官方 Worker 里 child 'close' 事件的处理。
func (w *workerImpl) markSubprocessClosed() {
	if w.subprocessClosed.Swap(true) {
		return // 已经发过了
	}
	if w.EventEmmiter == nil {
		return // 半初始化的 worker（测试构造），没有事件接收方
	}
	w.Emit("subprocessclose", WorkerEvents{Subprocessclose: struct{}{}})
}

func (w *workerImpl) Observer() WorkerObserver {
	return w.observer
}

func (w *workerImpl) SubprocessClosed() bool {
	return w.subprocessClosed.Load()
}

func (w *workerImpl) Pid() int {
	return w.pid
}

func (w *workerImpl) Died() bool {
	return w.died.Load()
}

func (w *workerImpl) WorkerDied(err error) {
	if !w.closed.CompareAndSwap(false, true) {
		return
	}
	w.died.Store(true)
	// 子进程已经退出。这个标志由 markSubprocessClosed() 在发事件时置位，
	// 不能在这里提前 Store(true) —— 那会让 markSubprocessClosed() 认为
	// 'subprocessclose' 已经发过而直接返回，导致外部永远收不到该事件
	// （这正是之前失败的原因）。外部靠 SubprocessClosed() 判断
	// "worker 进程没了"，置位时机由下面那一次调用保证。
	w.channel.recordWorkerEvent(WorkerMetricEvent{State: "died", PID: w.pid, Err: err})

	w.channel.Close()
	for _, router := range w.takeRouters() {
		router.WorkerClosed()
	}
	for _, server := range w.takeWebRtcServers() {
		server.WorkerClosed()
	}
	w.Emit("died", WorkerEvents{Died: events.NewEvent1(err)})
	// 官方 workerDied() 还会发 'subprocessclose'（进程真的退出了），
	// 与 'died' 是两个不同语义的事件，都要发。
	// 走 markSubprocessClosed() 而不是直接 Emit：cmd.Wait() 的那条 goroutine
	// 在我们的 closed CAS 失败后也可能已经补发过，直接 Emit 会重复触发，
	// 而上游的 'subprocessclose' 只发一次（由 #subprocessClosed 守卫）。
	w.markSubprocessClosed()
	w.observer.Emit("close", WorkerObserverEvents{Close: struct{}{}})
}

func (w *workerImpl) Close() {
	if !w.closed.CompareAndSwap(false, true) {
		return
	}

	// 顺序对齐官方 Worker.close()：先让所有子对象进入 closed 状态，
	// 再通知 worker 子进程退出、最后关 channel。
	//
	// 反过来做（先 Kill + 关 channel）会有两个问题：
	//   - router.workerClosed() 里的 Emit 仍然要在 channel 已死的状态下跑，
	//     任何触发到 channel 的逻辑都会拿到 "channel closed" 错误；
	//   - 官方是在关闭前先 notify WORKER_CLOSE 让子进程优雅收尾，
	//     直接 Kill 会跳过这一步（子进程来不及释放端口）。
	for _, router := range w.takeRouters() {
		router.WorkerClosed()
	}
	for _, server := range w.takeWebRtcServers() {
		server.WorkerClosed()
	}

	// 通知子进程退出（官方 Channel.notify(WORKER_CLOSE)）。
	_ = w.channel.Notify(EventWORKER_CLOSE, nil, "")
	w.channel.Close()

	// 兜底：子进程若没在 channel 关闭后自行退出，强制结束，避免留僵尸进程。
	if w.child != nil {
		_ = w.child.Kill()
	}

	// Wait for cmd.Wait() to reap the child. Without this Close() may return
	// while the subprocess is still a zombie, which piles up when workers are
	// created and destroyed in a pool. The wait goroutine always closes
	// waitDone, so this cannot block forever.
	if w.waitDone != nil {
		<-w.waitDone
	}

	w.channel.recordWorkerEvent(WorkerMetricEvent{State: "closed", PID: w.pid})
	w.observer.Emit("close", WorkerObserverEvents{Close: struct{}{}})
}

func (w *workerImpl) Closed() bool {
	return w.closed.Load()
}

func (w *workerImpl) AppData() WorkerAppData {
	w.mapsMu.RLock()
	defer w.mapsMu.RUnlock()

	return w.appData
}

func (w *workerImpl) SetAppData(data WorkerAppData) {
	w.mapsMu.Lock()
	defer w.mapsMu.Unlock()

	w.appData = data
}

func (w *workerImpl) Dump() (*WorkerDump, error) {
	resp, err := w.channel.Request(
		rtc.ChannelRequestBodyWorkerDump,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyWorkerDump,
			Value: &rtc.WorkerDumpRequestT{},
		},
		w.pids,
	)
	if err != nil {
		return nil, err
	}
	dump, err := bodyAs[rtc.WorkerDumpT](resp)
	if err != nil {
		return nil, err
	}
	ret := &WorkerDump{
		PID:             dump.Pid,
		WebRTCServerIDs: dump.WebRtcServerIds,
		RouterIDs:       dump.RouterIds,
	}
	if dump.ChannelMessageHandlers != nil {
		ret.ChannelMessageHandlers = struct {
			ChannelRequestHandlers      []string
			ChannelNotificationHandlers []string
		}{
			ChannelRequestHandlers:      dump.ChannelMessageHandlers.ChannelRequestHandlers,
			ChannelNotificationHandlers: dump.ChannelMessageHandlers.ChannelNotificationHandlers,
		}
	}
	return ret, nil
}

func (w *workerImpl) GetResourceUsage() (*WorkerResourceUsage, error) {
	resp, err := w.channel.Request(
		rtc.ChannelRequestBodyWorkerGetResourceUsage,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyWorkerGetResourceUsage,
			Value: &rtc.WorkerGetResourceUsageRequestT{},
		},
		w.pids,
	)
	if err != nil {
		return nil, err
	}
	u, err := bodyAs[rtc.WorkerGetResourceUsageResponseT](resp)
	if err != nil {
		return nil, err
	}
	ret := &WorkerResourceUsage{
		RUUtime:    u.RuUtime,
		RUStime:    u.RuStime,
		RUMaxrss:   u.RuMaxrss,
		RUIxrss:    u.RuIxrss,
		RUIdrss:    u.RuIdrss,
		RUIsrss:    u.RuIsrss,
		RUMinflt:   u.RuMinflt,
		RUMajflt:   u.RuMajflt,
		RUNswap:    u.RuNswap,
		RUInblock:  u.RuInblock,
		RUOublock:  u.RuOublock,
		RUMsgsnd:   u.RuMsgsnd,
		RUMsgrcv:   u.RuMsgrcv,
		RUNsignals: u.RuNsignals,
		RUNvcsw:    u.RuNvcsw,
		RUNivcsw:   u.RuNivcsw,
	}
	return ret, nil
}

func (w *workerImpl) UpdateSettings(req *WorkerUpdateableSettings) error {
	_, err := w.channel.Request(
		rtc.ChannelRequestBodyWorkerUpdateSettings,
		&rtc.ChannelRequestBodyT{
			Type: rtc.ChannelRequestBodyWorkerUpdateSettings,
			Value: &rtc.WorkerUpdateSettingsRequestT{
				LogLevel: req.LogLevel,
				LogTags:  req.LogTags,
			},
		},
		w.pids,
	)
	return err
}

func (w *workerImpl) CreateWebRtcServer(req *WebRtcServerOption) (WebRtcServer, error) {
	id := uuid.NewString()
	var listenInfos []*transporttypes.ListenInfoT
	for _, listenInfo := range req.ListenInfos {
		listenInfos = append(listenInfos, ToFbsListenInfo(listenInfo))
	}
	r := &rtc.WorkerCreateWebRtcServerRequestT{WebRtcServerId: id, ListenInfos: listenInfos}
	body := &rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyWorkerCreateWebRtcServer, Value: r}
	_, err := w.channel.Request(rtc.ChannelRequestBodyWorkerCreateWebRtcServer, body, w.pids)
	if err != nil {
		return nil, err
	}
	s := NewWebRtcServer(id, w.channel, req.AppData)
	s.On("@close", func(arg WebRtcServerEvents) {
		w.removeWebRtcServer(s)
	})
	w.addWebRtcServer(s)
	w.Observer().Emit("newwebrtcserver", WorkerObserverEvents{Newwebrtcserver: events.NewEvent1(s)})
	return s, nil
}

func (w *workerImpl) CreateRouter(req *RouterOption) (Router, error) {
	routerId := uuid.NewString()
	body := &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyWorkerCreateRouter,
		Value: &rtc.WorkerCreateRouterRequestT{RouterId: routerId},
	}
	_, err := w.channel.Request(rtc.ChannelRequestBodyWorkerCreateRouter, body, w.pids)
	if err != nil {
		return nil, err
	}
	caps, err := GenerateRouterRtpCapabilities(req.MediaCodecs)
	if err != nil {
		return nil, err
	}
	// The appData of the Router is the one given in the options, not the
	// Worker one, as in the Node.js implementation.
	r, err := NewRouter(routerId, caps, w.channel, RouterAppData(req.AppData))
	if err != nil {
		return nil, err
	}
	w.addRouter(r)
	r.On("@close", func(arg RouterEvents) {
		w.removeRouter(r)
	})
	w.observer.Emit("newrouter", WorkerObserverEvents{Newrouter: events.NewEvent1(r)})
	return r, nil
}

func (w *workerImpl) handleListernerError() {
	w.On("listenererror", func(arg WorkerEvents) {
		// TODO
	})
}
