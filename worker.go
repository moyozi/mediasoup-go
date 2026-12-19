package mediasoup

import (
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Request"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	worker "github.com/moyozi/mediasoup/internal/FBS/Worker"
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
	appData          WorkerAppData
	mapsMu           sync.RWMutex
	webRtcServers    map[WebRtcServer]struct{}
	routers          map[Router]struct{}
	observer         WorkerObserver
	events.EventEmmiter[WorkerEvents]
}

func NewWorker(settings *WorkerSettings) Worker {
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
		panic(err)
	}
	consumerReader, consumerWriter, err := os.Pipe()
	if err != nil {
		panic(err)
	}
	cmd.ExtraFiles = []*os.File{producerReader, consumerWriter}
	channel, spawnDone := NewChannel(producerWriter, consumerReader, settings.Metrics)

	cmd.Env = []string{"MEDIASOUP_VERSION=" + os.Getenv("MEDIASOUP_VERSION")}
	slog.Debug("cmd", "args", cmd.Args, "env", cmd.Env)
	if err := cmd.Start(); err != nil {
		channel.recordWorkerEvent(WorkerMetricEvent{State: "start_failed", Err: err})
		channel.Close()
		producerReader.Close()
		consumerWriter.Close()
		return nil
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
	}()
	select {
	case <-spawnDone:
		if w.closed.Load() {
			// The worker exited before completing startup.
			return nil
		}

		channel.SetPid(cmd.Process.Pid)
		w.pid = cmd.Process.Pid
		w.pids = strconv.Itoa(cmd.Process.Pid)
		w.child = cmd.Process
		channel.recordWorkerEvent(WorkerMetricEvent{State: "started", PID: cmd.Process.Pid})
		w.Emit("@success", WorkerEvents{AtSuccess: struct{}{}})
	}
	w.handleListernerError()
	return w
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
	// 子进程已经退出，这个标志也要跟着置位 —— 外部靠它判断
	// "worker 进程没了"，不置位的话 SubprocessClosed() 永远是 false。
	w.subprocessClosed.Store(true)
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
	w.Emit("subprocessclose", WorkerEvents{Subprocessclose: struct{}{}})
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
	_ = w.channel.Notify(Notification.EventWORKER_CLOSE, nil, "")
	w.channel.Close()

	// 兜底：子进程若没在 channel 关闭后自行退出，强制结束，避免留僵尸进程。
	if w.child != nil {
		_ = w.child.Kill()
	}

	w.channel.recordWorkerEvent(WorkerMetricEvent{State: "closed", PID: w.pid})
	w.observer.Emit("close", WorkerObserverEvents{Close: struct{}{}})
}

func (w *workerImpl) Closed() bool {
	return w.closed.Load()
}

func (w *workerImpl) AppData() WorkerAppData {
	return w.appData
}

func (w *workerImpl) SetAppData(data WorkerAppData) {
	w.appData = data
}

func (w *workerImpl) Dump() (*WorkerDump, error) {
	resp, err := w.channel.Request(
		Request.MethodWORKER_DUMP,
		&Request.BodyT{Type: Request.BodyNONE},
		w.pids,
	)
	if err != nil {
		return nil, err
	}
	dump := resp.Body.Value.(*worker.DumpResponseT)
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
		Request.MethodWORKER_GET_RESOURCE_USAGE,
		&Request.BodyT{Type: Request.BodyNONE},
		w.pids,
	)
	if err != nil {
		return nil, err
	}
	u := resp.Body.Value.(*worker.ResourceUsageResponseT)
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
		Request.MethodWORKER_UPDATE_SETTINGS,
		&Request.BodyT{
			Type: Request.BodyWorker_UpdateSettingsRequest,
			Value: &worker.UpdateSettingsRequestT{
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
	var listenInfos []*transport.ListenInfoT
	for _, listenInfo := range req.ListenInfos {
		listenInfos = append(listenInfos, ToFbsListenInfo(listenInfo))
	}
	r := &worker.CreateWebRtcServerRequestT{WebRtcServerId: id, ListenInfos: listenInfos}
	body := &Request.BodyT{Type: Request.BodyWorker_CreateWebRtcServerRequest, Value: r}
	_, err := w.channel.Request(Request.MethodWORKER_CREATE_WEBRTCSERVER, body, w.pids)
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
	body := &Request.BodyT{
		Type:  Request.BodyWorker_CreateRouterRequest,
		Value: &worker.CreateRouterRequestT{RouterId: routerId},
	}
	_, err := w.channel.Request(Request.MethodWORKER_CREATE_ROUTER, body, w.pids)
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
