package watch

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// readyPattern 匹配 lark-cli 输出的就绪标记；bus daemon 复用时不会再打印 websocket connected
var readyPattern = regexp.MustCompile(`\[event\] ready event_key=`)

// Status 表示一次 watch 运行的收尾分类
type Status string

const (
	StatusOK     Status = "ok"
	StatusSignal Status = "signal"
	StatusError  Status = "error"
)

// Options 配置一次 watch 会话
type Options struct {
	App         string
	Jq          string
	Debounce    time.Duration
	MaxWait     time.Duration
	Timeout     time.Duration // 0 表示不限时长，同时保持子进程 stdin 打开
	RenderMode  string
	Continuous  bool // --stream 或 --exec 为 true
	ExecMode    bool // true 表示 --exec 模式
	Sink        Sink
	Grace       time.Duration
	Signals     <-chan os.Signal // 可选外部信号源；为 nil 时内部监听 SIGINT/SIGTERM/SIGHUP
	OnReady     func(line string)
	OnWarn      func(msg string)
	OnCLIStderr func(line string)
}

// Result 汇总运行结果
type Result struct {
	Total        int
	Delivered    int
	Undelivered  int
	Status       Status
	StdoutBroken bool
}

type deliverJob struct {
	events []Event
	seq    int
}

type deliverRes struct {
	seq   int
	count int
	err   error
}

// DefaultGrace 返回 SIGTERM 后的宽限期（默认 5s，支持 LARK_WATCH_GRACE_MS 覆盖供测试调小）
func DefaultGrace() time.Duration {
	if raw := os.Getenv("LARK_WATCH_GRACE_MS"); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return 5 * time.Second
}

// cliCommand 解析 LARK_WATCH_CLI 测试接缝（JSON 数组 [可执行, ...前置参数]），默认 PATH 上的 lark-cli
func cliCommand() (string, []string, error) {
	raw := os.Getenv("LARK_WATCH_CLI")
	if raw == "" {
		return "lark-cli", nil, nil
	}
	var argv []string
	if err := json.Unmarshal([]byte(raw), &argv); err != nil || len(argv) == 0 || argv[0] == "" {
		return "", nil, fmt.Errorf("LARK_WATCH_CLI 必须是非空 JSON 字符串数组")
	}
	return argv[0], argv[1:], nil
}

// Run 启动 lark-cli consumer，执行防抖攒批并交付给 Sink
func Run(opts Options) Result {
	onReady := opts.OnReady
	if onReady == nil {
		onReady = func(string) {}
	}
	onWarn := opts.OnWarn
	if onWarn == nil {
		onWarn = func(string) {}
	}
	onCLIStderr := opts.OnCLIStderr
	if onCLIStderr == nil {
		onCLIStderr = func(string) {}
	}
	grace := opts.Grace
	if grace <= 0 {
		grace = DefaultGrace()
	}

	file, preArgs, err := cliCommand()
	if err != nil {
		onWarn(err.Error())
		return Result{Status: StatusError}
	}

	args := make([]string, 0, len(preArgs)+11)
	args = append(args, preArgs...)
	args = append(args,
		"--profile", opts.App,
		"event", "consume", EventKey,
		"--as", "bot",
		"--timeout", FormatDurationArg(opts.Timeout),
		"--jq", opts.Jq,
	)

	cmd := exec.Command(file, args...)
	// 独立进程组：fnm/nvm 下的 lark-cli 是两层进程，结束时必须按负 pid 终止整棵树
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	// lark-cli 在 --timeout 0（unbounded）下监听 stdin EOF 会立刻退出，必须持有打开的 stdin 管道
	var stdinPipe io.WriteCloser
	if opts.Timeout == 0 {
		stdinPipe, err = cmd.StdinPipe()
		if err != nil {
			onWarn(fmt.Sprintf("创建 %s stdin 管道失败：%v", file, err))
			return Result{Status: StatusError}
		}
	}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		closeQuiet(stdinPipe)
		onWarn(fmt.Sprintf("创建 %s stdout 管道失败：%v", file, err))
		return Result{Status: StatusError}
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		closeQuiet(stdinPipe)
		onWarn(fmt.Sprintf("创建 %s stderr 管道失败：%v", file, err))
		return Result{Status: StatusError}
	}

	if err := cmd.Start(); err != nil {
		closeQuiet(stdinPipe)
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			onWarn(fmt.Sprintf("找不到 %s，检查它已安装且在 PATH 中", file))
		} else {
			onWarn(fmt.Sprintf("spawn %s 失败：%v", file, err))
		}
		return Result{Status: StatusError}
	}

	pgid := cmd.Process.Pid
	killGroup := func(sig syscall.Signal) {
		_ = syscall.Kill(-pgid, sig)
	}

	// 信号订阅
	sigCh := opts.Signals
	var ownSigCh chan os.Signal
	if sigCh == nil {
		ownSigCh = make(chan os.Signal, 8)
		signal.Notify(ownSigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
		defer signal.Stop(ownSigCh)
		sigCh = ownSigCh
	}

	// 后台读 stdout/stderr，并在两条管道读完后再调用 cmd.Wait()
	eventCh := make(chan Event, 64)
	readyCh := make(chan string, 1)
	waitCh := make(chan error, 1)

	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go func() {
		defer ioWG.Done()
		defer close(eventCh)
		readLines(stdoutPipe, func(line string) {
			ev, ok, warn := ParseEventLine(line)
			if warn != "" {
				onWarn(warn)
				return
			}
			if ok {
				eventCh <- ev
			}
		})
	}()
	go func() {
		defer ioWG.Done()
		sentReady := false
		readLines(stderrPipe, func(line string) {
			text := strings.TrimRight(line, " \t\r\n")
			if text == "" {
				return
			}
			onCLIStderr(text)
			if !sentReady && readyPattern.MatchString(text) {
				sentReady = true
				select {
				case readyCh <- text:
				default:
				}
			}
		})
	}()
	go func() {
		ioWG.Wait()
		waitCh <- cmd.Wait()
	}()

	// 持续模式使用单一串行交付 worker，避免阻塞 eventCh 读取
	deliverCtx, cancelDeliver := context.WithCancel(context.Background())
	defer cancelDeliver()

	var deliverCh chan deliverJob
	var deliverDone chan deliverRes
	var workerWG sync.WaitGroup
	if opts.Continuous {
		deliverCh = make(chan deliverJob, 1)
		deliverDone = make(chan deliverRes, 1)
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for job := range deliverCh {
				payload := Render(job.events, opts.RenderMode)
				meta := BatchMeta{
					App:        opts.App,
					Seq:        job.seq,
					RenderMode: opts.RenderMode,
					Chats:      UniqueChats(job.events),
					Count:      len(job.events),
				}
				err := opts.Sink.Deliver(deliverCtx, payload, meta)
				deliverDone <- deliverRes{seq: job.seq, count: len(job.events), err: err}
			}
		}()
	}

	var (
		pending            []Event
		total              int
		delivered          int
		undelivered        int
		seq                int
		delivering         bool
		ready              bool
		shuttingDown       bool
		sigShutdownStarted bool
		signaled           bool
		stdoutBroken       bool
		runtimeErr         error
		waitErr            error
		seenSignals        = make(map[os.Signal]int)
	)

	var (
		debounceTimer *time.Timer
		maxWaitTimer  *time.Timer
		watchdogTimer *time.Timer
		graceTimer    *time.Timer
		debounceC     <-chan time.Time
		maxWaitC      <-chan time.Time
		watchdogC     <-chan time.Time
		graceC        <-chan time.Time
	)

	stopWindowTimers := func() {
		stopTimer(&debounceTimer, &debounceC)
		stopTimer(&maxWaitTimer, &maxWaitC)
	}
	stopAllTimers := func() {
		stopWindowTimers()
		stopTimer(&watchdogTimer, &watchdogC)
		stopTimer(&graceTimer, &graceC)
	}
	defer stopAllTimers()

	armGrace := func() {
		stopTimer(&graceTimer, &graceC)
		graceTimer = time.NewTimer(grace)
		graceC = graceTimer.C
	}

	finish := func() {
		if shuttingDown {
			return
		}
		shuttingDown = true
		stopWindowTimers()
		stopTimer(&watchdogTimer, &watchdogC)
		// 不在此处提前关闭 stdinPipe：--timeout 0 下提前 EOF 会抢先触发 lark-cli exit 5，
		// 保持打开直至 lark-cli 收到 SIGTERM 优雅退出后由收尾阶段关闭
		killGroup(syscall.SIGTERM)
		armGrace()
	}

	startDeliver := func() {
		if len(pending) == 0 || delivering {
			return
		}
		stopWindowTimers()
		batch := pending
		pending = nil
		seq++
		delivering = true
		deliverCh <- deliverJob{events: batch, seq: seq}
	}

	handleDeliverRes := func(res deliverRes, active bool) {
		delivering = false
		if res.err == nil {
			delivered += res.count
			return
		}
		undelivered += res.count
		if opts.ExecMode {
			if !signaled {
				onWarn(fmt.Sprintf("exec 批次 #%d 失败：%v", res.seq, res.err))
			}
			return
		}
		if errors.Is(res.err, syscall.EPIPE) {
			stdoutBroken = true
			onWarn("stdout 读者已关闭（EPIPE），退出")
		}
		runtimeErr = res.err
		if active {
			finish()
		}
	}

	handleSig := func(sig os.Signal) {
		signaled = true
		seenSignals[sig]++
		// 仅同一信号重复到达（如连续按两次 Ctrl-C）才升级 SIGKILL；
		// 避免把终端托管器依次发出的 SIGHUP -> SIGTERM 误判为二次中断
		if seenSignals[sig] >= 2 {
			cancelDeliver()
			killGroup(syscall.SIGKILL)
		} else if !sigShutdownStarted {
			sigShutdownStarted = true
			cancelDeliver()
			finish()
			armGrace()
		}
	}

	drainSig := func() bool {
		got := false
		for {
			select {
			case <-sigCh:
				signaled = true
				got = true
			default:
				return got
			}
		}
	}

	// 有界超时在父端增加看门狗兜底，防止外层包装吞信号导致挂死
	if opts.Timeout > 0 {
		watchdogTimer = time.NewTimer(opts.Timeout + grace)
		watchdogC = watchdogTimer.C
	}

	for {
		select {
		case ev, ok := <-eventCh:
			if !ok {
				eventCh = nil
				continue
			}
			total++
			pending = append(pending, ev)
			if delivering || shuttingDown {
				continue
			}
			if len(pending) == 1 {
				maxWaitTimer = time.NewTimer(opts.MaxWait)
				maxWaitC = maxWaitTimer.C
			}
			stopTimer(&debounceTimer, &debounceC)
			debounceTimer = time.NewTimer(opts.Debounce)
			debounceC = debounceTimer.C

		case <-debounceC:
			stopWindowTimers()
			if opts.Continuous {
				startDeliver()
			} else {
				finish()
			}

		case <-maxWaitC:
			stopWindowTimers()
			if opts.Continuous {
				startDeliver()
			} else {
				finish()
			}

		case res := <-deliverDone:
			// 先排空可能与 deliverDone 同时就绪的终止信号（如 --exec 内部刚发了 SIGTERM）
			select {
			case sig := <-sigCh:
				handleSig(sig)
			default:
			}
			handleDeliverRes(res, true)
			if !shuttingDown && !signaled && len(pending) > 0 {
				startDeliver()
			}

		case line := <-readyCh:
			ready = true
			readyCh = nil
			onReady(line)

		case <-watchdogC:
			watchdogTimer = nil
			watchdogC = nil
			if !shuttingDown {
				onWarn(fmt.Sprintf("lark-cli 超过 %s 未退出，终止进程组", FormatDurationArg(opts.Timeout)))
				runtimeErr = fmt.Errorf("cli timeout watchdog exceeded")
				finish()
			}

		case <-graceC:
			graceTimer = nil
			graceC = nil
			onWarn("lark-cli 未在宽限内退出，SIGKILL 进程组")
			killGroup(syscall.SIGKILL)

		case sig := <-sigCh:
			handleSig(sig)

		case waitErr = <-waitCh:
			goto done
		}
	}

done:
	stopAllTimers()
	closeQuiet(stdinPipe)
	if drainSig() {
		cancelDeliver()
	}

	// waitCh 仅在 stdout/stderr 读取协程结束后触发，此时 eventCh 已关闭；
	// 排空可能与 waitCh 同时就绪的残留事件和 ready 信号
	if eventCh != nil {
		for ev := range eventCh {
			total++
			pending = append(pending, ev)
		}
	}
	if !ready && readyCh != nil {
		select {
		case line := <-readyCh:
			ready = true
			onReady(line)
		default:
		}
	}

	// 等待在途的持续模式交付完成；若期间收到外部终止信号，立即取消在途 --exec
	if opts.Continuous {
		// 非 --exec 模式下 lark-cli 已退出且 StdoutSink 不响应 ctx 取消：
		// 若已收到信号，停止拦截信号以便二次信号能直接中断阻塞的 stdout 写入
		if !opts.ExecMode && signaled && ownSigCh != nil {
			signal.Stop(ownSigCh)
			ownSigCh = nil
		}
		for delivering {
			select {
			case res := <-deliverDone:
				drainSig()
				handleDeliverRes(res, false)
			case <-sigCh:
				signaled = true
				cancelDeliver()
				if !opts.ExecMode && ownSigCh != nil {
					signal.Stop(ownSigCh)
					ownSigCh = nil
				}
			}
		}
		close(deliverCh)
		workerWG.Wait()
	}

	drainSig()

	// 收尾交付残余事件（无状态不回放，能交则交；--exec 被信号叫停时不再新起外部进程）
	if len(pending) > 0 {
		if opts.ExecMode && signaled {
			undelivered += len(pending)
			onWarn(fmt.Sprintf("被信号叫停，尚有 %d 条未交付消息，请回读补漏", len(pending)))
		} else if !stdoutBroken {
			seq++
			payload := Render(pending, opts.RenderMode)
			meta := BatchMeta{
				App:        opts.App,
				Seq:        seq,
				RenderMode: opts.RenderMode,
				Chats:      UniqueChats(pending),
				Count:      len(pending),
			}
			var err error
			if opts.ExecMode {
				// 收尾 --exec 同样响应外部信号，避免自然超时后最后一批慢命令无法打断
				finalCtx, cancelFinal := context.WithCancel(context.Background())
				finalDone := make(chan struct{})
				var finalSignaled bool
				var finalWG sync.WaitGroup
				finalWG.Add(1)
				go func() {
					defer finalWG.Done()
					select {
					case <-sigCh:
						finalSignaled = true
						cancelFinal()
					case <-finalDone:
					}
				}()
				err = opts.Sink.Deliver(finalCtx, payload, meta)
				close(finalDone)
				finalWG.Wait()
				cancelFinal()
				if finalSignaled {
					signaled = true
				}
				drainSig()
			} else {
				// lark-cli 进程组已退出无孤儿风险；排空已缓冲信号后停止拦截，避免下游慢管道写阻塞时无法中断
				drainSig()
				if ownSigCh != nil {
					signal.Stop(ownSigCh)
					ownSigCh = nil
				}
				err = opts.Sink.Deliver(context.Background(), payload, meta)
			}
			if err != nil {
				if opts.ExecMode {
					undelivered += len(pending)
					if !signaled {
						onWarn(fmt.Sprintf("exec 批次 #%d 失败：%v", seq, err))
					}
				} else {
					if errors.Is(err, syscall.EPIPE) {
						stdoutBroken = true
						onWarn("stdout 读者已关闭（EPIPE），退出")
					}
					runtimeErr = err
					undelivered += len(pending)
				}
			} else {
				delivered += len(pending)
			}
		} else {
			undelivered += len(pending)
		}
	}

	drainSig()
	status := classifyStatus(runtimeErr, signaled, ready, shuttingDown, opts.Timeout == 0, waitErr)
	return Result{
		Total:        total,
		Delivered:    delivered,
		Undelivered:  undelivered,
		Status:       status,
		StdoutBroken: stdoutBroken,
	}
}

func classifyStatus(runtimeErr error, signaled, ready, shuttingDown, unbounded bool, waitErr error) Status {
	if runtimeErr != nil {
		return StatusError
	}
	if signaled {
		return StatusSignal
	}
	if !ready {
		return StatusError
	}
	if shuttingDown || (!unbounded && waitErr == nil) {
		return StatusOK
	}
	return StatusError
}

func readLines(r io.Reader, handle func(string)) {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			handle(line)
		}
		if err != nil {
			return
		}
	}
}

func stopTimer(t **time.Timer, c *<-chan time.Time) {
	if *t != nil {
		(*t).Stop()
		*t = nil
	}
	*c = nil
}

func closeQuiet(c io.Closer) {
	if c != nil {
		_ = c.Close()
	}
}
