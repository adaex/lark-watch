package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/adaex/lark-watch/internal/watch"
)

// Version 由发布构建通过 -ldflags "-X main.Version=v6.12.15" 注入
var Version = "dev"

type userError struct {
	msg string
}

func (e *userError) Error() string { return e.msg }

func displayVersion() string {
	return strings.TrimPrefix(Version, "v")
}

const helpText = `lark-watch -- 把 Lark 群的新消息事件按防抖批次消费并交付

固定以 bot 身份消费 im.message.receive_v1；不查历史、不发消息、不存消费进度

1. 查群 ID（用户身份）
  lark-cli --profile <app> im +chat-search --as user --query "<群名>"
  -> 取 oc_ 开头的 chat_id，多个匹配时确认目标群

2. 验 bot 在群（用户身份）
  lark-cli --profile <app> im chat.members bots --as user --params '{"chat_id":"oc_xxx"}'
  -> items[] 应含本 app，不在群则先安排入群

3. 监听消息
  lark-watch --app <app> --chats oc_xxx --render text --timeout 60
  -> 单次模式：输出第一批新消息后退出；60 秒内零交付则退出 4
  lark-watch --app <app> --chats oc_xxx --render text --stream
  -> 持续输出模式：逐批写到 stdout，直到超时、出错或被叫停
  lark-watch --app <app> --chats oc_xxx --render text --timeout 0 --exec './deliver.sh'
  -> 持续执行模式：无超时持续监听，每批经 stdin 串行交给外部命令
  -> stderr 出现「监听中」才表示已就绪，进程启动或 websocket 连接不代表就绪

参数
  --app <name>     必填，lark-cli profile 名，不是 app_id；可用 lark-cli profile list 查看
  --chats <ids>    必填，逗号分隔的 chat_id，或 @文件（首列为 chat_id，忽略空行和 # 注释）
                   相对路径按启动时的 cwd 解析，也支持绝对路径
  --filter <jq>    对每条扁平事件求值的布尔谓词，与群白名单取交集，
                   如 '.sender_id != "ou_xxx"'；字段见 lark-cli event schema im.message.receive_v1 --json
  --debounce D     最后一条消息后静默多久输出，支持秒数或时长（如 1、500ms），默认 1s
  --max-wait D     从本批第一条消息起最多等多久，支持秒数或时长（如 3、3s），默认 3s
  --timeout D      consumer 最长运行时间，0 表示不限时长，支持秒数或时长（如 1740、24h），默认 24h
  --render <mode>  text 给人看，ndjson 给管道，默认 ndjson
  --stream         持续输出到 stdout，不在第一批消息后退出（与 --exec 互斥）
  --exec <cmd>     持续消费，每批经 stdin 串行交给 sh -c <cmd> 执行（与 --stream 互斥）
                   注入环境变量：LARK_WATCH_PID / LARK_WATCH_APP / LARK_WATCH_COUNT /
                   LARK_WATCH_CHATS / LARK_WATCH_SEQ / LARK_WATCH_RENDER
  version          输出版本号（同 -v / --version）
  -h, --help       用法
  -v, --version    版本号

输出
  stdout 在单次/--stream 模式下只写通过过滤的事件；ndjson 一事件一行，text 按批/群/话题分组并折行
  --exec 模式下批次经 stdin 传给子命令，子命令输出汇入 stderr，不污染 stdout
  stderr 写 CLI 日志、drop/jq/exec 警告、就绪行和最终统计

退出码
  0 = 正常结束且收到过消息，也用于帮助和版本
  1 = 运行错误；已收消息尽量交付，先处理输出，再查 stderr、排错并补漏
  2 = 本工具的参数、chat_id、时长或 @文件校验错误；修正参数，不要自动重试
  3 = 被 SIGINT/SIGTERM/SIGHUP 叫停；处理完即停，不要自动重启
  4 = 正常结束但零条可交付消息；可能是空闲，也可能全被过滤或 jq 跳过

续听与安全
  退出后不会自动重启；0/4 续听需重挂并回读补漏，1 先排错，3 不重挂
  同 app 多 consumer 广播并存，重叠监听会重复交付；启动前检查已有 consumer
  停止进程用 SIGTERM 或 Ctrl-C；再次发送同一信号会跳过宽限直接强停，不要随手 event stop
`

var valueFlags = map[string]bool{
	"app":      true,
	"chats":    true,
	"filter":   true,
	"debounce": true,
	"max-wait": true,
	"timeout":  true,
	"render":   true,
	"exec":     true,
}

// prescanMeta 在严格解析前识别独立的 -h/--help 或 -v/--version，避免被前置参数错误遮盖，
// 同时跳过带值选项的参数值，防止 --exec "cmd -h" 被误判
func prescanMeta(args []string) string {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		if a == "-h" || a == "--help" {
			return "help"
		}
		if a == "-v" || a == "--version" {
			return "version"
		}
		if strings.HasPrefix(a, "-") && !strings.Contains(a, "=") {
			name := strings.TrimLeft(a, "-")
			if valueFlags[name] {
				i++ // 跳过紧随其后的选项值
			}
		}
	}
	return ""
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}

func runCLI(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = io.WriteString(stdout, helpText)
		return 0
	}
	if len(args) == 1 && args[0] == "version" {
		_, _ = fmt.Fprintln(stdout, displayVersion())
		return 0
	}
	switch prescanMeta(args) {
	case "help":
		_, _ = io.WriteString(stdout, helpText)
		return 0
	case "version":
		_, _ = fmt.Fprintln(stdout, displayVersion())
		return 0
	}

	lw := &lockedWriter{w: stderr}
	execStderr := stderr
	if _, isFile := stderr.(*os.File); !isFile {
		execStderr = lw
	}

	opts, chats, err := parseOptions(args, stdout, execStderr)
	if err != nil {
		var ue *userError
		if errors.As(err, &ue) {
			_, _ = fmt.Fprintln(lw, ue.msg)
			return 2
		}
		_, _ = fmt.Fprintln(lw, err)
		return 1
	}

	timeoutLabel := "不限"
	if opts.Timeout > 0 {
		timeoutLabel = watch.FormatDurationArg(opts.Timeout)
	}
	opts.OnReady = func(string) {
		_, _ = fmt.Fprintf(lw,
			"监听中:app=%s 群=%d 个(%s) 防抖=%s 首批封顶=%s 总超时=%s\n",
			opts.App, len(chats), strings.Join(chats, ","),
			formatWindow(opts.Debounce), formatWindow(opts.MaxWait), timeoutLabel,
		)
	}
	opts.OnWarn = func(msg string) {
		_, _ = fmt.Fprintf(lw, "warn: %s\n", msg)
	}
	opts.OnCLIStderr = func(line string) {
		_, _ = fmt.Fprintln(lw, line)
	}

	res := watch.Run(opts)
	switch res.Status {
	case watch.StatusError:
		reason := "，见上方 lark-cli 输出"
		if res.StdoutBroken {
			reason = "：stdout 读者已关闭"
		}
		partial := ""
		if res.Delivered > 0 && !res.StdoutBroken {
			partial = "；已交付部分消息，处理后请回读补漏"
		}
		_, _ = fmt.Fprintf(lw, "监听失败%s%s\n", reason, partial)
		return 1
	case watch.StatusSignal:
		_, _ = fmt.Fprintf(lw, "被信号叫停（收到 %d 条，消息可能未收全），处理完即停，不要自动重启\n", res.Total)
		return 3
	default:
		if res.Total == 0 {
			_, _ = fmt.Fprintln(lw, "没等到消息（timeout），需要继续时重挂")
			return 4
		}
		if opts.ExecMode && res.Delivered != res.Total {
			_, _ = fmt.Fprintf(lw, "%d 条（成功交付 %d 条）\n", res.Total, res.Delivered)
		} else {
			_, _ = fmt.Fprintf(lw, "%d 条\n", res.Total)
		}
		return 0
	}
}

func parseOptions(args []string, stdout, stderr io.Writer) (watch.Options, []string, error) {
	fs := flag.NewFlagSet("lark-watch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		app         string
		chatsSpec   string
		filter      string
		debounceRaw string
		maxWaitRaw  string
		timeoutRaw  string
		renderMode  string
		execCmd     string
		stream      bool
	)

	fs.StringVar(&app, "app", "", "")
	fs.StringVar(&chatsSpec, "chats", "", "")
	fs.StringVar(&filter, "filter", "", "")
	fs.StringVar(&debounceRaw, "debounce", "", "")
	fs.StringVar(&maxWaitRaw, "max-wait", "", "")
	fs.StringVar(&timeoutRaw, "timeout", "", "")
	fs.StringVar(&renderMode, "render", "ndjson", "")
	fs.StringVar(&execCmd, "exec", "", "")
	fs.BoolVar(&stream, "stream", false, "")

	if err := fs.Parse(args); err != nil {
		return watch.Options{}, nil, &userError{
			msg: fmt.Sprintf("%v\n可用参数：--app --chats --filter --debounce --max-wait --timeout --render --stream --exec", err),
		}
	}
	if fs.NArg() > 0 {
		return watch.Options{}, nil, &userError{
			msg: fmt.Sprintf("不支持位置参数：%s\n可用参数：--app --chats --filter --debounce --max-wait --timeout --render --stream --exec", strings.Join(fs.Args(), " ")),
		}
	}

	var emptyErr error
	fs.Visit(func(f *flag.Flag) {
		if emptyErr != nil || !valueFlags[f.Name] {
			return
		}
		if strings.TrimSpace(f.Value.String()) == "" {
			emptyErr = &userError{msg: fmt.Sprintf("--%s 不能为空", f.Name)}
		}
	})
	if emptyErr != nil {
		return watch.Options{}, nil, emptyErr
	}

	if app == "" {
		return watch.Options{}, nil, &userError{msg: "需要 --app <name>，跑 `lark-watch --help` 看用法"}
	}
	chats, err := watch.ParseChats(chatsSpec)
	if err != nil {
		return watch.Options{}, nil, &userError{msg: err.Error()}
	}
	if len(chats) == 0 {
		return watch.Options{}, nil, &userError{msg: "需要 --chats oc_xxx，多个 chat_id 用逗号分隔"}
	}
	if !watch.ValidRenderMode(renderMode) {
		return watch.Options{}, nil, &userError{
			msg: fmt.Sprintf("--render 只能是 %s，当前值：%s", strings.Join(watch.RenderModes, " 或 "), renderMode),
		}
	}
	if stream && execCmd != "" {
		return watch.Options{}, nil, &userError{msg: "--stream 与 --exec 不能同时使用"}
	}

	debounce, err := watch.ParseDuration(debounceRaw, 1*time.Second, "debounce")
	if err != nil {
		return watch.Options{}, nil, &userError{msg: err.Error()}
	}
	maxWait, err := watch.ParseDuration(maxWaitRaw, 3*time.Second, "max-wait")
	if err != nil {
		return watch.Options{}, nil, &userError{msg: err.Error()}
	}
	timeout, err := watch.ParseDuration(timeoutRaw, 24*time.Hour, "timeout")
	if err != nil {
		return watch.Options{}, nil, &userError{msg: err.Error()}
	}

	jq, err := watch.BuildJq(chats, filter)
	if err != nil {
		return watch.Options{}, nil, &userError{msg: err.Error()}
	}

	var sink watch.Sink
	execMode := execCmd != ""
	if execMode {
		sink = &watch.ExecSink{Command: execCmd, Stderr: stderr}
	} else {
		sink = &watch.StdoutSink{Out: stdout}
	}

	return watch.Options{
		App:        app,
		Jq:         jq,
		Debounce:   debounce,
		MaxWait:    maxWait,
		Timeout:    timeout,
		RenderMode: renderMode,
		Continuous: stream || execMode,
		ExecMode:   execMode,
		Sink:       sink,
	}, chats, nil
}

func formatWindow(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	if d%time.Second == 0 {
		return fmt.Sprintf("%ds", int64(d/time.Second))
	}
	return d.String()
}

func main() {
	// 忽略 SIGPIPE，让向闭合管道写入时返回 syscall.EPIPE，确保能先优雅清理 lark-cli 进程组再退出 1
	signal.Ignore(syscall.SIGPIPE)
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}
