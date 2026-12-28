package watch

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// BatchMeta 描述单次交付的批次元数据，供 --exec 环境变量注入使用
type BatchMeta struct {
	App        string
	Seq        int
	RenderMode string
	Chats      []string
	Count      int
}

// Sink 抽象批次交付目标（stdout 或外部命令）
type Sink interface {
	Deliver(ctx context.Context, payload string, meta BatchMeta) error
}

// StdoutSink 将批次输出写入目标 Writer（通常为 os.Stdout）
type StdoutSink struct {
	Out io.Writer
}

func (s *StdoutSink) Deliver(_ context.Context, payload string, _ BatchMeta) error {
	if payload == "" {
		return nil
	}
	_, err := io.WriteString(s.Out, payload+"\n")
	return err
}

// ExecSink 以串行子进程方式执行外部命令，批次正文通过 stdin 传入，元数据通过环境变量注入
type ExecSink struct {
	Command string
	Stderr  io.Writer
	// CancelWaitDelay 控制取消时 SIGTERM 后强制收尾的等待窗口，默认 300ms
	CancelWaitDelay time.Duration
}

func (s *ExecSink) Deliver(ctx context.Context, payload string, meta BatchMeta) error {
	cmd := exec.CommandContext(ctx, "sh", "-c", s.Command)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdin = strings.NewReader(payload + "\n")
	if s.Stderr != nil {
		cmd.Stdout = s.Stderr
		cmd.Stderr = s.Stderr
	}
	cmd.Env = append(os.Environ(),
		"LARK_WATCH_PID="+strconv.Itoa(os.Getpid()),
		"LARK_WATCH_APP="+meta.App,
		"LARK_WATCH_COUNT="+strconv.Itoa(meta.Count),
		"LARK_WATCH_CHATS="+strings.Join(meta.Chats, ","),
		"LARK_WATCH_SEQ="+strconv.Itoa(meta.Seq),
		"LARK_WATCH_RENDER="+meta.RenderMode,
	)

	waitDelay := s.CancelWaitDelay
	if waitDelay <= 0 {
		waitDelay = 300 * time.Millisecond
	}
	var canceled atomic.Bool
	cmd.WaitDelay = waitDelay
	cmd.Cancel = func() error {
		canceled.Store(true)
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("启动 --exec 失败：%w", err)
	}
	pid := cmd.Process.Pid
	err := cmd.Wait()
	if canceled.Load() {
		// 取消后补一次进程组 SIGKILL，防止 shell 孙子进程残留
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	}
	return err
}
