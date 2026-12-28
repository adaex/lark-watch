package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/adaex/lark-watch/internal/watch"
)

var testBinary string

// TestMain 同时承担两项职责：
// 1. 当 FAKE_LARK_CLI_MODE 非空时，当前测试进程直接充当假 lark-cli 运行（免临时 shebang 的 macOS syspolicyd 延迟）
// 2. 正常跑测试时，先编译一次当前 lark-watch 二进制供端到端真进程测试使用
func TestMain(m *testing.M) {
	if mode := os.Getenv("FAKE_LARK_CLI_MODE"); mode != "" {
		os.Exit(runFakeCLI(mode))
	}

	tmpDir, err := os.MkdirTemp("", "lark-watch-testbin-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "mktemp failed: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	testBinary = filepath.Join(tmpDir, "lark-watch")
	build := exec.Command("go", "build", "-ldflags", "-X main.Version=v6.12.15", "-o", testBinary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "go build failed: %v\n%s\n", err, out)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

func makeEventJSON(chatID, msgID, content string) string {
	return fmt.Sprintf(
		`{"type":"im.message.receive_v1","chat_id":%q,"message_id":%q,"sender_id":"ou_1","sender_type":"user","message_type":"text","content":%q,"create_time":"1700000000000"}`,
		chatID, msgID, content,
	)
}

func runFakeCLI(mode string) int {
	if argFile := os.Getenv("FAKE_CLI_ARGV_FILE"); argFile != "" {
		b, _ := json.Marshal(os.Args[1:])
		_ = os.WriteFile(argFile, b, 0o600)
	}
	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	emitReady := func() {
		fmt.Fprintln(os.Stderr, "[event] ready event_key=im.message.receive_v1")
	}

	switch mode {
	case "once_two_events":
		emitReady()
		fmt.Println(makeEventJSON("oc_a", "om_1", "first"))
		time.Sleep(30 * time.Millisecond)
		fmt.Println(makeEventJSON("oc_a", "om_2", "second"))
		<-sigCh
		fmt.Fprintln(os.Stderr, "[event] exited — received 2 event(s) (reason: signal)")
		return 0

	case "empty_timeout":
		emitReady()
		time.Sleep(60 * time.Millisecond)
		fmt.Fprintln(os.Stderr, "[event] exited — received 0 event(s) (reason: timeout)")
		return 0

	case "ready_error":
		fmt.Fprintln(os.Stderr, `{"ok":false,"error":{"message":"invalid jq"}}`)
		return 2

	case "noise_and_event":
		emitReady()
		fmt.Println("not json at all")
		fmt.Println(`{"type":"im.other_v1","chat_id":"oc_a"}`)
		fmt.Println(makeEventJSON("oc_a", "om_1", "clean"))
		<-sigCh
		return 0

	case "stream_batches":
		emitReady()
		fmt.Println(makeEventJSON("oc_a", "om_1", "b1-1"))
		time.Sleep(180 * time.Millisecond)
		fmt.Println(makeEventJSON("oc_b", "om_2", "b2-1"))
		fmt.Println(makeEventJSON("oc_b", "om_3", "b2-2"))
		time.Sleep(180 * time.Millisecond)
		fmt.Fprintln(os.Stderr, "[event] exited — received 3 event(s) (reason: timeout)")
		return 0

	case "exec_coalesce":
		// 第 1 批触发慢 exec（约 250ms），期间连续到达 3 条事件应合并为第 2 批
		emitReady()
		fmt.Println(makeEventJSON("oc_a", "om_1", "m1"))
		time.Sleep(120 * time.Millisecond) // 等待第 1 批 debounce 触发并进入慢 exec
		fmt.Println(makeEventJSON("oc_a", "om_2", "m2"))
		time.Sleep(30 * time.Millisecond)
		fmt.Println(makeEventJSON("oc_b", "om_3", "m3"))
		time.Sleep(30 * time.Millisecond)
		fmt.Println(makeEventJSON("oc_a", "om_4", "m4"))
		time.Sleep(450 * time.Millisecond)
		fmt.Fprintln(os.Stderr, "[event] exited — received 4 event(s) (reason: timeout)")
		return 0

	case "unbounded_stdin":
		// 模拟 lark-cli --timeout 0：stdin EOF 会立刻 exit 5；正常等待 SIGTERM 后优雅退出
		stdinEOF := make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(stdinEOF)
		}()
		// 派生一个孙子进程验证进程组清理无孤儿
		if childPIDFile := os.Getenv("FAKE_CLI_CHILD_PID_FILE"); childPIDFile != "" {
			sub := exec.Command("sleep", "60")
			if err := sub.Start(); err == nil {
				_ = os.WriteFile(childPIDFile, []byte(strconv.Itoa(sub.Process.Pid)), 0o600)
			}
		}
		emitReady()
		select {
		case <-stdinEOF:
			fmt.Fprintln(os.Stderr, "[event] stdin closed — shutting down")
			return 5
		case s := <-sigCh:
			if mark := os.Getenv("FAKE_CLI_SIGNAL_FILE"); mark != "" {
				// 延迟 120ms 再退出，验证父进程在 SIGHUP->SIGTERM 期间不会误发 SIGKILL
				time.Sleep(120 * time.Millisecond)
				_ = os.WriteFile(mark, []byte("graceful:"+s.String()), 0o600)
			}
			fmt.Fprintln(os.Stderr, "[event] exited — received 0 event(s) (reason: signal)")
			return 0
		}

	case "ignore_sigterm":
		// 忽略 SIGTERM，测试连续两次相同信号或宽限期触发 SIGKILL
		emitReady()
		for {
			<-sigCh
		}

	case "epipe_stream":
		emitReady()
		// 持续输出足够多的数据迫使闭合管道返回 EPIPE
		for i := 0; i < 200; i++ {
			select {
			case <-sigCh:
				if mark := os.Getenv("FAKE_CLI_EPIPE_CLEAN_FILE"); mark != "" {
					_ = os.WriteFile(mark, []byte("sigterm"), 0o600)
				}
				return 0
			default:
				fmt.Println(makeEventJSON("oc_a", fmt.Sprintf("om_%d", i), strings.Repeat("x", 1024)))
				time.Sleep(25 * time.Millisecond)
			}
		}
		return 0

	case "one_event_wait_sig":
		emitReady()
		fmt.Println(makeEventJSON("oc_a", "om_1", "trigger"))
		<-sigCh
		return 0

	case "one_event_immediate_exit":
		// 吐出事件后立即自然退出，使该事件落在 done: 收尾阶段才触发 --exec
		emitReady()
		fmt.Println(makeEventJSON("oc_a", "om_1", "tail-event"))
		fmt.Fprintln(os.Stderr, "[event] exited — received 1 event(s) (reason: timeout)")
		return 0
	}
	return 1
}

func runWatch(t *testing.T, cliMode string, extraEnv []string, args ...string) (int, string, string) {
	t.Helper()
	cmd := exec.Command(testBinary, args...)
	env := append(os.Environ(), "LARK_WATCH_GRACE_MS=400")
	if cliMode != "" {
		self, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cliJSON, _ := json.Marshal([]string{self})
		env = append(env,
			"LARK_WATCH_CLI="+string(cliJSON),
			"FAKE_LARK_CLI_MODE="+cliMode,
		)
	}
	env = append(env, extraEnv...)
	cmd.Env = env
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			t.Fatalf("exec lark-watch failed: %v", err)
		}
	}
	return code, outBuf.String(), errBuf.String()
}

func TestHelpAndVersion(t *testing.T) {
	for _, args := range [][]string{{}, {"-h"}, {"--help"}, {"--unknown", "--help"}} {
		code, out, _ := runWatch(t, "", nil, args...)
		if code != 0 || !strings.Contains(out, "lark-watch --") {
			t.Errorf("args=%v: got code=%d out=%q", args, code, out)
		}
	}
	for _, args := range [][]string{{"version"}, {"-v"}, {"--version"}} {
		code, out, _ := runWatch(t, "", nil, args...)
		if code != 0 || strings.TrimSpace(out) != "6.12.15" {
			t.Errorf("args=%v: got code=%d out=%q", args, code, out)
		}
	}
}

func TestArgValidationExit2(t *testing.T) {
	cases := [][]string{
		{"--chats", "oc_a"},
		{"--app", "demo"},
		{"--app", "demo", "--chats", "bad_id"},
		{"--app", "demo", "--chats", "oc_a", "--render", "yaml"},
		{"--app", "demo", "--chats", "oc_a", "--filter", "   "},
		{"--app", "demo", "--chats", "oc_a", "--stream", "--exec", "cat"},
		{"--app", "demo", "--chats", "oc_a", "--timeout", "-1"},
		{"--app", "demo", "--chats", "oc_a", "positional"},
		{"--app", "demo", "--chats", "oc_a", "--bogus", "1"},
	}
	for _, args := range cases {
		code, _, errOut := runWatch(t, "", nil, args...)
		if code != 2 {
			t.Errorf("args=%v: got exit %d, want 2 (stderr=%q)", args, code, errOut)
		}
	}
}

func TestOnceModeAndCLIArgv(t *testing.T) {
	argFile := filepath.Join(t.TempDir(), "argv.json")
	code, out, errOut := runWatch(t, "once_two_events",
		[]string{"FAKE_CLI_ARGV_FILE=" + argFile},
		"--app", "demo", "--chats", "oc_a,oc_b",
		"--filter", `.sender_id != "ou_9"`,
		"--debounce", "80ms", "--max-wait", "500ms", "--timeout", "60",
		"--render", "text",
	)
	if code != 0 {
		t.Fatalf("got exit %d, stderr:\n%s", code, errOut)
	}
	if !strings.Contains(errOut, "监听中:app=demo") {
		t.Fatalf("missing ready line in stderr:\n%s", errOut)
	}
	if !strings.Contains(out, "## chat oc_a  (2 条)") || !strings.Contains(out, "first") || !strings.Contains(out, "second") {
		t.Fatalf("unexpected text output:\n%s", out)
	}

	rawArgv, err := os.ReadFile(argFile)
	if err != nil {
		t.Fatal(err)
	}
	var gotArgv []string
	if err := json.Unmarshal(rawArgv, &gotArgv); err != nil {
		t.Fatal(err)
	}
	wantArgv := []string{
		"--profile", "demo",
		"event", "consume", "im.message.receive_v1",
		"--as", "bot",
		"--timeout", "60s",
		"--jq", `select((.chat_id=="oc_a" or .chat_id=="oc_b") and (.sender_id != "ou_9"))`,
	}
	if strings.Join(gotArgv, "\x00") != strings.Join(wantArgv, "\x00") {
		t.Fatalf("argv mismatch:\ngot:  %q\nwant: %q", gotArgv, wantArgv)
	}
}

func TestEmptyTimeoutExit4AndReadyErrorExit1(t *testing.T) {
	code, out, _ := runWatch(t, "empty_timeout", nil, "--app", "demo", "--chats", "oc_a", "--timeout", "5")
	if code != 4 || out != "" {
		t.Fatalf("empty_timeout: got code=%d out=%q, want code=4 empty stdout", code, out)
	}

	code, _, errOut := runWatch(t, "ready_error", nil, "--app", "demo", "--chats", "oc_a", "--timeout", "5")
	if code != 1 || !strings.Contains(errOut, "invalid jq") {
		t.Fatalf("ready_error: got code=%d stderr=%q", code, errOut)
	}
}

func TestNoiseSkippedAndStreamBatches(t *testing.T) {
	code, out, errOut := runWatch(t, "noise_and_event", nil,
		"--app", "demo", "--chats", "oc_a", "--debounce", "40ms", "--max-wait", "200ms",
	)
	if code != 0 {
		t.Fatalf("got code %d, stderr:\n%s", code, errOut)
	}
	if !strings.Contains(errOut, "非 JSON 行") || !strings.Contains(errOut, "非 im.message.receive_v1 事件") {
		t.Fatalf("expected noise warnings in stderr:\n%s", errOut)
	}
	if strings.Count(strings.TrimSpace(out), "\n") != 0 || !strings.Contains(out, `"content":"clean"`) {
		t.Fatalf("unexpected stdout:\n%s", out)
	}

	code, out, errOut = runWatch(t, "stream_batches", nil,
		"--app", "demo", "--chats", "oc_a,oc_b", "--stream", "--debounce", "60ms", "--max-wait", "300ms", "--timeout", "5",
	)
	if code != 0 {
		t.Fatalf("stream got code %d, stderr:\n%s", code, errOut)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 ndjson lines, got %d:\n%s", len(lines), out)
	}
}

func TestExecSerialCoalesceEnvAndSelfStop(t *testing.T) {
	dir := t.TempDir()
	logFile := filepath.Join(dir, "batches.log")
	execScript := fmt.Sprintf(
		`body=$(cat); printf "SEQ=%%s|COUNT=%%s|CHATS=%%s|APP=%%s|RENDER=%%s|PID=%%s|BODY=%%s\n---\n" "$LARK_WATCH_SEQ" "$LARK_WATCH_COUNT" "$LARK_WATCH_CHATS" "$LARK_WATCH_APP" "$LARK_WATCH_RENDER" "$LARK_WATCH_PID" "$(printf '%%s' "$body" | tr '\n' ' ')" >> %q; if [ "$LARK_WATCH_SEQ" = "1" ]; then sleep 0.25; fi`,
		logFile,
	)

	code, out, errOut := runWatch(t, "exec_coalesce", nil,
		"--app", "demo", "--chats", "oc_a,oc_b",
		"--debounce", "50ms", "--max-wait", "500ms", "--timeout", "5",
		"--render", "ndjson", "--exec", execScript,
	)
	if code != 0 {
		t.Fatalf("exec_coalesce exit %d, stderr:\n%s", code, errOut)
	}
	if out != "" {
		t.Fatalf("expected empty stdout in --exec mode, got %q", out)
	}

	raw, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	batches := strings.Split(strings.TrimSpace(string(raw)), "\n---\n")
	if len(batches) != 2 {
		t.Fatalf("expected 2 coalesced batches, got %d:\n%s", len(batches), string(raw))
	}
	if !strings.Contains(batches[0], "SEQ=1|COUNT=1|CHATS=oc_a|APP=demo|RENDER=ndjson|PID=") {
		t.Errorf("unexpected batch 1: %s", batches[0])
	}
	if !strings.Contains(batches[1], "SEQ=2|COUNT=3|CHATS=oc_a,oc_b|APP=demo|RENDER=ndjson|PID=") {
		t.Errorf("unexpected batch 2: %s", batches[1])
	}

	// 单次 exec 失败不中断后续批次
	failLog := filepath.Join(dir, "fail.log")
	failCmd := fmt.Sprintf(`echo "$LARK_WATCH_SEQ" >> %q; [ "$LARK_WATCH_SEQ" != "1" ]`, failLog)
	code, _, errOut = runWatch(t, "stream_batches", nil,
		"--app", "demo", "--chats", "oc_a,oc_b",
		"--debounce", "60ms", "--max-wait", "300ms", "--timeout", "5",
		"--exec", failCmd,
	)
	if code != 0 {
		t.Fatalf("exec failure should not abort watch, got code %d stderr:\n%s", code, errOut)
	}
	if !strings.Contains(errOut, "warn: exec 批次 #1 失败") {
		t.Fatalf("expected exec failure warn, stderr:\n%s", errOut)
	}
	fraw, _ := os.ReadFile(failLog)
	if strings.TrimSpace(string(fraw)) != "1\n2" {
		t.Fatalf("expected both batches executed, got %q", string(fraw))
	}

	// exec 内部通过 LARK_WATCH_PID 发送 SIGTERM 主动优雅终止 lark-watch
	code, _, errOut = runWatch(t, "stream_batches", nil,
		"--app", "demo", "--chats", "oc_a,oc_b",
		"--debounce", "50ms", "--max-wait", "300ms", "--timeout", "5",
		"--exec", `kill -TERM "$LARK_WATCH_PID"`,
	)
	if code != 3 {
		t.Fatalf("expected exit 3 when exec signals LARK_WATCH_PID, got %d stderr:\n%s", code, errOut)
	}
}

func TestUnboundedTimeoutZeroAndSIGHUPThenSIGTERMGraceful(t *testing.T) {
	dir := t.TempDir()
	sigFile := filepath.Join(dir, "signal.txt")
	childPIDFile := filepath.Join(dir, "child.pid")

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cliJSON, _ := json.Marshal([]string{self})

	cmd := exec.Command(testBinary,
		"--app", "demo", "--chats", "oc_a", "--timeout", "0", "--stream",
	)
	cmd.Env = append(os.Environ(),
		"LARK_WATCH_CLI="+string(cliJSON),
		"FAKE_LARK_CLI_MODE=unbounded_stdin",
		"FAKE_CLI_SIGNAL_FILE="+sigFile,
		"FAKE_CLI_CHILD_PID_FILE="+childPIDFile,
		"LARK_WATCH_GRACE_MS=1500",
	)
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	// 等待就绪行，证明 --timeout 0 下 stdin 保持打开没有立即 EOF 退出
	ready := make(chan bool, 1)
	go func() {
		sc := bufio.NewScanner(stderrPipe)
		for sc.Scan() {
			if strings.Contains(sc.Text(), "监听中:") {
				ready <- true
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("lark-watch exited before ready in --timeout 0 mode")
		}
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for ready")
	}

	// 模拟终端托管器级联终止：0ms 发 SIGHUP，50ms 后发 SIGTERM —— 不应升级 SIGKILL，fake CLI 应优雅收尾写下 graceful:terminated
	_ = cmd.Process.Signal(syscall.SIGHUP)
	time.Sleep(50 * time.Millisecond)
	_ = cmd.Process.Signal(syscall.SIGTERM)

	err = cmd.Wait()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	}
	if code != 3 {
		t.Fatalf("expected exit 3, got %d (err=%v)", code, err)
	}
	gotSig, err := os.ReadFile(sigFile)
	if err != nil {
		t.Fatalf("fake CLI did not exit gracefully (probably SIGKILLed): %v", err)
	}
	if string(gotSig) != "graceful:terminated" {
		t.Fatalf("unexpected signal record: %q", string(gotSig))
	}

	// 验证 fake CLI 派生的孙子进程已被进程组清理
	if pidBytes, err := os.ReadFile(childPIDFile); err == nil {
		if pid, err := strconv.Atoi(strings.TrimSpace(string(pidBytes))); err == nil {
			time.Sleep(50 * time.Millisecond)
			if syscall.Kill(pid, 0) == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				t.Fatalf("grandchild pid %d survived process group teardown", pid)
			}
		}
	}
}

func TestDoubleSameSignalForcesSIGKILL(t *testing.T) {
	self, _ := os.Executable()
	cliJSON, _ := json.Marshal([]string{self})

	cmd := exec.Command(testBinary, "--app", "demo", "--chats", "oc_a", "--timeout", "10", "--stream")
	cmd.Env = append(os.Environ(),
		"LARK_WATCH_CLI="+string(cliJSON),
		"FAKE_LARK_CLI_MODE=ignore_sigterm",
		"LARK_WATCH_GRACE_MS=5000",
	)
	stderrPipe, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(stderrPipe)
	for sc.Scan() {
		if strings.Contains(sc.Text(), "监听中:") {
			break
		}
	}

	start := time.Now()
	_ = cmd.Process.Signal(syscall.SIGINT)
	time.Sleep(60 * time.Millisecond)
	_ = cmd.Process.Signal(syscall.SIGINT)

	err := cmd.Wait()
	elapsed := time.Since(start)
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	}
	if code != 3 {
		t.Fatalf("expected exit 3, got %d", code)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("double SIGINT did not force SIGKILL promptly: elapsed=%v", elapsed)
	}
}

func TestEPIPECleanShutdownExit1(t *testing.T) {
	cleanFile := filepath.Join(t.TempDir(), "epipe_clean.txt")
	self, _ := os.Executable()
	cliJSON, _ := json.Marshal([]string{self})

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	// 先关闭读端，让 lark-watch 第一次写入 stdout 即触发 EPIPE
	_ = r.Close()

	cmd := exec.Command(testBinary,
		"--app", "demo", "--chats", "oc_a", "--stream", "--debounce", "20ms", "--max-wait", "50ms", "--timeout", "10",
	)
	cmd.Env = append(os.Environ(),
		"LARK_WATCH_CLI="+string(cliJSON),
		"FAKE_LARK_CLI_MODE=epipe_stream",
		"FAKE_CLI_EPIPE_CLEAN_FILE="+cleanFile,
		"LARK_WATCH_GRACE_MS=500",
	)
	cmd.Stdout = w
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()

	err = cmd.Wait()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	}
	if code != 1 {
		t.Fatalf("expected exit 1 on EPIPE, got %d, stderr:\n%s", code, errBuf.String())
	}
	if _, err := os.ReadFile(cleanFile); err != nil {
		t.Fatalf("fake CLI did not receive graceful SIGTERM on EPIPE: %v (stderr:\n%s)", err, errBuf.String())
	}
}

func TestExecCancelOnSignalNoOrphan(t *testing.T) {
	dir := t.TempDir()
	sleepPIDFile := filepath.Join(dir, "sleep.pid")
	self, _ := os.Executable()
	cliJSON, _ := json.Marshal([]string{self})

	// 慢 exec 派生 sleep 60 并记下其 PID
	execCmd := fmt.Sprintf(`sleep 60 & echo $! > %q; wait`, sleepPIDFile)
	cmd := exec.Command(testBinary,
		"--app", "demo", "--chats", "oc_a", "--debounce", "20ms", "--max-wait", "50ms", "--timeout", "0",
		"--exec", execCmd,
	)
	cmd.Env = append(os.Environ(),
		"LARK_WATCH_CLI="+string(cliJSON),
		"FAKE_LARK_CLI_MODE=one_event_wait_sig",
		"LARK_WATCH_GRACE_MS=500",
	)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	// 等待慢 exec 启动并写出 sleep PID
	deadline := time.Now().Add(3 * time.Second)
	var sleepPID int
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(sleepPIDFile); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && pid > 0 {
				sleepPID = pid
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if sleepPID == 0 {
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for slow exec child PID")
	}

	start := time.Now()
	_ = cmd.Process.Signal(syscall.SIGHUP)
	err := cmd.Wait()
	elapsed := time.Since(start)
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	}
	if code != 3 {
		t.Fatalf("expected exit 3, got %d", code)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("slow exec cancel took too long: %v", elapsed)
	}
	time.Sleep(50 * time.Millisecond)
	if syscall.Kill(sleepPID, 0) == nil {
		_ = syscall.Kill(sleepPID, syscall.SIGKILL)
		t.Fatalf("exec grandchild sleep pid %d survived cancel", sleepPID)
	}
}

func TestFinalExecCancelOnSignal(t *testing.T) {
	dir := t.TempDir()
	sleepPIDFile := filepath.Join(dir, "final_sleep.pid")
	self, _ := os.Executable()
	cliJSON, _ := json.Marshal([]string{self})

	// debounce 设大（5s），让假 CLI 立即退出并在 done: 收尾阶段启动慢 exec
	execCmd := fmt.Sprintf(`sleep 60 & echo $! > %q; wait`, sleepPIDFile)
	cmd := exec.Command(testBinary,
		"--app", "demo", "--chats", "oc_a", "--debounce", "5s", "--max-wait", "5s", "--timeout", "10",
		"--exec", execCmd,
	)
	cmd.Env = append(os.Environ(),
		"LARK_WATCH_CLI="+string(cliJSON),
		"FAKE_LARK_CLI_MODE=one_event_immediate_exit",
	)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var sleepPID int
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(sleepPIDFile); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && pid > 0 {
				sleepPID = pid
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if sleepPID == 0 {
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for final slow exec PID")
	}

	start := time.Now()
	_ = cmd.Process.Signal(syscall.SIGTERM)
	err := cmd.Wait()
	elapsed := time.Since(start)
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	}
	if code != 3 {
		t.Fatalf("expected exit 3 when signaling during final exec, got %d", code)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("final exec cancel took too long: %v", elapsed)
	}
	time.Sleep(50 * time.Millisecond)
	if syscall.Kill(sleepPID, 0) == nil {
		_ = syscall.Kill(sleepPID, syscall.SIGKILL)
		t.Fatalf("final exec grandchild pid %d survived cancel", sleepPID)
	}
}

func TestRunCLIConcurrentStderrBufferNoRace(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cliJSON, _ := json.Marshal([]string{self})
	t.Setenv("LARK_WATCH_CLI", string(cliJSON))
	t.Setenv("FAKE_LARK_CLI_MODE", "noise_and_event")
	t.Setenv("LARK_WATCH_GRACE_MS", "400")

	var outBuf, errBuf bytes.Buffer
	code := runCLI([]string{
		"--app", "demo", "--chats", "oc_a", "--debounce", "40ms", "--max-wait", "200ms",
	}, &outBuf, &errBuf)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d stderr:\n%s", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "监听中:app=demo") || !strings.Contains(errBuf.String(), "非 JSON 行") {
		t.Fatalf("unexpected stderr:\n%s", errBuf.String())
	}
}

func TestWatchResultUndeliveredOnExecFailure(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cliJSON, _ := json.Marshal([]string{self})
	t.Setenv("LARK_WATCH_CLI", string(cliJSON))
	t.Setenv("FAKE_LARK_CLI_MODE", "stream_batches")
	t.Setenv("LARK_WATCH_GRACE_MS", "400")

	res := watch.Run(watch.Options{
		App:        "demo",
		Jq:         `select(.chat_id=="oc_a" or .chat_id=="oc_b")`,
		Debounce:   60 * time.Millisecond,
		MaxWait:    300 * time.Millisecond,
		Timeout:    5 * time.Second,
		RenderMode: "ndjson",
		Continuous: true,
		ExecMode:   true,
		Sink:       &watch.ExecSink{Command: `[ "$LARK_WATCH_SEQ" != "1" ]`},
	})
	if res.Status != watch.StatusOK || res.Total != 3 || res.Delivered != 2 || res.Undelivered != 1 {
		t.Fatalf("unexpected result: %+v (want Total=3 Delivered=2 Undelivered=1)", res)
	}
}

// TestNoRealLarkIDsInRepo 静态防泄密检查，防止真实飞书 ID 混入公开仓库
func TestNoRealLarkIDsInRepo(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	leakRe := regexp.MustCompile(`\b(oc|ou|om|otv?|cli|on)_[a-zA-Z0-9]{8,}\b`)
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "dist" {
				return filepath.SkipDir
			}
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if m := leakRe.FindString(string(data)); m != "" {
			rel, _ := filepath.Rel(root, path)
			t.Errorf("检测到疑似真实飞书 ID %q 出现在 %s", m, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
