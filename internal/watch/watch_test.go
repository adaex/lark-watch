package watch

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestParseChatsAndBuildJq(t *testing.T) {
	t.Run("comma dedup and trim", func(t *testing.T) {
		got, err := ParseChats(" oc_a , oc_b,oc_a , ")
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		want := []string{"oc_a", "oc_b"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("at-file with BOM comments columns", func(t *testing.T) {
		dir := t.TempDir()
		f := filepath.Join(dir, "chats.txt")
		content := "\uFEFF# comment\n\noc_a   群一\noc_b,群二\noc_a  重复\n  # indented comment\noc_c-1_2\t群三\n"
		if err := os.WriteFile(f, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := ParseChats("@" + f)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		want := []string{"oc_a", "oc_b", "oc_c-1_2"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("missing file returns error", func(t *testing.T) {
		if _, err := ParseChats("@/nonexistent/chats.txt"); err == nil {
			t.Fatal("expected error for missing @file")
		}
	})

	t.Run("BuildJq validation and filter wrapping", func(t *testing.T) {
		if _, err := BuildJq([]string{"bad_id"}, ""); err == nil {
			t.Fatal("expected invalid chat_id error")
		}
		if _, err := BuildJq([]string{`oc_a" or true`}, ""); err == nil {
			t.Fatal("expected injection chat_id to be rejected")
		}
		jq, err := BuildJq([]string{"oc_a", "oc_b"}, "")
		if err != nil {
			t.Fatal(err)
		}
		want := `select(.chat_id=="oc_a" or .chat_id=="oc_b")`
		if jq != want {
			t.Fatalf("got %q, want %q", jq, want)
		}
		jq2, err := BuildJq([]string{"oc_a"}, `.sender_id != "ou_1"`)
		if err != nil {
			t.Fatal(err)
		}
		want2 := `select((.chat_id=="oc_a") and (.sender_id != "ou_1"))`
		if jq2 != want2 {
			t.Fatalf("got %q, want %q", jq2, want2)
		}
	})
}

func TestParseDuration(t *testing.T) {
	cases := []struct {
		raw     string
		def     time.Duration
		want    time.Duration
		wantErr bool
	}{
		{"", 3 * time.Second, 3 * time.Second, false},
		{"0", 1 * time.Second, 0, false},
		{"1", 0, 1 * time.Second, false},
		{"1.5", 0, 1500 * time.Millisecond, false},
		{"86400", 0, 24 * time.Hour, false},
		{"500ms", 0, 500 * time.Millisecond, false},
		{"24h", 0, 24 * time.Hour, false},
		{"0s", 1 * time.Second, 0, false},
		{"1e-12", 0, 0, true},
		{"-1", 0, 0, true},
		{"-5s", 0, 0, true},
		{"NaN", 0, 0, true},
		{"Inf", 0, 0, true},
		{"abc", 0, 0, true},
	}
	for _, tc := range cases {
		got, err := ParseDuration(tc.raw, tc.def, "timeout")
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseDuration(%q) expected error, got %v", tc.raw, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseDuration(%q) unexpected error: %v", tc.raw, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseDuration(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

func TestParseEventLineAndRender(t *testing.T) {
	raw1 := `{"type":"im.message.receive_v1","chat_id":"oc_a","message_id":"om_1","sender_id":"ou_1","sender_type":"user","message_type":"text","content":"hello <tag> & world","create_time":"1700000000000","extra_field":"kept","mentions":[null,{"name":"Alice","id":"ou_2"}]}`
	raw2 := `{"type":"im.message.receive_v1","chat_id":"oc_a","thread_id":"ot_1","root_id":"om_0","reply_to":"om_0","message_id":"om_2","sender_id":"ou_2","sender_type":"user","message_type":"image","content":"[img]","create_time":1700000005000}`

	ev1, ok, warn := ParseEventLine(raw1)
	if !ok || warn != "" {
		t.Fatalf("expected valid event 1, got ok=%v warn=%q", ok, warn)
	}
	ev2, ok, warn := ParseEventLine(raw2)
	if !ok || warn != "" {
		t.Fatalf("expected valid event 2, got ok=%v warn=%q", ok, warn)
	}

	// 非 JSON 与非目标类型应返回准确 warn（含字段形状不同的非目标 JSON）
	if _, ok, w := ParseEventLine("plain log"); ok || !strings.Contains(w, "非 JSON 行") {
		t.Fatalf("expected non-json warn, got ok=%v warn=%q", ok, w)
	}
	if _, ok, w := ParseEventLine(`{"type":"other.event","content":{"nested":1},"mentions":"x"}`); ok || !strings.Contains(w, "非 "+EventKey) {
		t.Fatalf("expected wrong event type warn, got ok=%v warn=%q", ok, w)
	}
	// 合法目标事件若个别字段类型异常，仍应保留原样 ndjson 而不误丢
	oddRaw := `{"type":"im.message.receive_v1","chat_id":"oc_a","message_id":"om_9","sender_id":"ou_1","content":{"text":"fallback"},"mentions":"bad"}`
	if evOdd, ok, w := ParseEventLine(oddRaw); !ok || w != "" || string(evOdd.Raw) != oddRaw || evOdd.Content != `{"text":"fallback"}` {
		t.Fatalf("expected lenient parse for valid event type, got ok=%v warn=%q ev=%+v", ok, w, evOdd)
	}

	// ndjson 无损保留额外字段且不转义 HTML
	nd := Render([]Event{ev1, ev2}, "ndjson")
	if !strings.Contains(nd, `"extra_field":"kept"`) || !strings.Contains(nd, `hello <tag> & world`) {
		t.Fatalf("unexpected ndjson output:\n%s", nd)
	}

	// text 按 chat+thread 分组且保序
	txt := Render([]Event{ev1, ev2}, "text")
	if !strings.Contains(txt, "## chat oc_a  (1 条)") {
		t.Fatalf("missing first group header:\n%s", txt)
	}
	if !strings.Contains(txt, "## chat oc_a  thread ot_1  (1 条)") {
		t.Fatalf("missing thread group header:\n%s", txt)
	}
	if !strings.Contains(txt, "mentions=Alice(ou_2)") {
		t.Fatalf("missing mention metadata:\n%s", txt)
	}
	if !strings.Contains(txt, "ou_2 <image>: [img]") {
		t.Fatalf("missing non-text message_type marker:\n%s", txt)
	}
	if !strings.Contains(txt, "reply_to=om_0 root_id=om_0 thread_id=ot_1") {
		t.Fatalf("missing reply/root/thread metadata:\n%s", txt)
	}
}

func TestRenderTextWrapLongMultibyteLine(t *testing.T) {
	longContent := strings.Repeat("测", 500)
	ev := Event{
		Type:        EventKey,
		ChatID:      "oc_a",
		MessageID:   "om_1",
		SenderID:    "ou_1",
		SenderType:  "user",
		MessageType: "text",
		Content:     longContent,
		CreateTime:  FlexInt64(1700000000000),
	}
	txt := RenderText([]Event{ev})
	lines := strings.Split(txt, "\n")
	if len(lines) < 5 {
		t.Fatalf("expected wrapped lines, got %d lines", len(lines))
	}
	for i, l := range lines {
		if n := utf8.RuneCountInString(l); n > TextWrapCols {
			t.Errorf("line %d exceeds %d runes: got %d", i, TextWrapCols, n)
		}
	}
	// 第二行正文应带 4 空格续行缩进
	if !strings.HasPrefix(lines[2], "    ") {
		t.Errorf("expected 4-space continuation indent on wrapped line, got %q", lines[2][:10])
	}
}

func TestClassifyStatus(t *testing.T) {
	cases := []struct {
		name         string
		runtimeErr   error
		signaled     bool
		ready        bool
		shuttingDown bool
		unbounded    bool
		waitErr      error
		want         Status
	}{
		{"runtime error takes precedence", errors.New("boom"), true, true, true, false, nil, StatusError},
		{"signaled returns signal", nil, true, true, true, true, errors.New("exit 1"), StatusSignal},
		{"not ready returns error", nil, false, false, false, false, nil, StatusError},
		{"bounded clean timeout ok", nil, false, true, false, false, nil, StatusOK},
		{"unbounded unexpected clean exit is error", nil, false, true, false, true, nil, StatusError},
		{"unbounded self shutdown ok", nil, false, true, true, true, errors.New("sigterm"), StatusOK},
		{"external kill without shutdown is error", nil, false, true, false, false, errors.New("signal: terminated"), StatusError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyStatus(tc.runtimeErr, tc.signaled, tc.ready, tc.shuttingDown, tc.unbounded, tc.waitErr)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
