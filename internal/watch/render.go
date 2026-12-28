package watch

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	EventKey     = "im.message.receive_v1"
	TextWrapCols = 240
)

// RenderModes 是合法的渲染模式清单
var RenderModes = []string{"text", "ndjson"}

// ValidRenderMode 检查渲染模式是否受支持
func ValidRenderMode(mode string) bool {
	for _, m := range RenderModes {
		if m == mode {
			return true
		}
	}
	return false
}

// FlexInt64 兼容 JSON 数字与数字字符串形式的毫秒时间戳，非法或空值回落为 0
type FlexInt64 int64

func (f *FlexInt64) UnmarshalJSON(data []byte) error {
	b := bytes.TrimSpace(data)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*f = 0
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			*f = 0
			return nil
		}
		if v, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
			*f = FlexInt64(v)
		} else {
			*f = 0
		}
		return nil
	}
	if v, err := strconv.ParseFloat(string(b), 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
		*f = FlexInt64(v)
	} else {
		*f = 0
	}
	return nil
}

// Mention 表示事件中单个被 @ 对象
type Mention struct {
	Name string `json:"name"`
	ID   string `json:"id"`
}

// Event 表示单条 im.message.receive_v1 扁平事件，同时保留原始 JSON 行用于无损 ndjson 输出
type Event struct {
	Raw         []byte     `json:"-"`
	Type        string     `json:"type"`
	ChatID      string     `json:"chat_id"`
	ThreadID    string     `json:"thread_id"`
	MessageID   string     `json:"message_id"`
	SenderID    string     `json:"sender_id"`
	SenderType  string     `json:"sender_type"`
	MessageType string     `json:"message_type"`
	Content     string     `json:"content"`
	CreateTime  FlexInt64  `json:"create_time"`
	ReplyTo     string     `json:"reply_to"`
	RootID      string     `json:"root_id"`
	Mentions    []*Mention `json:"mentions"`
}

// ParseEventLine 解析 lark-cli stdout 的单行输出。
// 返回值 ok=true 表示合法目标事件；ok=false 且 warn!="" 表示应记录告警并跳过；均空表示空行忽略
func ParseEventLine(line string) (ev Event, ok bool, warn string) {
	s := strings.TrimSpace(line)
	if s == "" {
		return Event{}, false, ""
	}
	if s[0] != '{' {
		return Event{}, false, fmt.Sprintf("非 JSON 行，已跳过：%s", truncateRunes(s, 200))
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s), &fields); err != nil || fields == nil {
		return Event{}, false, fmt.Sprintf("非 JSON 行，已跳过：%s", truncateRunes(s, 200))
	}
	evType := decodeStringField(fields["type"])
	if evType != EventKey {
		return Event{}, false, fmt.Sprintf("非 %s 事件，已跳过：%s", EventKey, truncateRunes(s, 200))
	}
	ev = Event{
		Raw:         []byte(s),
		Type:        evType,
		ChatID:      decodeStringField(fields["chat_id"]),
		ThreadID:    decodeStringField(fields["thread_id"]),
		MessageID:   decodeStringField(fields["message_id"]),
		SenderID:    decodeStringField(fields["sender_id"]),
		SenderType:  decodeStringField(fields["sender_type"]),
		MessageType: decodeStringField(fields["message_type"]),
		Content:     decodeContentField(fields["content"]),
		ReplyTo:     decodeStringField(fields["reply_to"]),
		RootID:      decodeStringField(fields["root_id"]),
		Mentions:    decodeMentionsField(fields["mentions"]),
	}
	if rawTS, exists := fields["create_time"]; exists {
		_ = ev.CreateTime.UnmarshalJSON(rawTS)
	}
	return ev, true, ""
}

func decodeStringField(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return ""
}

func decodeContentField(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	b := bytes.TrimSpace(raw)
	if bytes.Equal(b, []byte("null")) {
		return ""
	}
	return string(b)
}

func decodeMentionsField(raw json.RawMessage) []*Mention {
	if len(raw) == 0 {
		return nil
	}
	var rawItems []json.RawMessage
	if err := json.Unmarshal(raw, &rawItems); err != nil {
		return nil
	}
	out := make([]*Mention, 0, len(rawItems))
	for _, item := range rawItems {
		var m Mention
		if err := json.Unmarshal(item, &m); err != nil {
			continue
		}
		if bytes.Equal(bytes.TrimSpace(item), []byte("null")) {
			continue
		}
		mc := m
		out = append(out, &mc)
	}
	return out
}

// Render 按指定模式渲染事件批次
func Render(events []Event, mode string) string {
	switch mode {
	case "text":
		return RenderText(events)
	default:
		return RenderNDJSON(events)
	}
}

// RenderNDJSON 原样输出一事件一行的 NDJSON，保留全部原始字段且不转义 HTML 字符
func RenderNDJSON(events []Event) string {
	var b strings.Builder
	for i, ev := range events {
		if i > 0 {
			b.WriteByte('\n')
		}
		if len(ev.Raw) > 0 {
			b.Write(ev.Raw)
		} else {
			buf := &bytes.Buffer{}
			enc := json.NewEncoder(buf)
			enc.SetEscapeHTML(false)
			_ = enc.Encode(ev)
			b.Write(bytes.TrimRight(buf.Bytes(), "\n"))
		}
	}
	return b.String()
}

// RenderText 按群与话题分组渲染为人类可读文本，并按 240 个 Unicode 码点折行
func RenderText(events []Event) string {
	if len(events) == 0 {
		return ""
	}
	var order []string
	groups := make(map[string][]Event)
	for _, ev := range events {
		chatID := fallbackStr(ev.ChatID, "?")
		key := chatID + "\x00" + ev.ThreadID
		if _, exists := groups[key]; !exists {
			order = append(order, key)
		}
		groups[key] = append(groups[key], ev)
	}

	var rawLines []string
	for _, key := range order {
		list := groups[key]
		chatID := fallbackStr(list[0].ChatID, "?")
		threadID := list[0].ThreadID
		head := "## chat " + chatID
		if threadID != "" {
			head += "  thread " + threadID
		}
		head += fmt.Sprintf("  (%d 条)", len(list))
		rawLines = append(rawLines, head)

		for _, ev := range list {
			prefix := fmt.Sprintf("[%s] %s", fmtTime(int64(ev.CreateTime)), fallbackStr(ev.SenderID, "?"))
			if ev.MessageType != "" && ev.MessageType != "text" {
				prefix += " <" + ev.MessageType + ">"
			}
			rawLines = append(rawLines, prefix+": "+ev.Content)

			meta := make([]string, 0, 7)
			meta = append(meta, "message_id="+fallbackStr(ev.MessageID, "?"))
			meta = append(meta, "sender_id="+fallbackStr(ev.SenderID, "?"))
			meta = append(meta, "sender_type="+fallbackStr(ev.SenderType, "?"))

			var mentionParts []string
			for _, m := range ev.Mentions {
				if m == nil {
					continue
				}
				mentionParts = append(mentionParts, fmt.Sprintf("%s(%s)", fallbackStr(m.Name, "?"), fallbackStr(m.ID, "?")))
			}
			if len(mentionParts) > 0 {
				meta = append(meta, "mentions="+strings.Join(mentionParts, ","))
			}
			if ev.ReplyTo != "" {
				meta = append(meta, "reply_to="+ev.ReplyTo)
			}
			if ev.RootID != "" {
				meta = append(meta, "root_id="+ev.RootID)
			}
			if ev.ThreadID != "" {
				meta = append(meta, "thread_id="+ev.ThreadID)
			}
			rawLines = append(rawLines, "    "+strings.Join(meta, " "))
		}
		rawLines = append(rawLines, "")
	}

	joined := strings.TrimRight(strings.Join(rawLines, "\n"), " \t\r\n")
	if joined == "" {
		return ""
	}
	split := strings.Split(joined, "\n")
	out := make([]string, 0, len(split))
	for _, line := range split {
		out = append(out, wrapLine(line)...)
	}
	return strings.Join(out, "\n")
}

// UniqueChats 按首次出现顺序提取本批事件的 chat_id 列表
func UniqueChats(events []Event) []string {
	seen := make(map[string]struct{}, len(events))
	out := make([]string, 0, len(events))
	for _, ev := range events {
		if ev.ChatID == "" {
			continue
		}
		if _, ok := seen[ev.ChatID]; ok {
			continue
		}
		seen[ev.ChatID] = struct{}{}
		out = append(out, ev.ChatID)
	}
	return out
}

func fmtTime(ms int64) string {
	if ms <= 0 {
		return "?"
	}
	return time.UnixMilli(ms).Local().Format("15:04:05")
}

func fallbackStr(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

func wrapLine(line string) []string {
	if len(line) <= TextWrapCols || utf8.RuneCountInString(line) <= TextWrapCols {
		return []string{line}
	}
	runes := []rune(line)
	var out []string
	offset := 0
	prefix := ""
	for offset < len(runes) {
		width := TextWrapCols - len(prefix)
		end := offset + width
		if end > len(runes) {
			end = len(runes)
		}
		out = append(out, prefix+string(runes[offset:end]))
		offset = end
		prefix = "    "
	}
	return out
}

func truncateRunes(s string, limit int) string {
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	return string([]rune(s)[:limit])
}
