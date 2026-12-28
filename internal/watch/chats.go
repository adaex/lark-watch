package watch

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// chat_id 白名单同时是 --jq 字符串字面量拼接的注入防线
var chatIDPattern = regexp.MustCompile(`^oc_[A-Za-z0-9_-]+$`)

// 限制单次时长上限为 365 天，避免 float64 转 time.Duration 溢出 int64
const maxDurationSec = 365 * 24 * 3600

// ParseChats 解析 --chats 参数：支持逗号分隔，或 @文件（首列为 chat_id，忽略空行和 # 注释，剥离 UTF-8 BOM）
func ParseChats(spec string) ([]string, error) {
	if spec == "" {
		return nil, nil
	}
	var rawTokens []string
	if strings.HasPrefix(spec, "@") {
		file := spec[1:]
		if file == "" {
			return nil, fmt.Errorf("--chats 指向的文件路径不能为空")
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("--chats 指向的文件读不到：%s", file)
		}
		text := strings.TrimPrefix(string(data), "\uFEFF")
		for _, line := range strings.Split(text, "\n") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "\uFEFF"))
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			// 按空白或逗号取首列
			tok := firstToken(line)
			if tok != "" {
				rawTokens = append(rawTokens, tok)
			}
		}
	} else {
		rawTokens = strings.Split(spec, ",")
	}

	seen := make(map[string]struct{}, len(rawTokens))
	out := make([]string, 0, len(rawTokens))
	for _, tok := range rawTokens {
		s := strings.TrimSpace(tok)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out, nil
}

func firstToken(s string) string {
	idx := strings.IndexAny(s, " \t\r,")
	if idx < 0 {
		return s
	}
	return s[:idx]
}

// ValidateChats 校验所有 chat_id 符合 oc_ 白名单
func ValidateChats(chats []string) error {
	for _, c := range chats {
		if !chatIDPattern.MatchString(c) {
			return fmt.Errorf("非法 chat_id：%s（需要 oc_ 前缀的字母数字串）", c)
		}
	}
	return nil
}

// BuildJq 将群白名单与可选业务过滤谓词合成为单个 jq select(...) 表达式
func BuildJq(chats []string, filter string) (string, error) {
	if len(chats) == 0 {
		return "", fmt.Errorf("需要 --chats oc_xxx，多个 chat_id 用逗号分隔")
	}
	if err := ValidateChats(chats); err != nil {
		return "", err
	}
	parts := make([]string, len(chats))
	for i, c := range chats {
		parts[i] = ".chat_id==" + strconv.Quote(c)
	}
	chatExpr := strings.Join(parts, " or ")
	if filter != "" {
		return fmt.Sprintf("select((%s) and (%s))", chatExpr, filter), nil
	}
	return fmt.Sprintf("select(%s)", chatExpr), nil
}

// ParseDuration 解析时长参数：兼容纯非负秒数（如 0、1.5、86400）与 Go duration 语法（如 500ms、3s、24h）
func ParseDuration(raw string, fallback time.Duration, label string) (time.Duration, error) {
	if raw == "" {
		return fallback, nil
	}
	if sec, err := strconv.ParseFloat(raw, 64); err == nil {
		if math.IsNaN(sec) || math.IsInf(sec, 0) || sec < 0 || sec > maxDurationSec {
			return 0, fmt.Errorf("--%s 需要 0 到 %d 秒之间的有限非负数，当前值：%s", label, maxDurationSec, raw)
		}
		d := time.Duration(math.Round(sec * float64(time.Second)))
		if sec > 0 && d == 0 {
			return 0, fmt.Errorf("--%s 过小（不足 1ns），请传 0 或有效正时长，当前值：%s", label, raw)
		}
		return d, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 || d > time.Duration(maxDurationSec)*time.Second {
		return 0, fmt.Errorf("--%s 需要非负秒数或时长（如 1、500ms、24h），当前值：%s", label, raw)
	}
	return d, nil
}

// FormatDurationArg 格式化传给 lark-cli --timeout 的参数串
func FormatDurationArg(d time.Duration) string {
	if d <= 0 {
		return "0"
	}
	if d%time.Second == 0 {
		return fmt.Sprintf("%ds", int64(d/time.Second))
	}
	return d.String()
}
