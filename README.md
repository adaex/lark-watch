# lark-watch

把 Lark（飞书）指定群的新消息事件按防抖批次消费并交付的 Go CLI。固定以 bot 身份消费 `im.message.receive_v1`，支持群白名单、jq 过滤、防抖攒批，以及单次 stdout、持续 `--stream` 与持续 `--exec` 三种交付模式

它不是历史消息查询工具，也不负责发送消息、保存消费进度或自动重启

## 安装与准备

依赖 [@larksuite/cli](https://www.npmjs.com/package/@larksuite/cli)（命令名 `lark-cli`，需支持 `event consume` 的 `--jq` 与 `--timeout`）

```bash
brew install adaex/tap/lark-watch
# 已有可用的 lark-cli profile 时跳过初始化
lark-cli config init --new
lark-watch --help
```

目标 bot 必须已在群内，并具备接收消息所需的应用权限。`--app` 填 `lark-cli` 的 profile 名，不是 `cli_` 开头的 `app_id`；可用 `lark-cli profile list` 查看已有 profile

## 快速上手

```bash
# 单次模式：输出第一批通过过滤的新消息后退出；60 秒内零交付则退出 4
lark-watch --app <profile> --chats oc_xxx --render text --timeout 60

# 持续输出模式：逐批写到 stdout，直到超时、出错或被叫停；默认最长运行 24 小时
lark-watch --app <profile> --chats oc_xxx --render text --stream

# 持续执行模式：无超时持续监听，每批经 stdin 串行交给外部命令处理
lark-watch --app <profile> --chats oc_xxx --render text --timeout 0 --exec './deliver.sh'

# 从文件读取群白名单，并附加业务过滤
lark-watch --app <profile> --chats @chats.txt --filter '.sender_id != "ou_xxx"'
```

多群文件每行一个群，取首列，忽略空行和 `#` 注释（自动剥离 UTF-8 BOM）：

```text
# chat_id  备注
oc_xxx     示例群
oc_yyy     另一个群
```

`@文件` 的相对路径按启动 `lark-watch` 时的当前工作目录解析，也支持绝对路径

## 工作方式

```text
lark-watch -> lark-cli event consume -> per-app event bus daemon -> Lark
```

连接、认证和运行期间的重连由 `lark-cli` 的 per-app event bus daemon 维护。`lark-watch` 只负责：

1. 启动一个 consumer，并将群白名单与业务过滤合成为单个 `--jq`
2. 按防抖窗口（默认静默 `1s`，单批封顶 `3s`）攒批并渲染
3. 交付到 stdout（单次 / `--stream`）或外部命令（`--exec`）

### `--exec` 交付契约

- 每批触发一次 `sh -c <cmd>`，渲染后的完整批次文本通过 stdin 传入，命令的 stdout/stderr 均汇入 `lark-watch` 的 stderr
- 同一时刻只运行一个 `--exec` 子进程（严格串行）；执行期间新到达的消息持续无阻塞入队，上一批结束后自动合并为下一批立即交付
- 每次调用注入环境变量：
  - `LARK_WATCH_PID`：`lark-watch` 主进程 PID（用于脚本按需 `kill -TERM "$LARK_WATCH_PID"` 优雅收停）
  - `LARK_WATCH_APP`：`--app` 传入的 profile 名
  - `LARK_WATCH_COUNT`：本批消息条数
  - `LARK_WATCH_CHATS`：本批涉及的去重 `chat_id`（逗号分隔）
  - `LARK_WATCH_SEQ`：从 1 递增的批次序号
  - `LARK_WATCH_RENDER`：当前渲染模式（`text` 或 `ndjson`）
- 单次 `--exec` 返回非零退出码只向 stderr 记录 `warn`，不会中断后续监听

## 参数

| 参数 | 说明 |
| --- | --- |
| `--app <name>` | 必填，`lark-cli` profile 名，不是 `app_id` |
| `--chats <ids>` | 必填，逗号分隔的 `chat_id`，或 `@文件`；不是群名 |
| `--filter <jq>` | 对每条扁平事件求值的布尔谓词，与群白名单取交集 |
| `--debounce D` | 最后一条消息后静默多久输出，支持秒数或时长，默认 `1s` |
| `--max-wait D` | 从本批第一条消息起最多等多久，支持秒数或时长，默认 `3s` |
| `--timeout D` | consumer 最长运行时间，`0` 表示不限时长，默认 `24h` |
| `--render text\|ndjson` | 默认 `ndjson`；`text` 按批、群和话题分组并折行 |
| `--stream` | 持续输出到 stdout，不在第一批消息后退出（与 `--exec` 互斥） |
| `--exec <cmd>` | 持续消费，每批经 stdin 串行交给 `sh -c <cmd>`（与 `--stream` 互斥） |
| `version` / `-v, --version` | 输出版本号 |
| `-h, --help` | 输出用法 |

## 输出、日志与就绪

- **stdout**：单次和 `--stream` 模式下只写通过过滤的事件；`ndjson` 原样保留所有事件字段且一事件一行；`text` 按批、群和话题分组并把超长行按 240 个 Unicode 码点折行
- **stderr**：输出 CLI 连接日志、drop / jq / exec 警告、就绪行和最终统计
- 只有 stderr 出现「监听中」才表示 consumer 已就绪；进程已启动或 websocket 已连接都不等于就绪

## 退出码

| 退出码 | 含义 | 调用方处理 |
| --- | --- | --- |
| 0 | 正常结束且收到过至少一条消息；也用于帮助和版本 | 如需继续，重新启动并回读补漏 |
| 1 | ready 前后运行错误、看门狗收口、EPIPE 等 | 已收消息尽量交付；先处理输出，再查 stderr 排错并补漏 |
| 2 | 本工具的参数、`chat_id`、时长或 `@文件` 校验错误 | 修正参数，不要自动重试 |
| 3 | 外部 `SIGINT` / `SIGTERM` / `SIGHUP` 叫停 | 处理完即停，不要自动重启 |
| 4 | 正常结束但零条可交付消息 | 可能是群里空闲，也可能全被过滤或 jq 跳过 |

停止进程优先用 `SIGTERM` 或 `Ctrl-C`，退出码为 3；再次发送同一信号会跳过宽限直接强停。不要随手执行 `lark-cli event stop`，后者会影响同 app 的其他消费者

## 断档补漏与重复监听

`lark-watch` 不存消息、不记进度，只输出本次 consumer 就绪后实际收到并通过过滤的事件。任何交接空窗都需要回读群历史，起点适当重叠并按 `message_id` 去重：

```bash
lark-cli --profile <profile> im +chat-messages-list \
  --chat-id oc_xxx --as bot --order asc --page-all \
  --start '2026-01-01T00:00:00+08:00' --format json
```

同 app 的多个 consumer 是广播并存，白名单或过滤条件重叠时会重复交付；启动前应确认没有重复的 consumer

## 查群与验 bot 在群

```bash
lark-cli --profile <profile> im +chat-search --as user --query "<群名>"
lark-cli --profile <profile> im chat.members bots --as user --params '{"chat_id":"oc_xxx"}'
```

## 许可

MIT
