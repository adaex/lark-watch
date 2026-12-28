# lark-watch

把 Lark（飞书）指定群的新消息事件按防抖批次消费并交付的极简 Go CLI（零外部依赖，通过 Homebrew Tap 分发，复用官方 `lark-cli` 的 event bus）

## 边界

- 公开仓库：严禁写入真实飞书 ID（`oc_`/`ou_`/`om_`/`ot_`/`otv_`/`cli_`/`on_`）、私有业务规则或个人机器名
- 不做落盘、断点、重连或单实例锁；连接与保活归 `lark-cli` event bus daemon
- 进程清理必须按进程组（`Setpgid: true`）操作，兼容 `fnm`/`nvm` 等多层包装的 `lark-cli`

## 开发与发布

- 运行全套测试（含真进程端到端测试与静态 ID 泄密检查）：`go test -v -race ./...`
- 本仓直接在 `main` 开发推送；大改动或并行开发按需建同级 worktree
- 发布版本：在 `main` 打 tag（`git tag -a v6.12.x -m "v6.12.x" && git push origin v6.12.x`），待 GitHub Actions 上传 Release 后执行 `./scripts/update-tap.sh v6.12.x` 更新 Homebrew Tap
