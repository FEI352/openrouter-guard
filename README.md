# openrouter-guard

OpenRouter 识别重试反向代理：给 OpenCode 的 `openrouter-free` 自定义 provider
（`@ai-sdk/openai-compatible` 直连透传，原生没有响应体错误分类、没有 fallback）
在转发层补上 Hermes harness 同款限流处理。

## 分类与恢复（首字节之前判定，SSE 成功响应原样透传）

| 情形 | 识别 | 恢复 |
|---|---|---|
| 上游限流 | `error.message == "Provider returned error"`（不区分大小写） | 退避重试同一请求；记录 `metadata.provider_name` |
| 服务端等待 | `Retry-After` 头或响应体 `retry_after` 字段 | 按服务端等待，单次封顶 600s（`GUARD_RETRY_AFTER_CAP_SECS`） |
| 普通 429 | — | 抖动指数退避重试（2s→60s），次数封顶 |
| 408 / 5xx | — | 退避重试 |
| 永久错误 | 401/403/400/404，或响应体含 `invalid api key` 等标记 | 立即透传，不重试 |
| 网络错误 | 连接/发送失败 | 退避重试，耗尽返回 502 |

抖动退避同 harness `jittered_backoff`：`min(base·2^(n-1), max) + [0, 0.5·delay]`。

分类逻辑同源：Hermes `agent/error_classifier.py`（`_status_429` /
`_is_openrouter_upstream_error`）、`agent/agent_runtime_helpers.py`
（`recover_with_credential_pool`，其中 `upstream_rate_limit` 不轮换密钥而走
fallback 换模型；本代理在转发层以「退避重试同一请求」等价承接）、
`agent/retry_utils.py`（`provider_retry_after_seconds` / `jittered_backoff`）。

## 已知取舍（v1）

- 不做换模型 fallback：转发层无法安全改写请求模型（会破坏 agent 上下文），
  上游持续限流时重试耗尽后透传失败，由上层决定。
- `Retry-After` 只识别数字形式；HTTP-date 形式与自由文本重置语义
  （"resets in …"）未移植。
- 重试窗口封顶：等待超过 60s 时日志标注长等待（对应 harness 的播报位）。

## 配置

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `GUARD_PORT` | `18080` | 监听端口（绑 127.0.0.1） |
| `GUARD_UPSTREAM_BASE` | `https://openrouter.ai/api` | 请求路径原样拼接其后（`/v1/...`） |
| `GUARD_MAX_ATTEMPTS` | `6` | 最大「重试次数」，总尝试 = 该值 + 1 |
| `GUARD_BASE_DELAY_SECS` | `2.0` | 抖动退避起点 |
| `GUARD_MAX_DELAY_SECS` | `60.0` | 无服务端等待时的退避封顶 |
| `GUARD_RETRY_AFTER_CAP_SECS` | `600.0` | 服务端等待封顶 |

透传请求头白名单：`authorization`、`content-type`、`accept`、`http-referer`、
`x-title`、`x-openrouter-title`。日志不记录任何凭据值。

## 部署（本舰队）

```bash
# 构建（重型构建走门禁推荐机，不在本机服务器上堆）
cargo build --release   # 产物 target/release/openrouter-guard

# systemd（/etc/systemd/system/openrouter-guard.service）
[Unit]
Description=openrouter-guard (OpenRouter identification+retry proxy)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/openrouter-guard
Environment=GUARD_PORT=18080
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
```

OpenCode 侧把 `openrouter-free` 的 `options.baseURL` 改为
`http://127.0.0.1:18080/v1` 即可（备份原配置，切换后实测一轮对话）。

## 测试

```bash
cargo test   # 分类/等待/退避纯函数单测
```
