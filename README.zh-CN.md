# opencode-smooth-stream

[![npm](https://img.shields.io/npm/v/opencode-smooth-stream.svg)](https://www.npmjs.com/package/opencode-smooth-stream)
[![CI](https://github.com/yuxuemao/opencode-smooth-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/yuxuemao/opencode-smooth-stream/actions/workflows/ci.yml)
[![license](https://img.shields.io/github/license/yuxuemao/opencode-smooth-stream.svg)](LICENSE)

让 OpenCode 的流式输出「吐字丝滑」——即使模型一次性丢来一大段思考。

[English](README.md)

## 问题在哪

OpenCode 2 对正文和思考的 delta 固定按 **100ms** 一批发布
（`packages/core/src/session/runner/publish-stream-event.ts` 里的
`deltaBatchInterval = 100`）。如果 provider 是每 ~300ms 丢来 150–350 字，那么每批
都会在界面里变成一次大跳变，与模型的真实速度无关。上限就是每秒 10 次可见更新。

本插件挂在模型 HTTP 响应前，在 SSE 层把这些 burst 重新切成小帧，再按稳定节奏放行。
文本内容、顺序、最终消息完全不变，只是到达得更均匀。

它同样会给**压缩摘要（compaction）**限速：压缩摘要的 delta 由
`packages/core/src/session/compaction.ts` 直接发布，不经过主对话那层 100ms 批处理，
所以单独用更慢的 tick（默认 50ms），避免一秒钟往客户端打 50 次更新。

## 安装

```bash
opencode plugin add opencode-smooth-stream
```

也可以直接从 GitHub 装（不需要 npm 账号）：

```bash
opencode plugin add github:yuxuemao/opencode-smooth-stream
```

需要传选项时，在 `opencode.jsonc` 里用对象形式：

```jsonc
{
  "plugins": [
    {
      "package": "opencode-smooth-stream",
      "options": {
        // 对所有 provider 生效。想只给某一个 provider 限速就填它的 ID（如 "openai"）。
        "providerID": "",
        "drainMs": 240
      }
    }
  ]
}
```

把本地 checkout 放在 `~/.config/opencode/plugins/opencode-smooth-stream/` 下也会被
自动发现。

> 需要 OpenCode 2.x（`Plugin.define` + `http.response` 会话 hook）。
> 只处理 OpenAI 兼容的 `/chat/completions` SSE 响应。

## 选项

| 选项 | 默认值 | 含义 |
|---|---|---|
| `enabled` | `true` | 设为 `false` 时插件只加载不做事。 |
| `providerID` | `""` | hook 作用的 provider。空字符串 = 所有 provider；填具体 ID 则只给该 provider 限速。 |
| `tickMs` | `20` | 主对话的放行间隔。越小越细，定时器开销越高。 |
| `drainMs` | `240` | 积压摊到多长时间里放完。越大越平滑，但回答最多晚这么多秒开始。 |
| `compactionTickMs` | `50` | 压缩摘要的放行间隔。它不经过核心批处理，所以这就是客户端实际更新间隔；夹在 `[5, drainMs]`。 |
| `fields` | `reasoning_content, reasoning, reasoning_text, content` | 允许被切分的 delta 字段。 |
| `maxQueueChars` | `4000000` | 安全阀；超过后一次性清空积压，不再缓冲。 |
| `debug` | `false` | 每次限速后往 `logFile` 追加一行摘要。也支持 `SMOOTH_STREAM_DEBUG=1`。 |
| `logFile` | `~/.local/state/opencode/smooth-stream.log` | 调试日志路径。 |

确认插件已加载：

```bash
opencode api GET /api/plugin
```

列表里应有 `smooth-stream`，且状态为 `"active"`。

## 实测数据

通过服务端事件流（`/api/event`，也就是 TUI 真正收到的内容）在同一个 prompt 上测得，
`deepseek-v4.1-flash` 开启思考：

| | reasoning 事件数 | 每 100ms 最多字符数 | 平均间隔 |
|---|---|---|---|
| 装之前 | 5 | 302 | 481ms |
| `drainMs: 240`（默认） | 20 | 98 | 106ms |
| `drainMs: 480` | 32 | 64 | 99ms |

正文同样改善（默认 83 → 49 字/100ms，480ms 时 49 → 33）。单次采样会随 burst 大小
波动，当作量级参考即可。对该模型 ~400 字/秒的思考速度，`drainMs: 480` 已接近理论下限。

压缩摘要是另一条路径——核心直接发布它的 delta，所以客户端更新间隔等于插件的 tick：

| 压缩摘要 | 帧数 | 最大单帧 | 最差 100ms 窗口 | 平均间隔 |
|---|---|---|---|---|
| 改之前（未限速） | 3 | 243 | 243 | 259ms |
| `compactionTickMs: 50`（默认） | 21 | 89 | 160 | 50ms |
| `compactionTickMs: 20` | 106 | 21 | 82 | 19ms |

20ms 每帧更细，但长摘要会打到 ~50 帧/秒，markdown 重绘成本可能超过收益，所以默认 50ms。

### 为什么不能更平滑

主对话的 delta 在核心还会按 100ms 再批一次。既然有这个上限，「平滑度」就等于
「每 100ms 多少字」，唯一的杠杆是 drain 窗口——代价是回答最多晚 `drainMs` 才开始。
`240` 最多多等 ~0.24 秒；`480` 肉眼更顺，但首字最多晚 ~0.5 秒。

## 原理

1. `http.response` 在 OpenCode 解析之前拿到原始 `Response`。
2. 以流的方式读 body，用增量 UTF-8 解码器按 SSE 事件边界（`\n\n` / `\r\n\r\n`）切块，
   多字节字符不会跨读断裂。
3. 可切的 delta（`choices[0].delta` 里恰好一个非空字符串字段，且没有
   `tool_calls` / `logprobs` / `finish_reason` / `usage`）按 grapheme 切分后入队。
4. 每 `tickMs` 放行 `max(1, ceil(积压字符 × 实际耗时 / drainMs))` 个字符，每个都是
   原 chunk 的克隆（保留 id/model/created）。预算用**实际流逝的时间**（夹在 2×tick），
   所以事件循环卡顿后按比例多放，而不是把积压一次倒出。预算由当前积压推导，稳态延迟
   被 `drainMs` 约束，输出速率跟得上上游。
5. `finish_reason` / `[DONE]` / 流结束：先把队列按序排空，绝不丢字、不换序。结尾没有
   空行的事件会被补上终止符，因为 OpenCode 的 SSE 解析器在 EOF 不会 flush。
6. 压缩摘要复用同一队列，只把 tick 换成 `compactionTickMs`。摘要文本仍按序输出，
   `session.compaction.ended` 会等队列排空后再到。

其余内容——role 帧、tool calls、usage（顶层或 `choices[].usage`）、错误、注释、命名事件、
`[DONE]`——全部逐字节透传并保持顺序。

设计上 fail-open：解析失败、异常帧形状、非 SSE 响应、任何内部异常都原样放行。

## 范围与限制

- 只限速 OpenAI 兼容的 `/chat/completions` SSE；其它路径/协议的响应原样透传。
- 只处理 `primary` 回合与 `compaction`；标题生成和一次性的 `generate` 调用不碰。
- 压缩本身仍要在服务端生成摘要（大会话常常几十秒）。平滑改变的是文字**到达**的节奏，
  不是模型耗时。

## 开发

```bash
npm install
npm run typecheck
npm test
```

限速核心 `src/pace.ts` 不依赖 OpenCode，可直接在 Node（>= 22，原生 TS 类型剥离）上
单测。`scripts/measure-*.mjs` 是可选 A/B 实测脚本，需要本机有运行中的 OpenCode 服务。

## License

MIT © 2026 [yuxuemao](https://github.com/yuxuemao)
