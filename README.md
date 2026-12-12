# opencode-smooth-stream

[![npm](https://img.shields.io/npm/v/opencode-smooth-stream.svg)](https://www.npmjs.com/package/opencode-smooth-stream)
[![CI](https://github.com/yuxuemao/opencode-smooth-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/yuxuemao/opencode-smooth-stream/actions/workflows/ci.yml)
[![license](https://img.shields.io/github/license/yuxuemao/opencode-smooth-stream.svg)](LICENSE)

Make OpenCode's streaming output *look* smooth even when the model ships its
reasoning in large bursts.

[中文文档](README.zh-CN.md)

## The problem

OpenCode 2 publishes text and reasoning deltas in a fixed **100 ms batch**
(`deltaBatchInterval = 100` in `packages/core/src/session/runner/publish-stream-event.ts`).
If a provider answers in bursts — say 150–350 characters every ~300 ms — each
batch lands in the UI as one huge jump, no matter how fast the model actually
generates. That ceiling is 10 visible updates per second.

This plugin sits in front of the model HTTP response, re-slices those bursts at
the SSE level into small frames, and releases them at a steady cadence. You get
the same text, the same order, the same final message — just delivered evenly.

It also paces **compaction summaries**. Their deltas are published directly by
`packages/core/src/session/compaction.ts`, without the 100 ms batching the
primary stream gets, so they use a slower tick (50 ms by default) to keep the
client's update rate reasonable.

## Install

```bash
opencode plugin add opencode-smooth-stream
```

Or install straight from GitHub (no npm account needed):

```bash
opencode plugin add github:yuxuemao/opencode-smooth-stream
```

To pass options, configure the object form in `opencode.jsonc`:

```jsonc
{
  "plugins": [
    {
      "package": "opencode-smooth-stream",
      "options": {
        // Pace every provider. Set a provider ID (e.g. "openai") to scope it.
        "providerID": "",
        "drainMs": 240
      }
    }
  ]
}
```

The plugin is also discovered from `~/.config/opencode/plugins/opencode-smooth-stream/`
when you keep a local checkout there.

> Requires OpenCode 2.x (`Plugin.define` + the `http.response` session hook).
> The plugin targets OpenAI-compatible `/chat/completions` SSE responses.

## Options

| Option | Default | Meaning |
|---|---|---|
| `enabled` | `true` | Set `false` to load the plugin as a no-op. |
| `providerID` | `""` | Provider the hook is scoped to. Empty string = every provider; set it to pace only one provider. |
| `tickMs` | `20` | Release cadence for primary turns. Lower = finer, more timer work. |
| `drainMs` | `240` | Backlog is spread over this window. Larger = smoother, but the answer starts later (at most this much). |
| `compactionTickMs` | `50` | Release cadence for compaction summaries. They are not batched by the core, so this is the actual client update interval; clamped to `[5, drainMs]`. |
| `fields` | `reasoning_content, reasoning, reasoning_text, content` | Delta fields that may be split. |
| `maxQueueChars` | `4000000` | Safety cap; above it the queue is flushed at once instead of buffering. |
| `debug` | `false` | Append one summary line per paced response to `logFile`. Also enabled with `SMOOTH_STREAM_DEBUG=1`. |
| `logFile` | `~/.local/state/opencode/smooth-stream.log` | Debug log target. |

To confirm the plugin is loaded:

```bash
opencode api GET /api/plugin
```

The entry should appear as `smooth-stream` with `"state": { "status": "active" }`.

## Measured

Measured through the server event stream (`/api/event` — exactly what the TUI
receives) on the same prompt, `deepseek-v4.1-flash` with thinking on:

| | reasoning events | max chars per 100 ms window | mean gap |
|---|---|---|---|
| before (no plugin) | 5 | 302 | 481 ms |
| `drainMs: 240` (default) | 20 | 98 | 106 ms |
| `drainMs: 480` | 32 | 64 | 99 ms |

Answer text improved too (83 → 49 chars per 100 ms at the default, 49 → 33 at
480 ms). Single runs vary with burst sizes; treat these as ballpark.
`drainMs: 480` is close to the theoretical floor for this model's ~400 chars/s
reasoning rate.

Compaction summaries are a separate path — the core publishes their deltas
directly, so the client update rate equals the plugin's tick:

| compaction summary | events | max chars per event | worst 100 ms window | mean gap |
|---|---|---|---|---|
| before (not paced) | 3 | 243 | 243 | 259 ms |
| `compactionTickMs: 50` (default) | 21 | 89 | 160 | 50 ms |
| `compactionTickMs: 20` | 106 | 21 | 82 | 19 ms |

20 ms is finer per frame but sends ~50 updates/s on a long summary, which can
cost more in markdown re-rendering than it gains; 50 ms is the default.

### Why can't it be smoother?

For primary turns OpenCode core re-batches deltas every 100 ms. Given that
ceiling, "smoothness" is exactly "characters per 100 ms", so the only lever is
the drain window — at the cost of the answer starting up to `drainMs` later.
`240` adds at most ~0.24 s; `480` is visibly incrementally smoother but delays
the first answer token by up to ~0.5 s.

## How it works

1. `http.response` hands the plugin the raw `Response` before OpenCode parses it.
2. The body is read as a stream and split on SSE event boundaries (`\n\n` /
   `\r\n\r\n`) with an incremental UTF-8 decoder, so multi-byte characters never
   break across reads.
3. A splittable delta (exactly one non-empty string field in `choices[0].delta`,
   no `tool_calls` / `logprobs` / `finish_reason` / `usage`) is cut into grapheme
   clusters and queued.
4. Every `tickMs` the queue releases
   `max(1, ceil(queuedChars × elapsedMs / drainMs))` characters, each as a clone
   of the original chunk (id/model/created preserved). The budget uses the time
   that actually elapsed (clamped to 2× tick), so an event-loop stall releases
   proportionally more text instead of dumping the queue. Because the budget is
   derived from the current backlog, steady-state lag is bounded by `drainMs` and
   the output rate tracks the upstream rate.
5. `finish_reason` / `[DONE]` / stream end: the queue is drained in order first,
   so nothing is dropped or reordered. A trailing event that arrives without its
   blank line is terminated, because OpenCode's SSE parser never flushes at EOF.
6. Compaction summaries use the same queue with `compactionTickMs` instead of
   `tickMs`. The summary text is still emitted in order, and the final
   `session.compaction.ended` waits for the queue to drain.

Everything else — role frames, tool calls, usage (top-level or
`choices[].usage`), errors, comments, named events and `[DONE]` — passes through
byte-for-byte and in order.

Fail-open by design: parse errors, unexpected frame shapes, non-SSE responses and
any internal exception forward the original response untouched.

## Scope and limitations

- Only OpenAI-compatible `/chat/completions` SSE is paced. Responses over other
  paths or protocols are passed through.
- Only `primary` turns and `compaction` are paced; titles and one-off `generate`
  calls are untouched.
- Compaction still has to generate the summary server-side (often tens of
  seconds on a large session). Smoothing changes when text *arrives*, not how
  long the model takes.

## Development

```bash
npm install
npm run typecheck
npm test
```

The pacing core (`src/pace.ts`) has no OpenCode imports, so it is unit-testable
on plain Node (>= 22, native TypeScript type stripping). `scripts/measure-*.mjs`
are optional A/B helpers that talk to a running OpenCode server.

## License

MIT © 2026 [yuxuemao](https://github.com/yuxuemao)
