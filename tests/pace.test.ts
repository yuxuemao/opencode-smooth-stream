// Unit tests for the SSE pacing core.
// Run: npm test
import assert from "node:assert/strict"
import test from "node:test"
import { paceSse, type PaceOptions } from "../src/pace.ts"

const encoder = new TextEncoder()
const decoder = new TextDecoder()
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

const OPTIONS: PaceOptions = {
  tickMs: 20,
  drainMs: 240,
  fields: ["reasoning_content", "reasoning", "content"],
  maxQueueChars: 4_000_000,
}

type Part = { text?: string; bytes?: Uint8Array; delayMs?: number }
type Frame = { at: number; payload: string; block: string }

const sse = (payload: unknown) => `data: ${typeof payload === "string" ? payload : JSON.stringify(payload)}\n\n`

const chunk = (delta: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({
  id: "chatcmpl-test",
  object: "chat.completion.chunk",
  created: 1,
  model: "deepseek-v4.1-flash",
  choices: [{ index: 0, delta, logprobs: null, finish_reason: "", ...extra }],
  usage: null,
})

const withFinish = (reason: string, extra: Record<string, unknown> = {}) => ({
  id: "chatcmpl-test",
  object: "chat.completion.chunk",
  created: 1,
  model: "deepseek-v4.1-flash",
  choices: [{ index: 0, delta: {}, logprobs: null, finish_reason: reason, ...extra }],
  usage: null,
})

/** Build a Response whose body emits `parts` in order, optionally delayed. */
const responseFrom = (parts: Part[]): Response => {
  const body = new ReadableStream<Uint8Array>({
    async start(controller) {
      for (const part of parts) {
        if (part.delayMs) await sleep(part.delayMs)
        controller.enqueue(part.bytes ?? encoder.encode(part.text ?? ""))
      }
      controller.close()
    },
  })
  return new Response(body, { status: 200, headers: { "content-type": "text/event-stream" } })
}

const collect = async (response: Response): Promise<{ frames: Frame[]; raw: string }> => {
  const started = Date.now()
  const frames: Frame[] = []
  let raw = ""
  const reader = response.body!.getReader()
  let buffer = ""
  while (true) {
    const { done, value } = await reader.read()
    if (done) break
    const at = Date.now() - started
    const decoded = decoder.decode(value, { stream: true })
    raw += decoded
    buffer += decoded
    while (true) {
      const index = buffer.indexOf("\n\n")
      if (index === -1) break
      const block = buffer.slice(0, index)
      buffer = buffer.slice(index + 2)
      for (const line of block.split("\n")) {
        if (!line.startsWith("data:")) continue
        frames.push({ at, payload: line.slice(5).trim(), block })
      }
    }
  }
  return { frames, raw }
}

const parse = (frame: Frame): any => (frame.payload === "[DONE]" ? "[DONE]" : JSON.parse(frame.payload))

const fieldOf = (frame: Frame): string | null => {
  if (frame.payload === "[DONE]") return null
  let parsed: any
  try {
    parsed = parse(frame)
  } catch {
    return null
  }
  const delta = parsed.choices?.[0]?.delta ?? {}
  for (const key of Object.keys(delta)) if (typeof delta[key] === "string") return key
  return null
}

const textOf = (frame: Frame): string => {
  const delta = parse(frame).choices?.[0]?.delta ?? {}
  return Object.values(delta).find((value) => typeof value === "string") ?? ""
}

const joinField = (frames: Frame[], field: string) =>
  frames
    .filter((frame) => fieldOf(frame) === field)
    .map((frame) => textOf(frame))
    .join("")

test("reassembles split text exactly and keeps frame order", async () => {
  const reasoning = [
    "首先，农夫有 17 只羊，这是总数。".repeat(6),
    "题目说 except 9 跑了，也就是说跑掉的不是 9 只，而是 17-9=8 只。".repeat(4),
    "所以剩下的就是 9 只。🐑🐑",
  ]
  const content = "剩下 9 只。"
  const parts: Part[] = [
    { text: sse(chunk({ role: "assistant" })) },
    { text: sse(chunk({ reasoning_content: reasoning[0] })), delayMs: 10 },
    { text: sse(chunk({ reasoning_content: reasoning[1] })), delayMs: 300 },
    { text: sse(chunk({ reasoning_content: reasoning[2] })), delayMs: 300 },
  ]
  for (const char of content) parts.push({ text: sse(chunk({ content: char })), delayMs: 5 })
  parts.push({ text: sse(withFinish("stop")) })
  parts.push({ text: sse("[DONE]") })

  const response = paceSse(responseFrom(parts), OPTIONS)
  assert.equal(response.headers.get("content-length"), null)
  const { frames } = await collect(response)

  assert.equal(joinField(frames, "reasoning_content"), reasoning.join(""), "reasoning text must round-trip exactly")
  assert.equal(joinField(frames, "content"), content, "content text must round-trip exactly")

  const reasoningFrames = frames.filter((frame) => fieldOf(frame) === "reasoning_content")
  assert.ok(reasoningFrames.length >= 8, `reasoning should be split into many frames, got ${reasoningFrames.length}`)
  assert.ok(reasoningFrames.every((frame) => textOf(frame).length <= 80), "no reasoning frame should stay huge")

  // Order: role first, all reasoning, then content, then finish, then DONE.
  const lastReasoning = frames.findLastIndex((frame) => fieldOf(frame) === "reasoning_content")
  const firstContent = frames.findIndex((frame) => fieldOf(frame) === "content")
  const finish = frames.findIndex((frame) => frame.payload !== "[DONE]" && parse(frame).choices[0].finish_reason)
  const done = frames.findIndex((frame) => frame.payload === "[DONE]")
  assert.equal(frames[0]!.payload, JSON.stringify(chunk({ role: "assistant" })), "role frame passes through first")
  assert.ok(lastReasoning < firstContent, "reasoning must finish before content starts")
  assert.ok(firstContent < finish && finish < done, "finish and [DONE] must stay last")
  assert.equal(frames.filter((frame) => frame.payload === "[DONE]").length, 1)
  assert.equal(
    frames.filter((frame) => frame.payload !== "[DONE]" && parse(frame).choices[0].finish_reason === "stop").length,
    1,
  )
})

test("spreads a single large burst instead of dumping it", async () => {
  const burst = "推理".repeat(300) // 600 chars, one SSE event
  const parts: Part[] = [
    { text: sse(chunk({ reasoning_content: burst })) },
    { text: sse(withFinish("stop")), delayMs: 400 },
    { text: sse("[DONE]") },
  ]
  const { frames } = await collect(paceSse(responseFrom(parts), OPTIONS))
  const textFrames = frames.filter((frame) => fieldOf(frame) === "reasoning_content")
  assert.ok(textFrames.length >= 8, `expected >=8 frames, got ${textFrames.length}`)

  // Characters delivered in each 100ms window after the first frame.
  const base = textFrames[0]!.at
  const windows = new Map<number, number>()
  for (const frame of textFrames) {
    const bucket = Math.floor((frame.at - base) / 100)
    windows.set(bucket, (windows.get(bucket) ?? 0) + textOf(frame).length)
  }
  const worst = Math.max(...windows.values())
  const total = textFrames.reduce((sum, frame) => sum + textOf(frame).length, 0)
  assert.equal(total, burst.length)
  assert.ok(worst <= 400, `100ms window should be <=400 chars, got ${worst}`)
  assert.ok(worst < burst.length, "no window may contain the whole burst")
  assert.ok(textFrames.at(-1)!.at - base >= 150, `drain should take >=150ms, took ${textFrames.at(-1)!.at - base}ms`)
})

test("passes tool calls and unusual frames through untouched", async () => {
  const toolCall = {
    id: "chatcmpl-test",
    object: "chat.completion.chunk",
    created: 1,
    model: "deepseek-v4.1-flash",
    choices: [
      {
        index: 0,
        delta: { tool_calls: [{ index: 0, id: "call_1", type: "function", function: { name: "read", arguments: "" } }] },
        logprobs: null,
        finish_reason: "",
      },
    ],
    usage: null,
  }
  const toolArgs = {
    ...toolCall,
    choices: [{ ...toolCall.choices[0], delta: { tool_calls: [{ index: 0, function: { arguments: '{"path":"a.txt"}' } }] } }],
  }
  const parts: Part[] = [
    { text: sse(chunk({ reasoning_content: "需要读文件".repeat(20) })) },
    { text: sse(toolCall) },
    { text: sse(toolArgs) },
    { text: sse(withFinish("tool_calls")) },
    { text: sse("[DONE]") },
  ]
  const { frames } = await collect(paceSse(responseFrom(parts), OPTIONS))
  const payloads = frames.map((frame) => frame.payload)
  assert.ok(payloads.includes(JSON.stringify(toolCall)), "tool call start must be byte-identical")
  assert.ok(payloads.includes(JSON.stringify(toolArgs)), "tool call arguments must be byte-identical")
  assert.ok(payloads.indexOf(JSON.stringify(toolCall)) > 0)
  assert.ok(payloads.indexOf(JSON.stringify(toolArgs)) > payloads.indexOf(JSON.stringify(toolCall)))
  assert.ok(payloads.indexOf(JSON.stringify(withFinish("tool_calls"))) > payloads.indexOf(JSON.stringify(toolArgs)))
})

test("forwards malformed JSON and comments verbatim", async () => {
  const parts: Part[] = [
    { text: ": keep-alive\n\n" },
    { text: 'data: {"choices":[{"delta":{"content":"broken\n\n' },
    { text: sse(chunk({ content: "ok" })) },
    { text: sse("[DONE]") },
  ]
  const { frames, raw } = await collect(paceSse(responseFrom(parts), OPTIONS))
  assert.ok(raw.includes(": keep-alive\n\n"), "comment block must survive")
  assert.ok(raw.includes('data: {"choices":[{"delta":{"content":"broken\n\n'), "malformed JSON must survive")
  assert.equal(joinField(frames, "content"), "ok")
})

test("handles multi-byte characters split across byte boundaries", async () => {
  const text = "🐑羊在吃草，思考中……"
  const bytes = encoder.encode(sse(chunk({ reasoning_content: text })))
  const parts: Part[] = []
  for (let index = 0; index < bytes.length; index += 3) {
    parts.push({ bytes: bytes.slice(index, index + 3) })
  }
  parts.push({ text: sse("[DONE]") })
  const { frames } = await collect(paceSse(responseFrom(parts), OPTIONS))
  assert.equal(joinField(frames, "reasoning_content"), text)
})

test("handles CRLF event separators", async () => {
  const text = "CRLF 分隔的思考内容，" + "重复。".repeat(20)
  const crlf = (payload: unknown) =>
    `data: ${typeof payload === "string" ? payload : JSON.stringify(payload)}\r\n\r\n`
  const parts: Part[] = [{ text: crlf(chunk({ reasoning_content: text })) }, { text: crlf("[DONE]") }]
  const { raw } = await collect(paceSse(responseFrom(parts), OPTIONS))
  const payloads = raw
    .split(/\r?\n\r?\n/)
    .filter((block) => block.trim().length > 0)
    .map((block) => block.split(/\r?\n/).find((line) => line.startsWith("data:"))?.slice(5).trim())
    .filter(Boolean) as string[]
  const joined = payloads
    .filter((payload) => payload !== "[DONE]")
    .map((payload) => JSON.parse(payload).choices[0].delta.reasoning_content ?? "")
    .join("")
  assert.equal(joined, text)
  assert.ok(payloads.at(-1) === "[DONE]")
})

test("never splits frames that carry usage", async () => {
  const topLevel = { ...chunk({ content: "打" }), usage: { prompt_tokens: 1, completion_tokens: 2, total_tokens: 3 } }
  const choiceLevel = {
    ...chunk({ content: "算" }),
    choices: [{ index: 0, delta: { content: "算" }, logprobs: null, finish_reason: "", usage: { prompt_tokens: 1 } }],
  }
  const parts: Part[] = [{ text: sse(topLevel) }, { text: sse(choiceLevel) }, { text: sse("[DONE]") }]
  const { raw } = await collect(paceSse(responseFrom(parts), OPTIONS))
  assert.ok(raw.includes(JSON.stringify(topLevel)), "top-level usage frame must stay byte-identical")
  assert.ok(raw.includes(JSON.stringify(choiceLevel)), "choice-level usage frame must stay byte-identical")
  assert.equal((raw.match(/prompt_tokens/g) ?? []).length, 2, "usage must not be duplicated across split frames")
})

test("terminates a final event that arrives without a blank line", async () => {
  const last = chunk({ content: "最后一帧没有空行" })
  const parts: Part[] = [{ text: `data: ${JSON.stringify(last)}` }]
  const { raw } = await collect(paceSse(responseFrom(parts), OPTIONS))
  assert.ok(raw.endsWith("\n\n"), "trailing event must be newline-terminated for the SSE parser")
  assert.ok(raw.includes(JSON.stringify(last)))
})

test("forwards null, empty-choice and named events untouched", async () => {
  const onlyUsage = {
    id: "chatcmpl-test",
    object: "chat.completion.chunk",
    created: 1,
    model: "deepseek-v4.1-flash",
    choices: [],
    usage: { prompt_tokens: 1, completion_tokens: 2, total_tokens: 3 },
  }
  const named = chunk({ content: "命名事件" })
  const parts: Part[] = [
    { text: "data: null\n\n" },
    { text: sse(onlyUsage) },
    { text: `event: message\ndata: ${JSON.stringify(named)}\n\n` },
    { text: sse("[DONE]") },
  ]
  const { raw } = await collect(paceSse(responseFrom(parts), OPTIONS))
  assert.ok(raw.includes("data: null"), "data: null keepalive must survive")
  assert.ok(raw.includes(JSON.stringify(onlyUsage)), "empty-choices usage frame must survive")
  assert.ok(raw.includes(`event: message\ndata: ${JSON.stringify(named)}`), "named event must survive verbatim")
})

test("does not dump the backlog after an event-loop stall", async () => {
  const burst = "阻塞".repeat(300) // 600 chars
  const parts: Part[] = [{ text: sse(chunk({ reasoning_content: burst })) }, { text: sse("[DONE]"), delayMs: 700 }]
  const response = paceSse(responseFrom(parts), OPTIONS)
  const busy = setTimeout(() => {
    const until = Date.now() + 130
    while (Date.now() < until) {
      /* block the loop so timer ticks are late */
    }
  }, 40)
  const { frames } = await collect(response)
  clearTimeout(busy)
  const textFrames = frames.filter((frame) => fieldOf(frame) === "reasoning_content")
  assert.equal(textFrames.map(textOf).join(""), burst)
  const base = textFrames[0]!.at
  const windows = new Map<number, number>()
  for (const frame of textFrames) {
    const bucket = Math.floor((frame.at - base) / 100)
    windows.set(bucket, (windows.get(bucket) ?? 0) + textOf(frame).length)
  }
  const worst = Math.max(...windows.values())
  assert.ok(worst <= 320, `a stalled tick must not release the backlog, worst window ${worst}`)
})

test("closes cleanly and propagates upstream cancel", async () => {
  let cancelled = false
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(encoder.encode(sse(chunk({ reasoning_content: "长".repeat(400) }))))
    },
    cancel() {
      cancelled = true
    },
  })
  const response = paceSse(new Response(body, { headers: { "content-type": "text/event-stream" } }), OPTIONS)
  const reader = response.body!.getReader()
  const first = await reader.read()
  assert.ok(first.value && first.value.byteLength > 0)
  await reader.cancel("test")
  await sleep(30)
  assert.equal(cancelled, true, "upstream reader must be cancelled")
})

test("non-SSE responses are returned untouched", async () => {
  const original = new Response("{}", { headers: { "content-type": "application/json" } })
  assert.equal(paceSse(original, OPTIONS), original)
})

test("single-character deltas are not split further", async () => {
  const parts: Part[] = [{ text: sse(chunk({ content: "a" })) }, { text: sse("[DONE]") }]
  const { frames } = await collect(paceSse(responseFrom(parts), OPTIONS))
  assert.equal(frames.filter((frame) => fieldOf(frame) === "content").length, 1)
})
