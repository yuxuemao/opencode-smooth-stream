// Replays a deterministic burst schedule through the pacer and checks that the
// stream a client receives is the original stream, only re-cut into frames.
import assert from "node:assert/strict"
import test from "node:test"
import { paceSse } from "../src/pace.ts"

const encoder = new TextEncoder()
const decoder = new TextDecoder()

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

type Frame = { payload: string }

const sse = (payload: unknown) => `data: ${typeof payload === "string" ? payload : JSON.stringify(payload)}\n\n`

const chunk = (delta: Record<string, unknown>) => ({
  id: "chatcmpl-replay",
  object: "chat.completion.chunk",
  created: 1,
  model: "replay",
  choices: [{ index: 0, delta, logprobs: null, finish_reason: "" }],
  usage: null,
})

const collect = async (response: Response): Promise<Frame[]> => {
  const frames: Frame[] = []
  const reader = response.body!.getReader()
  let buffer = ""
  while (true) {
    const { done, value } = await reader.read()
    if (done) break
    buffer += decoder.decode(value, { stream: true })
    while (true) {
      const index = buffer.indexOf("\n\n")
      if (index === -1) break
      const block = buffer.slice(0, index)
      buffer = buffer.slice(index + 2)
      for (const line of block.split("\n")) {
        if (line.startsWith("data:")) frames.push({ payload: line.slice(5).trim() })
      }
    }
  }
  return frames
}

/** Small deterministic PRNG so the schedule is varied but reproducible. */
const lcg = (seed: number) => () => {
  seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648
  return seed / 2_147_483_648
}

const ALPHABET = "猫咪粮碗吃饭喝水如厕推理答案，。！🐑🐟"

test("round-trips a long, varied burst schedule in order", async () => {
  const random = lcg(20261212)
  const bursts: string[] = []
  for (let index = 0; index < 40; index += 1) {
    const size = 1 + Math.floor(random() * 260)
    let text = ""
    for (let char = 0; char < size; char += 1) {
      text += ALPHABET[Math.floor(random() * ALPHABET.length)] ?? "猫"
    }
    bursts.push(text)
  }
  const burst = bursts.join("")

  const parts: string[] = [sse(chunk({ role: "assistant" }))]
  for (const text of bursts) parts.push(sse(chunk({ reasoning_content: text })))
  parts.push(sse(chunk({ content: burst.slice(0, 200) })))
  parts.push(sse(chunk({ content: burst.slice(200) })))
  parts.push(
    sse({
      id: "chatcmpl-replay",
      object: "chat.completion.chunk",
      created: 1,
      model: "replay",
      choices: [{ index: 0, delta: {}, logprobs: null, finish_reason: "stop" }],
      usage: { prompt_tokens: 1, completion_tokens: 2, total_tokens: 3 },
    }),
  )
  parts.push(sse("[DONE]"))

  const body = new ReadableStream<Uint8Array>({
    async start(controller) {
      for (const part of parts) {
        controller.enqueue(encoder.encode(part))
        await sleep(3)
      }
      controller.close()
    },
  })
  const response = paceSse(
    new Response(body, { headers: { "content-type": "text/event-stream" } }),
    { tickMs: 5, drainMs: 60, fields: ["reasoning_content", "content"], maxQueueChars: 4_000_000 },
  )

  const frames = await collect(response)
  const parsed = frames.map((frame) => (frame.payload === "[DONE]" ? "[DONE]" : JSON.parse(frame.payload)))
  const deltaText = (payload: any, field: string) => payload.choices?.[0]?.delta?.[field] ?? ""

  const reasoning = parsed
    .filter((payload) => payload !== "[DONE]")
    .map((payload) => deltaText(payload, "reasoning_content"))
    .join("")
  const content = parsed
    .filter((payload) => payload !== "[DONE]")
    .map((payload) => deltaText(payload, "content"))
    .join("")

  assert.equal(reasoning, burst)
  assert.equal(content, burst)
  assert.equal(frames.at(-1)!.payload, "[DONE]", "[DONE] must stay last")
  assert.equal(frames.filter((frame) => frame.payload === "[DONE]").length, 1)

  const usageFrames = parsed.filter(
    (payload) => payload !== "[DONE]" && payload.usage && payload.usage.total_tokens === 3,
  )
  assert.equal(usageFrames.length, 1, "usage must appear exactly once")

  const finish = parsed.findIndex(
    (payload) => payload !== "[DONE]" && payload.choices?.[0]?.finish_reason === "stop",
  )
  const done = frames.findIndex((frame) => frame.payload === "[DONE]")
  assert.ok(finish > 0 && finish < done, "finish_reason must stay before [DONE]")
})
