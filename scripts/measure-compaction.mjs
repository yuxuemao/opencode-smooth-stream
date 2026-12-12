// Measures compaction summary streaming from the running OpenCode server.
// Usage: node scripts/measure-compaction.mjs <label>
// Env: SMOOTH_STREAM_MODEL (required, provider/model), SMOOTH_STREAM_DIR (optional)
import { execFile, spawn } from "node:child_process"
import { promisify } from "node:util"
import fs from "node:fs"

const run = promisify(execFile)
const label = process.argv[2] ?? "compaction"
const DIRECTORY = process.env.SMOOTH_STREAM_DIR ?? process.cwd()
const MODEL = process.env.SMOOTH_STREAM_MODEL
if (!MODEL || !MODEL.includes("/")) {
  console.error("Set SMOOTH_STREAM_MODEL=<providerID>/<modelID> before running this script.")
  process.exit(2)
}
const [PROVIDER_ID, MODEL_ID] = MODEL.split("/")
const RESULTS = new URL("./results/", import.meta.url)

const api = async (...args) => {
  const { stdout } = await run("opencode", ["api", ...args], { maxBuffer: 64 * 1024 * 1024 })
  return stdout
}
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

const created = JSON.parse(
  await api(
    "POST",
    "/api/session",
    "-d",
    JSON.stringify({
      location: { directory: DIRECTORY },
      agent: "build",
      model: { providerID: PROVIDER_ID, id: MODEL_ID },
      title: `smooth-stream ${label} ${Date.now()}`,
    }),
  ),
)
const sessionID = created.data.id

const started = Date.now()
const events = []
const child = spawn("opencode", ["api", "GET", "/api/event"], { stdio: ["ignore", "pipe", "pipe"] })
let buffer = ""
child.stdout.on("data", (text) => {
  buffer += text.toString()
  let index
  while ((index = buffer.indexOf("\n\n")) !== -1) {
    const block = buffer.slice(0, index)
    buffer = buffer.slice(index + 2)
    const data = block
      .split("\n")
      .filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trim())
      .join("")
    if (!data) continue
    try {
      events.push({ at: Date.now() - started, event: JSON.parse(data) })
    } catch {}
  }
})

await sleep(600)
await api("POST", `/api/session/${sessionID}/prompt`, "-d", JSON.stringify({ text: "记住一个编号：742。只回复“好的”。" }))

// wait for the prompt turn to finish
for (let i = 0; i < 300; i++) {
  const state = JSON.parse(await api("GET", `/api/session/${sessionID}`)).data
  if (state.time?.idle && state.outcome !== "running") break
  await sleep(200)
}
await sleep(500)

const compactStartedAt = Date.now()
const compactRes = await api("POST", `/api/session/${sessionID}/compact`, "-d", "{}").catch((error) => error.message)
const compactAcceptedAt = Date.now() - started

// wait for compaction to end (or 120s)
let finished = false
for (let i = 0; i < 600; i++) {
  if (events.some((item) => item.event.type === "session.compaction.ended" || item.event.type === "session.compaction.failed")) {
    finished = true
    break
  }
  await sleep(200)
}
await sleep(800)
child.kill("SIGTERM")
await sleep(200)
child.kill("SIGKILL")

const field = (item) => {
  const props = item.event.properties ?? item.event.data ?? {}
  return props.delta ?? props.text ?? props.content ?? ""
}

const summarize = (prefix) => {
  const deltas = events
    .filter((item) => item.event.type === `${prefix}.delta`)
    .map((item) => ({ at: item.at, len: String(field(item)).length }))
  const gaps = deltas.slice(1).map((item, index) => item.at - deltas[index].at)
  const buckets = new Map()
  if (deltas.length) {
    const base = deltas[0].at
    for (const item of deltas) {
      const bucket = Math.floor((item.at - base) / 100)
      buckets.set(bucket, (buckets.get(bucket) ?? 0) + item.len)
    }
  }
  return {
    events: deltas.length,
    chars: deltas.reduce((sum, item) => sum + item.len, 0),
    maxCharsPerEvent: deltas.reduce((best, item) => Math.max(best, item.len), 0),
    meanGapMs: gaps.length ? Math.round(gaps.reduce((a, b) => a + b, 0) / gaps.length) : 0,
    spanMs: deltas.length ? deltas.at(-1).at - deltas[0].at : 0,
    worst100msWindow: buckets.size ? Math.max(...buckets.values()) : 0,
    sampleLens: deltas.slice(0, 20).map((item) => item.len),
  }
}

const kinds = new Map()
for (const item of events) {
  const type = item.event.type ?? "unknown"
  kinds.set(type, (kinds.get(type) ?? 0) + 1)
}

const result = {
  label,
  sessionID,
  compactRes,
  compactAcceptedAt,
  finished,
  totalElapsedMs: Date.now() - started,
  kinds: Object.fromEntries(kinds),
  reasoning: summarize("session.reasoning"),
  text: summarize("session.text"),
  compaction: summarize("session.compaction"),
  compactionEventTimes: events
    .filter((item) => String(item.event.type).startsWith("session.compaction."))
    .map((item) => ({ at: item.at, type: item.event.type, len: String(field(item)).length })),
}

fs.mkdirSync(RESULTS, { recursive: true })
fs.writeFileSync(new URL(`${label}.json`, RESULTS), JSON.stringify(result, null, 2))
console.log(JSON.stringify(result, null, 2))
