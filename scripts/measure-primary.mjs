// Measures client-visible delta events from the running OpenCode server via the CLI.
// Usage: node scripts/measure-primary.mjs <label>
// Env: SMOOTH_STREAM_MODEL (required, provider/model), SMOOTH_STREAM_DIR (optional)
import { execFile } from "node:child_process"
import { promisify } from "node:util"

const run = promisify(execFile)
const label = process.argv[2] ?? "run"
const DIRECTORY = process.env.SMOOTH_STREAM_DIR ?? process.cwd()
const MODEL = process.env.SMOOTH_STREAM_MODEL
if (!MODEL || !MODEL.includes("/")) {
  console.error("Set SMOOTH_STREAM_MODEL=<providerID>/<modelID> before running this script.")
  process.exit(2)
}
const [PROVIDER_ID, MODEL_ID] = MODEL.split("/")
const RESULTS = new URL("./results/", import.meta.url)
const PROMPT = "一个农夫有17只羊，除了9只以外全跑了，还剩几只？请先详细推理再回答。"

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
const child = (await import("node:child_process")).spawn("opencode", ["api", "GET", "/api/event"], {
  stdio: ["ignore", "pipe", "pipe"],
})
let buffer = ""
const ingest = (text, at) => {
  buffer += text
  let index
  while ((index = buffer.indexOf("\n\n")) !== -1) {
    const block = buffer.slice(0, index)
    buffer = buffer.slice(index + 2)
    for (const line of block.split("\n")) {
      if (!line.startsWith("data:")) continue
      const payload = line.slice(5).trim()
      if (!payload) continue
      try {
        events.push({ at, event: JSON.parse(payload) })
      } catch {}
    }
  }
}
child.stdout.on("data", (data) => ingest(data.toString(), Date.now() - started))

await sleep(600)
const before = JSON.parse(await api("GET", `/api/session/${sessionID}`)).data.time?.idle ?? 0
await api("POST", `/api/session/${sessionID}/prompt`, "-d", JSON.stringify({ text: PROMPT }))

let idleAt = 0
for (let i = 0; i < 800; i++) {
  const state = JSON.parse(await api("GET", `/api/session/${sessionID}`))
  const idle = state.data.time?.idle ?? 0
  if (idle > before && idle !== 0 && state.data.outcome !== "running") {
    idleAt = Date.now() - started
    break
  }
  await sleep(200)
}

await sleep(500)
child.kill("SIGTERM")
await sleep(200)
child.kill("SIGKILL")

const kinds = new Map()
for (const item of events) {
  const type = item.event.type ?? "unknown"
  kinds.set(type, (kinds.get(type) ?? 0) + 1)
}

const summarize = (prefix) => {
  const deltas = events.filter((item) => item.event.type === `${prefix}.delta`)
  const chars = deltas.map((item) => {
    const props = item.event.properties ?? item.event.data ?? {}
    const value = props.delta ?? props.text ?? props.content ?? ""
    return { at: item.at, len: typeof value === "string" ? value.length : 0, raw: item.event }
  })
  const gaps = chars.slice(1).map((item, index) => item.at - chars[index].at)
  const total = chars.reduce((sum, item) => sum + item.len, 0)
  const buckets = new Map()
  if (chars.length) {
    const base = chars[0].at
    for (const item of chars) {
      const bucket = Math.floor((item.at - base) / 100)
      buckets.set(bucket, (buckets.get(bucket) ?? 0) + item.len)
    }
  }
  return {
    events: chars.length,
    chars: total,
    maxCharsPerEvent: chars.reduce((best, item) => (item.len > best ? item.len : best), 0),
    meanGapMs: gaps.length ? Math.round(gaps.reduce((a, b) => a + b, 0) / gaps.length) : 0,
    spanMs: chars.length ? chars.at(-1).at - chars[0].at : 0,
    worst100msWindow: buckets.size ? Math.max(...buckets.values()) : 0,
    sampleLens: chars.slice(0, 16).map((item) => item.len),
    firstRaw: chars[0]?.raw,
  }
}

const pluginList = JSON.parse(await api("GET", "/api/plugin"))
const plugin = pluginList.data?.find((item) => item.id === "smooth-stream") ?? { state: { status: "unknown" } }

console.log(
  JSON.stringify(
    {
      label,
      idleAt,
      plugin,
      kinds: Object.fromEntries(kinds),
      reasoning: summarize("session.reasoning"),
      text: summarize("session.text"),
    },
    null,
    2,
  ),
)

const fs = await import("node:fs")
fs.mkdirSync(RESULTS, { recursive: true })
fs.writeFileSync(new URL(`${label}.json`, RESULTS), JSON.stringify({ label, plugin, reasoning: summarize("session.reasoning"), text: summarize("session.text") }, null, 2))
