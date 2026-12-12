import assert from "node:assert/strict"
import test from "node:test"
import { clampNumber, DEFAULT_FIELDS, resolveOptions } from "../src/options.ts"

const withoutDebugEnv = (run: () => void) => {
  const saved = process.env.SMOOTH_STREAM_DEBUG
  delete process.env.SMOOTH_STREAM_DEBUG
  try {
    run()
  } finally {
    if (saved === undefined) delete process.env.SMOOTH_STREAM_DEBUG
    else process.env.SMOOTH_STREAM_DEBUG = saved
  }
}

test("resolves the documented defaults", () => {
  withoutDebugEnv(() => {
    const options = resolveOptions(undefined)
    assert.equal(options.enabled, true)
    assert.equal(options.providerID, "openai")
    assert.equal(options.tickMs, 20)
    assert.equal(options.drainMs, 240)
    assert.equal(options.compactionTickMs, 50)
    assert.deepEqual(options.fields, DEFAULT_FIELDS)
    assert.equal(options.maxQueueChars, 4_000_000)
    assert.equal(options.debug, false)
    assert.ok(options.logFile.endsWith("/.local/state/opencode/smooth-stream.log"))
  })
})

test("clamps out-of-range numbers instead of trusting them", () => {
  const options = resolveOptions({
    tickMs: 1,
    drainMs: 2,
    compactionTickMs: 9_999,
    maxQueueChars: 1,
  })
  assert.equal(options.tickMs, 5)
  assert.equal(options.drainMs, 5, "drainMs is clamped to at least tickMs")
  assert.equal(options.compactionTickMs, 5, "compactionTickMs is clamped to drainMs")
  assert.equal(options.maxQueueChars, 1_000)

  const generous = resolveOptions({ tickMs: 999, drainMs: 999_999, compactionTickMs: 0, maxQueueChars: 99_999_999 })
  assert.equal(generous.tickMs, 200)
  assert.equal(generous.drainMs, 5_000)
  assert.equal(generous.compactionTickMs, 5)
  assert.equal(generous.maxQueueChars, 16_000_000)
})

test("accepts custom fields only when every entry is a string", () => {
  assert.deepEqual(resolveOptions({ fields: ["content"] }).fields, ["content"])
  assert.deepEqual(resolveOptions({ fields: [] }).fields, DEFAULT_FIELDS)
  assert.deepEqual(resolveOptions({ fields: ["content", 1] }).fields, DEFAULT_FIELDS)
  assert.deepEqual(resolveOptions({ fields: "content" }).fields, DEFAULT_FIELDS)
})

test("honours enabled, provider scope and the debug environment flag", () => {
  assert.equal(resolveOptions({ enabled: false }).enabled, false)
  assert.equal(resolveOptions({ enabled: "no" }).enabled, true, "only a literal false disables")
  assert.equal(resolveOptions({ providerID: "" }).providerID, "", "empty string means every provider")
  assert.equal(resolveOptions({ providerID: 42 }).providerID, "openai")

  process.env.SMOOTH_STREAM_DEBUG = "1"
  try {
    assert.equal(resolveOptions(undefined).debug, true)
  } finally {
    delete process.env.SMOOTH_STREAM_DEBUG
  }
  assert.equal(resolveOptions({ debug: true }).debug, true)
})

test("clampNumber ignores non-numeric input", () => {
  assert.equal(clampNumber(undefined, 7, 1, 10), 7)
  assert.equal(clampNumber("abc", 7, 1, 10), 7)
  assert.equal(clampNumber("12", 7, 1, 10), 10)
  assert.equal(clampNumber(Infinity, 7, 1, 10), 7)
})
