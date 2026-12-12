import { homedir } from "node:os"
import { join } from "node:path"
import type { PaceOptions } from "./pace"

/** Delta fields that may be split. All are plain OpenAI-compatible text fields. */
export const DEFAULT_FIELDS: readonly string[] = ["reasoning_content", "reasoning", "reasoning_text", "content"]

export interface Options extends PaceOptions {
  readonly enabled: boolean
  /**
   * Provider the hook is scoped to. Empty string means every provider.
   * `openai` is the reference case this plugin was built for.
   */
  readonly providerID: string
  /**
   * Release cadence for compaction summaries. They bypass OpenCode's 100 ms
   * delta batching, so the normal tick would send up to 50 updates per second
   * to the client; a slower tick keeps the render cost down.
   */
  readonly compactionTickMs: number
  readonly debug: boolean
  readonly logFile: string
}

export const DEFAULT_LOG_FILE = join(homedir(), ".local/state/opencode/smooth-stream.log")

export const clampNumber = (value: unknown, fallback: number, min: number, max: number): number => {
  const parsed = typeof value === "number" ? value : typeof value === "string" ? Number(value) : NaN
  if (!Number.isFinite(parsed)) return fallback
  return Math.min(max, Math.max(min, parsed))
}

export const resolveOptions = (raw: Record<string, unknown> | undefined): Options => {
  const input = raw ?? {}
  const fields =
    Array.isArray(input.fields) && input.fields.length > 0 && input.fields.every((field) => typeof field === "string")
      ? (input.fields as string[])
      : DEFAULT_FIELDS
  const tickMs = clampNumber(input.tickMs, 20, 5, 200)
  const drainMs = clampNumber(input.drainMs, 240, tickMs, 5_000)
  return {
    enabled: input.enabled !== false,
    providerID: typeof input.providerID === "string" ? input.providerID : "openai",
    tickMs,
    drainMs,
    // Compaction deltas are not batched by the core, so keep their update rate
    // at 20/s by default instead of the primary stream's 50/s.
    compactionTickMs: Math.min(drainMs, clampNumber(input.compactionTickMs, 50, 5, 500)),
    fields,
    maxQueueChars: clampNumber(input.maxQueueChars, 4_000_000, 1_000, 16_000_000),
    debug: input.debug === true || process.env.SMOOTH_STREAM_DEBUG === "1",
    logFile: typeof input.logFile === "string" ? input.logFile : DEFAULT_LOG_FILE,
  }
}
