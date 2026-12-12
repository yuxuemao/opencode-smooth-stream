import { Plugin } from "@opencode/plugin"
import { appendFileSync } from "node:fs"
import { resolveOptions } from "./options"
import { paceSse, type PaceStats } from "./pace"

/**
 * OpenCode server plugin: smooths streaming output for providers that deliver
 * reasoning in large bursts.
 *
 * It wraps the model HTTP response and re-slices text SSE deltas, releasing
 * them at a fixed cadence. Everything else is passed through unchanged.
 */

const debugLog = (file: string, line: string) => {
  try {
    appendFileSync(file, `${new Date().toISOString()} ${line}\n`)
  } catch {
    /* logging must never break a model call */
  }
}

const isChatCompletionSse = (request: Request | undefined, response: Response): boolean => {
  const url = request?.url ?? ""
  if (!url.includes("/chat/completions")) return false
  const contentType = (response.headers.get("content-type") ?? "").toLowerCase()
  return contentType.includes("text/event-stream")
}

const report = (file: string, kind: string, sessionID: string, modelID: string, stats: PaceStats) => {
  if (stats.chars === 0) return
  debugLog(
    file,
    `${sessionID.slice(0, 8)} ${kind} ${modelID}: ${stats.chars} chars -> ${stats.frames} frames, ` +
      `${stats.splitEvents} split / ${stats.rawEvents} raw events, ${stats.durationMs}ms, peak queue ${stats.peakQueueChars}`,
  )
}

export default Plugin.define({
  id: "smooth-stream",
  async setup(ctx) {
    const options = resolveOptions(ctx.options as Record<string, unknown> | undefined)

    if (!options.enabled) {
      console.log("[smooth-stream] disabled by options")
      return
    }

    try {
      const registration = await ctx.session.hook(
        "http.response",
        (event) => {
          try {
            // Primary turns and compaction summaries. Titles and one-off
            // `generate` calls stay untouched.
            if (event.kind !== "primary" && event.kind !== "compaction") return
            if (options.providerID && event.model.providerID !== options.providerID) return
            if (!isChatCompletionSse(event.request, event.response)) return
            const stats = options.debug
              ? (value: PaceStats) => report(options.logFile, event.kind, event.sessionID, event.model.id, value)
              : undefined
            // Compaction deltas bypass the core's 100 ms batching, so releasing
            // them every 20 ms would push up to 50 renders/s at the client.
            const paceOptions =
              event.kind === "compaction" ? { ...options, tickMs: options.compactionTickMs } : options
            event.response = paceSse(event.response, paceOptions, stats)
          } catch (error) {
            // Fail open: a broken plugin must never break a model call.
            console.error("[smooth-stream] hook failed, passing response through:", error)
          }
        },
        options.providerID ? { providerID: options.providerID } : undefined,
      )

      console.log(
        `[smooth-stream] active provider=${options.providerID || "*"} tick=${options.tickMs}ms compactionTick=${options.compactionTickMs}ms drain=${options.drainMs}ms fields=${options.fields.join(",")}`,
      )
      if (options.debug) {
        debugLog(
          options.logFile,
          `--- plugin loaded tick=${options.tickMs} compactionTick=${options.compactionTickMs} drain=${options.drainMs} provider=${options.providerID}`,
        )
      }

      return () => {
        void registration.dispose()
      }
    } catch (error) {
      // An incompatible OpenCode build must not fail the whole plugin load.
      console.error("[smooth-stream] hook unavailable, plugin inactive:", error)
      return
    }
  },
})
