/**
 * Pacing core for the smooth-stream plugin.
 *
 * Upstream (openai / gateway) delivers reasoning in ~300ms bursts of
 * 150-250 characters. OpenCode re-batches text deltas at 100ms before they
 * reach the TUI, so a burst lands as one huge jump. This module re-slices a
 * single SSE event into small frames and releases them at a fixed tick, which
 * turns each burst into a steady character flow.
 *
 * Design constraints (see README.md):
 * - Only plain text deltas are split. Tool calls, role frames, usage, finish
 *   reasons, errors and comments pass through byte-for-byte.
 * - Ordering is preserved by a single FIFO queue; a finish/[DONE] frame can
 *   never overtake text that is still queued.
 * - The release budget is derived from the current backlog, so the drain rate
 *   matches the upstream rate: lag converges to `drainMs` instead of growing.
 * - Every failure path either passes data through untouched or terminates the
 *   stream; the plugin never loses characters.
 */

export interface PaceOptions {
  /** Milliseconds between release ticks. */
  readonly tickMs: number
  /** Backlog is spread over this many milliseconds; larger = smoother, more lag. */
  readonly drainMs: number
  /** Delta fields that may be split into pieces. */
  readonly fields: readonly string[]
  /** Backlog cap; exceeding it releases everything at once instead of buffering. */
  readonly maxQueueChars: number
}

export interface PaceStats {
  /** Characters released through split frames. */
  readonly chars: number
  /** Total downstream frames written (split + raw). */
  readonly frames: number
  /** Highest observed backlog, in characters. */
  readonly peakQueueChars: number
  /** SSE events passed through untouched. */
  readonly rawEvents: number
  /** SSE events that were split into pieces. */
  readonly splitEvents: number
  readonly durationMs: number
}

type TextEntry = {
  readonly kind: "text"
  readonly source: Record<string, unknown>
  readonly field: string
  readonly chars: readonly string[]
  at: number
}

type RawEntry = {
  readonly kind: "raw"
  readonly text: string
}

type Entry = TextEntry | RawEntry

const encoder = new TextEncoder()

const segmenter: { segment(input: string): Iterable<{ segment: string }> } | null =
  typeof Intl !== "undefined" && typeof (Intl as Record<string, unknown>).Segmenter === "function"
    ? new (Intl as unknown as { Segmenter: new (locale?: string, options?: { granularity: string }) => { segment(input: string): Iterable<{ segment: string }> } }).Segmenter(undefined, {
        granularity: "grapheme",
      })
    : null

/** Split by grapheme so multi-byte characters and emoji never get sliced apart. */
const splitGraphemes = (text: string): string[] => {
  if (text.length === 0) return []
  if (text.length === 1) return [text]
  if (!segmenter) return Array.from(text)
  const out: string[] = []
  for (const piece of segmenter.segment(text)) out.push(piece.segment)
  return out
}

/** Index of the earliest SSE event separator (`\n\n` or `\r\n\r\n`), or -1. */
const findEventBoundary = (buffer: string): number => {
  let at = -1
  for (const separator of ["\n\n", "\r\n\r\n"]) {
    const found = buffer.indexOf(separator)
    if (found !== -1 && (at === -1 || found < at)) at = found
  }
  return at
}

interface SplitDelta {
  readonly chunk: Record<string, unknown>
  readonly field: string
  readonly text: string
}

/**
 * Parse one complete SSE block and return its text delta when the event is a
 * plain single-field text chunk that is safe to split. Anything unusual returns
 * null and is forwarded verbatim.
 */
const trySplit = (block: string, fields: readonly string[]): SplitDelta | null => {
  const lines = block.split(/\r?\n/).filter((line) => line.length > 0)
  // Exactly one `data:` line and nothing else (no `event:`, `id:`, comments).
  if (lines.length !== 1) return null
  const line = lines[0]
  if (!line.startsWith("data:")) return null
  const payload = line.slice(5).trim()
  if (!payload || payload === "[DONE]") return null

  let parsed: unknown
  try {
    parsed = JSON.parse(payload)
  } catch {
    return null
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null

  const chunk = parsed as Record<string, unknown>
  if (chunk.error !== undefined) return null

  const choices = chunk.choices
  if (!Array.isArray(choices) || choices.length !== 1) return null
  const choice = choices[0]
  if (!choice || typeof choice !== "object" || Array.isArray(choice)) return null

  const choiceRecord = choice as Record<string, unknown>
  // A final frame must keep its position; never split alongside it.
  if (choiceRecord.finish_reason !== undefined && choiceRecord.finish_reason !== null && choiceRecord.finish_reason !== "")
    return null
  // Logprobs are per token; splitting them across frames would be wrong.
  if (choiceRecord.logprobs !== undefined && choiceRecord.logprobs !== null) return null
  // Usage is per response, not per token (some gateways attach it to a content
  // frame, Moonshot puts it on the choice). A split would repeat it N times.
  if (chunk.usage != null || choiceRecord.usage != null) return null

  const delta = choiceRecord.delta
  if (!delta || typeof delta !== "object" || Array.isArray(delta)) return null

  const deltaRecord = delta as Record<string, unknown>
  const keys = Object.keys(deltaRecord)
  // Conservative: only a lone, non-empty string field is split. Role frames,
  // `{content, role}`, tool deltas, refusals etc. all fall through untouched.
  if (keys.length !== 1) return null
  const field = keys[0]
  if (!fields.includes(field)) return null
  const text = deltaRecord[field]
  if (typeof text !== "string" || text.length === 0) return null

  return { chunk, field, text }
}

const serialize = (entry: TextEntry, piece: string): string => {
  const choices = entry.source.choices as Record<string, unknown>[]
  const choice = choices[0]
  const delta = { ...(choice.delta as Record<string, unknown>), [entry.field]: piece }
  const chunk = { ...entry.source, choices: [{ ...choice, delta }] }
  return `data: ${JSON.stringify(chunk)}\n\n`
}

/** Cap on a partial (newline-less) buffer before it is forwarded as-is. */
const MAX_PARTIAL_BUFFER = 1 << 20

const createPacedStream = (
  source: ReadableStream<Uint8Array>,
  options: PaceOptions,
  onStats?: (stats: PaceStats) => void,
): ReadableStream<Uint8Array> => {
  const reader = source.getReader()
  const decoder = new TextDecoder()
  const queue: Entry[] = []
  const tickMs = Math.max(5, Math.floor(options.tickMs))
  const drainMs = Math.max(tickMs, Math.floor(options.drainMs))
  const startedAt = Date.now()

  let queued = 0
  let peak = 0
  let chars = 0
  let frames = 0
  let rawEvents = 0
  let splitEvents = 0
  let buffer = ""
  let sourceDone = false
  let closed = false
  let forceFlush = false
  let controller: ReadableStreamDefaultController<Uint8Array> | null = null
  let timer: ReturnType<typeof setInterval> | null = null
  let lastTickAt = startedAt

  const stopTimer = () => {
    if (timer !== null) {
      clearInterval(timer)
      timer = null
    }
  }

  const report = () => {
    if (!onStats) return
    try {
      onStats({
        chars,
        frames,
        peakQueueChars: peak,
        rawEvents,
        splitEvents,
        durationMs: Date.now() - startedAt,
      })
    } catch {
      /* stats must never break the stream */
    }
  }

  const emit = (text: string) => {
    if (!controller || closed) return
    try {
      controller.enqueue(encoder.encode(text))
      frames += 1
    } catch {
      /* controller already closed by the consumer */
    }
  }

  const close = () => {
    if (closed) return
    closed = true
    stopTimer()
    try {
      controller?.close()
    } catch {
      /* already closed */
    }
    report()
  }

  const fail = (error: unknown) => {
    if (closed) return
    closed = true
    stopTimer()
    try {
      controller?.error(error)
    } catch {
      /* already closed */
    }
    try {
      void reader.cancel(error).catch(() => {})
    } catch {
      /* ignore */
    }
    report()
  }

  const drain = (elapsedMs: number) => {
    if (closed) return
    if (queue.length === 0) {
      if (sourceDone) close()
      return
    }

    const unlimited = forceFlush
    forceFlush = false
    // Spread the current backlog over `drainMs`, using the time that actually
    // elapsed instead of assuming the timer was exact: a delayed tick then
    // releases proportionally more text instead of turning into a visible jump.
    // Clamped so that a long event-loop stall cannot dump the whole backlog.
    let budget = unlimited ? Number.POSITIVE_INFINITY : Math.max(1, Math.ceil((queued * elapsedMs) / drainMs))

    while (queue.length > 0 && budget > 0) {
      const head = queue[0]
      if (head.kind === "raw") {
        queue.shift()
        emit(head.text)
        continue
      }
      const remaining = head.chars.length - head.at
      const take = Number.isFinite(budget) ? Math.min(budget, remaining) : remaining
      const piece = head.chars.slice(head.at, head.at + take).join("")
      head.at += take
      if (head.at >= head.chars.length) queue.shift()
      if (Number.isFinite(budget)) budget -= take
      queued -= take
      chars += piece.length
      emit(serialize(head, piece))
    }

    if (sourceDone && queue.length === 0) close()
  }

  const pushBlock = (block: string) => {
    const split = trySplit(block, options.fields)
    if (!split) {
      queue.push({ kind: "raw", text: block })
      rawEvents += 1
      return
    }
    const graphemes = splitGraphemes(split.text)
    if (graphemes.length <= 1) {
      queue.push({ kind: "raw", text: block })
      rawEvents += 1
      return
    }
    queue.push({ kind: "text", source: split.chunk, field: split.field, chars: graphemes, at: 0 })
    queued += graphemes.length
    if (queued > peak) peak = queued
    splitEvents += 1
    if (queued > options.maxQueueChars) forceFlush = true
  }

  const ingest = (text: string) => {
    buffer += text
    while (true) {
      const at = findEventBoundary(buffer)
      if (at === -1) break
      const size = buffer[at] === "\r" ? 4 : 2
      const block = buffer.slice(0, at + size)
      buffer = buffer.slice(at + size)
      pushBlock(block)
    }
    // A provider that never emits separators must not grow the buffer forever.
    if (buffer.length > MAX_PARTIAL_BUFFER) {
      queue.push({ kind: "raw", text: buffer })
      buffer = ""
      rawEvents += 1
    }
  }

  const pump = async () => {
    try {
      while (true) {
        const { done, value } = await reader.read()
        if (closed) return
        if (done) break
        if (value && value.byteLength > 0) ingest(decoder.decode(value, { stream: true }))
      }
      const tail = decoder.decode()
      if (tail) ingest(tail)
      // Partial trailing event: forward what upstream sent, but terminate it.
      // OpenCode's SSE parser only dispatches on a blank line and never flushes
      // at EOF, so a final event without one would be dropped.
      if (buffer.length > 0) {
        queue.push({ kind: "raw", text: buffer.endsWith("\n") ? buffer + "\n" : buffer + "\n\n" })
        buffer = ""
        rawEvents += 1
      }
      sourceDone = true
      if (queue.length === 0) close()
    } catch (error) {
      const name = error && typeof error === "object" ? (error as { name?: string }).name : undefined
      if (name === "AbortError") close()
      else fail(error)
    }
  }

  return new ReadableStream<Uint8Array>({
    start(next) {
      controller = next
      timer = setInterval(() => {
        const now = Date.now()
        // Clamp: a stalled event loop must not release the whole backlog at once.
        const elapsedMs = Math.min(Math.max(now - lastTickAt, 1), tickMs * 2)
        lastTickAt = now
        try {
          drain(elapsedMs)
        } catch (error) {
          fail(error)
        }
      }, tickMs)
      void pump()
    },
    cancel(reason) {
      if (closed) return
      closed = true
      stopTimer()
      report()
      try {
        void reader.cancel(reason).catch(() => {})
      } catch {
        /* ignore */
      }
    },
  })
}

/**
 * Wrap a streaming `Response` so its text deltas are released smoothly.
 * Non-SSE responses and unexpected failures are returned untouched.
 */
export const paceSse = (response: Response, options: PaceOptions, onStats?: (stats: PaceStats) => void): Response => {
  try {
    if (!response.body) return response
    const contentType = (response.headers.get("content-type") ?? "").toLowerCase()
    if (!contentType.includes("text/event-stream")) return response
    const body = createPacedStream(response.body, options, onStats)
    const headers = new Headers(response.headers)
    // The body is re-encoded, so length/encoding headers no longer apply.
    headers.delete("content-length")
    headers.delete("content-encoding")
    return new Response(body, {
      status: response.status,
      statusText: response.statusText,
      headers,
    })
  } catch {
    return response
  }
}
