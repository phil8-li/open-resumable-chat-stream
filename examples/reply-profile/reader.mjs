// One turn, one line at a time. Supports parsed lines (readReply) and raw byte chunks (readReplyBytes).
export const MAX_REPLY_LINE_BYTES = 8 * 1024 * 1024

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true })
const TERMINAL_STATES = new Set(["complete", "failed", "withdrawn"])
const positive = n => Number.isSafeInteger(n) && n > 0
const object = v => v !== null && typeof v === "object" && !Array.isArray(v)

function string(value) {
  if (typeof value !== "string") throw new TypeError("Invalid reply field.")
  return value
}

function isBlankLineBytes(bytes) {
  for (let i = 0; i < bytes.byteLength; i++) {
    const b = bytes[i]
    if (b !== 0x20 && b !== 0x09 && b !== 0x0d) return false
  }
  return true
}

function applyReplyLine(turn, line) {
  if (!object(line) || !string(line.type) || !positive(line.sequence) || !positive(line.cursor)) {
    throw new TypeError("Invalid reply line.")
  }
  const { type, sequence, cursor } = line
  if (sequence <= turn.lastSequence) {
    turn.skipped++
    return { kind: "skip" }
  }
  if (cursor <= turn.lastCursor) throw new TypeError("Cursor did not advance.")
  if (sequence !== turn.lastSequence + 1) return { kind: "stop", turn, event: false }

  switch (type) {
    case "status": {
      const text = string(line.text)
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      turn.status = text
      return { kind: "event" }
    }
    case "text": {
      const delta = string(line.delta)
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      turn.text += delta
      return { kind: "event" }
    }
    case "done": {
      if (!object(line.data)) throw new TypeError("Invalid reply field.")
      const text = string(line.data.text)
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      turn.text = text
      turn.state = "complete"
      return { kind: "stop", turn, event: true }
    }
    case "error": {
      const message = string(line.error)
      if (line.code !== undefined) string(line.code)
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      if (line.code === "reply-withdrawn") {
        // Replace the entire turn, including any saved draft and optional parts.
        return {
          kind: "stop",
          event: true,
          turn: {
            state: "withdrawn", text: "", lastSequence: sequence, lastCursor: cursor,
            skipped: turn.skipped, message: "This answer was removed.", action: "Ask again",
          },
        }
      }
      turn.state = "failed"
      turn.message = message
      return { kind: "stop", turn, event: true }
    }
    case "attempt":
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      if (positive(line.attempt)) {
        turn.attempt = line.attempt
        return { kind: "event" }
      }
      turn.skipped++
      return { kind: "skip" }
    case "surface.started":
    case "surface.updated":
    case "surface.completed":
    case "surface.failed":
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      if (object(line.data)) {
        turn.surface = { type, data: line.data }
        return { kind: "event" }
      }
      turn.skipped++
      return { kind: "skip" }
    default:
      // Even a type we cannot display has a place in the turn.
      turn.lastSequence = sequence
      turn.lastCursor = cursor
      turn.skipped++
      return { kind: "skip" }
  }
}

export function readReply(lines, { resume, stopped = false } = {}) {
  if (TERMINAL_STATES.has(resume?.state)) return resume
  const turn = { text: "", lastSequence: 0, lastCursor: 0, skipped: 0, ...resume, state: "needs-resume" }
  for (const line of lines) {
    const outcome = applyReplyLine(turn, line)
    if (outcome.kind === "stop") return outcome.turn
  }
  if (stopped) turn.state = "unfinished"
  return turn
}

function getIterator(chunks) {
  if (chunks != null && typeof chunks[Symbol.asyncIterator] === "function") {
    return chunks[Symbol.asyncIterator]()
  }
  if (chunks != null && typeof chunks[Symbol.iterator] === "function") {
    return chunks[Symbol.iterator]()
  }
  throw new TypeError("Expected an iterable of Uint8Array chunks.")
}

async function closeIterator(iterator) {
  if (typeof iterator.return === "function") {
    try { await iterator.return() } catch {}
  }
}

function snapshotTurn(turn) {
  const copy = { ...turn }
  if (copy.surface !== undefined) {
    copy.surface = { type: copy.surface.type, data: structuredClone(copy.surface.data) }
  }
  return copy
}

export async function readReplyBytes(
  chunks,
  { resume, stopped = false, maxLineBytes = MAX_REPLY_LINE_BYTES, onUpdate } = {},
) {
  if (!Number.isSafeInteger(maxLineBytes) || maxLineBytes < 1) {
    throw new TypeError("Invalid maxLineBytes.")
  }
  if (TERMINAL_STATES.has(resume?.state)) return resume
  const turn = {
    text: "", lastSequence: 0, lastCursor: 0, skipped: 0,
    ...(resume ? snapshotTurn(resume) : undefined),
    state: "needs-resume",
  }
  const iterator = getIterator(chunks)
  let buf = null
  let bufLen = 0

  const appendPartial = (slice) => {
    const needed = bufLen + slice.byteLength
    if (needed > maxLineBytes) throw new RangeError("Reply line exceeds maxLineBytes.")
    if (buf === null) {
      buf = new Uint8Array(Math.min(maxLineBytes, Math.max(needed, 256)))
    } else if (needed > buf.byteLength) {
      const next = new Uint8Array(Math.min(maxLineBytes, Math.max(needed, buf.byteLength * 2)))
      next.set(buf.subarray(0, bufLen))
      buf = next
    }
    buf.set(slice, bufLen)
    bufLen = needed
  }

  while (true) {
    let step
    try {
      step = await iterator.next()
    } catch {
      // A dropped connection leaves the last complete lines and asks to resume.
      if (stopped) turn.state = "unfinished"
      return turn
    }
    if (step.done) break
    const chunk = step.value
    if (!(chunk instanceof Uint8Array)) {
      await closeIterator(iterator)
      throw new TypeError("Expected Uint8Array chunk.")
    }
    let offset = 0
    while (offset < chunk.byteLength) {
      const nl = chunk.indexOf(0x0a, offset)
      if (nl < 0) {
        try {
          appendPartial(chunk.subarray(offset))
        } catch (error) {
          await closeIterator(iterator)
          throw error
        }
        break
      }
      const part = chunk.subarray(offset, nl)
      offset = nl + 1
      let rawLine
      try {
        if (bufLen === 0) {
          if (part.byteLength > maxLineBytes) throw new RangeError("Reply line exceeds maxLineBytes.")
          rawLine = part
        } else {
          appendPartial(part)
          rawLine = buf.subarray(0, bufLen)
          bufLen = 0
        }
        if (rawLine.byteLength > 0 && rawLine[rawLine.byteLength - 1] === 0x0d) {
          rawLine = rawLine.subarray(0, rawLine.byteLength - 1)
        }
        if (rawLine.byteLength >= 3 && rawLine[0] === 0xef && rawLine[1] === 0xbb && rawLine[2] === 0xbf) {
          rawLine = rawLine.subarray(3)
        }
        if (isBlankLineBytes(rawLine)) continue
        const text = UTF8_DECODER.decode(rawLine)
        const parsed = JSON.parse(text)
        const outcome = applyReplyLine(turn, parsed)
        if (outcome.kind === "stop") {
          if (outcome.event && onUpdate) await onUpdate(snapshotTurn(outcome.turn))
          await closeIterator(iterator)
          return outcome.turn
        }
        if (outcome.kind === "event" && onUpdate) await onUpdate(snapshotTurn(turn))
      } catch (error) {
        await closeIterator(iterator)
        throw error
      }
    }
  }
  if (stopped) turn.state = "unfinished"
  return turn
}
