// One turn, one line at a time. The caller parses complete JSON lines.
const positive = n => Number.isSafeInteger(n) && n > 0
const object = v => v !== null && typeof v === "object" && !Array.isArray(v)

function string(value) {
  if (typeof value !== "string") throw new TypeError("Invalid reply field.")
  return value
}

export function readReply(lines, { resume, stopped = false } = {}) {
  if (["complete", "failed", "withdrawn"].includes(resume?.state)) return resume
  const turn = { text: "", lastSequence: 0, lastCursor: 0, skipped: 0, ...resume, state: "needs-resume" }
  for (const line of lines) {
    if (!object(line) || !string(line.type) || !positive(line.sequence) || !positive(line.cursor)) {
      throw new TypeError("Invalid reply line.")
    }
    const { type, sequence, cursor } = line
    if (sequence <= turn.lastSequence) {
      turn.skipped++
      continue
    }
    if (cursor <= turn.lastCursor) throw new TypeError("Cursor did not advance.")
    if (sequence !== turn.lastSequence + 1) return turn

    // Even a type we cannot display has a place in the turn.
    turn.lastSequence = sequence
    turn.lastCursor = cursor
    switch (type) {
      case "status":
        turn.status = string(line.text)
        break
      case "text":
        turn.text += string(line.delta)
        break
      case "done":
        turn.text = string(line.data?.text)
        turn.state = "complete"
        return turn
      case "error":
        string(line.error)
        if (line.code !== undefined) string(line.code)
        if (line.code === "reply-withdrawn") {
          // Replace the entire turn, including any saved draft and optional parts.
          return {
            state: "withdrawn", text: "", lastSequence: sequence, lastCursor: cursor,
            skipped: turn.skipped, message: "This answer was removed.", action: "Ask again",
          }
        }
        turn.state = "failed"
        turn.message = line.error
        return turn
      case "attempt":
        if (positive(line.attempt)) turn.attempt = line.attempt
        else turn.skipped++
        break
      case "surface.started":
      case "surface.updated":
      case "surface.completed":
      case "surface.failed":
        if (object(line.data)) turn.surface = { type, data: line.data }
        else turn.skipped++
        break
      default:
        turn.skipped++
    }
  }
  if (stopped) turn.state = "unfinished"
  return turn
}
