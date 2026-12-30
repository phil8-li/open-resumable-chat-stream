import { CHAT_STREAM_MAX_FRAME_BYTES, ChatProtocolError } from "./decoder.js"
import type { Checkpoint, CheckpointStore } from "./durable.js"
import { drained } from "./protocol.js"
import { reader } from "./reader.js"
import { createReplayBuffer, type ReplayBufferOptions } from "./replay.js"
import type { SenderLog } from "./sender.js"
import { IncompleteChatStreamError } from "./sequence.js"
import { checkpointCursor, type Cursor, type Frame, type StreamEnd } from "./wire.js"

export type { ReplayBufferOptions } from "./replay.js"
export type { SenderLog } from "./sender.js"

/**
 * A `CheckpointStore` that also keeps lines. The calls for one stream never overlap, except that `save` can run
 * beside the others. A new `openDurableLog` starts with `load` and `readLines`.
 */
export type DurableLogStore<S> = CheckpointStore<S> & {
  /** Every line that `forgetLines` did not remove, in order. Leaves out an append that a crash cut. */
  readLines(stream: string): Promise<Uint8Array>
  /**
   * Add whole lines at the end, all or none. Resolves when they survive a crash. `through` is the sequence of the
   * last one, so a table can use it as its key.
   */
  appendLines(stream: string, lines: Uint8Array, through: number): Promise<void>
  /** Lines up to `through` are no longer needed. It may keep some of them, and removes the oldest first. */
  forgetLines(stream: string, through: number): Promise<void>
}

export type DurableLogOptions<T, S> = Omit<ReplayBufferOptions, "after"> & {
  store: DurableLogStore<S>
  /** The state before the first event. */
  initial: () => S
  /** Returns the next state from the old one, without a change to it or to the event. Runs again after a restart. */
  apply: (state: S, frame: Frame<T>) => S
  /**
   * Most lines that a restart applies (default 4,096). A save starts at half of them and runs beside the appends,
   * which wait for it only at the limit. One event can exceed the limit if it has more parts.
   */
  snapshotEveryFrames?: number
  /** The same for the bytes of these lines (default 64 MiB). One value always fits. */
  snapshotEveryBytes?: number
  /** Bytes given to `append` that the store does not have yet (default 32 MiB). */
  maxPendingBytes?: number
}

export type DurableLogStats = {
  /** Lines that the last start read, and those of them that it applied to the stored state. */
  restoredFrames: number
  replayedFrames: number
  /** Lines and bytes in the store that no stored state covers. The next start applies these. */
  unsavedFrames: number
  unsavedBytes: number
  pendingBytes: number
  snapshots: number
}

export type DurableLog<T, S> = {
  /** What a sender or a route reads. It has only stored events. */
  readonly log: SenderLog
  /** Resolves with the position of the event when the store has it. Senders see it then, not before. */
  append(data: T, cursor?: number): Promise<Cursor>
  /** The last event. */
  end(data: T, end?: StreamEnd, cursor?: number): Promise<Cursor>
  /** The state and the position that it covers: the snapshot for a client that was away for too long. */
  checkpoint(): Checkpoint<S>
  stats(): DurableLogStats
  /** Finish the writes and save the state. Throws the error of a write that failed. */
  close(): Promise<void>
}

type Pending<T, S> = {
  lines: Uint8Array
  frames: number
  data: T
  end: StreamEnd | undefined
  position: number | undefined
  cursor: Cursor
  state: S
  resolve: (cursor: Cursor) => void
  reject: (error: unknown) => void
}

function join(items: Array<{ lines: Uint8Array }>): Uint8Array {
  const joined = new Uint8Array(items.reduce((size, { lines }) => size + lines.byteLength, 0))
  let offset = 0
  for (const { lines } of items) {
    joined.set(lines, offset)
    offset += lines.byteLength
  }
  return joined
}

/**
 * A log that continues the same run after a restart. Each event is stored before a sender can see it. The state is
 * saved from time to time, so a start loads it and applies only the lines after it.
 * One process owns a stream. After a failed write, every later call fails with the same error: open the log again.
 */
export async function openDurableLog<T, S>(options: DurableLogOptions<T, S>): Promise<DurableLog<T, S>> {
  const {
    store, initial, apply, snapshotEveryFrames = 4096, snapshotEveryBytes = 67_108_864, maxPendingBytes = 33_554_432, ...bufferOptions
  } = options ?? {} as DurableLogOptions<T, S>
  createReplayBuffer(bufferOptions) // checks its options before the store is touched
  for (const name of ["load", "save", "readLines", "appendLines", "forgetLines"] as const) {
    if (typeof store?.[name] !== "function") throw new ChatProtocolError(`Invalid store: it needs ${name}`, "INVALID_OPTIONS")
  }
  for (const [name, hook] of Object.entries({ initial, apply })) {
    if (typeof hook !== "function") throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS")
  }
  for (const [name, limit] of Object.entries({ snapshotEveryFrames, snapshotEveryBytes, maxPendingBytes })) {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new ChatProtocolError(`Invalid ${name}`, "INVALID_OPTIONS")
  }
  const { stream, maxValueBytes = CHAT_STREAM_MAX_FRAME_BYTES } = bufferOptions

  function settled(state: S): S {
    if (drained(state)) throw new ChatProtocolError("Expected initial and apply to return a state, not a promise", "INVALID_CALLBACK")
    return state
  }

  // --- Start: the stored state, then the lines after it ---

  const stored = await store.load(stream)
  const from = checkpointCursor(stored == null ? { stream, afterSequence: 0 } : stored.cursor)
  if (from.stream !== stream) throw new ChatProtocolError("The checkpoint belongs to another stream", "INVALID_CURSOR")
  const lines = await store.readLines(stream)
  let state = stored == null ? settled(initial()) : stored.state
  // The reader has the receive rules: it drops the lines that the state covers, and finds a gap or another run.
  const input = reader<T>(from, value => value as T, Math.min(maxValueBytes, Number.MAX_SAFE_INTEGER))
  input.push(lines, frame => { state = settled(apply(state, frame)) })
  if (input.stats().bufferedBytes > 0) throw new ChatProtocolError("The stored lines end inside an event", "INVALID_FRAME")
  // A stored run keeps its name, or its clients would all need a snapshot.
  const epoch = input.cursor().epoch ?? bufferOptions.epoch ?? globalThis.crypto?.randomUUID?.()
  if (epoch === undefined) throw new ChatProtocolError("This runtime cannot make an epoch. Pass epoch.", "INVALID_OPTIONS")
  let cursor: Cursor = { ...input.cursor(), epoch }
  const limits = { ...bufferOptions, epoch }
  let log = createReplayBuffer<T>(limits)
  const { frames: restoredFrames } = log.restore(lines)
  if (restoredFrames === 0 && cursor.afterSequence > 0) {
    log = createReplayBuffer<T>({ ...limits, after: cursor })
  } else if (restoredFrames > 0 && log.latestCursor().cursor === undefined && cursor.cursor !== undefined) {
    const startAfter = Math.max(0, log.latestCursor().afterSequence - restoredFrames)
    log = createReplayBuffer<T>({ ...limits, after: { stream, afterSequence: startAfter, epoch, cursor: cursor.cursor } })
    log.restore(lines)
  }
  if (log.latestCursor().afterSequence !== cursor.afterSequence || (stored?.end !== undefined && log.ended === undefined)) {
    throw new IncompleteChatStreamError("The stored lines end before the stored state")
  }
  const replayedFrames = cursor.afterSequence - from.afterSequence

  // --- Run ---

  /** Makes the lines before anybody can see them. Empty between two calls. */
  let staged = createReplayBuffer<T>({ ...limits, after: cursor })
  let nextState = state
  let applying = false
  let queue: Array<Pending<T, S>> = []
  let pendingBytes = 0
  let unsavedFrames = replayedFrames
  let unsavedBytes = replayedFrames > 0 ? lines.byteLength : 0
  let snapshots = 0
  /** Lines up to here can go. A crash can come between a save and this step, so a start does it again. */
  let covered = Math.min(from.afterSequence, log.evictedBefore() - 1)
  let writing: Promise<void> | undefined
  let saving: Promise<void> | undefined
  let failure: { error: unknown } | undefined
  let closed = false

  const checkpoint = (): Checkpoint<S> => ({ state, cursor: { ...cursor }, ...(log.ended !== undefined && { end: log.ended }) })

  function refuse(items: Array<Pending<T, S>>, error: unknown) {
    for (const { lines, reject } of items) {
      pendingBytes -= lines.byteLength
      reject(error)
    }
  }

  function fail(error: unknown) {
    failure ??= { error }
    refuse(queue, failure.error)
    queue = []
  }

  function save() {
    if (saving !== undefined || failure !== undefined) return
    const saved = checkpoint(), frames = unsavedFrames, bytes = unsavedBytes
    saving = Promise.resolve()
      .then(() => store.save(stream, saved))
      .then(() => {
        snapshots++
        unsavedFrames -= frames
        unsavedBytes -= bytes
        // The lines in memory stay in the store too, so that a client that is a little behind needs no snapshot.
        covered = Math.min(saved.cursor.afterSequence, log.evictedBefore() - 1)
      })
      .catch(fail)
      .then(() => {
        saving = undefined
        write()
      })
  }

  /** What fits, so that the next start applies no more than the limits allow. One value always fits. */
  function take(): Array<Pending<T, S>> {
    let frames = unsavedFrames, bytes = unsavedBytes, count = 0
    for (const item of queue) {
      if (frames > 0 && (frames + item.frames > snapshotEveryFrames || bytes + item.lines.byteLength > snapshotEveryBytes)) break
      frames += item.frames
      bytes += item.lines.byteLength
      count++
    }
    return queue.splice(0, count)
  }

  async function writeAll() {
    while (failure === undefined) {
      if (covered > 0) {
        const through = covered
        covered = 0
        await store.forgetLines(stream, through)
      }
      if (2 * unsavedFrames >= snapshotEveryFrames || 2 * unsavedBytes >= snapshotEveryBytes) save()
      const batch = take()
      const last = batch.at(-1)
      if (last === undefined) {
        if (queue.length === 0) return
        save()
        await saving
        continue
      }
      try {
        await store.appendLines(stream, join(batch), last.cursor.afterSequence)
      } catch (error) {
        refuse(batch, error)
        throw error
      }
      for (const item of batch) {
        state = item.state
        cursor = item.cursor
        unsavedFrames += item.frames
        unsavedBytes += item.lines.byteLength
        pendingBytes -= item.lines.byteLength
        if (item.end === undefined) log.append(item.data, item.position)
        else log.end(item.data, item.end, item.position)
        item.resolve({ ...item.cursor })
      }
    }
  }

  function write() {
    if (failure !== undefined) return
    writing ??= writeAll().catch(fail).then(() => {
      writing = undefined
      if (queue.length > 0 || covered > 0) write()
    })
  }

  function add(data: T, end: StreamEnd | undefined, position: number | undefined): Promise<Cursor> {
    if (failure !== undefined) throw failure.error
    if (closed) throw new ChatProtocolError("The log is closed", "READER_CLOSED")
    if (log.ended !== undefined) throw new ChatProtocolError("The log has ended", "STREAM_ENDED")
    if (applying) throw new ChatProtocolError("Reentrant append from apply is not allowed", "INVALID_CALLBACK")
    const before = staged.latestCursor()
    const { encoded, frame } = end === undefined ? staged.append(data, position) : staged.end(data, end, position)
    let state: S, copy: T
    try {
      if (pendingBytes + encoded.byteLength > maxPendingBytes) {
        throw new ChatProtocolError("Too many bytes wait for the store", "QUEUE_BYTE_LIMIT")
      }
      // A copy of its own: what the senders get is what the store has, also if `apply` changes the event.
      copy = structuredClone(frame.data)
      applying = true
      state = settled(apply(nextState, frame))
    } catch (error) {
      // Nothing is stored yet, so the event never happened.
      staged = createReplayBuffer<T>({ ...limits, after: before })
      throw error
    } finally {
      applying = false
    }
    const after = staged.latestCursor()
    staged.truncate(after.afterSequence)
    nextState = state
    pendingBytes += encoded.byteLength
    return new Promise((resolve, reject) => {
      queue.push({
        lines: encoded, frames: after.afterSequence - before.afterSequence, data: copy, end, position, cursor: after, state, resolve, reject,
      })
      write()
    })
  }

  write() // finishes what a crash left: old lines go, and a long tail is saved
  return {
    log,
    append: async (data, position) => add(data, undefined, position),
    end: async (data, end = "completed", position) => add(data, end, position),
    checkpoint,
    stats: () => ({ restoredFrames, replayedFrames, unsavedFrames, unsavedBytes, pendingBytes, snapshots }),
    async close() {
      closed = true
      while (writing ?? saving) await (writing ?? saving)
      if (unsavedFrames > 0) save()
      while (writing ?? saving) await (writing ?? saving)
      if (failure !== undefined) throw failure.error
    },
  }
}
