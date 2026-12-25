// What two-phase consumption costs, and whether it stays correct under faults. Prints one JSON object.
//   node bench-two-phase.mjs                     this checkout
//   node bench-two-phase.mjs --baseline <dir>    also compare the default readFrames path with another built checkout
// test-adversarial.mjs runs the same fault schedules, and gives them broken consumers to prove that the verifier works.
import { availableParallelism, cpus, release, type } from "node:os"
import { resolve } from "node:path"
import { pathToFileURL } from "node:url"
import {
  consumeDurable, consumeTwoPhase, createReplayCheck, encode, isRecoverableStreamError, readFrames, readResumableFrames,
  ReplayWindowExpiredError, settlePending, StreamInterruptedError,
} from "./dist/index.js"

export const SEED = 20261225
const STREAM = "weather"
const parse = value => value
const eventId = frame => frame.data.id
/** The log position of event n. It grows faster than the sequence, as in a log that several streams share. */
const logCursor = n => n * 3 + 7

export function createRandom(seed) {
  let state = seed >>> 0
  const next = () => {
    state = (state + 0x6d2b79f5) >>> 0
    let t = Math.imul(state ^ (state >>> 15), state | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32
  }
  const int = (from, to) => from + Math.floor(next() * (to - from + 1))
  return {
    int,
    pick: list => list[int(0, list.length - 1)],
    shuffle(list) {
      const out = [...list]
      for (let i = out.length - 1; i > 0; i--) {
        const j = int(0, i)
        ;[out[i], out[j]] = [out[j], out[i]]
      }
      return out
    },
  }
}

/** Depends on order and on each repeat, so a lost, repeated or swapped event shows in every later state. */
const EMPTY = Object.freeze({ count: 0, total: 0, digest: 2166136261 })
function step({ count, total, digest }, { n, tenths }) {
  return { count: count + 1, total: total + tenths, digest: Math.imul(digest ^ (n * 4096 + tenths), 16777619) >>> 0 }
}

const epochOf = run => `run-${run + 1}`
/** The position after event n. */
export const position = (run, n) => ({ stream: STREAM, afterSequence: n, ...(n > 0 && { cursor: logCursor(n) }), epoch: epochOf(run) })

/** Readings of a weather station, their bytes in each run, and the state after each of them without any stream. */
export function createWorkload({ events = 10_000, seed = SEED, runs = 4 } = {}) {
  const random = createRandom(seed)
  const readings = Array.from({ length: events }, (_, i) => ({
    id: `reading-${i + 1}`, n: i + 1, tenths: random.int(-200, 450), note: random.pick(["clear ☀", "wind from the west", "rain, 9 °C 🌧"]),
  }))
  const reference = [EMPTY]
  for (const reading of readings) reference.push(step(reference.at(-1), reading))
  const line = (run, n, data = readings[n - 1]) => encode({
    stream: STREAM, sequence: n, cursor: logCursor(n), epoch: epochOf(run), ...(n === events && { end: "completed" }), data,
  })
  const wires = Array.from({ length: runs }, (_, run) => {
    const lines = readings.map((_, i) => line(run, i + 1))
    const offsets = [0]
    for (const { length } of lines) offsets.push(offsets.at(-1) + length)
    return { bytes: new Uint8Array(Buffer.concat(lines)), offsets }
  })
  return { events, seed, readings, reference, line, wires }
}

/** A broken rule, with the last steps before it. */
export class InvariantViolation extends Error {
  constructor(rule, detail, trace) {
    super(`${rule}: ${detail}`)
    this.name = "InvariantViolation"
    this.rule = rule
    this.trace = trace
  }
}

const TRACE = 12

/**
 * Knows the reference states and what really happened outside. It never asks the library whether something is
 * correct: the station and the host report each step, and a step that breaks a rule throws.
 */
export function createVerifier({ reference, events }, start = position(0, 0)) {
  const kinds = new Array(TRACE).fill(""), places = new Array(TRACE).fill(0)
  let steps = 0, applied = start.afterSequence, committed = start, compared = 0
  /** An event whose outcome only the host can decide. Until then nothing may move. */
  let open
  let conflict
  let broken

  function note(kind, place) {
    kinds[steps % TRACE] = kind
    places[steps++ % TRACE] = place
  }
  function trace() {
    const from = Math.max(0, steps - TRACE)
    return Array.from({ length: steps - from }, (_, i) => `${kinds[(from + i) % TRACE]} ${places[(from + i) % TRACE]}`)
  }
  function fail(rule, detail) {
    // An effect inside `apply` breaks the rule, and the consumer may turn that error into a result. Keep it.
    broken ??= new InvariantViolation(rule, detail, trace())
    throw broken
  }
  function idle(kind, n) {
    if (broken) throw broken
    if (open !== undefined) fail("OPEN_OUTCOME_IGNORED", `${kind} ${n} while the outcome of event ${open} is open`)
    if (conflict !== undefined) fail("CONFLICT_IGNORED", `${kind} ${n} after another event came at position ${conflict}`)
  }
  function sameState(state, n) {
    const expected = reference[n]
    compared++
    if (state.count !== expected.count || state.total !== expected.total || state.digest !== expected.digest) {
      fail("STATE", `after event ${n}: ${JSON.stringify(state)}, from scratch: ${JSON.stringify(expected)}`)
    }
  }
  const samePosition = (a, b) => a.afterSequence === b.afterSequence && a.epoch === b.epoch && a.cursor === b.cursor && a.stream === b.stream

  return {
    connected(cursor) {
      note("connect", cursor.afterSequence)
      idle("connect", cursor.afterSequence)
      if (!samePosition(cursor, committed)) fail("RESUME", `from ${JSON.stringify(cursor)}, committed is ${JSON.stringify(committed)}`)
    },
    /** The effect of `reading` happened outside, and `state` is the result. */
    effect({ n }, state) {
      note("effect", n)
      idle("effect", n)
      if (n !== applied + 1) fail("LOST_OR_REPEATED", `effect ${n} after effect ${applied}`)
      applied = n
      sameState(state, n)
    },
    committed(cursor) {
      const n = cursor.afterSequence
      note("commit", n)
      if (cursor.epoch !== committed.epoch) fail("OLD_RUN", `${cursor.epoch}:${n} committed while ${committed.epoch} is current`)
      idle("commit", n)
      if (n > applied) fail("COMMIT_BEFORE_EFFECT", `commit ${n}, but the last effect is ${applied}`)
      if (n !== committed.afterSequence + 1 || cursor.cursor !== logCursor(n)) {
        fail("POSITION", `commit ${JSON.stringify(cursor)} after ${JSON.stringify(committed)}`)
      }
      committed = cursor
    },
    /** The host replaced its state. `cursor` can name a new run. */
    snapshot(cursor, state) {
      note(`snapshot ${cursor.epoch}`, cursor.afterSequence)
      idle("snapshot", cursor.afterSequence)
      applied = cursor.afterSequence
      committed = cursor
      sameState(state, applied)
    },
    /** `apply` or `validate` did not accept event n. */
    refused(kind, n) {
      note(kind, n)
      open = n
    },
    conflicting(n) {
      note("conflict sent at", n)
      conflict = n
    },
    conflictStopped(cursor) {
      if (broken) throw broken
      note("stopped at", cursor.afterSequence)
      if (conflict === undefined) fail("FALSE_CONFLICT", "the reader stopped, but every repeat was equal")
      if (!samePosition(cursor, committed)) fail("POSITION", "the conflict changed the committed position")
      conflict = undefined
    },
    halted({ status, pending }, cursor, expected) {
      if (broken) throw broken
      note(`halted, ${status}`, pending.sequence)
      if (open === undefined || open !== pending.sequence || status !== expected) {
        fail("HALT", `${status} at event ${pending.sequence}, expected ${expected} at event ${open}`)
      }
      if (!samePosition(cursor, committed) || !samePosition(pending.committed, committed)) {
        fail("POSITION", `${status} moved the position to ${JSON.stringify(cursor)}`)
      }
    },
    settled(cursor, outcome) {
      note(`settled as ${outcome}, from`, cursor.afterSequence)
      const n = outcome === "applied" ? open : open - 1
      const expected = n === committed.afterSequence ? committed : { ...committed, afterSequence: n, cursor: logCursor(n) }
      if (!samePosition(cursor, expected)) fail("POSITION", `${outcome} gives ${JSON.stringify(cursor)}, expected ${JSON.stringify(expected)}`)
      open = undefined
      committed = cursor
    },
    finished(cursor, end, state) {
      if (broken) throw broken
      idle("finish", cursor.afterSequence)
      if (cursor.afterSequence !== events || end !== "completed" || !samePosition(cursor, committed)) {
        fail("FINISH", `at ${JSON.stringify(cursor)} with end ${end}, committed is ${JSON.stringify(committed)}`)
      }
      sameState(state, events)
    },
    compared: () => compared,
  }
}

/** Faults of the connection and of the station. */
const STATION_FAULTS = ["drop", "cut", "duplicate", "conflict", "epoch", "evicted"]
/** Faults of the host. Two kinds of unknown: the receipt was lost after the write, or the write never happened. */
const HOST_FAULTS = ["rejected", "refused", "unknown_applied", "unknown_not_applied"]
export const FAULTS = [...STATION_FAULTS, ...HOST_FAULTS]
const isUnknown = kind => kind.startsWith("unknown")

/** One fault. `size` says how much: bytes of a cut line, repeated events, or how far a snapshot is away. */
export const fault = (type, at, size) => ({ type, at, size })

/** Every fault type at least once, at random places. A new `index` gives another schedule. */
export function randomSchedule({ events, seed }, index, extra = 6) {
  const random = createRandom(seed + Math.imul(index + 1, 0x9e3779b1))
  const types = random.shuffle([...FAULTS, ...Array.from({ length: extra }, () => random.pick(FAULTS.filter(type => type !== "epoch")))])
  const faults = types.map(type => fault(type, random.int(1, events - 1), random.int(1, Math.min(400, events))))
  return { index, chunkBytes: random.int(50, 40_000), faults: faults.sort((a, b) => a.at - b.at) }
}

/** The producer. It counts a fault when the fault really happens. */
function createStation({ events, line, readings, wires }, { faults, chunkBytes }, verify, injected) {
  const waiting = faults.filter(({ type }) => STATION_FAULTS.includes(type))
  let run = 0, evictedThrough = 0, snapshotAt = 0, windowFrom = 0, connections = 0

  function* bytes(from, to) {
    const { bytes, offsets } = wires[run]
    for (let at = offsets[from]; at < offsets[to]; at += chunkBytes) yield bytes.subarray(at, Math.min(at + chunkBytes, offsets[to]))
  }

  async function* connect(cursor) {
    connections++
    verify.connected(cursor)
    let at = cursor.afterSequence
    if (at < evictedThrough) {
      throw new ReplayWindowExpiredError({
        stream: STREAM, requestedAfterSequence: at, earliestSequence: evictedThrough + 1, latestSequence: events,
        reason: "evicted", epoch: epochOf(run),
      })
    }
    // A log that is over answers with its last event once more, so that the reader learns the end.
    if (at === events) return yield* bytes(events - 1, events)
    for (;;) {
      // A snapshot can jump over a fault.
      while (waiting.length > 0 && waiting[0].at < at) waiting.shift()
      const to = waiting[0]?.at ?? events
      yield* bytes(at, to)
      at = to
      const next = waiting.shift()
      if (next === undefined) return
      const { type, size } = next
      if (type === "epoch" && run + 1 === wires.length) continue
      // Only a position that the replay window holds can prove a conflict.
      if (type === "conflict" && at <= windowFrom) continue
      injected[type]++
      if (type === "drop") throw size % 2 ? new StreamInterruptedError("connection lost", "STREAM_INCOMPLETE") : new TypeError("fetch failed")
      if (type === "cut") {
        const whole = line(run, at + 1)
        yield whole.subarray(0, 1 + size % (whole.length - 2))
        return
      }
      if (type === "duplicate") yield* bytes(Math.max(0, at - size), at)
      if (type === "conflict") {
        verify.conflicting(at)
        yield line(run, at, { ...readings[at - 1], id: `other-${at}`, tenths: 0 })
      }
      if (type === "epoch") {
        run++
        snapshotAt = Math.min(events, Math.max(evictedThrough, at + size % 100 - 50))
        yield* bytes(at, at + 1)
        return
      }
      if (type === "evicted") {
        evictedThrough = snapshotAt = Math.min(events, at + size)
        throw new StreamInterruptedError("connection lost", "STREAM_INCOMPLETE")
      }
    }
  }
  return {
    connect,
    connections: () => connections,
    /** The position of a fresh snapshot. The host must have it before it reads on. */
    snapshot() {
      windowFrom = snapshotAt
      return position(run, snapshotAt)
    },
  }
}

/** The truth about the outside world decides, as when a host looks up the idempotency key there. */
const lookUp = (pending, world) => world.state.count >= pending.sequence ? "applied" : "not_applied"

/**
 * One consumer against one schedule. `consume`, `replayCheck` and `reconcile` can be replaced by broken ones.
 * With `reconcile: null` the first open outcome stays open, and the run must stay where it is.
 */
export async function runSchedule(workload, schedule, {
  consume = consumeTwoPhase, replayCheck = createReplayCheck, reconcile = lookUp, maxEntries = 256,
} = {}) {
  const injected = Object.fromEntries(FAULTS.map(type => [type, 0]))
  const verify = createVerifier(workload)
  const station = createStation(workload, schedule, verify, injected)
  const hostFaults = new Map(schedule.faults.filter(({ type }) => HOST_FAULTS.includes(type)).map(f => [f.at, f]))
  // The state outside. It has no protection against a second write, so a repeat always shows.
  const world = { state: EMPTY }
  const replay = replayCheck({ eventId, maxEntries })
  const totals = { events: 0, reconnects: 0, duplicates: 0, unknownHalts: 0 }
  let expected
  let evictedRepeats = 0

  function refuse({ type, at }) {
    hostFaults.delete(at)
    injected[type]++
    expected = isUnknown(type) ? "unknown" : "rejected"
    verify.refused(type, at)
  }
  function write(reading) {
    world.state = step(world.state, reading)
    verify.effect(reading, world.state)
    totals.events++
  }
  const hooks = {
    eventId,
    validate({ sequence }) {
      const planned = hostFaults.get(sequence)
      if (planned?.type !== "rejected") return true
      refuse(planned)
      if (planned.size % 2) return false
      throw new Error("the reading is out of range")
    },
    apply({ sequence, data }) {
      const planned = hostFaults.get(sequence)
      if (planned === undefined) {
        write(data)
        return "accepted"
      }
      if (planned.type === "unknown_applied") write(data)
      refuse(planned)
      if (planned.type === "refused") return "rejected"
      if (planned.size % 3 === 0) return "unknown"
      const error = new StreamInterruptedError("the receipt was lost", "STREAM_INCOMPLETE")
      if (planned.size % 3 === 1) throw error
      return Promise.reject(error)
    },
    // An error of this observer is ignored. The verifier keeps it, and throws it again at the next step.
    onCommit: verify.committed,
  }

  let cursor = position(0, 0)
  for (;;) {
    const frames = readResumableFrames(station.connect, {
      cursor, parse, completion: "end", maxReconnects: 10_000, replay,
      // The rules of the library, but a report of the verifier is no outage.
      shouldReconnect: error => !(error instanceof InvariantViolation) && isRecoverableStreamError(error),
      onReplayMismatch({ outcome, dropped }) {
        if (outcome !== "evicted" || !dropped) return "stop"
        evictedRepeats++
        return "continue"
      },
      onResync() {
        const start = station.snapshot()
        world.state = workload.reference[start.afterSequence]
        verify.snapshot(start, world.state)
        return start
      },
    })
    let result
    try {
      result = await consume(frames, hooks)
    } catch (error) {
      if (error?.code !== "REPLAY_CONFLICT") throw error
      verify.conflictStopped(frames.committed())
      cursor = frames.committed()
      continue
    } finally {
      const { reconnects, duplicatesSuppressed } = frames.stats()
      totals.reconnects += reconnects
      totals.duplicates += duplicatesSuppressed
    }
    if (result.status === "finished") verify.finished(result.committed, result.end, world.state)
    else {
      verify.halted(result, frames.committed(), expected)
      // Whoever retries in the background would do it now.
      const before = [station.connections(), world.state]
      await new Promise(resolve => setImmediate(resolve))
      if (before[0] !== station.connections() || before[1] !== world.state) throw new InvariantViolation("HALT", "something moved after the stop", [])
      if (result.status === "unknown") totals.unknownHalts++
      if (reconcile !== null) {
        // The record of an open event survives a restart as JSON.
        const pending = JSON.parse(JSON.stringify(result.pending))
        const outcome = reconcile(pending, world)
        cursor = settlePending(pending, outcome)
        verify.settled(cursor, outcome)
        continue
      }
    }
    return {
      ...totals, evictedRepeats, injected, status: result.status, pending: result.pending, compared: verify.compared(),
      evictions: replay.stats().evictions, state: world.state,
    }
  }
}

/** Like `runSchedule`. On a failure, removes every fault that is not needed for it, and reports what is left. */
export async function checkSchedule(workload, schedule, options) {
  const attempt = faults => runSchedule(workload, { ...schedule, faults }, options).then(result => ({ result }), error => ({ error }))
  const nameOf = error => error.rule ?? error.code ?? error.name
  let { faults } = schedule
  let { result, error } = await attempt(faults)
  if (error === undefined) return result
  for (let i = 0; i < faults.length;) {
    const fewer = faults.toSpliced(i, 1), next = await attempt(fewer)
    if (next.error !== undefined && nameOf(next.error) === nameOf(error)) {
      faults = fewer
      error = next.error
    } else i++
  }
  throw Object.assign(new Error([
    `${error.name}: ${error.message}`,
    `seed ${workload.seed}, schedule ${schedule.index}, ${workload.events} events, chunks of ${schedule.chunkBytes} bytes`,
    `fewest faults: ${JSON.stringify(faults)}`,
    `last steps: ${error.trace?.join(" → ") ?? "none"}`,
  ].join("\n"), { cause: error }), { rule: nameOf(error), faults, trace: error.trace })
}

/** All events against many schedules: once with each open outcome settled, once where nobody settles it. */
export async function runEquivalence({ events = 10_000, schedules = 100, seed = SEED } = {}) {
  const start = performance.now()
  const workload = createWorkload({ events, seed })
  const plans = Array.from({ length: schedules }, (_, index) => randomSchedule(workload, index))
  const faultsInjected = Object.fromEntries(FAULTS.map(type => [type, 0]))
  const report = {
    seed, eventsPerSchedule: events, schedules, distinctSchedules: new Set(plans.map(plan => JSON.stringify(plan.faults))).size,
    eventsApplied: 0, stateComparisons: 0, mismatches: 0, failures: [], faultsInjected, reconnects: 0, duplicatesSuppressed: 0,
    evictedRepeats: 0, replayWindowEvictions: 0, unknownHaltsSettled: 0, unknownHaltsLeftOpen: 0,
  }
  async function compare(plan) {
    const run = await checkSchedule(workload, plan)
    if (run.status !== "finished") throw new Error(`seed ${seed}, schedule ${plan.index} ended as ${run.status}`)
    report.eventsApplied += run.events
    report.stateComparisons += run.compared
    report.reconnects += run.reconnects
    report.duplicatesSuppressed += run.duplicates
    report.evictedRepeats += run.evictedRepeats
    report.replayWindowEvictions += run.evictions
    report.unknownHaltsSettled += run.unknownHalts
    for (const type of FAULTS) faultsInjected[type] += run.injected[type]
  }
  /** Without an answer about the unknown event, the same schedule must stop there for good. */
  async function leaveOpen(plan) {
    const faults = plan.faults.filter(({ type }) => type !== "rejected" && type !== "refused")
    const { status, pending } = await checkSchedule(workload, { ...plan, faults }, { reconcile: null })
    if (status !== "unknown" || pending.committed.afterSequence !== pending.sequence - 1) {
      throw new Error(`seed ${seed}, schedule ${plan.index}: expected a stop at an unknown event, got ${status} ${JSON.stringify(pending)}`)
    }
    report.unknownHaltsLeftOpen++
  }
  for (const plan of plans) for (const check of [compare, leaveOpen]) {
    // Three reports are enough. To find the fewest faults takes many runs.
    if (report.mismatches === 3) break
    try {
      await check(plan)
    } catch (error) {
      report.mismatches++
      report.failures.push(error.message)
    }
  }
  report.elapsedMs = Math.round(performance.now() - start)
  return report
}

// ---- The cost of each mode ----

const CHUNK = 16_384
const REPLAY_WINDOW = 256

function chunksOf(bytes) {
  const chunks = []
  for (let at = 0; at < bytes.length; at += CHUNK) chunks.push(bytes.subarray(at, at + CHUNK))
  return chunks
}

/** The same events, and in between repeats: often of the last 64, sometimes of 64 that left the window long ago. */
function withRepeats({ wires: [{ bytes, offsets }], events }) {
  const pieces = []
  let repeated = 0
  for (let at = 0; at < events; at += 500) {
    const to = Math.min(at + 500, events)
    pieces.push(bytes.subarray(offsets[at], offsets[to]))
    if (to === events) break
    const from = to % 2000 === 0 ? to - 1000 : to - 64
    pieces.push(bytes.subarray(offsets[from], offsets[from + 64]))
    repeated += 64
  }
  return { bytes: new Uint8Array(Buffer.concat(pieces)), repeated }
}

const quantile = (sorted, q) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))]
const median = values => quantile(values.toSorted((a, b) => a - b), 0.5)
const round = (value, digits = 2) => Number(value.toFixed(digits))

async function* feed(chunks, tally) {
  for (const chunk of chunks) {
    if (tally) tally.given += chunk.length
    yield chunk
  }
}

/**
 * `watch` is undefined in the runs that measure throughput, so these pay for no clock and no counter. Every mode
 * folds the same events into the same state.
 */
function createModes(workload) {
  const { wires: [wire], events } = workload
  const clean = chunksOf(wire.bytes)
  const repeats = withRepeats(workload), repeated = chunksOf(repeats.bytes)
  const cursor = position(0, 0)

  const twoPhase = (chunks, makeReplay) => async watch => {
    let state = EMPTY, commits = 0
    const replay = makeReplay?.()
    const frames = readFrames(feed(chunks), {
      cursor, parse, completion: "end",
      ...(replay && { replay, onReplayMismatch: ({ outcome }) => outcome === "evicted" ? "continue" : "stop" }),
    })
    await consumeTwoPhase(frames, {
      apply(frame) {
        state = step(state, frame.data)
        return "accepted"
      },
      onCommit() {
        commits++
        watch?.(frames.stats())
      },
    })
    const { peakQueuedFrames, peakQueuedBytes, duplicatesSuppressed } = frames.stats()
    const seen = replay?.stats()
    return {
      state, commits, saves: 0, peakQueuedFrames, peakQueuedBytes, duplicatesSuppressed,
      replayWindowEvictions: seen?.evictions ?? 0, evictedRepeats: seen?.unverified ?? 0,
    }
  }
  const window = () => createReplayCheck({ eventId, maxEntries: REPLAY_WINDOW })

  const durable = saveEveryFrames => async watch => {
    const tally = { given: 0 }
    let commits = 0, saves = 0, applied = 0, durableTo = 0, peakQueuedFrames = 0, peakQueuedBytes = 0
    const { state } = await consumeDurable({
      stream: STREAM, parse, completion: "end", saveEveryFrames, initial: () => EMPTY,
      connect: () => feed(clean, tally),
      store: { load: async () => ({ state: EMPTY, cursor }), save: async () => { saves++ } },
      apply: (state, frame) => step(state, frame.data),
      onState(checkpoint, stage) {
        const { afterSequence } = checkpoint.cursor
        if (stage === "committed") {
          commits += afterSequence - durableTo
          durableTo = afterSequence
          watch?.committed?.(afterSequence)
          return
        }
        applied = afterSequence
        if (watch === undefined) return
        // The reader keeps an event until its save. These counts exclude the line ends, as `stats()` does.
        const waiting = applied - durableTo
        peakQueuedFrames = Math.max(peakQueuedFrames, waiting)
        peakQueuedBytes = Math.max(peakQueuedBytes, wire.offsets[applied] - wire.offsets[durableTo] - waiting)
        watch({ bufferedBytes: tally.given - wire.offsets[applied] })
      },
    })
    return {
      state, commits, saves, peakQueuedFrames, peakQueuedBytes, duplicatesSuppressed: 0, replayWindowEvictions: 0, evictedRepeats: 0,
    }
  }

  return {
    expected: workload.reference[events],
    repeatedEvents: repeats.repeated,
    modes: {
      async fastPath_readFrames(watch) {
        let state = EMPTY, commits = 0
        const frames = readFrames(feed(clean), { cursor, parse })
        for await (const { frame, ack } of frames) {
          state = step(state, frame.data)
          ack()
          commits++
          watch?.(frames.stats())
        }
        const { peakQueuedFrames, peakQueuedBytes, duplicatesSuppressed } = frames.stats()
        return { state, commits, saves: 0, peakQueuedFrames, peakQueuedBytes, duplicatesSuppressed, replayWindowEvictions: 0, evictedRepeats: 0 }
      },
      twoPhase_noReplay: twoPhase(clean),
      strict_twoPhase_replayCheck_cleanInput: twoPhase(clean, window),
      strict_twoPhase_replayCheck: twoPhase(repeated, window),
      durable_batched_saveEvery64: durable(64),
      durable_batched_saveEvery1: durable(1),
    },
  }
}

async function benchModes(workload, { warmup = 8, runs = 21, latencyRuns = 5 } = {}) {
  const { expected, repeatedEvents, modes } = createModes(workload)
  const names = Object.keys(modes)
  const times = Object.fromEntries(names.map(name => [name, []]))
  // The modes take turns, so a slow moment of the machine hits all of them.
  for (let i = -warmup; i < runs; i++) for (const name of names) {
    const start = performance.now()
    const { state } = await modes[name]()
    const elapsed = performance.now() - start
    if (state.digest !== expected.digest) throw new Error(`${name} has another state than from scratch`)
    if (i >= 0) times[name].push(elapsed)
  }
  const report = {}
  for (const name of names) {
    const gaps = [], waits = []
    let peakBufferedBytes = 0
    const { state: _, ...counts } = await modes[name](({ bufferedBytes }) => { peakBufferedBytes = Math.max(peakBufferedBytes, bufferedBytes) })
    for (let i = 0; i < latencyRuns; i++) {
      const at = []
      let last = performance.now(), saved = 0
      const watch = () => {
        const now = performance.now()
        gaps.push(now - last)
        at.push(now)
        last = now
      }
      watch.committed = through => {
        const now = performance.now()
        while (saved < through) waits.push(now - at[saved++])
      }
      await modes[name](watch)
    }
    const micros = values => round(quantile(values.sort((a, b) => a - b), 0.95) * 1000)
    const sorted = times[name].toSorted((a, b) => a - b)
    report[name] = {
      eventsPerSecond: Math.round(workload.events / median(sorted) * 1000),
      eventsPerSecondRange: [sorted.at(-1), sorted[0]].map(ms => Math.round(workload.events / ms * 1000)),
      p95EventMicros: micros(gaps),
      ...(waits.length > 0 && { p95AppliedToSavedMicros: micros(waits) }),
      peakBufferedBytes, ...counts,
    }
  }
  return { warmup, runs, latencyRuns, chunkBytes: CHUNK, replayWindow: REPLAY_WINDOW, repeatedEventsInReplayMode: repeatedEvents, modes: report }
}

/** The default path of two builds in turns. The order changes each time. */
async function compareDefaultPath(workload, directory, { warmup = 20, runs = 101 } = {}) {
  const { readFrames: before } = await import(pathToFileURL(resolve(directory, "dist/index.js")).href)
  if (before === readFrames) throw new Error("--baseline must name another checkout")
  const chunks = chunksOf(workload.wires[0].bytes), expected = workload.reference[workload.events]
  const elapsed = { before: [], after: [] }
  async function run(name, read) {
    let state = EMPTY
    const start = performance.now()
    for await (const { frame, ack } of read(feed(chunks), { cursor: position(0, 0), parse })) {
      state = step(state, frame.data)
      ack()
    }
    const time = performance.now() - start
    if (state.digest !== expected.digest) throw new Error("the default path has another state than from scratch")
    elapsed[name].push(time)
  }
  for (let i = -warmup; i < runs; i++) {
    if (i === 0) elapsed.before.length = elapsed.after.length = 0
    const pair = [["before", before], ["after", readFrames]]
    for (const [name, read] of i % 2 ? pair : pair.reverse()) await run(name, read)
  }
  const ratio = median(elapsed.after.map((time, i) => time / elapsed.before[i]))
  const rate = times => Math.round(workload.events / median(times) * 1000)
  return {
    runs, eventsPerSecondBefore: rate(elapsed.before), eventsPerSecondAfter: rate(elapsed.after),
    medianTimeChangePercent: round((ratio - 1) * 100),
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const at = process.argv.indexOf("--baseline")
  if (at > 0 && !process.argv[at + 1]) throw new Error("--baseline needs a directory")
  const workload = createWorkload({ runs: 1 })
  // First, because the fault schedules teach the engine many other shapes of the same code.
  const defaultPath = at > 0 ? await compareDefaultPath(workload, process.argv[at + 1]) : undefined
  const benchmark = await benchModes(workload)
  const equivalence = await runEquivalence()
  console.log(JSON.stringify({
    machine: { node: process.version, cpu: cpus()[0]?.model, cpus: availableParallelism(), os: `${type()} ${release()} ${process.arch}` },
    equivalence,
    benchmark: { events: workload.events, bytes: workload.wires[0].bytes.length, ...benchmark },
    ...(defaultPath && { defaultPath }),
  }, null, 2))
  if (equivalence.mismatches > 0) process.exitCode = 1
}
