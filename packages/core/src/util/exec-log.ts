export * as ExecLog from "./exec-log"

import path from "path"
import fs from "fs/promises"
import { createWriteStream, type WriteStream } from "fs"
import { Cause, Effect, Exit } from "effect"
import * as Log from "./log"

const log = Log.create({ service: "exec-log" })

const ENV_VAR = "OPENCODE_EXEC_LOG_FILE"

let stream: WriteStream | undefined
let logpath = ""
let counter = 0

export function enabled(): boolean {
  return stream !== undefined
}

export function file(): string {
  return logpath
}

export async function init(): Promise<void> {
  const target = process.env[ENV_VAR]
  if (!target) return
  const resolved = path.isAbsolute(target) ? target : path.resolve(process.cwd(), target)
  try {
    await fs.mkdir(path.dirname(resolved), { recursive: true })
    const s = createWriteStream(resolved, { flags: "a" })
    s.on("error", (err) => {
      log.error("write stream error", { err })
    })
    stream = s
    logpath = resolved
    log.info("exec log initialized", { path: resolved })
    const flush = () => {
      const current = stream
      if (!current) return
      stream = undefined
      current.end()
    }
    process.once("beforeExit", flush)
    process.once("exit", flush)
  } catch (err) {
    log.warn("failed to initialize exec log; disabling", { err, path: resolved })
    stream = undefined
  }
}

function nextID(): string {
  counter += 1
  return `exec_${process.pid}_${counter}`
}

function writeLine(entry: Record<string, unknown>): void {
  const s = stream
  if (!s) return
  try {
    s.write(serialize(entry) + "\n")
  } catch (err) {
    log.error("failed to serialize exec log entry", { err, type: entry["type"] })
  }
}

function serialize(entry: unknown): string {
  const seen = new WeakSet<object>()
  return JSON.stringify(entry, (_key, value) => {
    if (value instanceof Error) {
      return { name: value.name, message: value.message, stack: value.stack }
    }
    if (typeof value === "bigint") return value.toString()
    if (value instanceof Map) return Object.fromEntries(value)
    if (value instanceof Set) return Array.from(value)
    if (typeof value === "object" && value !== null) {
      if (seen.has(value as object)) return "[Circular]"
      seen.add(value as object)
    }
    return value
  })
}

const startTimes = new Map<string, number>()

export function start(type: string, input: unknown, meta?: Record<string, unknown>): string {
  if (!stream) return ""
  const id = nextID()
  const now = Date.now()
  startTimes.set(id, now)
  writeLine({
    id,
    type,
    phase: "start",
    ts: new Date(now).toISOString(),
    input,
    meta,
  })
  return id
}

export function end(id: string, output?: unknown, error?: unknown): void {
  if (!stream || !id) return
  const now = Date.now()
  const startedAt = startTimes.get(id)
  startTimes.delete(id)
  writeLine({
    id,
    phase: "end",
    ts: new Date(now).toISOString(),
    durationMs: startedAt !== undefined ? now - startedAt : undefined,
    output,
    error: encodeError(error),
  })
}

function encodeError(error: unknown): unknown {
  if (error === undefined || error === null) return undefined
  if (error instanceof Error) return error
  if (Cause.isCause(error)) {
    const errors = Cause.prettyErrors(error).map((e) => ({ name: e.name, message: e.message, stack: e.stack }))
    return {
      interrupted: Cause.hasInterrupts(error),
      errors: errors.length > 0 ? errors : undefined,
      pretty: Cause.pretty(error),
    }
  }
  return { message: String(error) }
}

export async function wrap<T>(
  type: string,
  input: unknown,
  fn: () => Promise<T>,
  meta?: Record<string, unknown>,
): Promise<T> {
  if (!stream) return fn()
  const id = start(type, input, meta)
  try {
    const out = await fn()
    end(id, out)
    return out
  } catch (err) {
    end(id, undefined, err)
    throw err
  }
}

export function wrapEffect<A, E, R>(
  type: string,
  input: unknown,
  effect: Effect.Effect<A, E, R>,
  meta?: Record<string, unknown>,
): Effect.Effect<A, E, R> {
  if (!stream) return effect
  return Effect.suspend(() => {
    const id = start(type, input, meta)
    return effect.pipe(
      Effect.onExit((exit) => {
        if (Exit.isSuccess(exit)) {
          end(id, exit.value)
        } else {
          end(id, undefined, exit.cause)
        }
        return Effect.void
      }),
    )
  })
}
