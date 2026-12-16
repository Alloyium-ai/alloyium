// Portable subset of the taskboard execution contract. No endpoint URLs or credentials.
export const efforts = [
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
  "ultra",
] as const
export type Preferences = {
  backend?: "codex" | "pi"
  model?: string
  effort?: (typeof efforts)[number]
  endpoint?: string
}
export type Development = {
  development_mode?: "queued" | "self"
  execution?: Preferences | null
}
export const alias = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/
export const modelName = /^[A-Za-z0-9][A-Za-z0-9_./:-]{0,127}$/
export function preferences(input: unknown): Preferences | null {
  if (input === null) return null
  if (!input || typeof input !== "object" || Array.isArray(input))
    throw Error("Invalid execution preferences")
  const values: Record<string, string> = {}
  for (const [k, v] of Object.entries(input)) {
    if (
      typeof v !== "string" ||
      !["backend", "model", "effort", "endpoint"].includes(k) ||
      (k === "endpoint" && !alias.test(v)) ||
      (k === "model" && (!modelName.test(v) || v.includes("://"))) ||
      (k === "backend" && !["codex", "pi"].includes(v)) ||
      (k === "effort" && !(efforts as readonly string[]).includes(v))
    )
      throw Error("Invalid execution preferences")
    values[k] = v
  }
  return Object.fromEntries(Object.entries(values).sort()) as Preferences
}
