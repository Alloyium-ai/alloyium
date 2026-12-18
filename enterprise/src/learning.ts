import { z } from "zod"
import {
  audit,
  digest,
  id,
  label,
  must,
  safeBody,
  token,
  type Actor,
  type Draft,
  type Learning,
  type Run,
  type Space,
  type Task,
} from "./model.ts"
import { ceiling, person } from "./policy.ts"

export const normalize = (x: string) =>
  x.normalize("NFKC").trim().toLowerCase().replace(/\s+/gu, " ")
export const validStepLength = (normalized: string) =>
  normalized.length >= 3 && normalized.length <= 240
export const distinct = (steps: string[]) =>
  new Set(steps.map(normalize)).size === steps.length
export const procedure = z.strictObject({
  title: label,
  steps: z
    .array(
      z
        .string()
        .trim()
        .min(3)
        .max(240)
        .regex(/^[^\r\n\p{Cc}]+$/u)
        .refine((step) => validStepLength(normalize(step))),
    )
    .min(2)
    .max(12)
    .refine(distinct),
})
export function canLearn(s: Space, a: Actor) {
  return !!person(s, a)?.seats.some((seat) =>
    ceiling(s, a, "private.manage_own", seat.unit),
  )
}

function propose(
  s: Space,
  a: Actor,
  unit: string,
  source: Learning["source"],
  ref: string,
  value: z.infer<typeof procedure>,
  dependency?: string,
) {
  // Only an owner can open the draft. The completing agent gets no draft ID or
  // permission to read or change the proposal by virtue of finishing a task.
  const { title, steps } = value
  const body = steps.join("\n")
  safeBody(title + "\n" + body)
  const content = {
    kind: "skill" as const,
    title,
    body,
    refs: dependency ? [dependency] : [],
  }
  const checkpoints = steps.map((x) => digest(normalize(x)))
  // Repeat runs and repeated completions of the same procedure should not
  // reset a correction or replace the original source. Forks have their own
  // lineage and do not suppress an owner's first capture.
  const pattern = digest(checkpoints)
  if (
    s.drafts.some(
      (d) =>
        d.owner === a.member &&
        d.learning?.source === source &&
        !d.learning.forkOf &&
        d.learning.dependency === dependency &&
        digest(d.learning.checkpoints) === pattern,
    )
  )
    return
  const sourceSalt = token()
  const sourceDigest = digest([source, ref, sourceSalt])
  const draft: Draft = {
    ...content,
    learning: { source, checkpoints, dependency, sourceDigest },
    sourceSalt,
    owner: a.member,
    id: id(),
    logical: id(),
    origin: source + "/" + ref,
    updated: Date.now(),
    etag: digest(content),
  }
  s.drafts.push(draft)
  audit(s, a, "learning.proposed." + source, draft.id, unit)
  // The predecessor hash binds the opaque reference to this draft's event.
  audit(s, a, "learning.source." + source, sourceDigest, unit)
}

// Called within the task completion transaction, before closing the delegated
// session. Never infer instructions from an unstructured result or task title.
export function learnTask(
  s: Space,
  a: Actor,
  t: Task,
  value: z.infer<typeof procedure>,
) {
  must(
    canLearn(s, { member: a.member }) &&
      ceiling(s, a, "learning.propose", t.unit),
    "Skill proposal unavailable",
    403,
  )
  propose(s, a, t.unit, "task", t.id, value, t.release)
}

export function learnReport(s: Space, run: Run, unit: string) {
  const a = run.actor
  if (
    run.state !== "completed" ||
    !run.digest ||
    !canLearn(s, { member: a.member }) ||
    !ceiling(s, a, "learning.propose", unit)
  )
    return
  // The sole executable recipe is the read-only dependency report. Derive
  // instructions from its verified operation, never from private board rows.
  propose(
    s,
    a,
    unit,
    "report",
    run.id,
    {
      title: "Identify unfinished prerequisites",
      steps: [
        "Run the approved blocker report for the selected epic.",
        "Check every open task for outbound dependencies marked blocked by.",
        "Exclude completed prerequisites and count each blocker once.",
        "Stop if a dependency is missing from the task list. Request a complete board before retrying.",
      ],
    },
    run.revision,
  )
}
