import { createHash } from "node:crypto"

// Shared by the workspace, reconciler and worker. No branch-controlled text in HTML.
export function marker(
  repo: number,
  number: number,
  head: string,
  ref: string,
  base: string | null | undefined,
) {
  if (
    !Number.isSafeInteger(repo) ||
    repo < 1 ||
    !Number.isSafeInteger(number) ||
    number < 1 ||
    !ref ||
    ![head, base].every(
      (x) => typeof x === "string" && /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(x),
    )
  )
    throw new Error("Incomplete pull comparison")
  const digest = createHash("sha256")
    .update(JSON.stringify([repo, number, head, ref, base]))
    .digest("hex")
  return "<!-- alloyium-review:v2:" + digest + " -->"
}
