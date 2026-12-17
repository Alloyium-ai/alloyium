import { esc, icon, note, tag } from "./workspace.js"

export function sourceLabel(item) {
  if (item.origin?.startsWith("feedback/")) return "Correction requested"
  if (item.learning?.source === "task") return "From completed task"
  if (item.learning?.source === "report") return "From blocker report"
  return ""
}

export const stepHelp =
  "Checks look for the original steps in order. Add instructions on separate lines. Leave out private task details and credentials."

export const captureForm = `<details class="learning-panel" id="capture">
  <summary>${icon("Agent Brain")} Save a reusable skill</summary>
  <div class="stack">
    ${note("Optional · Save only the procedure as a private draft in Agent Brain. A verifier must approve it before sharing.")}
    <label>Skill title<input name="skillTitle" maxlength="120" placeholder="Check an import before resuming"></label>
    <label>Procedure steps<textarea name="steps" rows="4" aria-describedby="step-help" placeholder="Find the last committed batch.&#10;Check the checksum before replay."></textarea></label>
    <p id="step-help">Write 2–12 distinct steps, one per line, with 3–240 characters each. ${stepHelp}</p>
  </div>
</details>`

function lines(text) {
  return text
    .split("\n")
    .map((line) => line.trim())
    .filter(Boolean)
}
function distinct(values) {
  const normalized = values.map((v) =>
    v.normalize("NFKC").toLowerCase().replace(/\s+/gu, " "),
  )
  return new Set(normalized).size === values.length
}
export function procedure(f) {
  if (f.cancel === "yes" || (!f.skillTitle?.trim() && !f.steps?.trim())) return
  const title = f.skillTitle.trim(),
    steps = lines(f.steps)
  if (!title) throw Error("Enter a title for your skill.")
  if (
    steps.length < 2 ||
    steps.length > 12 ||
    !distinct(steps) ||
    steps.some((s) => s.length < 3 || s.length > 240)
  )
    throw Error("Enter 2–12 distinct steps with 3–240 characters per line.")
  return { title, steps }
}

export const timingForm = `<details class="learning-panel" id="timing">
  <summary>${icon("Routines")} Record time saved</summary>
  <div class="stack">
    ${note("Optional · Enter both times for comparable tasks, even if reuse took longer.")}
    <div class="grid">
      <label>Minutes before reuse<input name="beforeMinutes" type="number" min="1" max="10080"></label>
      <label>Minutes after reuse<input name="afterMinutes" type="number" min="1" max="10080"></label>
    </div>
  </div>
</details>`

export function timings(f) {
  if (f.ok !== "yes" || (!f.beforeMinutes && !f.afterMinutes)) return
  if (!f.beforeMinutes || !f.afterMinutes)
    throw Error("Enter both times or leave both fields blank.")
  return {
    beforeMinutes: Number(f.beforeMinutes),
    afterMinutes: Number(f.afterMinutes),
  }
}

export function requiredPhrases(text) {
  const values = lines(text)
  if (
    values.length > 8 ||
    !distinct(values) ||
    values.some((v) => v.length < 3 || v.length > 100)
  )
    throw Error("Use up to 8 distinct phrases with 3–100 characters per line.")
  return values
}

function checkRows(cases) {
  return `<ul class="check-results">${cases
    .map((c) => {
      const result = c.pass
        ? tag("Passed")
        : tag(c.base ? "Regressed" : "Failed", "failed")
      return `<li><span>${esc(c.name)}</span>${c.base === undefined ? tag("New", "blue") : ""}${result}</li>`
    })
    .join("")}</ul>`
}

export function checks(r, assigned) {
  const trial = r.trial
  if (!r.automatic && !trial) return ""
  const machine = trial?.automation
  const results = trial
    ? trial.cases.filter((c) => c.pass).length +
      " of " +
      trial.cases.length +
      " passed"
    : "Not run"
  const explanation =
    r.kind === "script"
      ? "Runs the approved blocker recipe on isolated test cases. Check its intended use and audience before sharing."
      : (r.learning?.source === "report"
          ? "Runs the blocker recipe on isolated cases and checks the steps and phrases. "
          : "Tests step order and required phrases. ") +
        "Review the procedure yourself for accuracy, safety and relevance."
  const report = trial
    ? `<div class="stack">
    ${note((machine ? "Automated" : "Reviewer recorded") + " · " + new Date(trial.at).toLocaleString())}
    ${machine?.restorationBaseline ? note("Restoration · Checks come from the selected revision. Later requirements are excluded. Add any safeguards you still need before approval.") : ""}
    ${machine ? "" : note(trial.evidence)}
    ${checkRows(trial.cases)}
    ${
      machine
        ? `<details><summary>Check details</summary>
      ${note("Runner · " + machine.runner)}
      ${note("Suite · " + machine.suite)}
    </details>`
        : ""
    }
  </div>`
    : ""
  const canRun =
    assigned && r.automatic && (r.status === "review" || !r.checksCurrent)
  const run = canRun
    ? `<form id="checks" data-id="${esc(r.id)}" data-digest="${esc(r.digest)}" data-status="${esc(r.status)}">
      ${
        r.learning && r.status === "review"
          ? `<details>
        <summary>Additional checks</summary>
        <label>Required phrases<textarea name="required" rows="3" aria-describedby="phrase-help">${esc((machine?.required ?? []).join("\n"))}</textarea></label>
        <p id="phrase-help">Optional · Enter up to 8 distinct phrases, one per line, 3–100 characters each. Checks from prior releases run automatically.</p>
      </details>`
          : ""
      }
      <p id="recheck" class="mint" hidden>Run checks to apply your changes.</p>
      <button class="${r.checksCurrent ? "" : "primary"}">Run checks</button>
    </form>`
    : ""
  const pending =
    r.automatic && !r.checksCurrent && ["review", "verified"].includes(r.status)
  const next = !pending
    ? ""
    : !assigned
      ? "Ask the assigned verifier to run the checks before sharing."
      : trial && !trial.passed
        ? "Review failed checks before deciding. Reject to request a revision."
        : "Run the checks on this revision before sharing."
  return `<div class="learning-panel stack" id="check-report" data-trial="${esc(trial?.id)}">
    <div class="actions"><h3 tabindex="-1">${r.automatic ? "Automated checks" : "Reviewer evaluation"}</h3>${tag(results, trial?.passed ? "" : "gold")}</div>
    ${r.automatic ? note(explanation) : ""}
    ${report}
    ${next ? note(next) : ""}
    ${run}
  </div>`
}
