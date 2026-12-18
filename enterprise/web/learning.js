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
const normalize = (v) =>
  v.normalize("NFKC").trim().toLowerCase().replace(/\s+/gu, " ")
const distinct = (values) => new Set(values.map(normalize)).size === values.length
const invalidLength = (step) => step.length < 3 || step.length > 240
export function procedure(f) {
  if (f.cancel === "yes" || (!f.skillTitle?.trim() && !f.steps?.trim())) return
  const title = f.skillTitle.trim(),
    steps = lines(f.steps)
  if (!title) throw Error("Enter a title for your skill.")
  if (
    steps.length < 2 ||
    steps.length > 12 ||
    !distinct(steps) ||
    steps.some((s) => invalidLength(s) || invalidLength(normalize(s)))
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

export function requiredPhrases(text, restoring = false) {
  const values = lines(text)
  // Only the server knows which later requirements can be reinstated.
  if (restoring && values.length > 40)
    throw Error("Use at most 40 phrases in total.")
  if (
    (!restoring && values.length > 8) ||
    !distinct(values) ||
    values.some((v) => v.length < 3 || v.length > 100)
  )
    throw Error(
      "Use distinct phrases with 3–100 characters per line and up to 8 new phrases.",
    )
  return values
}

function exclusions(phrases, reviewing) {
  if (!phrases?.length) return ""
  return `<div class="exclusions">
    <h4>Excluded phrases</h4>
    <ul>${phrases.map((p) => `<li>${esc(p)}</li>`).join("")}</ul>
    ${reviewing ? note("To keep a phrase, copy it exactly into Additional checks and run checks again. Approval requires a reason for each phrase left out.") : note("These requirements from later revisions are outside the restored checks.")}
  </div>`
}
export function omissionFields(phrases) {
  if (!phrases.length) return ""
  return `<div class="learning-panel stack">
    <h3>Omitted requirements</h3>
    ${note("Explain each omission in 8–300 characters. The author and publisher can read these reasons.")}
    ${phrases.map((phrase, i) => `<label>Reason for omitting “${esc(phrase)}”<textarea rows="2" name="omission${i}" minlength="8" maxlength="300" required></textarea></label>`).join("")}
  </div>`
}
export function recordedOmissions(items) {
  if (!items?.length) return ""
  return `<div class="learning-panel stack"><h3>Recorded omissions</h3>
    <dl class="omissions">${items.map(({ phrase, reason }) => `<dt>${esc(phrase)}</dt><dd>${esc(reason)}</dd>`).join("")}</dl>
  </div>`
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
  const restoring = !!(
    machine?.restorationBaseline || machine?.excluded?.length
  )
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
    ${restoring ? note("Restoration · Checks start from the selected revision.") : ""}
    ${exclusions(machine?.excluded, assigned && r.status === "review")}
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
    ? `<form id="checks" data-id="${esc(r.id)}" data-digest="${esc(r.digest)}" data-status="${esc(r.status)}" data-restoring="${restoring}">
      ${
        r.learning && r.status === "review"
          ? `<details>
        <summary>Additional checks</summary>
        <label>Required phrases<textarea name="required" rows="3" aria-describedby="phrase-help">${esc((machine?.required ?? []).join("\n"))}</textarea></label>
        <p id="phrase-help">Optional · Enter up to 8 new phrases, one per line, 3–100 characters each. ${restoring ? "You may also reinstate exact excluded phrases, up to 40 total including inherited checks." : "Checks from prior releases run automatically."}</p>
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
