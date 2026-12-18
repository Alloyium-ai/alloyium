import { esc, icon, select } from "./workspace.js"

const time = new Intl.DateTimeFormat(undefined, {
  hour: "numeric",
  minute: "2-digit",
})
function message({ from, t, body, type }) {
  const date = new Date(t)
  const sender = from === "a2a-portal" ? "Portal" : from
  const color = ["mint", "sky", "amber"][sender.charCodeAt(0) % 3]
  return `<article class="fleet-message">
    <span aria-hidden="true" class="fleet-avatar ${color}">${esc(sender[0]?.toUpperCase())}</span>
    <div><div class="fleet-by"><strong>${esc(sender)}</strong>
    ${type === "msg" ? "" : `<span>${esc(type)}</span>`}
    <time datetime="${date.toISOString()}" title="${esc(date.toLocaleString())}">${esc(time.format(date))}</time></div>
    <p dir="auto">${esc(body)}</p></div>
  </article>`
}

// A single instance moves between the workspace side panel and Rooms.
// Agent messages and drafts are never passed to the private assistant.
export function createFleetChat(request, sample, revoke) {
  const el = document.createElement("section")
  el.className = "fleet-chat"
  el.setAttribute("aria-label", "Agent chat")
  el.innerHTML = `
    <div class="fleet-dock">
      <h2>${icon("Rooms")} Agent chat</h2>
      <button class="plain" data-act="undock" aria-label="Back to Ask Alloyium" title="Back to Ask Alloyium">${icon("Ask")} Ask</button>
      <button class="plain" data-act="expandChat" title="Open in Rooms" aria-label="Open in Rooms">${icon("expand")}</button>
      <button class="plain mobile" data-act="ask">Close</button>
    </div>
    <div class="fleet-bar">
      <button class="plain" data-chat="view" aria-label="Choose conversation" aria-expanded="false" aria-describedby="fleet-label">
        <strong id="fleet-label">Connecting…</strong> ${icon("down")}
      </button>
      <span class="fleet-state" role="status"></span>
      <button class="plain" data-act="besideWork" title="Open beside My work" aria-label="Open beside My work">${icon("dock")}</button>
    </div>
    <div class="fleet-scroll" tabindex="0" aria-label="Conversation history" role="log"></div>
    <div class="fleet-feedback" role="status"></div>
    <div class="fleet-bottom">
      <div class="fleet-picker" hidden>
        <input type="search" placeholder="Find a topic or agent…" aria-label="Filter topics and agents" role="combobox" aria-controls="fleet-matches" aria-expanded="true" autocomplete="off"/>
        <div role="listbox" id="fleet-matches" aria-label="Topics and agents"></div>
      </div>
      <div class="fleet-settings" hidden>
        ${select("type", "Message type", [
          ["request", "Request"],
          ["msg", "Message"],
        ])}
        ${select("send_mode", "Delivery", [
          ["chat", "Auto"],
          ["session", "Session"],
          ["job", "Job"],
          ["one-off", "One-off"],
        ])}
        ${select("direct_encryption", "Direct encryption", [
          ["off", "Off"],
          ["opportunistic", "If available"],
          ["required", "Required"],
        ])}
        <label><input type="checkbox"/> Enter to send</label>
      </div>
      <div class="fleet-compose">
        <button class="plain" data-chat="settings" title="Delivery settings" aria-label="Delivery settings" aria-expanded="false">${icon("add")}</button>
        <button data-chat="to" aria-label="Choose recipient" aria-describedby="fleet-recipient" aria-expanded="false"><span id="fleet-recipient">To</span> ${icon("down")}</button>
        <textarea rows="1" maxlength="8192" placeholder="Write a message…" aria-label="Message to agent or topic"></textarea>
        <button class="primary" data-chat="send" aria-label="Send message" aria-describedby="fleet-recipient" disabled>${icon("send")}</button>
      </div>
      <div class="fleet-warning" role="alert"></div>
      <div class="fleet-scope">${icon("Access")} ${sample ? "Sample messages stay in this tab" : "Sent as a2a-portal · Shared with fleet operators"}</div>
    </div>`
  const find = (q) => el.querySelector(q)
  const transcript = find(".fleet-scroll"),
    state = find(".fleet-state"),
    feedback = find(".fleet-feedback")
  const filter = find("input[type=search]"),
    matches = find("#fleet-matches"),
    to = find("[data-chat=to]")
  const draft = find("textarea"),
    submit = find("[data-chat=send]"),
    encryption = find("[name=direct_encryption]")
  const enter = find("input[type=checkbox]")
  const controls = [...el.querySelectorAll("select")]
  const settingsKey = "alloyium.chat.preferences"
  // Store only user interface preferences. No message, target or account data.
  if (!sample) {
    try {
      const saved = JSON.parse(localStorage.getItem(settingsKey) || "{}")
      for (const control of controls) {
        const pref = saved[control.name]
        if ([...control.options].some((o) => o.value === pref))
          control.value = pref
      }
      enter.checked = saved.enter === true
    } catch {
      /* Browser storage can be disabled. */
    }
  }
  let options = [],
    target,
    recipient,
    explicitRecipient = false,
    enabled = false,
    pending = false,
    disposed = false,
    mounted = false
  let sequence = 0,
    timer,
    panel,
    index = 0,
    lastHistory = "",
    scroll = 0
  let follow = true,
    tracking
  function atBottom() {
    return (
      transcript.scrollHeight - transcript.scrollTop - transcript.clientHeight <
      64
    )
  }
  function controlsState() {
    to.querySelector("span").textContent = recipient || "To"
    to.title = recipient ? "Send to " + recipient : "Choose recipient"
    // A change of destination must never downgrade required encryption.
    const topic = !recipient?.startsWith("@")
    const invalid = topic && encryption.value !== "off"
    encryption.disabled = topic && !invalid
    find("[data-chat=settings]").classList.toggle(
      "changed",
      controls.some((c) => c.selectedIndex > 0),
    )
    const missing = recipient && !options.some((o) => o.target === recipient)
    const tooLong = new TextEncoder().encode(draft.value).byteLength > 8192
    // A view can check one outbox ID. Keep the next draft editable while we wait.
    submit.disabled =
      pending ||
      Boolean(tracking) ||
      !enabled ||
      tooLong ||
      !draft.value.trim() ||
      invalid ||
      !recipient ||
      missing
    submit.title = invalid
      ? "Choose an agent or turn off direct encryption"
      : "Send to " + (recipient || "a recipient")
    find(".fleet-warning").textContent = invalid
      ? submit.title + " in delivery settings."
      : missing
        ? "This recipient is no longer available. Choose another."
        : tooLong
          ? "Shorten the message to 8,192 UTF-8 bytes or less."
          : ""
  }
  function closePanel() {
    if (!panel) return
    find(`[data-chat=${panel}]`).setAttribute("aria-expanded", "false")
    find(".fleet-picker").hidden = find(".fleet-settings").hidden = true
    panel = null
  }
  function highlight() {
    for (const [i, item] of [...matches.children].entries()) {
      item.setAttribute("aria-selected", String(i === index))
      if (i === index) {
        filter.setAttribute("aria-activedescendant", item.id)
        item.scrollIntoView({ block: "nearest" })
      }
    }
  }
  function list() {
    index = 0
    const needle = filter.value.trim().toLowerCase()
    filter.removeAttribute("aria-activedescendant")
    matches.innerHTML = options
      .filter((o) => o.target.includes(needle))
      .map(
        ({ target, online }, i) =>
          `<button type="button" role="option" id="fleet-opt-${i}" tabindex="-1" data-target="${esc(target)}">
        ${icon(target[0] === "#" ? "Rooms" : "Agents")}<strong>${esc(target)}</strong>
        <small>${target[0] === "#" ? "Topic" : online === true ? "Online" : online === false ? "Offline" : "Agent"}</small>
      </button>`,
      )
      .join("")
    highlight()
  }
  function openPanel(name) {
    const previous = panel
    closePanel()
    if (name === previous) return
    panel = name
    find(`[data-chat=${name}]`).setAttribute("aria-expanded", "true")
    if (name === "settings") {
      find(".fleet-settings").hidden = false
      controls[0].focus()
    } else {
      find(".fleet-picker").hidden = false
      filter.value = ""
      filter.focus()
      list()
    }
  }
  function choose(next, browse = panel === "view") {
    if (!next || pending) return
    closePanel()
    // Browsing only supplies a default for a fresh, unaddressed draft.
    if (!browse) {
      recipient = next
      explicitRecipient = true
    } else if (!explicitRecipient && !draft.value) recipient = next
    clearFeedback()
    if (browse && target !== next) {
      target = next
      transcript.textContent = ""
      lastHistory = ""
      load()
    }
    controlsState()
    draft.focus()
  }
  function visible() {
    return (
      mounted &&
      !document.hidden &&
      el.isConnected &&
      el.getClientRects().length > 0
    )
  }
  async function load() {
    clearTimeout(timer)
    const seq = ++sequence
    if (!visible()) return
    const title = find("[data-chat=view] strong")
    if (!lastHistory) {
      title.textContent = target || "Connecting…"
      state.textContent = "Loading…"
      enabled = false
      controlsState()
    }
    try {
      const view = await request({ op: "view", target, tracking: tracking?.id })
      if (disposed || sequence !== seq) return
      if (
        tracking &&
        ["published", "failed", "unknown"].includes(view.delivery)
      ) {
        const { dest, body } = tracking
        tracking = undefined
        if (view.delivery === "unknown") {
          unconfirmed(dest)
        } else if (view.delivery === "failed") {
          feedback.textContent = "Could not publish to " + dest + "."
          if (!draft.value && recipient === dest) draft.value = body
          else {
            feedback.insertAdjacentHTML(
              "beforeend",
              '<details><summary>Show unsent message</summary><textarea readonly aria-label="Unsent message"></textarea></details>',
            )
            feedback.querySelector("textarea").value = body
          }
        } else {
          receipt("Published to ", dest)
        }
      }
      if (JSON.stringify(options) !== JSON.stringify(view.options)) {
        options = view.options
        if (panel === "view" || panel === "to") list()
      }
      target ??= view.target ?? undefined
      recipient ??= target
      title.textContent = target || "Conversations"
      enabled = view.enabled
      state.textContent = sample
        ? "Sample"
        : !enabled
          ? "Read only"
          : view.target
            ? "Connected"
            : "Unavailable"
      state.classList.toggle("connected", Boolean(enabled && view.target))
      const key = JSON.stringify([view.target, view.messages])
      if (lastHistory !== key) {
        const scrollToEnd = !lastHistory || atBottom()
        transcript.innerHTML =
          view.messages.map(message).join("") ||
          `<div class="fleet-empty">${icon("Rooms")} ${view.target ? "No messages yet." : options.length ? "Choose an available conversation." : "No topics or agents are available."}</div>`
        if (scrollToEnd) transcript.scrollTop = transcript.scrollHeight
        lastHistory = key
      }
    } catch (e) {
      if (disposed || sequence !== seq) return
      if ([401, 403, 404].includes(e.status)) return revoke()
      state.classList.remove("connected")
      state.innerHTML =
        '<button class="link" data-chat="retry">Offline · Retry</button>'
      enabled = false
      if (!lastHistory) {
        title.textContent = target || "Agent chat"
        transcript.innerHTML =
          '<div class="fleet-empty">Could not load the conversation.</div>'
      }
    } finally {
      if (!disposed && seq === sequence) {
        controlsState()
        if (!sample && visible()) timer = setTimeout(load, 4000)
      }
    }
  }
  function clearFeedback() {
    if (!pending && !tracking && !feedback.querySelector("details"))
      feedback.textContent = ""
  }
  function unconfirmed(dest) {
    feedback.textContent =
      "Delivery to " + dest + " is unconfirmed. Check before sending again."
  }
  function receipt(prefix, dest) {
    feedback.textContent = prefix + dest
    if (tracking)
      feedback.insertAdjacentHTML(
        "beforeend",
        '. Waiting for confirmation before the next send. <button class="link" data-chat="stop" title="The message may still arrive">Stop tracking</button>',
      )
    if (dest !== target) {
      feedback.insertAdjacentHTML(
        "beforeend",
        '<button class="link" data-chat="jump">View conversation</button>',
      )
      find("[data-chat=jump]").dataset.destination = dest
    }
  }
  async function send() {
    if (submit.disabled) return
    const body = draft.value,
      dest = recipient
    const settings = Object.fromEntries(controls.map((c) => [c.name, c.value]))
    closePanel()
    pending = true
    controlsState()
    feedback.textContent = "Sending to " + dest + "…"
    try {
      const result = await request({
        op: "send",
        target: dest,
        body,
        ...settings,
      })
      if (disposed) return
      if (result.status !== (sample ? "sample" : "queued")) throw Error()
      if (draft.value === body) {
        draft.value = ""
        explicitRecipient = false
      }
      if (!sample) tracking = { id: result.id, dest, body }
      receipt(sample ? "Added to sample " : "Queued for ", dest)
      load()
    } catch (e) {
      if (disposed) return
      if ([401, 403, 404].includes(e.status)) return revoke()
      feedback.textContent = e.status
        ? e.message
        : "Delivery is unconfirmed. Check before sending again."
    } finally {
      pending = false
      controlsState()
    }
  }
  el.addEventListener("click", (e) => {
    const button = e.target.closest("button")
    if (button?.dataset.target) return choose(button.dataset.target)
    const action = button?.dataset.chat
    if (action === "send") return send()
    if (action === "retry") return load()
    if (action === "stop" && tracking) {
      unconfirmed(tracking.dest)
      tracking = undefined
      controlsState()
      draft.focus()
      return
    }
    if (action === "jump") return choose(button.dataset.destination, true)
    if (action) return openPanel(action)
    if (!e.target.closest(".fleet-settings,.fleet-picker")) closePanel()
  })
  filter.oninput = list
  el.onkeydown = (e) => {
    if (e.isComposing) return
    if (e.key === "Escape" && panel) {
      e.stopPropagation()
      const trigger = find(`[data-chat=${panel}]`)
      closePanel()
      trigger.focus()
    } else if (
      e.target === filter &&
      ["ArrowDown", "ArrowUp", "Enter"].includes(e.key)
    ) {
      e.preventDefault()
      if (e.key === "Enter")
        return choose(matches.children[index]?.dataset.target)
      index = Math.max(
        0,
        Math.min(
          matches.childElementCount - 1,
          index + (e.key === "ArrowDown" ? 1 : -1),
        ),
      )
      highlight()
    } else if (
      e.target === draft &&
      e.key === "Enter" &&
      !e.shiftKey &&
      (enter.checked || e.ctrlKey || e.metaKey)
    ) {
      e.preventDefault()
      send()
    }
  }
  draft.oninput = () => {
    clearFeedback()
    controlsState()
  }
  el.onchange = (e) => {
    if (!controls.includes(e.target) && e.target !== enter) return
    controlsState()
    if (sample) return
    try {
      const prefs = Object.fromEntries(controls.map((c) => [c.name, c.value]))
      localStorage.setItem(
        settingsKey,
        JSON.stringify({ ...prefs, enter: enter.checked }),
      )
    } catch {
      /* Use the current settings for this visit. */
    }
  }
  function visibility() {
    if (visible()) load()
    else clearTimeout(timer)
  }
  document.addEventListener("visibilitychange", visibility)
  let shown = false
  const observer = new ResizeObserver(() => {
    if (shown === visible()) return
    shown = visible()
    visibility()
  })
  observer.observe(el)
  return {
    mount(slot) {
      if (disposed) return
      if (!slot) {
        mounted = false
        shown = false
        clearTimeout(timer)
        sequence++
        el.remove()
        return
      }
      if (el.parentElement === slot) return
      slot.append(el)
      mounted = true
      shown = visible()
      transcript.scrollTop = follow ? transcript.scrollHeight : scroll
      load()
    },
    remember() {
      if (visible()) {
        scroll = transcript.scrollTop
        follow = atBottom()
      }
    },
    dispose() {
      disposed = true
      observer.disconnect()
      document.removeEventListener("visibilitychange", visibility)
      clearTimeout(timer)
      el.remove()
    },
  }
}
