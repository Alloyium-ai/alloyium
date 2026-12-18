  const action = (page, name) => page.getByRole("button", { name, exact: true })
  const statusFor = (page, valid) => page.evaluate(async (valid) => {
    const session = await (await fetch("/api/session")).json()
    return (await fetch("/api/fleet-chat", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-CSRF-Token": valid ? session.csrf : "invalid",
      },
      body: JSON.stringify({ op: "view" }),
    })).status
  }, valid)
  mark("Check chat authorization and report history")
  assert.equal(await statusFor(author, false), 403)
  assert.equal(await statusFor(author, true), 200)
  await action(author, "Report history").click()
  await author.getByText("No reports are available.").waitFor()
  await author.keyboard.press("Escape")
  mark("Check signed review activity, docked draft, publication and receipt")
  await action(author, "Open agent chat").click()
  await author.locator("#fleet-recipient").filter({ hasText: "#sdlc" }).waitFor()
  await author.locator(".fleet-message").filter({ hasText: "pr.opened" }).first().waitFor()
  const draft = author.getByLabel("Message to agent or topic")
  const text = "Confirm review visibility in the trial workspace"
  await draft.fill(text)
  await action(author, "Open in Rooms").click()
  await author.waitForURL(origin + "/#rooms")
  assert.equal(await draft.inputValue(), text)
  await action(author, "Open beside My work").click()
  assert.equal(await draft.inputValue(), text)
  await action(author, "Send message").click()
  await author.locator(".fleet-feedback").filter({ hasText: "Published to #sdlc" }).waitFor()
  await author.locator(".fleet-message").filter({ hasText: text }).first().waitFor()
  await action(author, "Back to Ask Alloyium").click()
