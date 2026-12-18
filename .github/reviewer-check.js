  mark("Verify the reviewer has no shared operator access")
  assert.equal(await statusFor(reviewer, true), 403)
  assert.equal(await action(reviewer, "Open agent chat").count(), 0)
  mark("Exercise independent skill checks, reuse, correction and metrics with Authentik")
  const { learningWorkflow } = await import("../test/learning.ts")
  // The integrated install has two members. Use a signed-out browser as the
  // third observer. The workspace suite separately tests another department.
  const signedOut = await (await browser.newContext()).newPage()
  await learningWorkflow(author, reviewer, signedOut, async (p) => {
    const headers = { origin }
    if (p !== signedOut) {
      const session = await (await p.request.get(origin + "/api/session")).json()
      headers["x-csrf-token"] = session.csrf
    }
    const r = await p.request.post(origin + "/api/query", { data: {}, headers })
    assert.equal(r.status(), p === signedOut ? 401 : 200)
    return r.json()
  })
  mark("Verified signed-in skill capture, private suggestions, independent checks and reuse")
  await reviewer.goto(origin)
  await reviewer.locator("#root main h1").waitFor()
