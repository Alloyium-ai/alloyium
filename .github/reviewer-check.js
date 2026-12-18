  mark("Verify the reviewer has no shared operator access")
  assert.equal(await statusFor(reviewer, true), 403)
  assert.equal(await action(reviewer, "Open agent chat").count(), 0)
