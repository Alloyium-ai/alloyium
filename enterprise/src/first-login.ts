import { renameSync, readFileSync, unlinkSync } from "node:fs"
import { must } from "./model.ts"
const path = (process.env.STATE ?? "/state") + "/login/accounts.json"
must(process.stdout.isTTY, "Run interactively on the local Docker host")
renameSync(path, path + ".claimed")
const handoff = JSON.parse(readFileSync(path + ".claimed", "utf8"))
unlinkSync(path + ".claimed")
must(
  Date.now() < handoff.expires,
  "Handoff expired. Use the operator recovery procedure.",
)
for (const { username, password } of handoff.accounts)
  console.log(username.padEnd(14), password)
console.log("Each account requires a new password on first use.")
