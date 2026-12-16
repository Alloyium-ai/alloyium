import { existsSync, readFileSync, renameSync, unlinkSync } from "node:fs"
const path = "/enroll/accounts.json"
if (
  !process.stdout.isTTY ||
  !existsSync("/enroll/ready") ||
  !existsSync(path)
) {
  console.error(
    "Use an interactive terminal after setup. Credentials can be displayed once.",
  )
  process.exit(1)
}
renameSync(path, path + ".claimed")
const accounts = JSON.parse(readFileSync(path + ".claimed", "utf8"))
console.log(
  "Save these local credentials in a password manager. Change them after signing in.",
)
for (const { username, password } of accounts)
  console.log(username.padEnd(16), password)
unlinkSync(path + ".claimed")
