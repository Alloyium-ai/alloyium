import { readFileSync } from "node:fs"
import { must, token } from "./model.ts"
must(process.stdout.isTTY, "Interactive console required")
const admin = JSON.parse(
  readFileSync(
    (process.env.STATE ?? "/state") + "/admin/bootstrap.json",
    "utf8",
  ),
)
const name = process.argv[2]
const user = admin.users.find((u: { username: string }) => u.username === name)
must(user && admin.recovery, "Unknown local account")
const base = process.env.KEYCLOAK_INTERNAL ?? "http://localhost:8180"
must(["http://localhost:8180", "http://keycloak:8080"].includes(base))
const post = await fetch(
  base + "/realms/alloyium/protocol/openid-connect/token",
  {
    method: "POST",
    redirect: "error",
    body: new URLSearchParams({
      grant_type: "client_credentials",
      client_id: "operator-recovery",
      client_secret: admin.recovery,
    }),
  },
)
must(post.ok, "Operator authorization failed")
const auth = await post.json()
const headers = {
  authorization: "Bearer " + auth.access_token,
  "content-type": "application/json",
}
const url = base + "/admin/realms/alloyium/users/" + encodeURIComponent(user.id)
const current = await fetch(url, { redirect: "error", headers })
must(
  current.ok && (await current.json()).username === name,
  "User binding changed",
)
const password = token()
const update = await fetch(url + "/reset-password", {
  method: "PUT",
  headers,
  redirect: "error",
  body: JSON.stringify({ type: "password", temporary: true, value: password }),
})
must(update.ok, "Credential rotation failed")
const logout = await fetch(url + "/logout", {
  method: "POST",
  headers,
  redirect: "error",
})
must(logout.ok, "Logout failed, repeat recovery")
console.log("Temporary password for", name, password)
