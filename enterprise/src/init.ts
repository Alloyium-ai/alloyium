import {
  existsSync,
  mkdirSync,
  writeFileSync,
  chmodSync,
  chownSync,
  readFileSync,
  renameSync,
} from "node:fs"
import { pbkdf2Sync, randomBytes } from "node:crypto"
import { id, token, must } from "./model.ts"

import { credentials } from "./fabric.ts"
const dir = process.env.STATE ?? "/state"
const origin = process.env.PORTAL_ORIGIN ?? "http://localhost:8080"
const issuer = process.env.ISSUER ?? "http://localhost:8180/realms/alloyium"
const file = (p: string) => dir + "/" + p
for (const path of [
  "login",
  "realm",
  "app",
  "admin",
  "db",
  "peer",
  "probe",
  "nats",
  "redis",
]) {
  mkdirSync(file(path), { recursive: true })
  chmodSync(file(path), 0o700)
  if (process.getuid?.() === 0)
    chownSync(file(path), path === "db" ? 0 : 1000, 0)
}
function save(path: string, value: unknown) {
  const tmp = file(path + ".new")
  writeFileSync(
    tmp,
    typeof value === "string" ? value : JSON.stringify(value),
    { mode: 0o600, flag: "wx" },
  )
  if (process.getuid?.() === 0 && !path.startsWith("db/"))
    chownSync(tmp, 1000, 0)
  renameSync(tmp, file(path))
}
if (!existsSync(file("peer/config.json"))) {
  const f = credentials()
  save("probe/config.json", f.probe)
  save("nats/server.conf", f.nats)
  save("redis/redis.conf", f.redis)
  save("peer/config.json", f.peer)
}
if (existsSync(file("admin/installed"))) {
  const c = JSON.parse(readFileSync(file("app/config.json"), "utf8"))
  must(
    c.origin === origin &&
      c.issuer === issuer &&
      [
        "realm/alloyium-realm.json",
        "admin/bootstrap.json",
        "db/password",
      ].every((p) => existsSync(file(p))),
    "Installation mismatch. Restore matching volumes.",
  )
  process.exit(0)
}
must(
  !existsSync(file("db/password")),
  "Incomplete bootstrap. Restore the installation.",
)
must(
  new URL(origin).hostname === "localhost" &&
    new URL(issuer).hostname === "localhost" &&
    new URL(issuer).pathname === "/realms/alloyium",
  "Bundled authentication is local only",
)
const recovery = token(),
  admin = token(),
  app = token(),
  clientSecret = token()
const identities = ["alex", "reviewer", "finance", "steward"].map(
  (username) => ({ username, id: id(), password: token() }),
)
const users = identities.map(({ username, id, password }) => {
  const salt = randomBytes(16)
  return {
    id,
    username,
    enabled: true,
    firstName: username,
    lastName: "Example",
    email: username + "@example.invalid",
    emailVerified: true,
    requiredActions: ["UPDATE_PASSWORD"],
    credentials: [
      {
        type: "password",
        temporary: true,
        credentialData: JSON.stringify({
          algorithm: "pbkdf2-sha256",
          hashIterations: 600000,
        }),
        secretData: JSON.stringify({
          value: pbkdf2Sync(password, salt, 600000, 32, "sha256").toString(
            "base64",
          ),
          salt: salt.toString("base64"),
        }),
      },
    ],
  }
})
save("db/password", admin)
save("app/config.json", {
  origin,
  issuer,
  clientSecret,
  clientId: "alloyium",
  database: "postgresql://alloyium:" + app + "@db:5432/workspace",
})
save("admin/bootstrap.json", {
  recovery,
  database: "postgresql://postgres:" + admin + "@db:5432/workspace",
  password: app,
  issuer,
  users: users.map(({ id, username }) => ({ id, username })),
})
save("realm/alloyium-realm.json", {
  realm: "alloyium",
  enabled: true,
  registrationAllowed: false,
  bruteForceProtected: true,
  sslRequired: "none",
  passwordPolicy: "length(14) and forceExpiredPasswordChange(365)",
  ssoSessionIdleTimeout: 1800,
  ssoSessionMaxLifespan: 28800,
  clients: [
    {
      clientId: "operator-recovery",
      secret: recovery,
      enabled: true,
      protocol: "openid-connect",
      publicClient: false,
      standardFlowEnabled: false,
      directAccessGrantsEnabled: false,
      serviceAccountsEnabled: true,
    },
    {
      clientId: "alloyium",
      secret: clientSecret,
      enabled: true,
      protocol: "openid-connect",
      publicClient: false,
      standardFlowEnabled: true,
      directAccessGrantsEnabled: false,
      implicitFlowEnabled: false,
      serviceAccountsEnabled: false,
      redirectUris: [origin + "/auth/callback"],
      webOrigins: [],
      attributes: {
        "pkce.code.challenge.method": "S256",
        "post.logout.redirect.uris": origin + "/",
        "backchannel.logout.url":
          (process.env.BACKCHANNEL ?? "http://portal:8080") +
          "/auth/backchannel",
        "backchannel.logout.session.required": "true",
      },
    },
  ],
  users: [
    ...users,
    {
      username: "service-account-operator-recovery",
      enabled: true,
      serviceAccountClientId: "operator-recovery",
      clientRoles: { "realm-management": ["manage-users"] },
    },
  ],
})
save("login/accounts.json", {
  expires: Date.now() + 86400000,
  accounts: identities.map(({ username, password }) => ({
    username,
    password,
  })),
})
save("admin/installed", "1")
