import {
  createHash,
  randomBytes,
  randomUUID,
  pbkdf2Sync,
  generateKeyPairSync,
} from "node:crypto"
import {
  chownSync,
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs"

const key = () => randomBytes(32).toString("base64url")
const marker = "/state/admin/installed"
const events = process.env.ALLOYIUM_EVENTS === "1"
const paths = [
  ...(events
    ? [
        "/hook/secret",
        "/bridge/seed",
        "/bridge/pub",
        "/review/bridge.pub",
        "/review/seed",
        "/review/pub",
        "/spool/installed",
      ]
    : []),
  "/keys/db/password",
  "/keys/idp/password",
  "/config/key",
  "/config/db",
  "/config/admin.hash",
  "/enroll/clients.json",
  "/forge/oidc",
  "/state/admin/bootstrap.json",
  "/state/app/config.json",
  "/data/custom/conf/app.ini",
]
function directory(path, owner = 1000) {
  mkdirSync(path, { recursive: true })
  chownSync(path, owner, owner)
  chmodSync(path, 0o700)
}
function write(path, data, owner = 1000) {
  writeFileSync(path, typeof data === "string" ? data : JSON.stringify(data), {
    mode: 0o600,
    flag: "wx",
  })
  chownSync(path, owner, owner)
}
// Bind the event credentials to this SSO installation. Never silently rotate one
// side of the webhook or trust a verification key from an unrelated restore.
function identityDigest() {
  const hash = createHash("sha256")
  for (const path of [
    "/config/key",
    "/hook/secret",
    "/bridge/seed",
    "/bridge/pub",
    "/review/seed",
    "/review/pub",
    "/review/bridge.pub",
    "/spool/installed",
  ]) {
    hash.update(readFileSync(path))
  }
  return hash.digest("hex")
}
function ledger() {
  if (!events) return
  directory("/ledger")
  const current = "/ledger/installed"
  const receipt = "/state/admin/ledger"
  if (existsSync(current) !== existsSync(receipt))
    throw Error("Restore the matching review ledger.")
  if (!existsSync(current)) {
    write(current, identityDigest())
    write(receipt, identityDigest())
  }
  if (
    [current, receipt].some((p) => readFileSync(p, "utf8") !== identityDigest())
  )
    throw Error("Review ledger mismatch")
}
if (existsSync(marker)) {
  if (
    !paths.every(existsSync) ||
    (events && readFileSync(marker, "utf8") !== identityDigest()) ||
    (events &&
      existsSync("/forge/project.json") &&
      !existsSync("/target/repo")) ||
    (!existsSync("/forge/project.json") && !existsSync("/forge/admin"))
  )
    throw Error("Incomplete volume set. Restore the matching volumes.")
  ledger()
  console.log("Using existing SDLC installation.")
  process.exit(0)
}
if (paths.some(existsSync))
  throw Error(
    "Partial installation. Restore all matching volumes before starting.",
  )
for (const path of [
  "/config",
  "/enroll",
  "/forge",
  "/state/admin",
  "/state/app",
  "/data",
  "/data/custom",
  "/data/custom/conf",
])
  directory(path)
if (events) {
  for (const root of ["/hook", "/bridge", "/review", "/target", "/spool"])
    directory(root)
  write("/hook/secret", key())
  function identity(root) {
    const { privateKey, publicKey } = generateKeyPairSync("ed25519")
    const encoded = privateKey.export({ format: "jwk" })
    const publicPart = publicKey.export({ format: "jwk" })
    const pub = Buffer.from(publicPart.x, "base64url").toString("base64")
    write(
      root + "/seed",
      Buffer.from(encoded.d, "base64url").toString("base64"),
    )
    write(root + "/pub", pub)
    return pub
  }
  write("/review/bridge.pub", identity("/bridge"))
  identity("/review")
  write("/spool/installed", key())
}
const unit = randomUUID(),
  tenant = randomUUID(),
  app = key(),
  db = key(),
  idp = key()
const alloyium = key(),
  forgejo = key(),
  admin = key(),
  akadmin = key()
const origin = "http://alloyium.localhost:8088"
const issuer = "http://authentik.localhost:9000/application/o/alloyium/"
const users = ["alex", "reviewer"].map((username) => ({
  username,
  id: randomUUID(),
}))
const accounts = [
  ...users.map(({ username }) => ({ username, password: key() })),
  { username: "akadmin", password: akadmin },
  { username: "forge-owner", password: admin },
]
for (const [name, password] of [
  ["db", db],
  ["idp", idp],
]) {
  directory("/keys/" + name, 999)
  write("/keys/" + name + "/password", password, 999)
}
const salt = randomBytes(16).toString("hex")
write(
  "/config/admin.hash",
  "pbkdf2_sha256$1200000$" +
    salt +
    "$" +
    pbkdf2Sync(akadmin, salt, 1200000, 32, "sha256").toString("base64"),
)
write("/config/key", key() + key())
write("/config/db", idp)
write("/enroll/clients.json", { alloyium, forgejo, users, origin })
write("/enroll/accounts.json", accounts)
write("/forge/admin", admin)
write("/forge/oidc", forgejo)
write("/state/admin/bootstrap.json", {
  database: "postgresql://postgres:" + db + "@db:5432/workspace",
  password: app,
  issuer,
  users,
  tenant,
  unit,
})
write("/state/app/config.json", {
  origin,
  issuer,
  clientId: "alloyium",
  clientSecret: alloyium,
  database: "postgresql://alloyium:" + app + "@db:5432/workspace",
  sdlc: { tenant, unit, subjects: users.map((u) => u.id) },
})
write(
  "/data/custom/conf/app.ini",
  `APP_NAME = Alloyium Forgejo
RUN_USER = git
RUN_MODE = prod
WORK_PATH = /var/lib/gitea
[database]
DB_TYPE = sqlite3
PATH = /var/lib/gitea/data/forgejo.db
[server]
DOMAIN = forgejo.localhost
HTTP_PORT = 3000
ROOT_URL = http://forgejo.localhost:3000/
APP_DATA_PATH = /var/lib/gitea/data
DISABLE_SSH = true
OFFLINE_MODE = true
[repository]
ROOT = /var/lib/gitea/git/repositories
DEFAULT_BRANCH = main
DEFAULT_PRIVATE = private
[security]
INSTALL_LOCK = true
SECRET_KEY = ${key()}
INTERNAL_TOKEN = ${key()}
[service]
DISABLE_REGISTRATION = false
ALLOW_ONLY_EXTERNAL_REGISTRATION = true
REQUIRE_SIGNIN_VIEW = true
ENABLE_NOTIFY_MAIL = false
[openid]
ENABLE_OPENID_SIGNIN = false
ENABLE_OPENID_SIGNUP = false
[oauth2_client]
ENABLE_AUTO_REGISTRATION = true
USERNAME = nickname
ACCOUNT_LINKING = disabled
REGISTER_EMAIL_CONFIRM = false
${events ? "[webhook]\nALLOWED_HOST_LIST = forge-events" : ""}
[actions]
ENABLED = false
[log]
MODE = console
LEVEL = Warn
`,
)
write(marker, events ? identityDigest() : "1")
console.log("Generated local installation credentials.")

ledger()
