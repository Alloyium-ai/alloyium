import * as oidc from "openid-client"
import { createRemoteJWKSet, jwtVerify, customFetch } from "jose"
import type { IncomingMessage, ServerResponse } from "node:http"
import type { Pool } from "pg"
import { must, hash, token } from "./model.ts"
import { identity } from "./seed.ts"
import { tenants, type settings } from "./store.ts"

const cookie = (req: IncomingMessage, key: string) =>
  req.headers.cookie
    ?.split(";")
    .map((i) => i.trim())
    .find((i) => i.startsWith(key + "="))
    ?.slice(key.length + 1) ?? ""
type Config = ReturnType<typeof settings>
export async function authorization(db: Pool, c: Config) {
  const callback = c.origin + "/auth/callback",
    issuer = new URL(c.issuer)
  const local = issuer.protocol === "http:",
    secure = c.origin.startsWith("https:")
  const name = secure ? "__Host-alloyium" : "alloyium-local"
  const transport: oidc.CustomFetch = async (url, opts) => {
    const u = new URL(url)
    must(u.origin === issuer.origin)
    if (local && process.env.KEYCLOAK_INTERNAL) {
      const inner = new URL(process.env.KEYCLOAK_INTERNAL)
      must(inner.hostname === "keycloak" && inner.port === "8080")
      u.host = inner.host
    }
    return fetch(u, { ...opts, redirect: "error" } as RequestInit)
  }
  const client = await oidc.discovery(
    issuer,
    c.clientId,
    { client_secret: c.clientSecret, id_token_signed_response_alg: "RS256" },
    oidc.ClientSecretBasic(c.clientSecret),
    {
      [oidc.customFetch]: transport,
      execute: [
        ...(local ? [oidc.allowInsecureRequests] : []),
        oidc.enableNonRepudiationChecks,
      ],
      timeout: 6,
    },
  )
  const meta = client.serverMetadata()
  must(
    meta.issuer === c.issuer &&
      meta.jwks_uri &&
      meta.end_session_endpoint &&
      meta.authorization_endpoint &&
      [
        meta.authorization_endpoint,
        meta.end_session_endpoint,
        meta.jwks_uri,
        meta.token_endpoint!,
      ].every((u) => new URL(u).origin === issuer.origin),
  )
  const jwks = createRemoteJWKSet(new URL(meta.jwks_uri), {
    [customFetch]: (url, opts) =>
      transport(
        String(url),
        opts as unknown as Parameters<typeof transport>[1],
      ),
  })
  function set(
    res: ServerResponse,
    key: string,
    value: string,
    seconds: number,
  ) {
    const cookies = res.getHeader("Set-Cookie") ?? []
    res.setHeader("Set-Cookie", [
      ...(Array.isArray(cookies) ? cookies : []),
      key +
        "=" +
        value +
        "; HttpOnly; SameSite=Lax; Path=/; Max-Age=" +
        seconds +
        (secure ? "; Secure" : ""),
    ])
  }
  function redirect(res: ServerResponse, url: string) {
    res.writeHead(303, { Location: url })
    res.end()
  }
  async function login(res: ServerResponse, view: string | null) {
    const state = oidc.randomState(),
      nonce = oidc.randomNonce(),
      verifier = oidc.randomPKCECodeVerifier(),
      binding = token()
    await db.query(
      "INSERT INTO logins VALUES ($1,$2,now()+interval '5 minutes')",
      [
        hash(state + binding),
        {
          nonce,
          verifier,
          rooms: view === "rooms",
          projects: view === "projects",
        },
      ],
    )
    const url = oidc.buildAuthorizationUrl(client, {
      scope: "openid profile",
      response_type: "code",
      redirect_uri: callback,
      state,
      nonce,
      code_challenge_method: "S256",
      code_challenge: await oidc.calculatePKCECodeChallenge(verifier),
      ...(!c.sdlc ? { prompt: "login" } : {}),
    })
    set(res, name + "-oidc", binding, 300)
    redirect(res, url.href)
  }
  async function complete(req: IncomingMessage, res: ServerResponse, url: URL) {
    const state = url.searchParams.get("state"),
      binding = cookie(req, name + "-oidc")
    must(state && binding && url.origin === c.origin, "Invalid login", 401)
    const {
      rows: [row],
    } = await db.query(
      "DELETE FROM logins WHERE key=$1 AND expires>now() RETURNING data",
      [hash(state + binding)],
    )
    must(row, "Login expired", 401)
    set(res, name + "-oidc", "", 0)
    const result = await oidc.authorizationCodeGrant(client, url, {
      pkceCodeVerifier: row.data.verifier,
      expectedNonce: row.data.nonce,
      expectedState: state,
      idTokenExpected: true,
    })
    const claims = result.claims()
    must(
      claims &&
        claims.sub &&
        (!claims.azp || claims.azp === c.clientId) &&
        claims.iat <= Date.now() / 1000 + 30 &&
        claims.iat >= Date.now() / 1000 - 300,
    )
    if (c.sdlc)
      must(
        c.sdlc.subjects.includes(claims.sub) &&
          Array.isArray(claims.groups) &&
          claims.groups.includes("alloyium-engineering"),
        "Engineering access required",
        403,
      )
    const subject = identity(c.issuer, claims.sub),
      orgs = await tenants(db, subject)
    const key = token(),
      data = {
        name: String(claims.preferred_username ?? "Member"),
        csrf: token(),
        tenant: orgs.length === 1 ? orgs[0].id : null,
        login: Date.now(),
      }
    await db.query("DELETE FROM sessions WHERE key=$1", [
      hash(cookie(req, name)),
    ])
    await db.query(
      "INSERT INTO sessions(key,subject,sid,data,expires) VALUES($1,$2,$3,$4,now()+interval '8 hours')",
      [hash(key), subject, claims.sid ?? null, data],
    )
    set(res, name, key, 28800)
    redirect(
      res,
      row.data.rooms === true
        ? "/#rooms"
        : row.data.projects === true
          ? "/#projects"
          : "/",
    )
  }
  async function session(req: IncomingMessage) {
    const key = hash(cookie(req, name))
    const {
      rows: [row],
    } = await db.query(
      "UPDATE sessions SET touched=now() WHERE key=$1 AND expires>now() AND touched>now()-interval '30 minutes' RETURNING *",
      [key],
    )
    must(row, "Sign in to continue", 401)
    if (req.method !== "GET")
      must(
        req.headers.origin === c.origin &&
          req.headers["x-csrf-token"] === row.data.csrf,
        "Request rejected",
        403,
      )
    return {
      key,
      subject: row.subject as string,
      data: row.data as {
        name: string
        csrf: string
        tenant?: string
        login: number
      },
      expires: row.expires,
    }
  }
  async function choose(
    res: ServerResponse,
    s: Awaited<ReturnType<typeof session>>,
    tenant: string,
  ) {
    must((await tenants(db, s.subject)).some((x) => x.id === tenant))
    const next = token()
    must(
      (
        await db.query("UPDATE sessions SET key=$1,data=$2 WHERE key=$3", [
          hash(next),
          { ...s.data, tenant, csrf: token() },
          s.key,
        ])
      ).rowCount,
    )
    set(res, name, next, 28800)
  }
  async function logout(res: ServerResponse, key: string) {
    await db.query("DELETE FROM sessions WHERE key=$1", [key])
    set(res, name, "", 0)
    return {
      redirect: oidc.buildEndSessionUrl(client, {
        client_id: c.clientId,
        post_logout_redirect_uri: c.origin + "/",
      }).href,
    }
  }
  async function backchannel(raw: string) {
    const value = new URLSearchParams(raw).get("logout_token")
    must(value)
    const { payload: p } = await jwtVerify(value, jwks, {
      issuer: c.issuer,
      audience: c.clientId,
      algorithms: ["RS256"],
      maxTokenAge: "120s",
      requiredClaims: ["jti", "iat", "events"],
    })
    must(
      !("nonce" in p) &&
        typeof p.events === "object" &&
        p.events &&
        Object.hasOwn(
          p.events,
          "http://schemas.openid.net/event/backchannel-logout",
        ) &&
        (typeof p.sid === "string" || typeof p.sub === "string"),
    )
    must(
      (
        await db.query(
          "INSERT INTO nonces VALUES($1,now()+interval '5 minutes') ON CONFLICT DO NOTHING",
          ["logout/" + p.jti],
        )
      ).rowCount,
    )
    if (p.sid) await db.query("DELETE FROM sessions WHERE sid=$1", [p.sid])
    else
      await db.query("DELETE FROM sessions WHERE subject=$1", [
        identity(c.issuer, p.sub!),
      ])
  }
  return { login, complete, session, choose, logout, backchannel }
}
