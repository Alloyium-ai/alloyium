// Compact stdio client for a separately delegated agent. Existing sessions are unchanged.
import { Server } from "@modelcontextprotocol/sdk/server/index.js"
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js"
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js"
import { readFileSync } from "node:fs"
import { envelope } from "./agent.ts"
import { descriptors } from "./compute.ts"
import { must } from "./model.ts"
const { origin, tenant, delegation, keyFile } = JSON.parse(
  readFileSync(process.argv[2], "utf8"),
)
const endpoint = new URL("/api/agent", origin)
must(endpoint.protocol === "https:" || endpoint.hostname === "localhost")
const server = new Server(
  { name: "alloyium-compact", version: "1.0.0" },
  {
    capabilities: { tools: {} },
    instructions:
      "Search scoped reads first. Use an approved revision and its digest. Inspect status for evidence. Never send credentials.",
  },
)
const invoke = async (tool: string, args: unknown) => {
  const data = envelope(
    tenant,
    delegation,
    "code",
    { tool, arguments: args },
    readFileSync(keyFile, "utf8"),
  )
  const res = await fetch(endpoint, {
    method: "POST",
    redirect: "error",
    signal: AbortSignal.timeout(9000),
    headers: { "content-type": "application/json" },
    body: JSON.stringify(data),
  })
  must(res.ok)
  return await res.json()
}
server.setRequestHandler(ListToolsRequestSchema, async () => {
  try {
    await invoke("a2a_code_search", { query: "", detail: "name" })
    return { tools: descriptors }
  } catch {
    return { tools: [] }
  }
})
server.setRequestHandler(CallToolRequestSchema, async (req) => {
  try {
    const value = await invoke(req.params.name, req.params.arguments)
    return {
      structuredContent: value,
      content: [{ type: "text", text: JSON.stringify(value) }],
    }
  } catch {
    return {
      isError: true,
      content: [{ type: "text", text: "Read unavailable" }],
    }
  }
})
await server.connect(new StdioServerTransport())
