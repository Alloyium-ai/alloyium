/**
 * The REAL a2a_send input schema, copied verbatim from Alloyium
 * a2a-channel.ts `listTools()` (the shim advertises what the core declares).
 *
 * Note `type` and `direct_encryption`: an `enum` with NO `type` keyword. That is
 * valid JSON Schema — enum constrains values on its own — and it is what
 * Moonshot's stricter validator rejects with
 *   "At path 'properties.type': type is not defined".
 *
 * Shared by fake-shim.mjs (what the bridge is fed) and run.mjs (what the
 * assertions compare against) so the two can never drift apart.
 */
export const REAL_A2A_SEND_SCHEMA = {
  type: "object",
  additionalProperties: false,
  properties: {
    to: { type: "string", description: "Recipient agent id, or 'topic:<name>' to broadcast." },
    body: { type: "string" },
    type: { enum: ["msg", "request", "reply"], default: "msg" },
    thread: { type: "string", maxLength: 128 },
    corr: { type: "string", description: "Required iff type='reply': the id of the request being answered." },
    ttl_ms: { type: "integer", minimum: 1000 },
    direct_encryption: {
      enum: ["off", "opportunistic", "required"],
      description: "Optional per-send direct encryption override.",
    },
    requires_features: { type: "array", maxItems: 128, items: { type: "string" } },
    attrs: { type: "object", additionalProperties: { type: "string" } },
  },
  required: ["to", "body"],
};
