import { z } from "zod"
import { hash, key, must, type Actor, type Space } from "./model.ts"
import {
  evaluate,
  knowledge,
  publish,
  receipt,
  review,
  rollback,
  save,
  submit,
  withdraw,
} from "./knowledge.ts"
import { workspace, operate } from "./workspace.ts"
import { code, descriptors } from "./compute.ts"
import { historyQuery, swarmHistory } from "./history.ts"
import { live } from "./policy.ts"
import { prepareChecks, runChecks } from "./skill-checks.ts"
import { operateProject, projectActions, projectPortfolio } from "./projects.ts"
import {
  projectWorker,
  projectWorkerActions,
  projectToolDescriptors,
} from "./project-worker.ts"
export const actions = {
  ...projectActions,
  ...projectWorkerActions,
  runChecks,
  ...knowledge,
  ...workspace,
  query: workspace.query.extend({
    portfolioVersion: z
      .string()
      .regex(/^[0-9a-f]{64}$/)
      .optional(),
  }),
  ask: z.strictObject({
    question: z.string().trim().min(2).max(1200),
    project: key.optional(),
    portfolio: z.boolean().optional(),
    fresh: z.boolean().optional(),
  }),
  feedback: knowledge.feedback,
  swarmHistory: historyQuery,
  code: z.strictObject({
    tool: key,
    arguments: z.record(z.string(), z.unknown()),
  }),
}
export type Action = keyof typeof actions
export function dispatch(s: Space, a: Actor, op: Action, body: unknown) {
  must(live(s, a) && Object.hasOwn(actions, op))
  if (a.delegation)
    must(
      [
        "query",
        "finish",
        "code",
        "save",
        "projectBrief",
        "projectCheckpoint",
      ].includes(op),
    )
  switch (op) {
    case "query": {
      const { portfolioVersion: previous, ...q } = actions.query.parse(body)
      const data = operate(s, a, { op, ...q })
      if (a.delegation) return data
      // Recompute the authorized view even on a cache hit. Expiring grants,
      // citations and health flags can change without a project version bump.
      const portfolio = projectPortfolio(s, a)
      const portfolioVersion = hash(
        JSON.stringify([s.id, a.member, s.epoch, portfolio]),
      )
      return {
        ...data,
        portfolioVersion,
        ...(portfolioVersion === previous ? {} : { portfolio }),
      }
    }
    case "projectBrief":
    case "projectCheckpoint":
      return projectWorker(s, a, op, body)
    case "projectCreate":
    case "projectEdit":
    case "projectLink":
    case "projectSeen":
    case "projectNote":
    case "projectHistory":
      return operateProject(s, a, op, body)
    case "swarmHistory":
      return swarmHistory(s, a, actions.swarmHistory.parse(body))
    case "save":
      return save(s, a, actions.save.parse(body))
    case "submit":
      return submit(s, a, actions.submit.parse(body))
    case "evaluate":
      return evaluate(s, a, actions.evaluate.parse(body))
    case "runChecks":
      return prepareChecks(s, a, runChecks.parse(body))().then((commit) =>
        commit(s, a),
      )
    case "review":
      return review(s, a, actions.review.parse(body))
    case "withdraw":
      return withdraw(s, a, actions.withdraw.parse(body))
    case "publish":
      return publish(s, a, actions.publish.parse(body))
    case "rollback":
      return rollback(s, a, actions.rollback.parse(body))
    case "feedback": {
      const q = actions.feedback.parse(body)
      return receipt(
        s,
        a,
        q.id,
        q.task,
        q.ok,
        q.basis,
        undefined,
        q.beforeMinutes,
        q.afterMinutes,
      )
    }
    case "code": {
      const q = actions.code.parse(body)
      return code(s, a, q.tool, q.arguments)
    }
    case "ask":
      throw new Error("Use the scoped assistant handler")
    default:
      return operate(s, a, { ...actions[op].parse(body), op } as Parameters<
        typeof operate
      >[2])
  }
}
export function openapi() {
  const paths = Object.fromEntries(
    Object.entries(actions).map(([op, schema]) => {
      const { $schema: _, ...input } = z.toJSONSchema(schema, {
        io: "input",
        target: "draft-2020-12",
      })
      return [
        "/api/" + op,
        {
          post: {
            operationId: op,
            security: [{ session: [], csrf: [] }],
            requestBody: {
              required: true,
              content: { "application/json": { schema: input } },
            },
            responses: {
              "200": {
                description: "Authorized result",
                content: { "application/json": { schema: {} } },
              },
              "401": { description: "Login required" },
              "404": { description: "Unavailable" },
              "409": { description: "Stale revision" },
              "422": { description: "Invalid request" },
            },
          },
        },
      ]
    }),
  )
  return {
    openapi: "3.1.0",
    info: { title: "Alloyium workspace", version: "1.0.0" },
    paths,
    components: {
      securitySchemes: {
        session: { type: "apiKey", in: "cookie", name: "alloyium-local" },
        csrf: { type: "apiKey", in: "header", name: "X-CSRF-Token" },
      },
    },
    "x-mcp-tools": [...descriptors, ...projectToolDescriptors],
  }
}
