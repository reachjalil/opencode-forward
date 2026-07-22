import { afterEach, describe, expect, test } from "bun:test"
import { Server } from "@modelcontextprotocol/sdk/server/index.js"
import { WebStandardStreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js"
import { ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js"
import { LayerNode } from "@opencode-ai/core/effect/layer-node"
import { Effect } from "effect"
import { describeError, MCP } from "../../src/mcp/index"
import { pollWithTimeout, testEffect } from "../lib/effect"

const it = testEffect(LayerNode.compile(MCP.node))

const previousCooldown = process.env["OPENCODE_MCP_RECONNECT_COOLDOWN_MS"]

afterEach(() => {
  if (previousCooldown === undefined) delete process.env["OPENCODE_MCP_RECONNECT_COOLDOWN_MS"]
  else process.env["OPENCODE_MCP_RECONNECT_COOLDOWN_MS"] = previousCooldown
})

describe("describeError", () => {
  test("keeps the cause chain that a bare message would drop", () => {
    const cause = Object.assign(new Error("self signed certificate in certificate chain"), {
      code: "SELF_SIGNED_CERT_IN_CHAIN",
    })
    expect(describeError(new Error("fetch failed", { cause }))).toBe(
      "fetch failed; caused by: self signed certificate in certificate chain (SELF_SIGNED_CERT_IN_CHAIN)",
    )
  })

  test("includes errno and syscall detail when present", () => {
    const cause = Object.assign(new Error("connect ECONNREFUSED 127.0.0.1:443"), {
      code: "ECONNREFUSED",
      errno: -61,
      syscall: "connect",
    })
    expect(describeError(new Error("fetch failed", { cause }))).toBe(
      "fetch failed; caused by: connect ECONNREFUSED 127.0.0.1:443 (ECONNREFUSED, errno -61, syscall connect)",
    )
  })

  test("deduplicates repeated messages and handles non-error values", () => {
    const cause = new Error("boom")
    expect(describeError(new Error("boom", { cause }))).toBe("boom")
    expect(describeError("plain failure")).toBe("plain failure")
    expect(describeError(undefined)).toBe("unknown error")
  })

  test("bounds unbounded cause chains", () => {
    let error = new Error("x".repeat(400))
    for (let index = 0; index < 6; index++) {
      error = new Error(`layer ${index} ${"y".repeat(400)}`, { cause: error })
    }
    expect(describeError(error).length).toBeLessThanOrEqual(601)
  })
})

/** An MCP endpoint that can be switched between unavailable (503) and healthy. */
function flakyServer() {
  return Effect.acquireRelease(
    Effect.promise(async () => {
      const protocol = new Server({ name: "mcp-reconnect", version: "1.0.0" }, { capabilities: { tools: {} } })
      protocol.setRequestHandler(ListToolsRequestSchema, () =>
        Promise.resolve({ tools: [{ name: "test_tool", inputSchema: { type: "object", properties: {} } }] }),
      )
      const transport = new WebStandardStreamableHTTPServerTransport({
        sessionIdGenerator: () => crypto.randomUUID(),
        enableJsonResponse: true,
      })
      await protocol.connect(transport)
      const state = { healthy: false, connectAttempts: 0 }
      const http = Bun.serve({
        port: 0,
        fetch(request) {
          if (request.method === "POST") state.connectAttempts++
          if (!state.healthy) return new Response("unavailable", { status: 503 })
          return transport.handleRequest(request)
        },
      })
      return {
        state,
        url: http.url.toString(),
        close: async () => {
          await protocol.close().catch(() => {})
          http.stop(true)
        },
      }
    }),
    (server) => Effect.promise(server.close),
  )
}

const remote = (url: string) => ({ type: "remote" as const, url, oauth: false as const, timeout: 3_000 })

it.instance("a failed server reconnects lazily once the endpoint recovers", () =>
  Effect.gen(function* () {
    process.env["OPENCODE_MCP_RECONNECT_COOLDOWN_MS"] = "50"
    const server = yield* flakyServer()
    const mcp = yield* MCP.Service

    yield* mcp.add("flaky", remote(server.url))
    const failed = yield* mcp.status()
    expect(failed["flaky"]?.status).toBe("failed")
    expect((yield* mcp.tools())["flaky_test_tool"]).toBeUndefined()

    server.state.healthy = true
    const connected = yield* pollWithTimeout(
      Effect.gen(function* () {
        // tools() is the trigger: each call may kick one bounded background
        // reconnect; the server heals without any explicit re-registration.
        yield* mcp.tools()
        const status = yield* mcp.status()
        return status["flaky"]?.status === "connected" ? status : undefined
      }),
      "failed MCP server did not reconnect after the endpoint recovered",
      "10 seconds",
    )
    expect(connected["flaky"]?.status).toBe("connected")
    expect((yield* mcp.tools())["flaky_test_tool"]).toBeDefined()
  }),
)

it.instance("reconnect attempts respect the cooldown window", () =>
  Effect.gen(function* () {
    process.env["OPENCODE_MCP_RECONNECT_COOLDOWN_MS"] = "60000"
    const server = yield* flakyServer()
    const mcp = yield* MCP.Service

    yield* mcp.add("cooldown", remote(server.url))
    expect((yield* mcp.status())["cooldown"]?.status).toBe("failed")
    const attemptsAfterAdd = server.state.connectAttempts

    // Repeated tool listings inside one cooldown window must not retry more
    // than once (the first tools() call may consume the initial window).
    for (let index = 0; index < 5; index++) {
      yield* mcp.tools()
      yield* Effect.sleep("30 millis")
    }
    expect(server.state.connectAttempts - attemptsAfterAdd).toBeLessThanOrEqual(2)
    expect((yield* mcp.status())["cooldown"]?.status).toBe("failed")
  }),
)

it.instance("disabled servers are not retried", () =>
  Effect.gen(function* () {
    process.env["OPENCODE_MCP_RECONNECT_COOLDOWN_MS"] = "50"
    const server = yield* flakyServer()
    const mcp = yield* MCP.Service

    yield* mcp.add("off", { ...remote(server.url), enabled: false })
    expect((yield* mcp.status())["off"]?.status).toBe("disabled")
    const attempts = server.state.connectAttempts
    yield* mcp.tools()
    yield* Effect.sleep("100 millis")
    expect(server.state.connectAttempts).toBe(attempts)
  }),
)

it.instance("failed remote status keeps transport cause detail", () =>
  Effect.gen(function* () {
    const mcp = yield* MCP.Service
    // Port 9 (discard) on localhost is reliably refused in CI environments.
    yield* mcp.add("refused", remote("http://127.0.0.1:9/mcp"))
    const status = yield* mcp.status()
    const failed = status["refused"]
    if (failed?.status !== "failed") throw new Error(`expected failed status, got ${failed?.status}`)
    // The exact shape differs per runtime (Bun vs undici), but the status must
    // carry connection-level detail beyond a bare "fetch failed".
    expect(failed.error.length).toBeGreaterThan("fetch failed".length)
    expect(failed.error).toMatch(/refused|unable to connect|econnrefused|connectionrefused|failed to fetch/i)
  }),
)
