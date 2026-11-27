#!/usr/bin/env node
/**
 * Scripted stand-in for the DeepSeek Harness SDK runtime, driven entirely by
 * env vars — no model, no network, no harness imports. Speaks the runtime's
 * newline-delimited JSON-RPC protocol on stdio: answers `initialize`,
 * `session/prompt` (scripted `session.event` stream + `session.status`
 * transitions), `session/cancel`, `session/close`, and `shutdown`.
 *
 * Script vocabulary (all optional):
 * - `FAKE_TEXT`: assistant text for each turn (default `hello from fake runtime`).
 * - `FAKE_CANCEL_RESULT`: `session/cancel` settlement (default `true`).
 * - `FAKE_CLOSE_RESULT`: `session/close` settlement (default `true`).
 * - `FAKE_HANG_PROMPT`: never answer `session/prompt` (cancel probe).
 * - `FAKE_PROMPT_ERROR`: answer `session/prompt` with a JSON-RPC error
 *   instead of a result (typed-failure regression probe).
 * - `FAKE_NO_CANCEL`: answer `session/cancel` with JSON-RPC `method not found`,
 *   standing in for a runtime that predates the method.
 */

import * as NodeReadline from "node:readline";

const env = process.env;

function write(message: object): void {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function notify(method: string, params: object): void {
  write({ jsonrpc: "2.0", method, params });
}

let seq = 0;
function event(sessionId: string, type: string, data: object): void {
  notify("session.event", { sessionId, event: { type, seq: seq++, time: 0, data } });
}

function runTurn(sessionId: string): void {
  const text = env.FAKE_TEXT ?? "hello from fake runtime";
  event(sessionId, "turn/start", { turn: 0 });
  event(sessionId, "assistant/chunk", {
    turn: 0,
    step: 0,
    chunk: { type: "text-delta", index: 0, text },
  });
  event(sessionId, "assistant/message", {
    turn: 0,
    step: 0,
    message: {
      id: `fake-assistant-${seq}`,
      role: "assistant",
      content: [{ type: "text", text }],
      source: { kind: "model", provider: "fake", model: "fake" },
    },
  });
  event(sessionId, "turn/end", { turn: 0, reason: { kind: "completed" } });
}

const lines = NodeReadline.createInterface({ input: process.stdin });
lines.on("line", (line) => {
  if (line.trim().length === 0) return;
  const frame = JSON.parse(line) as {
    id?: number;
    method?: string;
    params?: Record<string, unknown>;
  };
  if (frame.method === undefined || frame.id === undefined) return;
  const respond = (result: object): void => {
    write({ jsonrpc: "2.0", id: frame.id, result });
  };
  const sessionId = typeof frame.params?.sessionId === "string" ? frame.params.sessionId : "";
  switch (frame.method) {
    case "initialize":
      respond({ serverInfo: { name: "deepseek-harness-sdk-runtime", version: "0.0.1" } });
      return;
    case "session/prompt": {
      if (env.FAKE_HANG_PROMPT !== undefined) return;
      if (env.FAKE_PROMPT_ERROR !== undefined) {
        write({
          jsonrpc: "2.0",
          id: frame.id,
          error: { code: -32000, message: env.FAKE_PROMPT_ERROR },
        });
        return;
      }
      notify("session.status", { sessionId, status: "running" });
      runTurn(sessionId);
      notify("session.status", { sessionId, status: "idle" });
      respond({ messageId: `fake-user-${seq}` });
      return;
    }
    case "session/cancel":
      if (env.FAKE_NO_CANCEL !== undefined) {
        write({
          jsonrpc: "2.0",
          id: frame.id,
          error: { code: -32601, message: "method not found: session/cancel" },
        });
        return;
      }
      notify("session.status", { sessionId, status: "idle" });
      event(sessionId, "turn/end", {
        turn: 0,
        reason: { kind: "aborted", reason: { kind: "user" } },
      });
      respond({
        cancelled: env.FAKE_CANCEL_RESULT === undefined ? true : env.FAKE_CANCEL_RESULT === "true",
      });
      return;
    case "session/close":
      respond({
        closed: env.FAKE_CLOSE_RESULT === undefined ? true : env.FAKE_CLOSE_RESULT === "true",
      });
      return;
    case "shutdown":
      respond({});
      setImmediate(() => process.exit(0));
      return;
    default:
      write({
        jsonrpc: "2.0",
        id: frame.id,
        error: { code: -32603, message: `unknown method: ${frame.method}` },
      });
  }
});
