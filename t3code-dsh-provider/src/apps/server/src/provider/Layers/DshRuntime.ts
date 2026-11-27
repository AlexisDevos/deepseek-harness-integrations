// @effect-diagnostics nodeBuiltinImport:off
// @effect-diagnostics globalTimers:off
/**
 * DshRuntime — minimal DeepSeek Harness SDK wire client for T3 Code.
 *
 * Speaks the `@deepseek-ai/dsh-sdk` newline-delimited JSON-RPC protocol over a
 * spawned runtime subprocess (`dsh-jsonrpc-agent <cordis.yml>`): `initialize`,
 * `session/prompt`, `session/cancel`, `session/close`, `shutdown` requests plus
 * `session.event` / `session.status` notifications. Self-contained (plain
 * Node, no harness imports) because the published SDK client does not carry
 * the cancel/close methods yet; the wire is the contract.
 *
 * Lifecycle: `start()` spawns lazily and runs the handshake; `dispose()` walks
 * a stdin-EOF → SIGTERM → SIGKILL ladder. Notification delivery runs in the
 * caller-registered callback; a runtime death fails every pending request and
 * closes the client permanently.
 *
 * @module provider/Layers/DshRuntime
 */

import * as NodeChildProcess from "node:child_process";
import * as NodeReadline from "node:readline";

export interface DshRuntimeInitialize {
  /** Workspace cwd recorded on every runtime-created session (wire-level). */
  readonly cwd: string;
  /** Provider route every SDK-created agent runs on. */
  readonly provider: string;
  /** Model name every SDK-created agent runs on. */
  readonly model: string;
  /** Optional output-token cap for SDK-created agents. */
  readonly maxTokens?: number;
}

export interface DshRuntimeLaunch {
  readonly command: string;
  readonly args: readonly string[];
  readonly cwd?: string;
  readonly env?: NodeJS.ProcessEnv;
  readonly initialize: DshRuntimeInitialize;
  readonly requestTimeoutMs?: number;
}

export interface DshSessionEventNotification {
  readonly sessionId: string;
  readonly event: unknown;
}

export interface DshSessionStatusNotification {
  readonly sessionId: string;
  readonly status: "idle" | "running";
}

export interface DshPromptResult {
  readonly messageId: string;
}

export interface DshCancelResult {
  readonly cancelled: boolean;
}

export interface DshCloseResult {
  readonly closed: boolean;
}

export type DshRuntimeNotification =
  | { readonly method: "session.event"; readonly params: DshSessionEventNotification }
  | { readonly method: "session.status"; readonly params: DshSessionStatusNotification };

interface PendingRequest {
  readonly method: string;
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: Error) => void;
  readonly timer: NodeJS.Timeout;
}

const STDERR_TAIL_LIMIT = 200;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

export class DshRuntimeError extends Error {
  readonly exitCode: number | null;
  readonly stderrTail: string;

  constructor(message: string, exitCode: number | null, stderrTail: string) {
    super(message);
    this.name = "DshRuntimeError";
    this.exitCode = exitCode;
    this.stderrTail = stderrTail;
  }
}

/** JSON-RPC 2.0 §5.1: the method does not exist on the peer. */
const JSON_RPC_METHOD_NOT_FOUND = -32601;

/**
 * One JSON-RPC error response. The `code` is preserved because a runtime that
 * predates a wire method answers `method not found` rather than failing the
 * operation — callers distinguish "this runtime cannot do that" from "that
 * failed", which a flattened message would lose.
 */
export class DshRuntimeRequestError extends Error {
  readonly code: number | undefined;
  readonly method: string;

  constructor(method: string, error: unknown) {
    super(`DeepSeek Harness runtime error on ${method}: ${JSON.stringify(error)}`);
    this.name = "DshRuntimeRequestError";
    this.method = method;
    this.code = isRecord(error) && typeof error.code === "number" ? error.code : undefined;
  }
}

/** Whether the runtime reported that it does not implement the called method. */
export function isMethodNotFound(cause: unknown): boolean {
  return cause instanceof DshRuntimeRequestError && cause.code === JSON_RPC_METHOD_NOT_FOUND;
}

/**
 * One runtime subprocess and its wire session. Not Effect-aware on purpose:
 * the adapter owns all Effect plumbing; this class only owns the transport.
 */
export class DshRuntime {
  private child: NodeChildProcess.ChildProcessWithoutNullStreams | undefined;
  private reader: NodeReadline.Interface | undefined;
  private nextId = 1;
  private readonly pending = new Map<number, PendingRequest>();
  private readonly stderrTail: string[] = [];
  private notificationCb: ((notification: DshRuntimeNotification) => void) | undefined;
  private exitCode: number | null = null;
  private closed = false;
  private disposing = false;

  private readonly launch: DshRuntimeLaunch;

  constructor(launch: DshRuntimeLaunch) {
    this.launch = launch;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  /** Last-known stderr lines, for error context. */
  stderrTailText(): string {
    return this.stderrTail.join("\n");
  }

  /** Register the notification sink (one per runtime). */
  onNotification(cb: (notification: DshRuntimeNotification) => void): void {
    this.notificationCb = cb;
  }

  /** Spawn the runtime and run the `initialize` handshake. Idempotent. */
  async start(): Promise<void> {
    if (this.child !== undefined || this.closed) return;
    const { command, args, cwd, env } = this.launch;
    let child: NodeChildProcess.ChildProcessWithoutNullStreams;
    try {
      child = NodeChildProcess.spawn(command, [...args], {
        cwd,
        env: env === undefined ? process.env : { ...process.env, ...env },
        stdio: ["pipe", "pipe", "pipe"],
      });
    } catch (error) {
      this.closed = true;
      throw new DshRuntimeError(
        `failed to spawn DeepSeek Harness runtime "${command}": ${errorMessage(error)}`,
        null,
        "",
      );
    }
    this.child = child;

    this.reader = NodeReadline.createInterface({ input: child.stdout });
    this.reader.on("line", (line) => this.handleLine(line));
    child.stderr.on("data", (chunk: Buffer) => {
      for (const piece of chunk.toString("utf8").split("\n")) {
        if (piece.length === 0) continue;
        this.stderrTail.push(piece);
        if (this.stderrTail.length > STDERR_TAIL_LIMIT) this.stderrTail.shift();
      }
    });
    child.on("error", (error) => this.failAll(this.transportError(error)));
    child.on("exit", (code) => {
      this.exitCode = code;
      this.closed = true;
      this.failAll(
        this.transportError(
          new Error(`DeepSeek Harness runtime exited with code ${code ?? "unknown"}`),
        ),
      );
    });

    await this.request("initialize", { ...this.launch.initialize });
  }

  /** Send one JSON-RPC request and await its result. */
  request(method: string, params?: object, timeoutMs?: number): Promise<unknown> {
    if (this.child === undefined) {
      return this.start().then(() => this.request(method, params, timeoutMs));
    }
    if (this.closed) {
      return Promise.reject(
        this.transportError(new Error("DeepSeek Harness runtime is not running")),
      );
    }
    const id = this.nextId++;
    const frame =
      params === undefined
        ? { jsonrpc: "2.0", id, method }
        : { jsonrpc: "2.0", id, method, params };
    return new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(
        () => {
          this.pending.delete(id);
          reject(
            new Error(
              `${method} timed out after ${timeoutMs ?? this.launch.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS}ms`,
            ),
          );
        },
        timeoutMs ?? this.launch.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      );
      this.pending.set(id, { method, resolve, reject, timer });
      this.child?.stdin.write(`${JSON.stringify(frame)}\n`, (error) => {
        if (error === null || error === undefined) return;
        const entry = this.pending.get(id);
        if (entry === undefined) return;
        clearTimeout(entry.timer);
        this.pending.delete(id);
        reject(error);
      });
    });
  }

  /** Queue one prompt and return its durable message id. */
  async prompt(sessionId: string, contentBlocks: readonly unknown[]): Promise<DshPromptResult> {
    const result = await this.request("session/prompt", { sessionId, contentBlocks });
    if (!isRecord(result) || typeof result.messageId !== "string") {
      throw new Error(`session/prompt returned no message id: ${JSON.stringify(result)}`);
    }
    return { messageId: result.messageId };
  }

  /** Cancel one session's active work. */
  async cancelSession(sessionId: string): Promise<DshCancelResult> {
    const result = await this.request("session/cancel", { sessionId });
    if (!isRecord(result) || typeof result.cancelled !== "boolean") {
      throw new Error(`session/cancel returned no settlement: ${JSON.stringify(result)}`);
    }
    return { cancelled: result.cancelled };
  }

  /** Close one session and dispose its live agent. */
  async closeSession(sessionId: string): Promise<DshCloseResult> {
    const result = await this.request("session/close", { sessionId });
    if (!isRecord(result) || typeof result.closed !== "boolean") {
      throw new Error(`session/close returned no settlement: ${JSON.stringify(result)}`);
    }
    return { closed: result.closed };
  }

  /** Cooperative `shutdown` request, then the dispose ladder. Idempotent. */
  async dispose(): Promise<void> {
    if (this.disposing) return;
    this.disposing = true;
    if (this.child !== undefined && !this.closed) {
      try {
        await this.request("shutdown", undefined, 1_000);
      } catch {
        // The ladder below reaps the process regardless.
      }
    }
    await this.killLadder();
    this.reader?.close();
    this.reader = undefined;
    this.child = undefined;
    this.closed = true;
    this.disposing = false;
  }

  private handleLine(line: string): void {
    if (line.trim().length === 0) return;
    let frame: {
      id?: number;
      method?: string;
      params?: unknown;
      result?: unknown;
      error?: unknown;
    };
    try {
      frame = JSON.parse(line) as typeof frame;
    } catch {
      return; // Malformed frames are ignored, mirroring the wire transport.
    }
    if (frame.method !== undefined && frame.id === undefined) {
      if (
        (frame.method === "session.event" || frame.method === "session.status") &&
        isRecord(frame.params)
      ) {
        this.notificationCb?.({
          method: frame.method,
          params: frame.params as unknown as DshSessionEventNotification &
            DshSessionStatusNotification,
        });
      }
      return;
    }
    if (frame.id === undefined) return;
    const entry = this.pending.get(frame.id);
    if (entry === undefined) return;
    clearTimeout(entry.timer);
    this.pending.delete(frame.id);
    if (frame.error !== undefined) {
      entry.reject(new DshRuntimeRequestError(entry.method, frame.error));
      return;
    }
    entry.resolve(frame.result);
  }

  private failAll(error: Error): void {
    for (const [, entry] of this.pending) {
      clearTimeout(entry.timer);
      entry.reject(error);
    }
    this.pending.clear();
  }

  private transportError(cause: Error): DshRuntimeError {
    return new DshRuntimeError(cause.message, this.exitCode, this.stderrTail.join("\n"));
  }

  private async killLadder(): Promise<void> {
    const child = this.child;
    if (child === undefined || child.exitCode !== null || child.killed) return;
    child.stdin.end();
    await settleGrace(1_000);
    if (child.exitCode !== null) return;
    child.kill("SIGTERM");
    await settleGrace(2_000);
    if (child.exitCode !== null) return;
    child.kill("SIGKILL");
    await settleGrace(1_000);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function settleGrace(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
