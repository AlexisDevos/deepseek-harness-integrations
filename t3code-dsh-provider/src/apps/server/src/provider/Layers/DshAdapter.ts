/**
 * DshAdapter — T3 Code `ProviderAdapterShape` over the DeepSeek Harness SDK
 * wire (`DshRuntime`).
 *
 * One runtime subprocess per workspace cwd (the wire `initialize.cwd` is
 * shared by every session of a runtime), many wire sessions per runtime.
 * `session.event` notifications map into the canonical `ProviderRuntimeEvent`
 * stream; `session/cancel` backs `interruptTurn`, `session/close` backs
 * `stopSession`. Approval answers and thread rollback are not on the wire and
 * fail with `ProviderAdapterValidationError` (see Known Limitations in
 * `docs/internals/glossary.md` for the dsh coupling).
 *
 * Runtimes are reference-counted per cwd (one ref per live session) and
 * disposed once their last session closes; `ensureRuntime` single-flights
 * concurrent spawns for the same cwd through an in-flight creation map so
 * two racing `startSession` calls share one subprocess instead of leaking
 * one. Each runtime's process cwd is the workspace cwd, and its
 * `DSH_SESSION_ROOT` is pinned to a T3-owned directory under
 * `ServerConfig.stateDir` so the runtime's session logs never land in the
 * workspace or the server's own cwd. Notifications from a runtime are
 * queued and drained by one serial fiber so consumers see them in wire
 * order.
 *
 * @module provider/Layers/DshAdapter
 */

import * as NodeCrypto from "node:crypto";

import {
  EventId,
  type DshSettings,
  ProviderDriverKind,
  type ProviderRuntimeEvent,
  ProviderInstanceId,
  type ProviderSession,
  type ProviderTurnStartResult,
  RuntimeItemId,
  type ThreadId,
  TurnId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import { ServerConfig } from "../../config.ts";
import {
  ProviderAdapterProcessError,
  ProviderAdapterSessionClosedError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import type { ProviderAdapterShape, ProviderThreadSnapshot } from "../Services/ProviderAdapter.ts";
import {
  DshRuntime,
  DshRuntimeError,
  isMethodNotFound,
  type DshRuntimeNotification,
} from "./DshRuntime.ts";

const PROVIDER = ProviderDriverKind.make("dsh");

/** The adapter contract, instantiated with this adapter's error union. */
type DshAdapterShape = ProviderAdapterShape<ProviderAdapterError>;

export interface DshAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly settings: DshSettings;
  readonly environment?: NodeJS.ProcessEnv;
}

interface DshSessionState {
  readonly threadId: ThreadId;
  /** Wire session id minted for this thread. */
  readonly wireSessionId: string;
  status: "connecting" | "ready" | "running" | "error" | "closed";
  readonly cwd: string;
  readonly model?: string;
  readonly createdAt: string;
  updatedAt: string;
  activeTurnId: TurnId | undefined;
  readonly items: Array<{ turnId: TurnId; itemId: string; itemType: string; title?: string }>;
}

/** A wire session event, normalized from `session.event`. */
interface DshWireEvent {
  readonly type: string;
  readonly data: {
    turn?: number;
    reason?: { kind?: string; error?: { code?: string; message?: string } };
    chunk?: { type?: string; text?: string };
    message?: { content?: Array<{ type?: string; text?: string }> };
    callId?: string;
    name?: string;
  };
}

/** One runtime subprocess plus the bookkeeping needed to share and reclaim it. */
interface DshRuntimeEntry {
  readonly runtime: DshRuntime;
  /** Serially drains this runtime's notifications; interrupted on disposal. */
  readonly notificationFiber: Fiber.Fiber<void>;
  /** Live sessions pinned to this runtime; disposed once it reaches zero. */
  refCount: number;
}

/** Preserve `DshRuntimeError`'s exit code / stderr tail — the useful diagnostic. */
function describeRuntimeFailure(error: unknown): string {
  if (error instanceof DshRuntimeError) {
    const parts = [error.message];
    if (error.exitCode !== null) parts.push(`exitCode=${error.exitCode}`);
    if (error.stderrTail.length > 0) parts.push(`stderr: ${error.stderrTail}`);
    return parts.join(" — ");
  }
  return error instanceof Error ? error.message : String(error);
}

export const makeDshAdapter = Effect.fn("makeDshAdapter")(function* (options: DshAdapterOptions) {
  const runtimeEvents = yield* Queue.unbounded<ProviderRuntimeEvent>();
  const sessions = new Map<ThreadId, DshSessionState>();
  const runtimes = new Map<string, DshRuntimeEntry>();
  /** In-flight `ensureRuntime` creations, so concurrent callers for one cwd share a spawn. */
  const runtimeCreations = new Map<
    string,
    Deferred.Deferred<DshRuntimeEntry, ProviderAdapterProcessError | ProviderAdapterValidationError>
  >();

  const serverConfig = yield* ServerConfig;
  const path = yield* Path.Path;
  const fileSystem = yield* FileSystem.FileSystem;
  // A T3-owned directory, never the workspace or the server's own cwd:
  // `DshRuntimeLaunch.cwd` is set to the workspace so relative tool paths
  // resolve there, so the session store needs its own explicit anchor.
  const sessionRoot = path.join(
    serverConfig.stateDir,
    "provider-runtime",
    "dsh",
    options.instanceId,
  );
  yield* fileSystem.makeDirectory(sessionRoot, { recursive: true }).pipe(Effect.ignore);

  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);

  /** Fresh wire session id, mirroring the SDK client's id shape. */
  const mintWireSessionId = Effect.sync(
    () => `session-${NodeCrypto.randomUUID().replaceAll("-", "")}`,
  );

  const runtimeForCwd = (cwd: string): DshRuntime | undefined => runtimes.get(cwd)?.runtime;

  /** Spawn one runtime for `cwd` and start its serial notification drain. Never single-flighted itself — callers go through `ensureRuntime`. */
  const createRuntimeEntry = Effect.fn("createDshRuntimeEntry")(function* (cwd: string) {
    const cordisConfigPath = options.settings.cordisConfigPath.trim();
    if (cordisConfigPath.length === 0) {
      return yield* new ProviderAdapterValidationError({
        provider: PROVIDER,
        operation: "startSession",
        issue: "cordisConfigPath is required to boot the DeepSeek Harness runtime.",
      });
    }
    const notificationQueue = yield* Queue.unbounded<DshRuntimeNotification>();
    const runtime = new DshRuntime({
      command: options.settings.binaryPath,
      args: [cordisConfigPath],
      cwd,
      env: {
        ...options.environment,
        DSH_SESSION_ROOT: options.environment?.DSH_SESSION_ROOT ?? sessionRoot,
      },
      initialize: {
        cwd,
        provider: options.settings.provider.trim() || "deepseek-official",
        model: options.settings.model.trim() || "deepseek-v4-flash",
      },
    });
    // Synchronous and outside any Effect fiber: just hand the notification to
    // the queue. The serial drain fiber below is what actually runs
    // `handleWireNotification`, so ordering is guaranteed by the queue, not
    // by this callback racing `Effect.runPromise` calls against each other.
    runtime.onNotification((notification) => {
      Queue.offerUnsafe(notificationQueue, notification);
    });
    yield* Effect.tryPromise({
      try: () => runtime.start(),
      catch: (cause) =>
        new ProviderAdapterProcessError({
          provider: PROVIDER,
          threadId: "<runtime>",
          detail: `Failed to start the DeepSeek Harness runtime: ${describeRuntimeFailure(cause)}`,
          cause,
        }),
    }).pipe(
      // A failed `initialize` handshake (as opposed to a failed spawn) can
      // leave the child process alive with nothing tracking it — make sure a
      // start failure never leaks the subprocess.
      Effect.tapError(() => Effect.promise(() => runtime.dispose()).pipe(Effect.ignore)),
    );
    // `handleWireNotification` cannot fail (its only effects are `DateTime.now`
    // and `Queue.offer` against an unbounded queue), so the drain never needs
    // an error branch — only interruption via `releaseRuntime`/`stopAll`.
    const notificationFiber = yield* Stream.fromQueue(notificationQueue).pipe(
      Stream.mapEffect(handleWireNotification),
      Stream.runDrain,
      Effect.forkChild,
    );
    return { runtime, notificationFiber, refCount: 0 } satisfies DshRuntimeEntry;
  });

  /** Fetch (or spawn) the runtime for `cwd`, adding one ref on the caller's behalf. */
  const ensureRuntime = Effect.fn("ensureDshRuntime")(function* (cwd: string) {
    const existing = runtimes.get(cwd);
    if (existing !== undefined && !existing.runtime.isClosed) {
      existing.refCount++;
      return existing.runtime;
    }
    const inFlight = runtimeCreations.get(cwd);
    if (inFlight !== undefined) {
      const entry = yield* Deferred.await(inFlight);
      entry.refCount++;
      return entry.runtime;
    }
    const deferred = yield* Deferred.make<
      DshRuntimeEntry,
      ProviderAdapterProcessError | ProviderAdapterValidationError
    >();
    runtimeCreations.set(cwd, deferred);
    const result = yield* createRuntimeEntry(cwd).pipe(Effect.exit);
    runtimeCreations.delete(cwd);
    if (result._tag === "Failure") {
      yield* Deferred.failCause(deferred, result.cause);
      return yield* Effect.failCause(result.cause);
    }
    const entry = result.value;
    entry.refCount = 1;
    runtimes.set(cwd, entry);
    yield* Deferred.succeed(deferred, entry);
    return entry.runtime;
  });

  /** Drop the caller's ref; disposes the runtime once it reaches zero. */
  const releaseRuntime = Effect.fn("releaseDshRuntime")(function* (cwd: string) {
    const entry = runtimes.get(cwd);
    if (entry === undefined) return;
    entry.refCount--;
    if (entry.refCount > 0) return;
    runtimes.delete(cwd);
    yield* Fiber.interrupt(entry.notificationFiber);
    yield* Effect.promise(() => entry.runtime.dispose()).pipe(Effect.ignore);
  });

  const sessionStateOrFail = (
    threadId: ThreadId,
  ): Effect.Effect<
    DshSessionState,
    ProviderAdapterSessionNotFoundError | ProviderAdapterSessionClosedError
  > => {
    const state = sessions.get(threadId);
    if (state === undefined) {
      return Effect.fail(new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId }));
    }
    if (state.status === "closed") {
      return Effect.fail(new ProviderAdapterSessionClosedError({ provider: PROVIDER, threadId }));
    }
    return Effect.succeed(state);
  };

  const wireEventData = (notification: DshRuntimeNotification): DshWireEvent | undefined => {
    if (notification.method !== "session.event") return undefined;
    const event = notification.params.event as { type?: unknown; data?: unknown };
    if (event === null || typeof event !== "object") return undefined;
    if (typeof event.type !== "string") return undefined;
    const data = (event.data ?? {}) as DshWireEvent["data"];
    return { type: event.type, data };
  };

  const threadIdForWireSession = (wireSessionId: string): ThreadId | undefined => {
    for (const [threadId, state] of sessions) {
      if (state.wireSessionId === wireSessionId) return threadId;
    }
    return undefined;
  };

  /** Turn the raw `session.event` notification into canonical runtime events. */
  const mapWireEvent = (
    notification: DshRuntimeNotification,
    createdAt: string,
  ): ProviderRuntimeEvent[] => {
    const wire = wireEventData(notification);
    if (wire === undefined) return [];
    const threadId = threadIdForWireSession(notification.params.sessionId);
    if (threadId === undefined) return [];
    const state = sessions.get(threadId);
    if (state === undefined) return [];
    const turnId = state.activeTurnId;
    const base = {
      eventId: EventId.make(NodeCrypto.randomUUID()),
      provider: PROVIDER,
      providerInstanceId: options.instanceId,
      threadId,
      createdAt,
      ...(turnId === undefined ? {} : { turnId }),
    };
    switch (wire.type) {
      case "turn/end": {
        const kind = wire.data.reason?.kind ?? "completed";
        const stateMap: Record<string, "completed" | "failed" | "interrupted" | "cancelled"> = {
          completed: "completed",
          aborted: "cancelled",
          blocked: "interrupted",
          error: "failed",
        };
        return [
          {
            ...base,
            type: "turn.completed" as const,
            payload: {
              state: stateMap[kind] ?? "completed",
              ...(kind === "max-tokens" || kind === "error" ? { stopReason: kind } : {}),
              ...(wire.data.reason?.error?.message
                ? { errorMessage: wire.data.reason.error.message }
                : {}),
            },
          },
        ];
      }
      case "assistant/chunk": {
        if (wire.data.chunk?.type !== "text-delta") return [];
        const text = wire.data.chunk.text ?? "";
        if (text.length === 0) return [];
        return [
          {
            ...base,
            type: "content.delta" as const,
            payload: { streamKind: "assistant_text" as const, delta: text },
          },
        ];
      }
      case "assistant/message": {
        const events: ProviderRuntimeEvent[] = [];
        for (const block of wire.data.message?.content ?? []) {
          if (block.type !== "text" || (block.text ?? "").length === 0) continue;
          events.push({
            ...base,
            type: "item.completed" as const,
            payload: {
              itemType: "assistant_message" as const,
              status: "completed" as const,
              title: "Assistant message",
              detail: block.text,
            },
          });
        }
        return events;
      }
      case "tool/call": {
        const itemId = wire.data.callId ?? NodeCrypto.randomUUID();
        return [
          {
            ...base,
            itemId: RuntimeItemId.make(itemId),
            type: "item.started" as const,
            payload: {
              itemType: "dynamic_tool_call" as const,
              status: "inProgress" as const,
              ...(wire.data.name ? { title: wire.data.name } : {}),
            },
          },
        ];
      }
      case "tool/result": {
        const itemId = wire.data.callId ?? NodeCrypto.randomUUID();
        return [
          {
            ...base,
            itemId: RuntimeItemId.make(itemId),
            type: "item.completed" as const,
            payload: {
              itemType: "dynamic_tool_call" as const,
              status: "completed" as const,
              ...(wire.data.name ? { title: wire.data.name } : {}),
            },
          },
        ];
      }
      default:
        return [];
    }
  };

  const handleWireNotification = Effect.fn("handleDshWireNotification")(function* (
    notification: DshRuntimeNotification,
  ) {
    const threadId = threadIdForWireSession(notification.params.sessionId);
    if (threadId === undefined) return;
    const state = sessions.get(threadId);
    if (state === undefined) return;

    if (notification.method === "session.status") {
      if (state.status !== "closed") {
        state.status = notification.params.status === "running" ? "running" : "ready";
        state.updatedAt = yield* nowIso;
      }
      return;
    }

    const wire = wireEventData(notification);
    if (wire === undefined) return;
    if (
      wire.type === "tool/call" ||
      wire.type === "tool/result" ||
      wire.type === "assistant/message"
    ) {
      const turnId = state.activeTurnId ?? TurnId.make(NodeCrypto.randomUUID());
      const itemId = wire.data.callId ?? NodeCrypto.randomUUID();
      state.items.push({
        turnId,
        itemId,
        itemType: wire.type === "assistant/message" ? "assistant_message" : "dynamic_tool_call",
        ...(wire.data.name ? { title: wire.data.name } : {}),
      });
    }
    if (wire.type === "turn/end") {
      state.activeTurnId = undefined;
      state.status = "ready";
      state.updatedAt = yield* nowIso;
    }

    const createdAt = yield* nowIso;
    for (const event of mapWireEvent(notification, createdAt)) {
      yield* Queue.offer(runtimeEvents, event);
    }
  });

  const startSession: DshAdapterShape["startSession"] = (input) =>
    Effect.gen(function* () {
      if (input.provider !== undefined && input.provider !== PROVIDER) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: `Expected provider '${PROVIDER}' but received '${input.provider}'.`,
        });
      }
      const existing = sessions.get(input.threadId);
      if (existing !== undefined && existing.status !== "closed") {
        yield* stopSessionInternal(input.threadId);
      }
      const cwd = input.cwd ?? process.cwd();
      const runtime = yield* ensureRuntime(cwd);
      if (runtime.isClosed) {
        return yield* new ProviderAdapterProcessError({
          provider: PROVIDER,
          threadId: input.threadId,
          detail: "The DeepSeek Harness runtime is closed.",
        });
      }
      const wireSessionId = yield* mintWireSessionId;
      const createdAt = yield* nowIso;
      const state: DshSessionState = {
        threadId: input.threadId,
        wireSessionId,
        status: "ready",
        cwd,
        ...(input.modelSelection?.model ? { model: input.modelSelection.model } : {}),
        createdAt,
        updatedAt: createdAt,
        activeTurnId: undefined,
        items: [],
      };
      sessions.set(input.threadId, state);
      yield* Queue.offer(runtimeEvents, {
        eventId: EventId.make(NodeCrypto.randomUUID()),
        provider: PROVIDER,
        providerInstanceId: options.instanceId,
        threadId: input.threadId,
        createdAt,
        type: "thread.started" as const,
        payload: { providerThreadId: wireSessionId },
      });
      return {
        provider: PROVIDER,
        providerInstanceId: options.instanceId,
        status: "ready" as const,
        runtimeMode: input.runtimeMode,
        cwd,
        ...(state.model === undefined ? {} : { model: state.model }),
        threadId: input.threadId,
        createdAt,
        updatedAt: createdAt,
      } satisfies ProviderSession;
    });

  const sendTurn: DshAdapterShape["sendTurn"] = (input) =>
    Effect.gen(function* () {
      const state = yield* sessionStateOrFail(input.threadId);
      if ((input.attachments?.length ?? 0) > 0) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: "Attachments are not supported on the DeepSeek Harness wire.",
        });
      }
      const runtime = runtimeForCwd(state.cwd);
      if (runtime === undefined || runtime.isClosed) {
        return yield* new ProviderAdapterProcessError({
          provider: PROVIDER,
          threadId: input.threadId,
          detail: "The DeepSeek Harness runtime is not running.",
        });
      }
      const turnId = TurnId.make(NodeCrypto.randomUUID());
      state.activeTurnId = turnId;
      state.status = "running";
      state.updatedAt = yield* nowIso;
      const text = input.input ?? "";
      // Publish the turn start BEFORE the prompt round-trip: the wire's own
      // turn/end (and any streaming events) arrives while `runtime.prompt`
      // is pending, and consumers must observe started → deltas → completed
      // in queue order.
      yield* Queue.offer(runtimeEvents, {
        eventId: EventId.make(NodeCrypto.randomUUID()),
        provider: PROVIDER,
        providerInstanceId: options.instanceId,
        threadId: input.threadId,
        createdAt: yield* nowIso,
        turnId,
        type: "turn.started" as const,
        payload: {},
      });
      yield* Effect.tryPromise({
        try: () => runtime.prompt(state.wireSessionId, [{ type: "text", text }]),
        catch: (cause) => {
          state.activeTurnId = undefined;
          state.status = "error";
          return new ProviderAdapterProcessError({
            provider: PROVIDER,
            threadId: input.threadId,
            detail: describeRuntimeFailure(cause),
            cause,
          });
        },
      });
      return { threadId: input.threadId, turnId } satisfies ProviderTurnStartResult;
    });

  const interruptTurn: DshAdapterShape["interruptTurn"] = (threadId) =>
    Effect.gen(function* () {
      const state = yield* sessionStateOrFail(threadId);
      const runtime = runtimeForCwd(state.cwd);
      if (runtime === undefined || runtime.isClosed) return;
      yield* Effect.tryPromise({
        try: () => runtime.cancelSession(state.wireSessionId),
        // `session/cancel` postdates the first SDK runtimes, so a runtime older
        // than the method answers `method not found` rather than cancelling.
        // That is a capability gap, not a failed cancellation — report it as
        // one, so the message names the remedy instead of leaking a JSON-RPC
        // error object. `stopSession` needs no such branch: it already falls
        // back to local teardown when `session/close` is unavailable.
        catch: (cause) =>
          isMethodNotFound(cause)
            ? new ProviderAdapterValidationError({
                provider: PROVIDER,
                operation: "interruptTurn",
                issue:
                  "This DeepSeek Harness runtime does not serve `session/cancel`. Update the runtime to a build that implements it, or stop the session instead.",
              })
            : new ProviderAdapterProcessError({
                provider: PROVIDER,
                threadId,
                detail: describeRuntimeFailure(cause),
                cause,
              }),
      });
    });

  const stopSessionInternal = (
    threadId: ThreadId,
  ): Effect.Effect<void, ProviderAdapterProcessError> =>
    Effect.gen(function* () {
      const state = sessions.get(threadId);
      if (state === undefined) return;
      state.status = "closed";
      state.updatedAt = yield* nowIso;
      const runtime = runtimeForCwd(state.cwd);
      if (runtime !== undefined && !runtime.isClosed) {
        yield* Effect.promise(() =>
          runtime.closeSession(state.wireSessionId).then(() => undefined),
        ).pipe(Effect.ignore);
      }
      sessions.delete(threadId);
      yield* releaseRuntime(state.cwd);
    });

  const stopSession: DshAdapterShape["stopSession"] = (threadId) =>
    Effect.gen(function* () {
      yield* sessionStateOrFail(threadId);
      yield* stopSessionInternal(threadId);
    });

  const respondToRequest: DshAdapterShape["respondToRequest"] = () =>
    Effect.fail(
      new ProviderAdapterValidationError({
        provider: PROVIDER,
        operation: "respondToRequest",
        issue:
          "Approval answers are not on the DeepSeek Harness SDK wire; configure the policy in the runtime cordis.yml.",
      }),
    );

  const respondToUserInput: DshAdapterShape["respondToUserInput"] = () =>
    Effect.fail(
      new ProviderAdapterValidationError({
        provider: PROVIDER,
        operation: "respondToUserInput",
        issue: "Structured user-input answers are not on the DeepSeek Harness SDK wire.",
      }),
    );

  const listSessions = (): Effect.Effect<ReadonlyArray<ProviderSession>> =>
    Effect.sync(() => {
      const out: ProviderSession[] = [];
      for (const state of sessions.values()) {
        out.push({
          provider: PROVIDER,
          providerInstanceId: options.instanceId,
          status: state.status,
          runtimeMode: "auto",
          cwd: state.cwd,
          ...(state.model === undefined ? {} : { model: state.model }),
          threadId: state.threadId,
          createdAt: state.createdAt,
          updatedAt: state.updatedAt,
        });
      }
      return out;
    });

  const hasSession = (threadId: ThreadId): Effect.Effect<boolean> =>
    Effect.sync(() => sessions.has(threadId));

  const readThread: DshAdapterShape["readThread"] = (threadId) =>
    Effect.gen(function* () {
      const state = yield* sessionStateOrFail(threadId);
      const byTurn = new Map<string, { id: TurnId; items: unknown[] }>();
      for (const item of state.items) {
        const key = item.turnId;
        let turn = byTurn.get(key);
        if (turn === undefined) {
          turn = { id: item.turnId, items: [] };
          byTurn.set(key, turn);
        }
        turn.items.push({
          itemId: item.itemId,
          itemType: item.itemType,
          ...(item.title === undefined ? {} : { title: item.title }),
        });
      }
      return {
        threadId,
        turns: [...byTurn.values()],
      } satisfies ProviderThreadSnapshot;
    });

  const rollbackThread: DshAdapterShape["rollbackThread"] = () =>
    Effect.fail(
      new ProviderAdapterValidationError({
        provider: PROVIDER,
        operation: "rollbackThread",
        issue: "Thread rollback is not on the DeepSeek Harness SDK wire.",
      }),
    );

  const stopAll: DshAdapterShape["stopAll"] = () =>
    Effect.gen(function* () {
      for (const threadId of sessions.keys()) {
        yield* stopSessionInternal(threadId);
      }
      // Sessions above release their own refs, which disposes most runtimes
      // already. Let any creation still racing settle before the sweep below,
      // so a runtime that finishes spawning after the last session closed
      // doesn't leak past `stopAll`.
      for (const deferred of runtimeCreations.values()) {
        yield* Deferred.await(deferred).pipe(Effect.ignore);
      }
      for (const entry of runtimes.values()) {
        yield* Fiber.interrupt(entry.notificationFiber).pipe(Effect.ignore);
        yield* Effect.promise(() => entry.runtime.dispose()).pipe(Effect.ignore);
      }
      runtimes.clear();
    });

  return {
    provider: PROVIDER,
    capabilities: {
      sessionModelSwitch: "unsupported" as const,
    },
    startSession,
    sendTurn,
    interruptTurn,
    respondToRequest,
    respondToUserInput,
    stopSession,
    listSessions,
    hasSession,
    readThread,
    rollbackThread,
    stopAll,
    get streamEvents() {
      return Stream.fromQueue(runtimeEvents);
    },
  } satisfies DshAdapterShape;
});
