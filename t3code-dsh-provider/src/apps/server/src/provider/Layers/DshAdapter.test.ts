// @effect-diagnostics nodeBuiltinImport:off
/**
 * DshAdapter tests — the adapter against a real scripted runtime subprocess
 * (`fake-dsh-runtime.ts`). The only faked boundary is the model-owning
 * runtime itself: the adapter's spawn, wire parsing, event mapping, cancel,
 * and close paths all run for real.
 */

import * as NodeAssert from "node:assert/strict";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import {
  ApprovalRequestId,
  DshSettings,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderRuntimeEvent,
  ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { ServerConfig } from "../../config.ts";
import {
  ProviderAdapterProcessError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import type { ProviderAdapterShape } from "../Services/ProviderAdapter.ts";
import { makeDshAdapter } from "./DshAdapter.ts";

const fakeRuntime = NodeURL.fileURLToPath(new URL("./fake-dsh-runtime.ts", import.meta.url));

const INSTANCE_ID = ProviderInstanceId.make("dsh_test");

type DshAdapter = ProviderAdapterShape<ProviderAdapterError>;

const isProviderAdapterValidationError = Schema.is(ProviderAdapterValidationError);
const isProviderAdapterProcessError = Schema.is(ProviderAdapterProcessError);

const settings: DshSettings = {
  enabled: true,
  binaryPath: process.execPath,
  cliPath: process.execPath,
  cordisConfigPath: fakeRuntime,
  provider: "deepseek-official",
  model: "deepseek-v4-flash",
  customModels: [],
} as DshSettings;

const threadId = (value: string): ThreadId => ThreadId.make(value);

const dshAdapterTestLayer = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3code-dsh-adapter-test-",
}).pipe(Layer.provideMerge(NodeServices.layer));

const makeTestAdapter = (options?: {
  readonly settings?: Partial<DshSettings>;
  readonly environment?: NodeJS.ProcessEnv;
}) =>
  makeDshAdapter({
    instanceId: INSTANCE_ID,
    settings: options?.settings === undefined ? settings : { ...settings, ...options.settings },
    ...(options?.environment === undefined ? {} : { environment: options.environment }),
  });

/** Drain canonical events up to and including the turn completion. */
function drainUntilTurnCompleted(
  adapter: DshAdapter,
): Effect.Effect<ReadonlyArray<ProviderRuntimeEvent>, never, Scope.Scope> {
  return Effect.gen(function* () {
    const pull = yield* Stream.toPull(adapter.streamEvents);
    const out: ProviderRuntimeEvent[] = [];
    while (true) {
      const chunk = yield* pull;
      for (const event of chunk) {
        out.push(event);
        if (event.type === "turn.completed") return out;
      }
    }
  }).pipe(
    Effect.scoped,
    Effect.timeout("10 seconds"),
    Effect.matchEffect({ onFailure: () => Effect.succeed([]), onSuccess: Effect.succeed }),
  );
}

it.layer(dshAdapterTestLayer)("DshAdapterLive", (it) => {
  it.effect(
    "starts a session, runs a turn, and streams canonical runtime events",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter();
        const session = yield* adapter.startSession({
          threadId: threadId("t1"),
          cwd: "/tmp",
          runtimeMode: "auto",
        });
        NodeAssert.equal(session.status, "ready");
        NodeAssert.equal(session.provider, ProviderDriverKind.make("dsh"));

        const drainFiber = yield* Effect.forkScoped(drainUntilTurnCompleted(adapter));

        const result = yield* adapter.sendTurn({ threadId: threadId("t1"), input: "hello" });
        NodeAssert.equal(result.threadId, "t1");

        const drained = yield* Fiber.join(drainFiber);
        const types = new Set(drained.map((event) => event.type));
        NodeAssert.ok(types.has("turn.started"));
        NodeAssert.ok(types.has("content.delta"));
        NodeAssert.ok(types.has("item.completed"));
        NodeAssert.ok(types.has("turn.completed"));
        NodeAssert.equal(yield* adapter.hasSession(threadId("t1")), true);

        yield* adapter.stopAll();
      }),
    { timeout: 30_000 },
  );

  it.effect(
    "cancels an active session through the wire",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter();
        yield* adapter.startSession({ threadId: threadId("t2"), cwd: "/tmp", runtimeMode: "auto" });
        yield* adapter.sendTurn({ threadId: threadId("t2"), input: "long work" });
        yield* adapter.interruptTurn(threadId("t2"));
        const sessions = yield* adapter.listSessions();
        NodeAssert.ok(sessions.some((session) => session.threadId === "t2"));
        yield* adapter.stopAll();
      }),
    { timeout: 30_000 },
  );

  it.effect(
    "stops a session and reports unknown threads",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter();
        yield* adapter.startSession({ threadId: threadId("t3"), cwd: "/tmp", runtimeMode: "auto" });
        yield* adapter.stopSession(threadId("t3"));
        NodeAssert.equal(yield* adapter.hasSession(threadId("t3")), false);
        const failure = yield* adapter
          .sendTurn({ threadId: threadId("t3"), input: "after close" })
          .pipe(Effect.flip);
        NodeAssert.ok(failure instanceof Error);
        yield* adapter.stopAll();
      }),
    { timeout: 30_000 },
  );

  it.effect(
    "rejects off-wire capabilities as validation errors",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter();
        const rollback = yield* adapter.rollbackThread(threadId("missing"), 1).pipe(Effect.flip);
        NodeAssert.ok(isProviderAdapterValidationError(rollback));
        const respond = yield* adapter
          .respondToRequest(threadId("missing"), ApprovalRequestId.make("req-1"), "accept")
          .pipe(Effect.flip);
        NodeAssert.ok(isProviderAdapterValidationError(respond));
        yield* adapter.stopAll();
      }),
    { timeout: 15_000 },
  );

  // Regression coverage for the try/catch-around-yield* bug: a rejected
  // `Effect.promise` used to surface as an unhandled defect (`Die`), never
  // reaching the adapter's declared `ProviderAdapterProcessError` channel
  // because a JS `catch` around a failing `yield*` never runs. These assert
  // on the `Exit`/`Cause` directly so a regression back to `Die` fails loudly
  // instead of the test merely observing "some error happened".
  it.effect(
    "surfaces a failed spawn as a typed ProviderAdapterProcessError, not a defect",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter({
          settings: { binaryPath: "/nonexistent/dsh-jsonrpc-agent" },
        });
        const exit = yield* Effect.exit(
          adapter.startSession({
            threadId: threadId("t-spawn-fail"),
            cwd: "/tmp",
            runtimeMode: "auto",
          }),
        );

        NodeAssert.equal(Exit.isFailure(exit), true);
        if (Exit.isFailure(exit)) {
          NodeAssert.equal(
            Cause.hasDies(exit.cause),
            false,
            "expected a typed failure, not a defect",
          );
          const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
          NodeAssert.ok(
            isProviderAdapterProcessError(error),
            `expected ProviderAdapterProcessError, got ${String(error)}`,
          );
        }

        yield* adapter.stopAll();
      }),
    { timeout: 15_000 },
  );

  it.effect(
    "surfaces a failed prompt as a typed ProviderAdapterProcessError, not a defect",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter({ environment: { FAKE_PROMPT_ERROR: "boom" } });
        yield* adapter.startSession({
          threadId: threadId("t-prompt-fail"),
          cwd: "/tmp",
          runtimeMode: "auto",
        });

        const exit = yield* Effect.exit(
          adapter.sendTurn({ threadId: threadId("t-prompt-fail"), input: "hello" }),
        );

        NodeAssert.equal(Exit.isFailure(exit), true);
        if (Exit.isFailure(exit)) {
          NodeAssert.equal(
            Cause.hasDies(exit.cause),
            false,
            "expected a typed failure, not a defect",
          );
          const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
          NodeAssert.ok(
            isProviderAdapterProcessError(error),
            `expected ProviderAdapterProcessError, got ${String(error)}`,
          );
        }

        yield* adapter.stopAll();
      }),
    { timeout: 15_000 },
  );

  it.effect(
    "reports a runtime without `session/cancel` as a capability gap, and still stops the session",
    () =>
      Effect.gen(function* () {
        const adapter = yield* makeTestAdapter({ environment: { FAKE_NO_CANCEL: "1" } });
        yield* adapter.startSession({
          threadId: threadId("t-no-cancel"),
          cwd: "/tmp",
          runtimeMode: "auto",
        });

        const exit = yield* Effect.exit(adapter.interruptTurn(threadId("t-no-cancel")));

        NodeAssert.equal(Exit.isFailure(exit), true);
        if (Exit.isFailure(exit)) {
          NodeAssert.equal(
            Cause.hasDies(exit.cause),
            false,
            "expected a typed failure, not a defect",
          );
          const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
          NodeAssert.ok(
            isProviderAdapterValidationError(error),
            `expected the absent method to read as a capability gap, got ${String(error)}`,
          );
        }

        // Teardown must not depend on the cancel method existing.
        yield* adapter.stopSession(threadId("t-no-cancel"));
        NodeAssert.equal(yield* adapter.hasSession(threadId("t-no-cancel")), false);

        yield* adapter.stopAll();
      }),
    { timeout: 15_000 },
  );
});
