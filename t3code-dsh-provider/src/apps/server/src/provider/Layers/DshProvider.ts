/**
 * DshProvider — snapshot and health probe for the DeepSeek Harness provider.
 *
 * The probe runs `dsh --version` through the CLI path and treats any launch
 * of the SDK runtime binary (which prints its usage contract when invoked
 * without a config) as installation evidence. There is no account/auth
 * concept on the wire — credentials belong to the runtime's own environment —
 * so auth always reports `unknown`.
 *
 * @module provider/Layers/DshProvider
 */

import type { DshSettings, ModelCapabilities, ServerProviderModel } from "@t3tools/contracts";
import { createModelCapabilities } from "@t3tools/shared/model";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import { collectStreamAsString } from "../providerSnapshot.ts";
import {
  buildServerProvider,
  parseGenericCliVersion,
  providerModelsFromSettings,
  type ServerProviderDraft,
} from "../providerSnapshot.ts";

const DSH_PRESENTATION = {
  displayName: "DeepSeek Harness",
  showInteractionModeToggle: false,
} as const;

const EMPTY_CAPABILITIES: ModelCapabilities = createModelCapabilities({
  optionDescriptors: [],
});

/**
 * The models the DeepSeek adapter ships routes for. The wire carries no model
 * catalog — the runtime accepts whatever model name a session names — so this
 * list is the shipped default rather than a probe result, and a deployment
 * running other names adds them as custom models.
 */
const DSH_BUILT_IN_MODELS: ReadonlyArray<ServerProviderModel> = [
  {
    slug: "deepseek-v4-pro",
    name: "DeepSeek V4 Pro",
    isCustom: false,
    capabilities: EMPTY_CAPABILITIES,
  },
  {
    slug: "deepseek-v4-flash",
    name: "DeepSeek V4 Flash",
    isCustom: false,
    capabilities: EMPTY_CAPABILITIES,
  },
];

interface DshProbeResult {
  readonly stdout: string;
  readonly stderr: string;
  readonly code: number;
}

/** Run one bounded command and collect its streams. Requires `ChildProcessSpawner`. */
const runProbe = (binaryPath: string, args: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const child = yield* spawner.spawn(
      ChildProcess.make(binaryPath, [...args], { extendEnv: true }),
    );
    const [stdout, stderr, code] = yield* Effect.all(
      [collectStreamAsString(child.stdout), collectStreamAsString(child.stderr), child.exitCode],
      { concurrency: "unbounded" },
    );
    return { stdout, stderr, code: Number(code) } satisfies DshProbeResult;
  }).pipe(Effect.scoped);

export const makePendingDshProvider = (settings: DshSettings): Effect.Effect<ServerProviderDraft> =>
  Effect.gen(function* () {
    const checkedAt = yield* Effect.map(DateTime.now, DateTime.formatIso);
    const models = providerModelsFromSettings(
      DSH_BUILT_IN_MODELS,
      settings.customModels,
      EMPTY_CAPABILITIES,
    );
    if (!settings.enabled) {
      return buildServerProvider({
        presentation: DSH_PRESENTATION,
        enabled: false,
        checkedAt,
        models,
        probe: {
          installed: false,
          version: null,
          status: "warning",
          auth: { status: "unknown" },
          message: "DeepSeek Harness is disabled in T3 Code settings.",
        },
      });
    }
    return buildServerProvider({
      presentation: DSH_PRESENTATION,
      enabled: true,
      checkedAt,
      models,
      probe: {
        installed: false,
        version: null,
        status: "warning",
        auth: { status: "unknown" },
        message: "DeepSeek Harness provider status has not been checked in this session yet.",
      },
    });
  });

export const checkDshProviderStatus = (
  settings: DshSettings,
): Effect.Effect<ServerProviderDraft, never, ChildProcessSpawner.ChildProcessSpawner> =>
  Effect.gen(function* () {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const customModels = settings.customModels;
    const models = providerModelsFromSettings(
      DSH_BUILT_IN_MODELS,
      customModels,
      EMPTY_CAPABILITIES,
    );

    if (!settings.enabled) {
      return buildServerProvider({
        presentation: DSH_PRESENTATION,
        enabled: false,
        checkedAt,
        models,
        probe: {
          installed: false,
          version: null,
          status: "warning",
          auth: { status: "unknown" },
          message: "DeepSeek Harness is disabled in T3 Code settings.",
        },
      });
    }

    // CLI version probe: `dsh --version`.
    let version: string | null = null;
    const versionExit = yield* Effect.exit(runProbe(settings.cliPath, ["--version"]));
    if (versionExit._tag === "Success") {
      version = parseGenericCliVersion(versionExit.value.stdout) ?? null;
    }

    // Runtime probe: launching the runtime without a config prints its usage
    // contract (non-zero exit). Any launch is evidence the binary exists.
    const runtimeExit = yield* Effect.exit(runProbe(settings.binaryPath, []));
    if (runtimeExit._tag === "Failure") {
      const detail =
        runtimeExit.cause instanceof Error ? runtimeExit.cause.message : String(runtimeExit.cause);
      const lower = detail.toLowerCase();
      const installed = !(lower.includes("enoent") || lower.includes("notfound"));
      return buildServerProvider({
        presentation: DSH_PRESENTATION,
        enabled: true,
        checkedAt,
        models,
        probe: {
          installed,
          version,
          status: installed ? "warning" : "error",
          auth: { status: "unknown" },
          message: installed
            ? `DeepSeek Harness runtime probe failed: ${detail}`
            : "DeepSeek Harness runtime (`dsh-jsonrpc-agent`) is not installed or not on PATH.",
        },
      });
    }

    return buildServerProvider({
      presentation: DSH_PRESENTATION,
      enabled: true,
      checkedAt,
      models,
      probe: {
        installed: true,
        version,
        status: "ready",
        auth: { status: "unknown" },
        ...(settings.cordisConfigPath.trim().length === 0
          ? {
              message:
                "Runtime found. Configure the cordis config path in settings to run sessions.",
            }
          : {}),
      },
    });
  });
