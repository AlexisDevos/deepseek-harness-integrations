// @effect-diagnostics preferSchemaOverJson:off
/**
 * DshTextGeneration — commit/PR/branch/title generation through the
 * DeepSeek Harness headless CLI (`dsh --profile headless "<prompt>"`).
 *
 * Each operation is a one-shot subprocess run: the prompt asks for a JSON
 * object, the final assistant text is parsed with `extractJsonObject` +
 * `JSON.parse`, and the sanitizers shape the result. Attachments are not
 * supported by the headless CLI and are ignored.
 *
 * @module textGeneration/DshTextGeneration
 */

import { TextGenerationError, type ChatAttachment, type DshSettings } from "@t3tools/contracts";
import { extractJsonObject } from "@t3tools/shared/schemaJson";
import { sanitizeBranchFragment, sanitizeFeatureBranchName } from "@t3tools/shared/git";
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import { collectStreamAsString } from "../provider/providerSnapshot.ts";
import {
  buildBranchNamePrompt,
  buildCommitMessagePrompt,
  buildPrContentPrompt,
  buildThreadTitlePrompt,
} from "./TextGenerationPrompts.ts";
import * as TextGeneration from "./TextGeneration.ts";
import {
  sanitizeCommitSubject,
  sanitizePrTitle,
  sanitizeThreadTitle,
} from "./TextGenerationUtils.ts";

interface RunHeadlessInput {
  readonly operation: TextGeneration.TextGenerationOp;
  readonly cwd: string;
  readonly prompt: string;
}

/** Read a string field from the parsed object, empty on absence. */
function fieldOf(object: Record<string, unknown>, key: string): string {
  const value = object[key];
  return typeof value === "string" ? value : "";
}

/**
 * Build the one-shot text generation service. The spawner is captured here so
 * the returned service methods carry no Effect requirements.
 */
export const makeDshTextGeneration = Effect.fn("makeDshTextGeneration")(function* (
  settings: DshSettings,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  /** Run one headless task and return its final assistant text. */
  const runHeadless = (input: RunHeadlessInput) =>
    Effect.gen(function* () {
      const child = yield* spawner.spawn(
        ChildProcess.make(settings.cliPath, ["--profile", "headless", input.prompt], {
          cwd: input.cwd,
          extendEnv: true,
        }),
      );
      const [stdout, stderr, code] = yield* Effect.all(
        [collectStreamAsString(child.stdout), collectStreamAsString(child.stderr), child.exitCode],
        { concurrency: "unbounded" },
      );
      if (Number(code) !== 0) {
        return yield* new TextGenerationError({
          operation: input.operation,
          detail: stderr.trim().length > 0 ? stderr.trim() : `dsh exited with code ${code}.`,
        });
      }
      return stdout.trim();
    }).pipe(
      Effect.scoped,
      Effect.mapError(
        (cause) =>
          new TextGenerationError({
            operation: input.operation,
            detail: `Failed to run dsh headless for ${input.operation}.`,
            cause,
          }),
      ),
    );

  /** Run one headless task and parse its JSON object output. */
  const runHeadlessJson = (input: RunHeadlessInput) =>
    runHeadless(input).pipe(
      Effect.flatMap((text) =>
        Effect.try({
          try: () => JSON.parse(extractJsonObject(text)) as Record<string, unknown>,
          catch: (cause) =>
            new TextGenerationError({
              operation: input.operation,
              detail: "DeepSeek Harness returned invalid structured output.",
              cause,
            }),
        }),
      ),
    );

  const generateCommitMessage: TextGeneration.TextGeneration["Service"]["generateCommitMessage"] = (
    input,
  ) =>
    Effect.gen(function* () {
      const { prompt } = buildCommitMessagePrompt({
        branch: input.branch,
        stagedSummary: input.stagedSummary,
        stagedPatch: input.stagedPatch,
        includeBranch: input.includeBranch === true,
        policy: input.policy,
      });
      const generated = yield* runHeadlessJson({
        operation: "generateCommitMessage",
        cwd: input.cwd,
        prompt,
      });
      const subject = fieldOf(generated, "subject");
      const body = fieldOf(generated, "body");
      const branch = fieldOf(generated, "branch");
      return {
        subject: sanitizeCommitSubject(subject),
        body: body.trim(),
        ...(branch.length > 0 ? { branch: sanitizeFeatureBranchName(branch) } : {}),
      };
    });

  const generatePrContent: TextGeneration.TextGeneration["Service"]["generatePrContent"] = (
    input,
  ) =>
    Effect.gen(function* () {
      const { prompt } = buildPrContentPrompt({
        baseBranch: input.baseBranch,
        headBranch: input.headBranch,
        commitSummary: input.commitSummary,
        diffSummary: input.diffSummary,
        diffPatch: input.diffPatch,
        policy: input.policy,
        changeRequestTemplate: input.changeRequestTemplate,
      });
      const generated = yield* runHeadlessJson({
        operation: "generatePrContent",
        cwd: input.cwd,
        prompt,
      });
      return {
        title: sanitizePrTitle(fieldOf(generated, "title")),
        body: fieldOf(generated, "body").trim(),
      };
    });

  const generateBranchName: TextGeneration.TextGeneration["Service"]["generateBranchName"] = (
    input,
  ) =>
    Effect.gen(function* () {
      const { prompt } = buildBranchNamePrompt({
        message: input.message,
        attachments: input.attachments ?? ([] as ReadonlyArray<ChatAttachment>),
      });
      const generated = yield* runHeadlessJson({
        operation: "generateBranchName",
        cwd: input.cwd,
        prompt,
      });
      return {
        branch: sanitizeBranchFragment(fieldOf(generated, "branch")),
      };
    });

  const generateThreadTitle: TextGeneration.TextGeneration["Service"]["generateThreadTitle"] = (
    input,
  ) =>
    Effect.gen(function* () {
      const { prompt } = buildThreadTitlePrompt({
        message: input.message,
        previousTitle: input.previousTitle,
        attachments: input.attachments ?? ([] as ReadonlyArray<ChatAttachment>),
      });
      const generated = yield* runHeadlessJson({
        operation: "generateThreadTitle",
        cwd: input.cwd,
        prompt,
      });
      return {
        title: sanitizeThreadTitle(fieldOf(generated, "title")),
      };
    });

  return {
    generateCommitMessage,
    generatePrContent,
    generateBranchName,
    generateThreadTitle,
  } satisfies TextGeneration.TextGeneration["Service"];
});
