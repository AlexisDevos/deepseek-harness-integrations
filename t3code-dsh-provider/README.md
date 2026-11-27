# T3 Code: native DeepSeek Harness provider

A sixth harness for [T3 Code](https://github.com/pingdotgg/t3code), alongside Codex, Claude, Cursor, Grok and OpenCode, following the shape of the existing providers.

- **Patch:** [`dsh-provider.patch`](dsh-provider.patch), one commit, 19 files, +2,161 / −6, on top of `pingdotgg/t3code@cd096b9`.
- **New files, readable without applying the patch:** [`src/`](src/)

| Piece | Role |
| --- | --- |
| [`DshDriver`](src/apps/server/src/provider/Drivers/DshDriver.ts) | Registers the provider with T3 Code's driver registry |
| [`DshProvider`](src/apps/server/src/provider/Layers/DshProvider.ts) | Probe and snapshot: is a runtime installed, which models it offers |
| [`DshAdapter`](src/apps/server/src/provider/Layers/DshAdapter.ts) | `ProviderAdapterShape`: sessions, turns, streaming, interrupt, typed capability gaps |
| [`DshRuntime`](src/apps/server/src/provider/Layers/DshRuntime.ts) | Stdio JSON-RPC transport to the DSH SDK runtime |
| [`DshTextGeneration`](src/apps/server/src/textGeneration/DshTextGeneration.ts) | Headless text generation (titles, summaries) through the same runtime |
| [`DshAdapter.test.ts`](src/apps/server/src/provider/Layers/DshAdapter.test.ts) + [`fake-dsh-runtime`](src/apps/server/src/provider/Layers/fake-dsh-runtime.ts) | Adapter tests against a deterministic fake runtime |

The rest of the patch wires the provider into contracts, settings, the model picker and the provider icons.

## Status in T3 Code

Proposed in [#7331](https://github.com/pingdotgg/t3code/issues/7331) on 17 August 2026 before opening any pull request, as the contributing guide asks for new providers. The issue gathered 40 supporters and a follow-up discussion, [#11937](https://github.com/pingdotgg/t3code/discussions/11937), 37 upvotes. Both were closed by automated triage, the second pointing users to T3 Code's generic ACP support (`dsh --profile acp`). The native provider adds what the generic path does not: probe status, model picker with reasoning effort, native tool cards and honest interrupt behavior.
