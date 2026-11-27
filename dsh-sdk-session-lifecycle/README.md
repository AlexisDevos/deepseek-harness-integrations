# DeepSeek Harness SDK: `session/cancel` and `session/close`

An external host driving the DeepSeek Harness SDK runtime over JSON-RPC cannot stop one turn or release one session: closing the runtime process is the only lever, and it takes every sibling session with it. The SDK READMEs name this gap themselves ("No cancel or session-close methods").

- **Patch:** [`session-cancel-close.patch`](session-cancel-close.patch), one commit, 11 files, +353 / −8, on top of `dsh-v0.1.0-rc.7` (`99f6f02`).
- **Checks at the time:** 107/107 SDK tests, lint and typecheck green.

| Method | Params | Result |
| --- | --- | --- |
| `session/cancel` | `{ sessionId }` | `{ cancelled: boolean }`: whether a live session existed and received the cancellation |
| `session/close` | `{ sessionId }` | `{ closed: boolean }`: whether a live session was disposed |

- `session/cancel` applies `agent.cancel({ kind: 'user' })`, the cancellation the ACP bridge already uses, so both front ends behave alike. The cancelled activity settles through its own `session.event` stream.
- `session/close` awaits an in-flight session creation, then drops the record before disposing, so a pending creation cannot leak and a concurrent prompt cannot find a closing record. Durable session data stays on disk.
- An unknown id is a no-op (`false`), not an error.
- Exposed in the client as `HarnessClient.cancelSession()` / `closeSession()` and `HarnessSession.cancel()` / `close()`.

Known gap: the `README.zh.md` translations are not updated; translation belongs to the maintainers.

Discussion and review: [deepseek-ai/deepseek-harness#2888](https://github.com/deepseek-ai/deepseek-harness/discussions/2888), including a code-level verification by another contributor and a voice-agent use case (barge-in on one call without stopping the others).
