# DeepSeek Harness integrations

Two pieces of work that connect [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) (`dsh`) to external hosts, published here as standalone patches against the exact upstream commits they were written on.

| Folder | What it is | Upstream context |
| --- | --- | --- |
| [`t3code-dsh-provider/`](t3code-dsh-provider/) | A native DeepSeek Harness provider for [T3 Code](https://github.com/pingdotgg/t3code): driver, adapter, JSON-RPC runtime, probe and headless text generation (~2,100 lines, with tests) | [pingdotgg/t3code#7331](https://github.com/pingdotgg/t3code/issues/7331), backed by 40 community members; follow-up discussion [#11937](https://github.com/pingdotgg/t3code/discussions/11937) with 37 upvotes |
| [`dsh-sdk-session-lifecycle/`](dsh-sdk-session-lifecycle/) | `session/cancel` and `session/close` on the DeepSeek Harness SDK wire, so a host can stop one turn or release one session without killing the whole runtime | [deepseek-ai/deepseek-harness#2888](https://github.com/deepseek-ai/deepseek-harness/discussions/2888) |

Neither upstream project accepts this kind of change as an external pull request (T3 Code lists new providers as least likely to be accepted; DeepSeek Harness does not take external PRs), so the code lives here.

## Design principles shared by both

- **Protocol client, not CLI scraping.** The provider talks to the DSH JSON-RPC SDK runtime and maps `session.event` onto T3 Code's canonical provider event stream.
- **No credentials cross the boundary.** The DSH runtime resolves its own API key from its own credential store; T3 Code never stores, redacts or forwards a DeepSeek secret.
- **Gaps are typed, not faked.** Capabilities the DSH wire lacks (approval answers, structured user-input answers, thread rollback) fail as typed validation errors. A runtime without `session/cancel` answers `method not found`, which the adapter reports as a capability gap naming the remedy.
- **Per-session control.** `session/cancel` reuses the cancellation the ACP bridge already applies; `session/close` waits for an in-flight session creation and drops the record before disposing, so neither a leak nor a concurrent prompt can slip through.

## Applying a patch

```bash
# T3 Code provider
git clone https://github.com/pingdotgg/t3code.git && cd t3code
git checkout cd096b9ad5a4156ffeab85de617cbb219057007f
git am ../deepseek-harness-integrations/t3code-dsh-provider/dsh-provider.patch

# DeepSeek Harness SDK wire methods
git clone https://github.com/deepseek-ai/deepseek-harness.git && cd deepseek-harness
git checkout dsh-v0.1.0-rc.7
git am ../deepseek-harness-integrations/dsh-sdk-session-lifecycle/session-cancel-close.patch
```

Both patches were written in August 2026 against the commits above; the upstream code has moved since.

## License

My additions are under the [MIT License](LICENSE). The patches modify MIT-licensed upstream projects whose notices are kept in [`licenses/`](licenses/).
