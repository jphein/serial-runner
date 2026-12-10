# serial-runner — outside backends

Tiered backlog of every outside source or service this project talks to (rule: every project with outside sources keeps this file).
Status: live · planned · idea. Account/plan: what it needs. Caveats: rights/terms. Token: the credential the call needs (name the vault item or the kind, never a value). Token-less by: a route that needs no credential, or "unclear".

| tier | backend | what for | account / plan | caveats | status | Token | Token-less by |
|---|---|---|---|---|---|---|---|
| real API | Anthropic API (Messages API via the anthropic SDK) | `serial-runner ai`: narration and suggestions on serial output (ERROR, IDLE and ASK triggers); default model claude-sonnet-4-6 | Anthropic API account, billed per token; plan unclear (the repo names no plan) | unclear (terms not named in the repo); the SDK is an optional extra, `serial-runner[ai]` | live | ANTHROPIC_API_KEY environment variable (README.md:42) | no |

## Where this came from

- Optional extra `ai = ["anthropic>=0.40"]`: pyproject.toml:17
- SDK import: serial_runner/llm.py:123; client created: serial_runner/llm.py:128
- Default model: serial_runner/llm.py:111; model used per call: serial_runner/llm.py:84
- README: install of the SDK and the key variable: README.md:40-42; `--model claude-sonnet-4-6`: README.md (ai subcommand table row)

Skeleton written 2026-12-10 from the repo's own files only; unclear cells are for the owner.
