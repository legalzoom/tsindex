---
name: tsindex
description: Use and verify tsindex MCP for structural code navigation in Codex. Use for $tsindex, client setup, explicit catalog setup or refresh, and troubleshooting stale or missing tsindex results.
---

# tsindex

## Use the client's MCP connection

Verify the current connection first. For a working server, skip startup
scripts: tsindex 2.0 refreshes and coordinates watching automatically.
Codex owns the stdio connection and starts this command:

```bash
tsindex --root <checkout-or-catalog> serve --mcp
```

Use the enclosing Git checkout as the root unless the session intentionally
uses a configured multi-repo catalog. A shell wrapper that locates the root
should `exec` the binary so the server can track its launcher. No lifecycle
hook is required: the binary exits when the connection or its owner ends.
Remove old hooks that invoke `tsindex session end --from-stdin` when migrating.
If the client launches MCP outside its shell sandbox, configure a sandbox
for the MCP executable itself.

The optional shared user daemon is for explicitly trusted clients only.
`serve --mcp --via-daemon` uses the daemon's filesystem permissions, including
for `replace_symbol` writes. Compatible connections share a warm index and
watcher but have separate MCP workers. Use `tsindex daemon status` and
`tsindex daemon sessions` to inspect an existing daemon. If its endpoint is
unavailable, managed MCP fails instead of falling back to direct. Do not
switch a sandboxed client to the login daemon to work around restrictions.

If MCP is missing or points at the wrong root, inspect the client registration.
A shell command cannot attach a server to the running Codex session. Update
the configuration with user approval, then open a new session.

## Explicit catalog setup or CLI refresh

Run `scripts/start-tsindex.sh` from this skill's directory by absolute path,
with the shell working directory set to the target checkout or catalog:

```bash
bash /path/to/this/skill/scripts/start-tsindex.sh
```

The script runs an incremental `update` and exits. When run from
`TSINDEX_DEV_ROOT` (default `~/dev`), it also adds immediate Git repositories
to that catalog without replacing existing settings. Elsewhere it uses the
enclosing Git checkout or the current directory. Set
`TSINDEX_START_MODE=watch` only for an intentional foreground watcher in a
CLI-only workflow. It is not needed alongside MCP.

## RTK

RTK (`https://github.com/rtk-ai/rtk`) is complementary to tsindex. Keep RTK's
shell-output reduction hooks enabled if the session has them. RTK trims shell
output; tsindex provides structured code navigation.

## Verify

Check a known file in the active checkout. Pass `repo="<repo-name>"` to scope
each call. For a linked worktree, use its directory name or absolute checkout
root if names collide. It is discovered on demand; no registration or restart
is needed. Omitting `repo` uses the server's primary catalog.

```text
mcp__tsindex__list_file_outline(file="README.md", repo="<repo-name>")
```

If `README.md` is absent, use a known source file. If the MCP check fails,
continue with `rg` and targeted reads while diagnosing the connection or root.

## Session Rules

Print or summarize these rules after verifying the connection:

```text
## tsindex session rules active

Code reading in this session uses tsindex MCP tools when available. These rules
apply to Codex and to every spawned agent that reads code.

Tool priority:
- Find a function, class, type, or symbol by name: mcp__tsindex__get_symbol
- Orient to a file's structure: mcp__tsindex__list_file_outline
- Find callers/users of a symbol: mcp__tsindex__find_references
- Run structural tree-sitter queries: mcp__tsindex__query
- Find enclosing symbol for a line/column: mcp__tsindex__enclosing_symbol
- Search literals, config keys, env vars, log strings, or prose: rg
- Count occurrences or list which files use a symbol ("how many", "which
  files"): mcp__tsindex__find_references with counts_only=true — exact totals
  and per-file counts in one small response, no paging. Use rg --count-matches
  (not rg -c, which counts lines) only for raw substring counts across file
  types tsindex does not index; always say which you counted and over what scope.
- Orient and fetch selected bodies in one call: list_file_outline with
  include_bodies_for=[...]; resolve a whole stack trace: enclosing_symbol with
  rows=[...]
- Rewrite a whole named function/class/method without reading the file first:
  mcp__tsindex__replace_symbol (refuses edits that break parsing)

Workflow: outline first -> symbol lookup -> targeted read/edit.
Avoid full-file reads when an outline or symbol lookup gives enough context.
```

When spawning agents that read code, include
`references/agent-prompt-block.md` in the prompt. In a multi-repo catalog, also
tell the agent the active repo name and require it to pass `repo="<repo-name>"`
to tsindex tools.

## Stale Or Missing Results

Do not treat an empty language result as proof that tsindex cannot parse the
language. tsindex supports C#, Kotlin, Dart, Swift, Ruby, SCSS, C, and C++ in addition
to TS/JS/Python/Go/Java/Bash. Empty results in a repo that clearly contains
that language usually mean the index is stale or was built with a language
filter.

On a cold server, retry after the first refresh. If results stay stale, check the
root, language filters, and whether the server launched with `--no-refresh`.
For an explicit CLI refresh, run `tsindex --root <target> update`. If a full
rebuild is needed, run:

```bash
tsindex --root <target> build
```

## Guardrails

- Keep this skill scoped to tsindex startup and code-reading behavior.
- Install or start the orchestrator only when the user requests it. The default
  `serve --mcp` works directly. A configured `--via-daemon` launch needs its
  selected daemon endpoint to be available.
- Do not add product-specific paths, repo names, patterns, or MCP tools.
- Use tsindex for code structure, not string search.
- Fall back gracefully to `rg` and targeted reads when MCP tools are
  unavailable.
