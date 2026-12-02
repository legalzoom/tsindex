---
name: goal-tsindex
description: Use the tsindex MCP workflow in Codex through the /goal-tsindex or $goal-tsindex alias.
---

# /goal-tsindex

This skill is the `/goal-tsindex` invocation path for the same tsindex workflow
as the `tsindex` skill. Verify and use the client's existing MCP connection
first; tsindex 2.0 handles refresh, watching, and cleanup without a startup
script or lifecycle hook.

Follow the `tsindex` skill for client setup, verification, stale results, and
guardrails, with two differences specific to this alias:

1. **Optional startup script.** For explicit catalog setup or CLI warm-up, use
   this skill's bundled script, with the working directory set to the target:

   ```bash
   bash /path/to/goal-tsindex/scripts/start-tsindex.sh
   ```

2. **Session-rule heading.** When you print the session rules, use the
   `/goal-tsindex` heading:

   ```text
   ## /goal-tsindex session rules active

   Code reading in this session uses tsindex MCP tools when available. These
   rules apply to Codex and to every spawned agent that reads code.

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

Scope calls with `repo="<repo-name>"`. When spawning agents that read code,
include this skill's `references/agent-prompt-block.md` and tell each agent
which checkout to pass as `repo`.
