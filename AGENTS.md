# Agent instructions

## Versioning pull requests

Every pull request must apply one Semantic Versioning bump to `[package].version`
in `Cargo.toml` and keep the `tsindex` package version in `Cargo.lock`
synchronized without upgrading unrelated dependencies. CI enforces this rule in
`.github/workflows/test.yml` using `tools/version.py`. Editing the PR title
triggers a new check against the updated title.

Choose the PR's Conventional Commit title and matching SemVer bump from the
highest-impact change in the full diff against the PR base branch:

- **Major** (`<type>!:` or `<type>(<scope>)!:`): backward-incompatible changes
  to public Rust APIs, CLI commands, MCP/HTTP contracts, configuration, or
  persisted index compatibility.
- **Minor** (`feat:` or `feat(<scope>):`): backward-compatible new features or
  capabilities.
- **Patch** (`fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`,
  `style`, or `revert`, with optional scope): backward-compatible bug or
  security fixes, performance improvements, refactors, dependency updates, and
  documentation, test, or build-only changes.

Use `tools/version.py` instead of editing version strings by hand. It computes
the target from the PR base branch so repeated runs stay idempotent and scope
changes reset lower SemVer components:

```sh
python3 tools/version.py bump --title "<PR title>" --base origin/main
python3 tools/version.py check --base origin/main --title "<PR title>"
```

Bump once per PR, not once per commit or review response; rerun `bump` if the
PR's scope changes or if the base branch advances. Include the old and new
versions and a brief explanation of the major/minor/patch decision in the PR
description.
