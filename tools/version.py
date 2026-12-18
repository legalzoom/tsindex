#!/usr/bin/env python3
"""Deterministic SemVer bump and verification tool for tsindex pull requests.

Conventional Commit PR titles map deterministically to SemVer bumps:

- Major (`(M+1).0.0`): any valid type marked breaking with `!` (e.g. `feat!:`, `fix(cli)!:`)
- Minor (`M.(m+1).0`): `feat:` / `feat(<scope>):`
- Patch (`M.m.(p+1)`): `fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`, `style`, `revert`

Usage:
    python3 tools/version.py bump patch|minor|major [--base origin/main]
    python3 tools/version.py bump --title "feat: add Dart support" [--base origin/main]
    python3 tools/version.py check --base origin/main --title "feat: add Dart support"
    python3 tools/version.py check --sync-only
    python3 tools/version.py classify --title "feat!: redesign daemon"
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path
from typing import Optional, Tuple

try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # pragma: no cover - covered via explicit fallback tests
    tomllib = None  # type: ignore[assignment]


SemVer = Tuple[int, int, int]

SEMVER_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
COMMIT_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
TITLE_RE = re.compile(
    r"^(?P<type>[a-z]+)(?:\((?P<scope>[^()\r\n]+)\))?(?P<breaking>!)?:\s+(?P<subject>\S.*)$"
)
SECTION_RE = re.compile(r"^\s*(\[\[?[^\[\]]+\]?\]?)\s*(?:#.*)?$")
QUOTED_KV_RE = re.compile(
    r"""^\s*(?P<key>[A-Za-z0-9_-]+)\s*=\s*(?P<quote>["'])(?P<val>[^"']*)(?P=quote)\s*(?:#.*)?$"""
)
VERSION_LINE_RE = re.compile(
    r"""^(?P<prefix>\s*version\s*=\s*(?P<quote>["']))(?P<val>[^"']+)(?P<suffix>(?P=quote)\s*(?:#.*)?\r?\n?)$"""
)

MINOR_TYPES = frozenset({"feat"})
PATCH_TYPES = frozenset(
    {
        "fix",
        "perf",
        "refactor",
        "docs",
        "test",
        "build",
        "ci",
        "chore",
        "style",
        "revert",
    }
)
VALID_TYPES = MINOR_TYPES | PATCH_TYPES
BUMP_LEVELS = ("patch", "minor", "major")


class VersionError(Exception):
    """Raised when version parsing, classification, bumping, or verification fails."""


def parse_semver(raw: str) -> SemVer:
    match = SEMVER_RE.match(raw)
    if not match:
        raise VersionError(
            f"Invalid SemVer version {raw!r}; expected strict MAJOR.MINOR.PATCH (e.g. 2.0.1)."
        )
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def format_semver(version: SemVer) -> str:
    return f"{version[0]}.{version[1]}.{version[2]}"


def apply_bump(base: SemVer, bump: str) -> SemVer:
    major, minor, patch = base
    if bump == "major":
        return (major + 1, 0, 0)
    if bump == "minor":
        return (major, minor + 1, 0)
    if bump == "patch":
        return (major, minor, patch + 1)
    raise VersionError(f"Unknown bump level {bump!r}; expected one of: {', '.join(BUMP_LEVELS)}.")


def detect_bump(base: SemVer, head: SemVer) -> Optional[str]:
    for level in BUMP_LEVELS:
        if head == apply_bump(base, level):
            return level
    return None


def classify_title(title: str) -> str:
    if "\n" in title or "\r" in title:
        raise VersionError("PR title must be a single line.")
    cleaned = title.strip()
    match = TITLE_RE.match(cleaned)
    if not match:
        raise VersionError(
            f"PR title {cleaned!r} does not follow Conventional Commits.\n"
            "Expected `<type>[optional (<scope>)][optional !]: <description>`, where:\n"
            "  - Major: any valid type with `!` (e.g. `feat!: ...`, `refactor(cli)!: ...`)\n"
            "  - Minor: `feat: ...` or `feat(<scope>): ...`\n"
            f"  - Patch: {', '.join(sorted(PATCH_TYPES))}"
        )
    commit_type = match.group("type")
    scope = match.group("scope")
    if scope is not None and not scope.strip():
        raise VersionError(f"PR title {cleaned!r} has an empty scope.")
    if commit_type not in VALID_TYPES:
        raise VersionError(
            f"Unsupported Conventional Commit type {commit_type!r} in PR title {cleaned!r}.\n"
            f"Allowed types: {', '.join(sorted(VALID_TYPES))}."
        )
    if match.group("breaking"):
        return "major"
    if commit_type in MINOR_TYPES:
        return "minor"
    return "patch"


def _parse_cargo_toml_fallback(content: str) -> Tuple[str, str]:
    in_package = False
    name: Optional[str] = None
    version: Optional[str] = None
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        sec = SECTION_RE.match(line)
        if sec:
            in_package = sec.group(1) == "[package]"
            continue
        if not in_package:
            continue
        kv = QUOTED_KV_RE.match(line)
        if kv:
            key, val = kv.group("key"), kv.group("val")
            if key == "name" and name is None:
                name = val
            elif key == "version" and version is None:
                version = val
    if not name or not version:
        raise VersionError("Cargo.toml must define string [package].name and [package].version.")
    return name, version


def read_cargo_toml_package(content: str) -> Tuple[str, str]:
    if tomllib is not None:
        try:
            data = tomllib.loads(content)
        except Exception as exc:  # pragma: no cover - surfaced with context
            raise VersionError(f"Failed to parse Cargo.toml: {exc}") from exc
        pkg = data.get("package")
        if not isinstance(pkg, dict):
            raise VersionError("Cargo.toml is missing a [package] table.")
        name = pkg.get("name")
        version = pkg.get("version")
        if not isinstance(name, str) or not isinstance(version, str):
            raise VersionError("Cargo.toml must define string [package].name and [package].version.")
        return name, version
    return _parse_cargo_toml_fallback(content)


def _parse_cargo_lock_fallback(content: str, package_name: str) -> str:
    blocks: list[dict[str, object]] = []
    current: Optional[dict[str, object]] = None
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped == "[[package]]":
            current = {"has_source": False}
            blocks.append(current)
            continue
        if stripped.startswith("["):
            current = None
            continue
        if current is None:
            continue
        if re.match(r"^\s*source\s*=", line):
            current["has_source"] = True
            continue
        kv = QUOTED_KV_RE.match(line)
        if kv:
            key, val = kv.group("key"), kv.group("val")
            if key in ("name", "version"):
                current[key] = val

    matches = [
        block
        for block in blocks
        if block.get("name") == package_name and not block.get("has_source")
    ]
    if len(matches) != 1 or not isinstance(matches[0].get("version"), str):
        raise VersionError(
            f"Expected exactly one local [[package]] entry for {package_name!r} in Cargo.lock, "
            f"found {len(matches)}."
        )
    return str(matches[0]["version"])


def read_cargo_lock_version(content: str, package_name: str) -> str:
    if tomllib is not None:
        try:
            data = tomllib.loads(content)
        except Exception as exc:  # pragma: no cover - surfaced with context
            raise VersionError(f"Failed to parse Cargo.lock: {exc}") from exc
        packages = data.get("package", [])
        if not isinstance(packages, list):
            raise VersionError("Cargo.lock is missing [[package]] entries.")
        matches = [
            pkg
            for pkg in packages
            if isinstance(pkg, dict)
            and pkg.get("name") == package_name
            and "source" not in pkg
        ]
        if len(matches) != 1 or not isinstance(matches[0].get("version"), str):
            raise VersionError(
                f"Expected exactly one local [[package]] entry for {package_name!r} in Cargo.lock, "
                f"found {len(matches)}."
            )
        return matches[0]["version"]
    return _parse_cargo_lock_fallback(content, package_name)


def update_cargo_toml_version(content: str, new_version: str) -> str:
    parse_semver(new_version)
    lines = content.splitlines(keepends=True)
    in_package = False
    replaced = 0
    out: list[str] = []
    for line in lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            sec = SECTION_RE.match(line)
            if sec:
                in_package = sec.group(1) == "[package]"
                out.append(line)
                continue
        if in_package:
            match = VERSION_LINE_RE.match(line)
            if match:
                out.append(f"{match.group('prefix')}{new_version}{match.group('suffix')}")
                replaced += 1
                continue
        out.append(line)

    if replaced != 1:
        raise VersionError(
            f"Expected exactly one version line in [package] of Cargo.toml, found {replaced}."
        )
    updated = "".join(out)
    _, verified = read_cargo_toml_package(updated)
    if verified != new_version:
        raise VersionError(
            f"Internal verification failed: Cargo.toml parsed as {verified!r}, expected {new_version!r}."
        )
    return updated


def update_cargo_lock_version(content: str, package_name: str, new_version: str) -> str:
    parse_semver(new_version)
    lines = content.splitlines(keepends=True)

    block_starts = [i for i, line in enumerate(lines) if line.strip() == "[[package]]"]
    if not block_starts:
        raise VersionError("Cargo.lock has no [[package]] entries.")

    ranges = []
    for idx, start in enumerate(block_starts):
        end = block_starts[idx + 1] if idx + 1 < len(block_starts) else len(lines)
        for j in range(start + 1, end):
            s = lines[j].strip()
            if s.startswith("[") and s != "[[package]]":
                end = j
                break
        ranges.append((start, end))

    target_ranges = []
    for start, end in ranges:
        block_name: Optional[str] = None
        has_source = False
        for line in lines[start + 1 : end]:
            if re.match(r"^\s*source\s*=", line):
                has_source = True
            kv = QUOTED_KV_RE.match(line)
            if kv and kv.group("key") == "name":
                block_name = kv.group("val")
        if block_name == package_name and not has_source:
            target_ranges.append((start, end))

    if len(target_ranges) != 1:
        raise VersionError(
            f"Expected exactly one local [[package]] entry for {package_name!r} in Cargo.lock, "
            f"found {len(target_ranges)}."
        )

    start, end = target_ranges[0]
    replaced = 0
    for j in range(start + 1, end):
        match = VERSION_LINE_RE.match(lines[j])
        if match:
            lines[j] = f"{match.group('prefix')}{new_version}{match.group('suffix')}"
            replaced += 1

    if replaced != 1:
        raise VersionError(
            f"Expected exactly one version line for {package_name!r} in Cargo.lock, found {replaced}."
        )

    updated = "".join(lines)
    verified = read_cargo_lock_version(updated, package_name)
    if verified != new_version:
        raise VersionError(
            f"Internal verification failed: Cargo.lock parsed as {verified!r}, expected {new_version!r}."
        )
    return updated


def run_git(repo_root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_root), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def resolve_default_base(repo_root: Path) -> str:
    for candidate in ("origin/main", "main"):
        proc = run_git(repo_root, "rev-parse", "--verify", "--quiet", candidate)
        if proc.returncode == 0:
            return candidate
    raise VersionError(
        "Could not resolve default base ref (`origin/main` or `main`). Pass `--base <ref>` explicitly."
    )


def read_base_cargo_toml(repo_root: Path, base_ref: str) -> str:
    proc = run_git(repo_root, "show", f"{base_ref}:Cargo.toml")
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
        raise VersionError(f"Could not read Cargo.toml from git ref {base_ref!r}: {detail}")
    return proc.stdout


def format_base_hint(base_ref: str) -> str:
    if COMMIT_SHA_RE.match(base_ref):
        return "origin/main"
    return base_ref


def cmd_classify(args: argparse.Namespace) -> int:
    bump = classify_title(args.title)
    print(bump)
    return 0


def cmd_bump(args: argparse.Namespace) -> int:
    repo_root = Path(args.repo_root).resolve()
    cargo_toml_path = repo_root / "Cargo.toml"
    cargo_lock_path = repo_root / "Cargo.lock"

    if args.title is not None:
        bump = classify_title(args.title)
    else:
        bump = args.level

    base_ref = args.base if args.base is not None else resolve_default_base(repo_root)
    base_pkg_name, base_version_str = read_cargo_toml_package(
        read_base_cargo_toml(repo_root, base_ref)
    )
    base_version = parse_semver(base_version_str)
    target_version = format_semver(apply_bump(base_version, bump))

    toml_content = cargo_toml_path.read_text(encoding="utf-8")
    lock_content = cargo_lock_path.read_text(encoding="utf-8")
    head_pkg_name, head_version_str = read_cargo_toml_package(toml_content)
    if head_pkg_name != base_pkg_name:
        raise VersionError(
            f"Package name changed from {base_pkg_name!r} to {head_pkg_name!r}; update manually."
        )
    lock_version_str = read_cargo_lock_version(lock_content, head_pkg_name)

    if head_version_str == target_version and lock_version_str == target_version:
        print(
            f"{head_pkg_name} is already at {target_version} "
            f"({bump} from {base_ref} {base_version_str})"
        )
        return 0

    updated_toml = update_cargo_toml_version(toml_content, target_version)
    updated_lock = update_cargo_lock_version(lock_content, head_pkg_name, target_version)

    if args.dry_run:
        print(
            f"[dry-run] {head_pkg_name}: {base_version_str} -> {target_version} "
            f"({bump} from {base_ref})"
        )
        return 0

    cargo_toml_path.write_text(updated_toml, encoding="utf-8")
    cargo_lock_path.write_text(updated_lock, encoding="utf-8")
    print(
        f"Updated {head_pkg_name}: {base_version_str} -> {target_version} "
        f"({bump} from {base_ref}) in Cargo.toml and Cargo.lock"
    )
    return 0


def cmd_check(args: argparse.Namespace) -> int:
    repo_root = Path(args.repo_root).resolve()
    cargo_toml_path = repo_root / "Cargo.toml"
    cargo_lock_path = repo_root / "Cargo.lock"

    toml_content = cargo_toml_path.read_text(encoding="utf-8")
    lock_content = cargo_lock_path.read_text(encoding="utf-8")

    pkg_name, head_version_str = read_cargo_toml_package(toml_content)
    head_version = parse_semver(head_version_str)
    lock_version_str = read_cargo_lock_version(lock_content, pkg_name)
    parse_semver(lock_version_str)

    if lock_version_str != head_version_str:
        raise VersionError(
            f"Cargo.lock version mismatch for {pkg_name!r}: "
            f"Cargo.toml has {head_version_str}, Cargo.lock has {lock_version_str}.\n"
            "Sync Cargo.lock without upgrading unrelated dependencies."
        )

    if args.sync_only:
        print(f"OK: {pkg_name} {head_version_str} (Cargo.toml and Cargo.lock in sync)")
        return 0

    base_ref = args.base if args.base is not None else resolve_default_base(repo_root)
    base_pkg_name, base_version_str = read_cargo_toml_package(
        read_base_cargo_toml(repo_root, base_ref)
    )
    base_version = parse_semver(base_version_str)
    if base_pkg_name != pkg_name:
        raise VersionError(
            f"Package name changed from {base_pkg_name!r} to {pkg_name!r}."
        )

    expected_bump: Optional[str] = None
    if args.title is not None:
        expected_bump = classify_title(args.title)
    elif args.bump is not None:
        expected_bump = args.bump

    base_hint = format_base_hint(base_ref)

    if expected_bump is not None:
        expected_version = apply_bump(base_version, expected_bump)
        expected_version_str = format_semver(expected_version)
        if head_version != expected_version:
            lines = [
                f"Version check failed for {pkg_name}:",
                f"  base ({base_ref}): {base_version_str}",
                f"  expected ({expected_bump}): {expected_version_str}",
                f"  actual (Cargo.toml): {head_version_str}",
            ]
            if args.title is not None:
                lines.append(f"  PR title: {args.title}")
            lines.append("Fix:")
            lines.append(
                f"  python3 tools/version.py bump {expected_bump} --base {base_hint}"
            )
            raise VersionError("\n".join(lines))
        print(
            f"OK: {pkg_name} {base_version_str} -> {head_version_str} "
            f"({expected_bump}, Cargo.lock synced)"
        )
        return 0

    actual_bump = detect_bump(base_version, head_version)
    if actual_bump is None:
        valid_targets = ", ".join(
            f"{level}={format_semver(apply_bump(base_version, level))}"
            for level in BUMP_LEVELS
        )
        raise VersionError(
            f"Version check failed for {pkg_name}:\n"
            f"  base ({base_ref}): {base_version_str}\n"
            f"  actual (Cargo.toml): {head_version_str}\n"
            f"  expected one of: {valid_targets}\n"
            "Fix:\n"
            f"  python3 tools/version.py bump patch|minor|major --base {base_hint}"
        )

    print(
        f"OK: {pkg_name} {base_version_str} -> {head_version_str} "
        f"({actual_bump}, Cargo.lock synced)"
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    default_root = str(Path(__file__).resolve().parent.parent)
    parser = argparse.ArgumentParser(
        description="Deterministic SemVer bump and verification tool for tsindex pull requests."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_classify = sub.add_parser(
        "classify",
        help="Derive the required SemVer bump (major, minor, or patch) from a Conventional Commit PR title.",
    )
    p_classify.add_argument("--title", required=True, help="Pull request title.")
    p_classify.set_defaults(func=cmd_classify)

    p_bump = sub.add_parser(
        "bump",
        help="Deterministically set Cargo.toml and Cargo.lock to the next SemVer version relative to the base branch.",
    )
    p_bump.add_argument(
        "level",
        nargs="?",
        choices=BUMP_LEVELS,
        help="Explicit bump level (`patch`, `minor`, or `major`). Omit when using `--title`.",
    )
    p_bump.add_argument(
        "--title",
        help="Conventional Commit PR title used to derive the bump level.",
    )
    p_bump.add_argument(
        "--base",
        help="Base git ref to compute the bump from (defaults to origin/main or main).",
    )
    p_bump.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the computed version change without modifying files.",
    )
    p_bump.add_argument(
        "--repo-root",
        default=default_root,
        help="Path to the repository root (defaults to parent of tools/).",
    )
    p_bump.set_defaults(func=cmd_bump)

    p_check = sub.add_parser(
        "check",
        help="Verify Cargo.toml and Cargo.lock versions against the base branch and optional PR title.",
    )
    p_check.add_argument(
        "--sync-only",
        action="store_true",
        help="Only verify valid SemVer and Cargo.toml/Cargo.lock synchronization (no base comparison).",
    )
    p_check.add_argument(
        "--base",
        help="Base git ref to compare against (defaults to origin/main or main).",
    )
    bump_spec = p_check.add_mutually_exclusive_group()
    bump_spec.add_argument(
        "--title",
        help="Conventional Commit PR title used to enforce the exact expected bump level.",
    )
    bump_spec.add_argument(
        "--bump",
        choices=BUMP_LEVELS,
        help="Explicitly required bump level (`patch`, `minor`, or `major`).",
    )
    p_check.add_argument(
        "--repo-root",
        default=default_root,
        help="Path to the repository root (defaults to parent of tools/).",
    )
    p_check.set_defaults(func=cmd_check)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "bump":
        if bool(args.level) == (args.title is not None):
            parser.error(
                "`bump` requires either a positional level (patch|minor|major) or `--title`, not both."
            )
    elif args.command == "check":
        if args.sync_only and (
            args.base is not None or args.title is not None or args.bump is not None
        ):
            parser.error(
                "`--sync-only` cannot be combined with `--base`, `--title`, or `--bump`."
            )

    try:
        return args.func(args)
    except VersionError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
