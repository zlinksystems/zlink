#!/usr/bin/env python3
"""빌드된 llms.txt, 언어별 목록 파일, 그리고 Markdown 사본 안의 사이트 링크를 검사한다."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

SITE_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = SITE_DIR.parents[1]
LLMS_FILENAME = "llms.txt"
MAX_ROOT_LINES = 200
ENTRY_RE = re.compile(r"^- \[(?P<title>.+?)\]\((?P<url>[^)\s]+)\):\s*(?P<description>\S.*)$")
SNIPPET_DIRECTIVE_RE = re.compile(r'^\s*--8<--\s+"[^"]+"')
REPO_TREE_PREFIX = "https://github.com/zlinksystems/zlink/tree/main/"
REPO_BLOB_PREFIX = "https://github.com/zlinksystems/zlink/blob/main/"
EXAMPLES_REPO_RE = re.compile(r"^https://github\.com/zlinksystems/zlink-[a-z0-9-]+-examples/?$")
LINK_RE = re.compile(r"(?<=\]\()([^()\s]+)(?=\))")
FENCE_RE = re.compile(r"^\s*(```|~~~)")
INLINE_CODE_RE = re.compile(r"`[^`]*`")
NON_HTTP_SCHEME_RE = re.compile(r"^(?:mailto|tel|javascript|data):", re.IGNORECASE)


def configured_site_url():
    """MkDocs 설정에서 검증 기준 URL을 읽는다."""
    from mkdocs.config import load_config

    return load_config(config_file=str(SITE_DIR / "mkdocs.yml"))["site_url"]


def _target_file(site_dir: Path, site_url: str, target_url: str, allow_fragment: bool = False):
    if re.search(r"%(?![0-9A-Fa-f]{2})", target_url):
        return None, "URL contains an invalid percent escape"
    try:
        base = urlsplit(site_url)
        target = urlsplit(target_url)
    except ValueError:
        return None, "URL is malformed"
    if base.scheme not in {"http", "https"} or not base.netloc:
        return None, "configured site_url is not an absolute HTTP(S) URL"
    if target.scheme not in {"http", "https"} or not target.netloc:
        return None, "URL is not an absolute HTTP(S) URL"
    if (target.scheme.lower(), target.netloc.lower()) != (base.scheme.lower(), base.netloc.lower()):
        return None, "URL is outside site_url origin"
    if target.query or (target.fragment and not allow_fragment):
        return None, "URL has a query or fragment and does not identify a built page"

    base_path = unquote(base.path or "/")
    if not base_path.endswith("/"):
        base_path += "/"
    target_path = unquote(target.path or "/")
    if target_path == base_path.rstrip("/"):
        relative_path = ""
    elif target_path.startswith(base_path):
        relative_path = target_path[len(base_path):]
    else:
        return None, "URL is outside site_url path"

    parts = PurePosixPath(relative_path).parts
    if any(part in {"..", "."} for part in parts):
        return None, "URL path escapes the built site directory"

    target_file = site_dir.joinpath(*parts)
    if not relative_path or target_path.endswith("/"):
        target_file /= "index.html"

    root = site_dir.resolve()
    resolved = target_file.resolve()
    try:
        resolved.relative_to(root)
    except ValueError:
        return None, "URL path escapes the built site directory"
    return resolved, None


def _validate_external_url(url: str, repo_root: Path | None) -> str | None:
    if EXAMPLES_REPO_RE.fullmatch(url):
        return None
    for prefix in (REPO_TREE_PREFIX, REPO_BLOB_PREFIX):
        if url.startswith(prefix):
            rel = unquote(url[len(prefix):]).strip("/")
            parts = PurePosixPath(rel).parts
            if not parts or any(part in {"..", "."} for part in parts):
                return "repository URL path is invalid"
            if repo_root is not None:
                repo_target = (repo_root / Path(*parts)).resolve()
                try:
                    repo_target.relative_to(repo_root.resolve())
                except ValueError:
                    return "repository URL path escapes repository root"
                if not repo_target.exists():
                    return f"repository path does not exist ({rel})"
            return None
    return "URL is outside site_url origin"


def _has_unexpanded_snippet(md_path: Path) -> bool:
    for line in md_path.read_text(encoding="utf-8").splitlines():
        if SNIPPET_DIRECTIVE_RE.match(line):
            return True
    return False


def _resolve_markdown_link(site_dir: Path, site_url: str, md_path: Path, raw_target: str):
    """Markdown 사본 안의 사이트 링크를 빌드 결과 파일로 푼다. 외부 링크면 (None, None)."""
    if not raw_target or raw_target.startswith("#") or NON_HTTP_SCHEME_RE.match(raw_target):
        return None, None

    if raw_target.startswith(("http://", "https://")):
        base = urlsplit(site_url)
        target = urlsplit(raw_target)
        if (target.scheme.lower(), target.netloc.lower()) != (base.scheme.lower(), base.netloc.lower()):
            return None, None
        return _target_file(site_dir, site_url, raw_target, allow_fragment=True)

    path_only = unquote(raw_target.split("#", 1)[0].split("?", 1)[0])
    if not path_only:
        return None, None

    root = site_dir.resolve()
    if path_only.startswith("/"):
        rel = path_only.lstrip("/")
        candidate = (site_dir / rel)
        if path_only.endswith("/"):
            candidate = candidate / "index.html"
    else:
        candidate = md_path.parent / path_only
        if path_only.endswith("/"):
            candidate = candidate / "index.html"

    resolved = candidate.resolve()
    try:
        resolved.relative_to(root)
    except ValueError:
        return None, "link escapes the built site directory"
    return resolved, None


def validate_markdown_twins(site_dir: Path, site_url: str) -> list[str]:
    """빌드된 모든 Markdown 사본 안의 사이트 링크가 실제 파일을 가리키는지 검사한다."""
    site_dir = Path(site_dir)
    root = site_dir.resolve()
    errors: list[str] = []

    for md_path in sorted(site_dir.rglob("*.md")):
        rel_md = md_path.resolve().relative_to(root).as_posix()
        in_fence = False
        for lineno, line in enumerate(md_path.read_text(encoding="utf-8").splitlines(), 1):
            if FENCE_RE.match(line):
                in_fence = not in_fence
                continue
            if in_fence or "](" not in line:
                continue

            masked = [False] * len(line)
            for match in INLINE_CODE_RE.finditer(line):
                for idx in range(match.start(), match.end()):
                    masked[idx] = True

            for match in LINK_RE.finditer(line):
                if masked[match.start()]:
                    continue
                target = match.group(1)
                resolved, error = _resolve_markdown_link(site_dir, site_url, md_path, target)
                if error:
                    errors.append(f"{rel_md}:{lineno}: {target}: {error}")
                elif resolved is not None:
                    if not resolved.is_file():
                        errors.append(
                            f"{rel_md}:{lineno}: {target}: target does not exist ({resolved})"
                        )
                    elif (
                        resolved.name == "index.html"
                        and resolved.with_suffix(".md").is_file()
                    ):
                        errors.append(
                            f"{rel_md}:{lineno}: {target}: doc link points to HTML instead of index.md"
                        )
    return errors


def validate_site(site_dir, site_url, repo_root: Path | None = REPO_ROOT):
    """검사 오류 목록을 돌려준다. 성공 조건은 오류가 없는 것이다."""
    site_dir = Path(site_dir)
    root_resolved = site_dir.resolve()
    errors: list[str] = []
    root_llms = site_dir / LLMS_FILENAME
    if not root_llms.is_file():
        return [f"missing {root_llms}"]

    queue: list[Path] = [root_llms.resolve()]
    ko_llms = site_dir / "ko" / LLMS_FILENAME
    if ko_llms.is_file():
        queue.append(ko_llms.resolve())

    visited_txt: set[Path] = set()
    checked_md: set[Path] = set()

    while queue:
        llms_path = queue.pop(0)
        if llms_path in visited_txt:
            continue
        visited_txt.add(llms_path)

        rel_label = llms_path.relative_to(root_resolved).as_posix()
        lines = llms_path.read_text(encoding="utf-8").splitlines()
        if llms_path.name == LLMS_FILENAME and len(lines) > MAX_ROOT_LINES:
            errors.append(
                f"{rel_label}: exceeds {MAX_ROOT_LINES} lines ({len(lines)} lines)"
            )

        entries: list[tuple[int, str]] = []
        for line_number, line in enumerate(lines, 1):
            if not line.startswith("-"):
                continue
            match = ENTRY_RE.fullmatch(line)
            if match is None:
                errors.append(f"{rel_label}:{line_number}: malformed page entry")
                continue
            entries.append((line_number, match.group("url")))

        if not entries:
            errors.append(f"{rel_label}: no page URLs found")

        for line_number, url in entries:
            target_file, error = _target_file(site_dir, site_url, url)
            if error == "URL is outside site_url origin":
                ext_error = _validate_external_url(url, repo_root)
                if ext_error:
                    errors.append(f"{rel_label}:{line_number}: {url}: {ext_error}")
                continue
            if error:
                errors.append(f"{rel_label}:{line_number}: {url}: {error}")
                continue
            if not target_file.is_file():
                errors.append(
                    f"{rel_label}:{line_number}: {url}: built page does not exist ({target_file})"
                )
                continue
            if target_file.suffix.lower() == ".txt" and target_file not in visited_txt:
                queue.append(target_file)
            elif target_file.suffix.lower() == ".md" and target_file not in checked_md:
                checked_md.add(target_file)
                if _has_unexpanded_snippet(target_file):
                    errors.append(
                        f"{rel_label}:{line_number}: {url}: unexpanded --8<-- snippet in {target_file}"
                    )

    errors.extend(validate_markdown_twins(site_dir, site_url))
    return errors


def _count_verified_entries(site_dir: Path) -> tuple[int, int, int]:
    txt_files = sorted(site_dir.glob("llms*.txt")) + sorted(site_dir.glob("ko/llms*.txt"))
    entry_count = 0
    for path in txt_files:
        entry_count += sum(
            1 for line in path.read_text(encoding="utf-8").splitlines()
            if line.startswith("- [")
        )
    md_count = sum(1 for _ in site_dir.rglob("*.md"))
    return len(txt_files), entry_count, md_count


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("site_dir", type=Path, help="MkDocs build output directory")
    parser.add_argument(
        "--site-url", help="canonical MkDocs site_url (defaults to doc/site/mkdocs.yml)"
    )
    args = parser.parse_args(argv)
    site_url = args.site_url or configured_site_url()
    errors = validate_site(args.site_dir, site_url)
    if errors:
        for error in errors[:30]:
            print(error, file=sys.stderr)
        if len(errors) > 30:
            print(f"... and {len(errors) - 30} more errors (total {len(errors)})", file=sys.stderr)
        return 1

    file_count, entry_count, md_count = _count_verified_entries(args.site_dir)
    print(
        f"llms.txt: {entry_count} links across {file_count} index files and "
        f"{md_count} markdown twins resolve under {site_url}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
