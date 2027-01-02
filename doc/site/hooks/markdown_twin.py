"""각 HTML 페이지 옆에 본문만 담은 Markdown(index.md)을 함께 낸다.

`--8<--` 스니펫은 MkDocs가 쓰는 `pymdownx.snippets` 설정 그대로 펼친다.
`repo_links` 훅 뒤에서 돌므로 저장소 밖 링크는 GitHub 주소로 바뀐 상태이고,
이 훅은 사이트 안의 문서 링크를 Markdown 사본 절대 주소(`.../index.md`)로,
그림 등 문서 밖 파일 링크를 실제 파일 절대 주소로 바꾼다.
"""

from __future__ import annotations

import posixpath
import re
from pathlib import Path
from urllib.parse import quote, unquote, urljoin

import markdown as md_lib
from mkdocs.plugins import event_priority
from pymdownx.snippets import SnippetPreprocessor


_PENDING_PAGES: dict[Path, str] = {}
_SNIPPET_CACHE: dict[tuple, SnippetPreprocessor] = {}
_FILES_CACHE: dict[int, dict[str, object]] = {}
_SITE_URL: str | None = None
_SITE_ROOT: Path | None = None

_LINK_RE = re.compile(r"(?<=\]\()([^()\s]+)(?=\))")
_FENCE_RE = re.compile(r"^\s*(```|~~~)")
_INLINE_CODE_RE = re.compile(r"`[^`]*`")
_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.\-]*:")


def _resolve_snippets_config(config) -> dict:
    mdx_configs = config.get("mdx_configs") or {}
    raw = dict(mdx_configs.get("pymdownx.snippets") or {})
    config_file = getattr(config, "config_file_path", None)
    base_dir = (
        Path(config_file).resolve().parent
        if config_file
        else Path(__file__).resolve().parents[1]
    )

    base_paths = raw.get("base_path")
    if base_paths is None:
        resolved_paths = [str(base_dir)]
    else:
        if isinstance(base_paths, (str, Path)):
            base_paths = [base_paths]
        resolved_paths = []
        for entry in base_paths:
            path = Path(entry)
            if not path.is_absolute():
                path = (base_dir / path).resolve()
            resolved_paths.append(str(path))
    raw["base_path"] = resolved_paths
    return raw


def _snippet_preprocessor(snippets_config: dict) -> SnippetPreprocessor:
    cache_key = (
        tuple(snippets_config.get("base_path", ())),
        bool(snippets_config.get("dedent_subsections", False)),
        bool(snippets_config.get("check_paths", False)),
        snippets_config.get("encoding", "utf-8"),
        bool(snippets_config.get("restrict_base_path", True)),
        snippets_config.get("url_download", False),
    )
    cached = _SNIPPET_CACHE.get(cache_key)
    if cached is not None:
        return cached

    md = md_lib.Markdown(
        extensions=["pymdownx.snippets"],
        extension_configs={"pymdownx.snippets": snippets_config},
    )
    for preprocessor in md.preprocessors:
        if isinstance(preprocessor, SnippetPreprocessor):
            _SNIPPET_CACHE[cache_key] = preprocessor
            return preprocessor
    raise RuntimeError("pymdownx.snippets preprocessor was not registered")


def expand_snippets(markdown_text: str, snippets_config: dict) -> str:
    """본문 Markdown 안의 `--8<--` 스니펫을 모두 펼쳐 돌려준다."""
    preprocessor = _snippet_preprocessor(snippets_config)
    lines = preprocessor.run(markdown_text.splitlines())
    return "\n".join(lines).rstrip() + "\n"


def twin_dest_path(abs_dest_path: str | Path) -> Path:
    path = Path(abs_dest_path)
    if path.suffix.lower() == ".html":
        return path.with_suffix(".md")
    return path / "index.md"


def _src_uri_map(files) -> dict[str, object]:
    cached = _FILES_CACHE.get(id(files))
    if cached is not None:
        return cached
    mapping: dict[str, object] = {}
    for file_obj in files:
        src_uri = getattr(file_obj, "src_uri", None)
        if src_uri:
            mapping[src_uri.replace("\\", "/")] = file_obj
    _FILES_CACHE[id(files)] = mapping
    return mapping


def _rewrite_markdown_links(markdown_text: str, resolver) -> str:
    """코드 블록과 인라인 코드를 건너뛰며 Markdown 링크 대상에 resolver를 적용한다."""
    out: list[str] = []
    in_fence = False
    for line in markdown_text.splitlines(keepends=True):
        if _FENCE_RE.match(line):
            in_fence = not in_fence
            out.append(line)
            continue
        if in_fence or "](" not in line:
            out.append(line)
            continue

        masked = [False] * len(line)
        for match in _INLINE_CODE_RE.finditer(line):
            for idx in range(match.start(), match.end()):
                masked[idx] = True

        def repl(match: re.Match) -> str:
            target = match.group(1)
            if masked[match.start()]:
                return target
            return resolver(target)

        out.append(_LINK_RE.sub(repl, line))
    return "".join(out)


def _site_url_base(site_url: str) -> str:
    return site_url if site_url.endswith("/") else f"{site_url}/"


def _dest_url(site_url: str, site_root: Path, dest_file) -> str | None:
    abs_dest = getattr(dest_file, "abs_dest_path", None)
    if not abs_dest:
        return None
    resolved = Path(abs_dest).resolve()
    try:
        rel_dest = resolved.relative_to(site_root).as_posix()
    except ValueError:
        return None
    is_doc = getattr(dest_file, "is_documentation_page", None)
    if callable(is_doc) and is_doc():
        rel_dest = twin_dest_path(rel_dest).as_posix()
    return urljoin(_site_url_base(site_url), quote(rel_dest, safe="/"))


def rewrite_relative_links(
    markdown_text: str,
    page_src_uri: str,
    files,
    site_url: str,
    site_root: Path,
) -> str:
    """같은 로케일의 상대 링크를 사본 Markdown 또는 정적 파일의 절대 주소로 바꾼다."""
    src_map = _src_uri_map(files)
    page_dir = posixpath.dirname(page_src_uri.replace("\\", "/"))

    def resolve(target: str) -> str:
        if not target or target.startswith(("#", "/")) or _SCHEME_RE.match(target):
            return target
        path_part, sep, fragment = target.partition("#")
        if not path_part:
            return target
        norm = posixpath.normpath(posixpath.join(page_dir, unquote(path_part)))
        dest_file = src_map.get(norm)
        if dest_file is None:
            for suffix in ("/index.md", "/README.md"):
                dest_file = src_map.get(norm.rstrip("/") + suffix)
                if dest_file is not None:
                    break
        if dest_file is None:
            return target
        rewritten = _dest_url(site_url, site_root, dest_file)
        if rewritten is None:
            return target
        return f"{rewritten}#{fragment}" if sep else rewritten

    return _rewrite_markdown_links(markdown_text, resolve)


def rewrite_root_relative_links(
    markdown_text: str,
    site_url: str,
    site_root: Path,
    twin_paths: set[Path],
) -> str:
    """다른 로케일 문서(`/ko/...`) 등 사이트 절대 경로를 사본 또는 파일 절대 주소로 바꾼다."""
    base = _site_url_base(site_url)

    def resolve(target: str) -> str:
        if not target.startswith("/") or target.startswith("//"):
            return target
        path_part, sep, fragment = target.partition("#")
        rel = unquote(path_part).lstrip("/")
        rel_stripped = rel.rstrip("/")

        candidate_dir_md = (
            (site_root / rel_stripped / "index.md") if rel_stripped else (site_root / "index.md")
        ).resolve()
        if candidate_dir_md in twin_paths:
            md_rel = f"{rel_stripped}/index.md" if rel_stripped else "index.md"
            rewritten = urljoin(base, quote(md_rel, safe="/"))
            return f"{rewritten}#{fragment}" if sep else rewritten

        if rel.endswith(".html"):
            candidate_html_md = (site_root / rel).with_suffix(".md").resolve()
            if candidate_html_md in twin_paths:
                md_rel = f"{rel[:-5]}.md"
                rewritten = urljoin(base, quote(md_rel, safe="/"))
                return f"{rewritten}#{fragment}" if sep else rewritten

        candidate_file = (site_root / rel).resolve()
        try:
            candidate_file.relative_to(site_root)
        except ValueError:
            return target
        if candidate_file.is_file():
            rewritten = urljoin(base, quote(rel, safe="/"))
            return f"{rewritten}#{fragment}" if sep else rewritten

        return target

    return _rewrite_markdown_links(markdown_text, resolve)


def on_config(config):
    global _SITE_URL, _SITE_ROOT
    plugin = config["plugins"].get("i18n")
    current = getattr(plugin, "current_language", None)
    default = getattr(plugin, "default_language", None)
    if _SITE_URL is None or plugin is None or current == default:
        _SITE_URL = config.get("site_url", "")
        _SITE_ROOT = Path(config.site_dir).resolve()
    return config


def on_pre_build(*, config):
    plugin = config["plugins"].get("i18n")
    if plugin is not None and getattr(plugin, "building", False):
        return
    _PENDING_PAGES.clear()
    _FILES_CACHE.clear()


@event_priority(-100)
def on_page_markdown(markdown, *, page, config, files):
    file_obj = getattr(page, "file", None)
    abs_dest = getattr(file_obj, "abs_dest_path", None)
    src_uri = getattr(file_obj, "src_uri", None)
    if not abs_dest or not src_uri:
        return markdown

    snippets_cfg = _resolve_snippets_config(config)
    expanded = expand_snippets(markdown, snippets_cfg)
    site_url = _SITE_URL or config.get("site_url", "")
    site_root = _SITE_ROOT or Path(config.site_dir).resolve()
    rewritten = rewrite_relative_links(expanded, src_uri, files, site_url, site_root)
    _PENDING_PAGES[twin_dest_path(abs_dest).resolve()] = rewritten
    return markdown


@event_priority(-150)
def on_post_build(*, config):
    plugin = config["plugins"].get("i18n")
    if plugin is not None and getattr(plugin, "building", False):
        return
    site_url = _SITE_URL or config.get("site_url", "")
    site_root = _SITE_ROOT or Path(config.site_dir).resolve()
    twin_paths = set(_PENDING_PAGES.keys())
    for dest_path, content in _PENDING_PAGES.items():
        final_content = rewrite_root_relative_links(content, site_url, site_root, twin_paths)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_text(final_content, encoding="utf-8", newline="\n")
