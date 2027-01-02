"""각 HTML 페이지 옆에 본문만 담은 Markdown(index.md)을 함께 낸다.

`--8<--` 스니펫은 MkDocs가 쓰는 `pymdownx.snippets` 설정 그대로 펼친다.
`repo_links` 훅 뒤에서 돌므로 저장소 상대 링크도 사이트·GitHub 주소로 바뀐 상태다.
"""

from __future__ import annotations

from pathlib import Path

import markdown as md_lib
from mkdocs.plugins import event_priority
from pymdownx.snippets import SnippetPreprocessor


_PENDING_PAGES: dict[Path, str] = {}
_SNIPPET_CACHE: dict[tuple, SnippetPreprocessor] = {}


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


def on_pre_build(*, config):
    plugin = config["plugins"].get("i18n")
    if plugin is not None and getattr(plugin, "building", False):
        return
    _PENDING_PAGES.clear()


@event_priority(-100)
def on_page_markdown(markdown, *, page, config, files):
    abs_dest = getattr(getattr(page, "file", None), "abs_dest_path", None)
    if not abs_dest:
        return markdown
    snippets_cfg = _resolve_snippets_config(config)
    expanded = expand_snippets(markdown, snippets_cfg)
    _PENDING_PAGES[twin_dest_path(abs_dest)] = expanded
    return markdown


@event_priority(-150)
def on_post_build(*, config):
    plugin = config["plugins"].get("i18n")
    if plugin is not None and getattr(plugin, "building", False):
        return
    for dest_path, content in _PENDING_PAGES.items():
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_text(content, encoding="utf-8", newline="\n")
