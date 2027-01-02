"""빌드 nav로 짧은 루트 llms.txt와 언어별 전체 목록 파일을 내보내고 링크를 검사한다."""

from __future__ import annotations

import re
import sys
from pathlib import Path
from urllib.parse import urljoin

from mkdocs.plugins import event_priority


_SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
_NAV_BY_LOCALE = {}
_LOCALE_DESCRIPTIONS: dict[str, str] = {}
_SITE_SETTINGS = None
_SPEC_OR_INTERNAL_RE = re.compile(r"\b(?:spec|specifications?|internals?)\b", re.IGNORECASE)
_HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_MARKDOWN_LINK_RE = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")

_GITHUB_TEMPLATES_BASE = "https://github.com/zlinksystems/zlink/tree/main/"
_SECTION_SLUGS = {
    "c++": "cpp",
    ".net": "dotnet",
    "java": "java",
    "kotlin": "kotlin",
    "node.js": "node",
    "bindings": "bindings",
    "core": "core",
}

_QUICKSTART_LANGUAGES = (
    {
        "slug": "cpp",
        "title": "C++",
        "tutorial_rel": "framework/languages/cpp/tutorial/",
        "template_rel": "framework/languages/cpp/templates/",
        "examples_url": "https://github.com/zlinksystems/zlink-cpp-examples",
        "install_desc": {
            "en": "Install C++ framework packages (zlink::framework, CMake/vcpkg/Conan).",
            "ko": "C++ 프레임워크 패키지 설치 (zlink::framework, CMake/vcpkg/Conan).",
        },
        "quickstart_desc": {
            "en": "Minimal two-process request/reply project in C++.",
            "ko": "두 프로세스가 요청/응답을 주고받는 최소 C++ 프로젝트.",
        },
        "guide_desc": {
            "en": "C++ server guide home covering channel, Spot, Actor, STREAM, and Location.",
            "ko": "채널·Spot·Actor·STREAM·Location을 다루는 C++ 서버 안내 첫 쪽.",
        },
        "tutorial_desc": {
            "en": "Runnable room (Spot) and player (Actor) tutorial in framework/languages/cpp/tutorial/.",
            "ko": "처음부터 돌려 볼 수 있는 방·플레이어 튜토리얼 (framework/languages/cpp/tutorial/).",
        },
        "templates_desc": {
            "en": "Game server templates in framework/languages/cpp/templates/.",
            "ko": "게임 서버 틀 (framework/languages/cpp/templates/).",
        },
        "examples_desc": {
            "en": "Runnable C++ quickstart, tutorial, and sample projects.",
            "ko": "실행 가능한 C++ quickstart·튜토리얼·샘플 저장소.",
        },
    },
    {
        "slug": "dotnet",
        "title": ".NET",
        "tutorial_rel": "framework/languages/dotnet/tutorial/",
        "template_rel": "framework/languages/dotnet/templates/",
        "examples_url": "https://github.com/zlinksystems/zlink-dotnet-examples",
        "install_desc": {
            "en": "Install .NET NuGet packages (Zlink.Framework, Zlink.Framework.AspNetCore).",
            "ko": ".NET NuGet 패키지 설치 (Zlink.Framework, Zlink.Framework.AspNetCore).",
        },
        "quickstart_desc": {
            "en": "Minimal two-process request/reply project in C#/.NET.",
            "ko": "두 프로세스가 요청/응답을 주고받는 최소 C#/.NET 프로젝트.",
        },
        "guide_desc": {
            "en": ".NET server guide home covering channel, Spot, Actor, STREAM, and Location.",
            "ko": "채널·Spot·Actor·STREAM·Location을 다루는 .NET 서버 안내 첫 쪽.",
        },
        "tutorial_desc": {
            "en": "Runnable room (Spot) and player (Actor) tutorial in framework/languages/dotnet/tutorial/.",
            "ko": "처음부터 돌려 볼 수 있는 방·플레이어 튜토리얼 (framework/languages/dotnet/tutorial/).",
        },
        "templates_desc": {
            "en": "Game server templates in framework/languages/dotnet/templates/.",
            "ko": "게임 서버 틀 (framework/languages/dotnet/templates/).",
        },
        "examples_desc": {
            "en": "Runnable .NET quickstart, tutorial, and sample projects.",
            "ko": "실행 가능한 .NET quickstart·튜토리얼·샘플 저장소.",
        },
    },
    {
        "slug": "java",
        "title": "Java",
        "tutorial_rel": "framework/languages/java/tutorial/",
        "template_rel": "framework/languages/java/templates/",
        "examples_url": "https://github.com/zlinksystems/zlink-java-examples",
        "install_desc": {
            "en": "Install Java Maven/Gradle packages (systems.zlink:zlink-framework).",
            "ko": "Java Maven/Gradle 패키지 설치 (systems.zlink:zlink-framework).",
        },
        "quickstart_desc": {
            "en": "Minimal two-process request/reply project in Java.",
            "ko": "두 프로세스가 요청/응답을 주고받는 최소 Java 프로젝트.",
        },
        "guide_desc": {
            "en": "Java server guide home covering channel, Spot, Actor, STREAM, and Location.",
            "ko": "채널·Spot·Actor·STREAM·Location을 다루는 Java 서버 안내 첫 쪽.",
        },
        "tutorial_desc": {
            "en": "Runnable room (Spot) and player (Actor) tutorial in framework/languages/java/tutorial/.",
            "ko": "처음부터 돌려 볼 수 있는 방·플레이어 튜토리얼 (framework/languages/java/tutorial/).",
        },
        "templates_desc": {
            "en": "Game server templates in framework/languages/java/templates/.",
            "ko": "게임 서버 틀 (framework/languages/java/templates/).",
        },
        "examples_desc": {
            "en": "Runnable Java quickstart, tutorial, and sample projects.",
            "ko": "실행 가능한 Java quickstart·튜토리얼·샘플 저장소.",
        },
    },
    {
        "slug": "node",
        "title": "Node.js",
        "tutorial_rel": "framework/languages/node/tutorial/",
        "template_rel": "framework/languages/node/templates/",
        "examples_url": "https://github.com/zlinksystems/zlink-node-examples",
        "install_desc": {
            "en": "Install Node.js/TypeScript npm packages (@zlink/framework, @zlink/framework-nestjs).",
            "ko": "Node.js/TypeScript npm 패키지 설치 (@zlink/framework, @zlink/framework-nestjs).",
        },
        "quickstart_desc": {
            "en": "Minimal two-process request/reply project in Node.js/TypeScript.",
            "ko": "두 프로세스가 요청/응답을 주고받는 최소 Node.js/TypeScript 프로젝트.",
        },
        "guide_desc": {
            "en": "Node.js server guide home covering channel, Spot, Actor, STREAM, and Location.",
            "ko": "채널·Spot·Actor·STREAM·Location을 다루는 Node.js 서버 안내 첫 쪽.",
        },
        "tutorial_desc": {
            "en": "Runnable room (Spot) and player (Actor) tutorial in framework/languages/node/tutorial/.",
            "ko": "처음부터 돌려 볼 수 있는 방·플레이어 튜토리얼 (framework/languages/node/tutorial/).",
        },
        "templates_desc": {
            "en": "Game server templates in framework/languages/node/templates/.",
            "ko": "게임 서버 틀 (framework/languages/node/templates/).",
        },
        "examples_desc": {
            "en": "Runnable Node.js quickstart, tutorial, and sample projects.",
            "ko": "실행 가능한 Node.js quickstart·튜토리얼·샘플 저장소.",
        },
    },
)


def _languages(config):
    """빌드할 로케일과 화면 표시 이름을 설정 순서대로 돌려준다."""
    plugin = config["plugins"].get("i18n")
    if plugin is None:
        return [("en", "English")]

    return [
        (language["locale"], language["name"])
        for language in plugin.config.languages
        if language.get("build", True)
    ]


def _default_locale(config) -> str:
    plugin = config["plugins"].get("i18n")
    if plugin is None:
        return "en"
    return getattr(plugin, "default_language", None) or "en"


def _locale_prefix(locale: str, default_locale: str = "en") -> str:
    return "" if locale == default_locale else f"{locale}/"


def _section_slug(title: str) -> str:
    normalized = title.strip().lower()
    if normalized in _SECTION_SLUGS:
        return _SECTION_SLUGS[normalized]
    slug = re.sub(r"[^a-z0-9]+", "-", normalized).strip("-")
    return slug or "section"


def _is_excluded(item):
    title = getattr(item, "title", "") or ""
    if _SPEC_OR_INTERNAL_RE.search(title):
        return True

    if getattr(item, "is_page", False):
        source = getattr(getattr(item, "file", None), "src_uri", "") or ""
        segments = source.replace("\\", "/").lower().split("/")
        return any(segment in {"spec", "specs", "internals", "internal"} for segment in segments)

    return False


def _one_line(value):
    return " ".join(str(value).split()).strip()


def _description(page, trail):
    metadata = getattr(page, "meta", {}) or {}
    description = metadata.get("description")
    if isinstance(description, str) and _one_line(description):
        return _one_line(description)

    markdown = getattr(page, "markdown", None)
    if not isinstance(markdown, str):
        markdown = getattr(getattr(page, "file", None), "content_string", "")
    markdown = _HTML_COMMENT_RE.sub(" ", markdown or "")

    paragraph = []
    in_fence = False

    def summary(lines):
        text = _one_line(" ".join(lines))
        if not text:
            return ""
        if re.fullmatch(r"\[[^\]]+\]\([^)]*\)(?:\s*\|\s*\[[^\]]+\]\([^)]*\))*", text):
            return ""
        if (
            text.startswith("View in another language")
            or text.startswith("다른 언어로 보기")
            or ".zlink-langswitch" in text
        ):
            return ""
        text = _MARKDOWN_LINK_RE.sub(r"\1", text)
        text = re.sub(r"`([^`]*)`", r"\1", text)
        text = re.sub(r"<[^>]*>", " ", text)
        text = re.sub(r"[*_~]", "", text)
        return _one_line(text)

    for raw_line in markdown.splitlines():
        line = raw_line.strip()
        if re.match(r"^(```|~~~)", line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        if not line:
            candidate = summary(paragraph)
            if candidate:
                return candidate[:240].rstrip()
            paragraph = []
            continue
        if (line.startswith("#") or line.startswith("---") or line.startswith("|")
                or line.startswith("<!--") or line.startswith("!!!") or line.startswith("???")
                or line.startswith("{") or line.startswith("![") or line.startswith(">")):
            continue
        if re.fullmatch(r"\[[^\]]+\]\([^)]*\)(?:\s*\|\s*\[[^\]]+\]\([^)]*\))*", line):
            continue
        if (
            line.startswith("View in another language")
            or line.startswith("다른 언어로 보기")
            or ".zlink-langswitch" in line
        ):
            continue
        if line.startswith("<") and line.endswith(">"):
            continue
        paragraph.append(line)

    candidate = summary(paragraph)
    if candidate:
        return candidate[:240].rstrip()

    context = " / ".join(trail)
    return f"{context} documentation." if context else "ZLink documentation."


def _markdown_url(site_url: str, page) -> str:
    base = site_url if site_url.endswith("/") else f"{site_url}/"
    page_url = (getattr(page, "url", "") or "").lstrip("/")
    if not page_url or page_url.endswith("/"):
        return urljoin(base, f"{page_url}index.md")
    if page_url.endswith(".html"):
        return urljoin(base, f"{page_url[:-5]}.md")
    return urljoin(base, f"{page_url}/index.md")


def _site_file_url(site_url: str, rel_path: str) -> str:
    base = site_url if site_url.endswith("/") else f"{site_url}/"
    return urljoin(base, rel_path.lstrip("/"))


def _escape_label(value):
    return str(value).replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]")


def _collect_pages(items) -> list:
    pages = []
    for item in items:
        if _is_excluded(item):
            continue
        if getattr(item, "is_section", False):
            pages.extend(_collect_pages(getattr(item, "children", ()) or ()))
        elif getattr(item, "is_page", False):
            pages.append(item)
    return pages


def _find_page_by_suffix(pages, suffix: str):
    normalized_suffix = suffix.strip("/")
    for page in pages:
        url = (getattr(page, "url", "") or "").strip("/")
        if url == normalized_suffix or url.endswith(f"/{normalized_suffix}"):
            return page
    return None


def _render_items(items, site_url, level=2, trail=()):
    lines = []
    page_count = 0

    for item in items:
        if _is_excluded(item):
            continue

        if getattr(item, "is_section", False):
            title = str(getattr(item, "title", "") or "").strip()
            nested, nested_count = _render_items(
                getattr(item, "children", ()) or (), site_url, level + 1, trail + (title,)
            )
            if not nested_count:
                continue
            if lines:
                lines.append("")
            lines.extend([f"{'#' * min(level, 6)} {_escape_label(title)}", ""])
            lines.extend(nested)
            page_count += nested_count
            continue

        if not getattr(item, "is_page", False):
            continue

        title = getattr(item, "title", None) or getattr(item, "url", "")
        description = _description(item, trail)
        lines.append(
            f"- [{_escape_label(title)}]({_markdown_url(site_url, item)}): {description}"
        )
        page_count += 1

    return lines, page_count


def _render_quick_start(locale: str, pages, site_url: str) -> list[str]:
    install_page = _find_page_by_suffix(pages, "install")
    is_ko = locale == "ko"
    heading = "## 빠른 시작" if is_ko else "## Quick Start"
    lang_key = "ko" if is_ko else "en"

    blocks: list[str] = []
    for spec in _QUICKSTART_LANGUAGES:
        slug = spec["slug"]
        quickstart_page = _find_page_by_suffix(pages, f"{slug}/quickstart")
        tutorial_page = _find_page_by_suffix(pages, f"{slug}/guide/server")
        if quickstart_page is None and tutorial_page is None:
            continue

        block = [f"### {_escape_label(spec['title'])}"]
        if install_page is not None:
            label = "설치" if is_ko else "Install"
            block.append(
                f"- [{label}]({_markdown_url(site_url, install_page)}): "
                f"{spec['install_desc'][lang_key]}"
            )
        if quickstart_page is not None:
            block.append(
                f"- [Quickstart]({_markdown_url(site_url, quickstart_page)}): "
                f"{spec['quickstart_desc'][lang_key]}"
            )
        if tutorial_page is not None:
            guide_label = "서버 안내" if is_ko else "Server Guide"
            block.append(
                f"- [{guide_label}]({_markdown_url(site_url, tutorial_page)}): "
                f"{spec['guide_desc'][lang_key]}"
            )
        tutorial_label = "방과 플레이어 튜토리얼" if is_ko else "Room & Player Tutorial"
        block.append(
            f"- [{tutorial_label}]({_GITHUB_TEMPLATES_BASE}{spec['tutorial_rel']}): "
            f"{spec['tutorial_desc'][lang_key]}"
        )
        templates_label = "게임 틀" if is_ko else "Game Server Templates"
        block.append(
            f"- [{templates_label}]({_GITHUB_TEMPLATES_BASE}{spec['template_rel']}): "
            f"{spec['templates_desc'][lang_key]}"
        )
        examples_label = "예제 저장소" if is_ko else "Examples Repository"
        block.append(
            f"- [{examples_label}]({spec['examples_url']}): "
            f"{spec['examples_desc'][lang_key]}"
        )
        blocks.append("\n".join(block))

    if not blocks:
        return []
    return [heading, "", "\n\n".join(blocks), ""]


def render_llms_files(
    site_name: str,
    site_description: str,
    site_url: str,
    navigations: dict,
    languages: list[tuple[str, str]],
    locale_descriptions: dict[str, str] | None = None,
    default_locale: str = "en",
) -> dict[str, str]:
    """루트 llms.txt, 로케일별 llms.txt, 언어별 전체 목록 파일을 모두 생성한다."""
    locale_descriptions = locale_descriptions or {}
    files: dict[str, str] = {}
    locale_meta: dict[str, dict] = {}
    total_pages = 0

    for locale, language_name in languages:
        nav = navigations.get(locale)
        if nav is None:
            raise ValueError(f"nav for configured locale '{locale}' was not captured")

        prefix = _locale_prefix(locale, default_locale)
        all_pages = _collect_pages(nav)
        if not all_pages:
            raise ValueError(f"nav for locale '{locale}' contains no public pages")
        total_pages += len(all_pages)

        top_pages = []
        section_entries = []
        for item in nav:
            if _is_excluded(item):
                continue
            if getattr(item, "is_page", False):
                title = getattr(item, "title", None) or getattr(item, "url", "")
                top_pages.append(
                    f"- [{_escape_label(title)}]({_markdown_url(site_url, item)}): "
                    f"{_description(item, ())}"
                )
            elif getattr(item, "is_section", False):
                title = str(getattr(item, "title", "") or "").strip()
                section_lines, section_count = _render_items(
                    getattr(item, "children", ()) or (), site_url, level=2, trail=(title,)
                )
                if not section_count:
                    continue
                slug = _section_slug(title)
                rel_file = f"{prefix}llms-{slug}.txt"
                header_desc = (
                    f"{title} 전체 문서 목록 ({section_count}페이지). 모든 링크는 본문 Markdown 주소다."
                    if locale == "ko"
                    else f"Full {title} documentation index ({section_count} pages). Every link points to body-only Markdown."
                )
                section_doc = "\n".join(
                    [
                        f"# {_escape_label(site_name)} — {_escape_label(title)}",
                        "",
                        f"> {header_desc}",
                        "",
                        *section_lines,
                        "",
                    ]
                )
                files[rel_file] = section_doc
                summary = (
                    f"{title} 전체 문서 목록 ({section_count}페이지)."
                    if locale == "ko"
                    else f"Full {title} documentation index ({section_count} pages)."
                )
                section_entries.append((title, rel_file, summary))

        locale_meta[locale] = {
            "language_name": language_name,
            "prefix": prefix,
            "pages": all_pages,
            "top_pages": top_pages,
            "sections": section_entries,
        }

    if not total_pages:
        raise ValueError("MkDocs nav contains no public pages")

    primary_locale = default_locale if default_locale in locale_meta else languages[0][0]
    primary_meta = locale_meta[primary_locale]
    root_lines = [
        f"# {_escape_label(site_name)}",
        "",
        f"> {_one_line(site_description)}",
        "",
    ]
    root_lines.extend(_render_quick_start(primary_locale, primary_meta["pages"], site_url))

    for locale, language_name in languages:
        meta = locale_meta[locale]
        root_lines.append(f"## {_escape_label(language_name)}")
        root_lines.append("")
        if locale != primary_locale:
            locale_index_rel = f"{meta['prefix']}llms.txt"
            locale_index_label = (
                f"{language_name} 빠른 시작 및 색인"
                if locale == "ko"
                else f"{language_name} Quick Start & Index"
            )
            locale_index_desc = (
                "한국어 4개 언어 시작 길과 전체 목록."
                if locale == "ko"
                else f"{language_name} quick start and full documentation indexes."
            )
            root_lines.append(
                f"- [{_escape_label(locale_index_label)}]"
                f"({_site_file_url(site_url, locale_index_rel)}): {locale_index_desc}"
            )
        root_lines.extend(meta["top_pages"])
        for title, rel_file, summary in meta["sections"]:
            root_lines.append(
                f"- [{_escape_label(title)}]({_site_file_url(site_url, rel_file)}): {summary}"
            )
        root_lines.append("")

    files["llms.txt"] = "\n".join(root_lines).rstrip() + "\n"

    for locale, language_name in languages:
        if locale == primary_locale:
            continue
        meta = locale_meta[locale]
        desc = locale_descriptions.get(locale) or site_description
        loc_lines = [
            f"# {_escape_label(site_name)}",
            "",
            f"> {_one_line(desc)}",
            "",
        ]
        loc_lines.extend(_render_quick_start(locale, meta["pages"], site_url))
        section_heading = "## 전체 목록" if locale == "ko" else "## Full Indexes"
        loc_lines.extend([section_heading, ""])
        loc_lines.extend(meta["top_pages"])
        for title, rel_file, summary in meta["sections"]:
            loc_lines.append(
                f"- [{_escape_label(title)}]({_site_file_url(site_url, rel_file)}): {summary}"
            )
        other_label = "English llms.txt" if locale == "ko" else "Root llms.txt"
        other_desc = (
            "영어 빠른 시작 및 전체 색인."
            if locale == "ko"
            else "Root quick start and full index."
        )
        loc_lines.append(
            f"- [{other_label}]({_site_file_url(site_url, 'llms.txt')}): {other_desc}"
        )
        loc_lines.append("")
        files[f"{meta['prefix']}llms.txt"] = "\n".join(loc_lines).rstrip() + "\n"

    return files


def render_llms_txt(site_name, site_description, site_url, navigations, languages):
    """루트 llms.txt 본문을 돌려준다."""
    return render_llms_files(
        site_name, site_description, site_url, navigations, languages
    )["llms.txt"]


def _validate_built_llms(site_dir: Path, site_url: str) -> None:
    if str(_SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(_SCRIPTS_DIR))
    import check_llms_txt

    errors = check_llms_txt.validate_site(site_dir, site_url)
    if errors:
        detail = "\n".join(errors[:20])
        raise RuntimeError(f"llms.txt validation failed ({len(errors)} error(s)):\n{detail}")


def on_config(config):
    """기본 로케일 설정과 로케일별 설명을 저장한다."""
    global _SITE_SETTINGS

    plugin = config["plugins"].get("i18n")
    current = getattr(plugin, "current_language", None)
    default = getattr(plugin, "default_language", None) or "en"
    if current:
        _LOCALE_DESCRIPTIONS[current] = config.get("site_description", "")
    if _SITE_SETTINGS is None or plugin is None or current == default:
        _SITE_SETTINGS = {
            "site_name": config["site_name"],
            "site_description": config.get("site_description", ""),
            "site_url": config.get("site_url", ""),
            "default_locale": default,
        }
    return config


@event_priority(-200)
def on_nav(nav, *, config, files):
    """i18n의 nav 번역이 끝난 뒤 해당 로케일 nav를 보관한다."""
    plugin = config["plugins"].get("i18n")
    locale = getattr(plugin, "current_language", None) or "en"
    _NAV_BY_LOCALE[locale] = nav
    return nav


@event_priority(-200)
def on_post_build(*, config):
    """i18n의 모든 로케일 빌드가 끝난 뒤 llms 파일들을 쓰고 링크 실존을 검사한다."""
    plugin = config["plugins"].get("i18n")
    if plugin is not None and getattr(plugin, "building", False):
        return

    settings = _SITE_SETTINGS or {
        "site_name": config["site_name"],
        "site_description": config.get("site_description", ""),
        "site_url": config.get("site_url", ""),
        "default_locale": _default_locale(config),
    }
    generated = render_llms_files(
        settings["site_name"],
        settings["site_description"],
        settings["site_url"],
        _NAV_BY_LOCALE,
        _languages(config),
        locale_descriptions=_LOCALE_DESCRIPTIONS,
        default_locale=settings.get("default_locale", "en"),
    )
    site_dir = Path(config.site_dir)
    for rel_path, content in generated.items():
        output = site_dir / rel_path
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(content, encoding="utf-8", newline="\n")

    _validate_built_llms(site_dir, settings["site_url"])
