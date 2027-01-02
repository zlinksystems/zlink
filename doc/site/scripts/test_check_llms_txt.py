"""llms.txt 생성, 본문 Markdown 스니펫 펼침·링크 변환, 빌드 산출물 검사를 확인한다."""

import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

SCRIPT_DIR = Path(__file__).resolve().parent
HOOK_DIR = SCRIPT_DIR.parent / "hooks"
sys.path.insert(0, str(HOOK_DIR))

import check_llms_txt
import llms_txt
import markdown_twin


class LlmsTxtTests(unittest.TestCase):
    def _page(self, title, src_uri, url, markdown, meta=None):
        return SimpleNamespace(
            is_page=True,
            is_section=False,
            title=title,
            url=url,
            markdown=markdown,
            meta=meta or {},
            file=SimpleNamespace(src_uri=src_uri, content_string=markdown),
        )

    def _section(self, title, *children):
        return SimpleNamespace(
            is_page=False,
            is_section=True,
            title=title,
            children=list(children),
        )

    def _four_lang_nav(self, locale_prefix=""):
        p = locale_prefix
        nav = [
            self._page("Home", f"index.{p or 'en'}.md", p, "# ZLink\n\nHome page.\n"),
            self._page("Install", f"install.{p or 'en'}.md", f"{p}install/", "# Install\n\nInstall guide.\n"),
        ]
        for title, slug in (("C++", "cpp"), (".NET", "dotnet"), ("Java", "java"), ("Node.js", "node")):
            nav.append(
                self._section(
                    title,
                    self._page(
                        "Guide home",
                        f"{slug}/guide/server/README.en.md",
                        f"{p}{slug}/guide/server/",
                        f"# {title} Guide\n\nServer guide.\n",
                    ),
                    self._page(
                        "Quickstart",
                        f"{slug}/quickstart.en.md",
                        f"{p}{slug}/quickstart/",
                        f"# {title} Quickstart\n\nMinimal project.\n",
                    ),
                    self._section(
                        "Spec",
                        self._page(
                            "Private contract",
                            "common/spec/private.en.md",
                            f"{p}common/spec/private/",
                            "Must not be included.\n",
                        ),
                    ),
                    self._page(
                        "Internal design",
                        f"{slug}/internals/runtime.en.md",
                        f"{p}{slug}/internals/runtime/",
                        "Must not be included.\n",
                    ),
                )
            )
        return nav

    def test_render_splits_language_indexes_and_puts_four_lang_start_in_first_40_lines(self):
        files = llms_txt.render_llms_files(
            "ZLink",
            "Messaging framework documentation.",
            "https://docs.example.test/",
            {"en": self._four_lang_nav(""), "ko": self._four_lang_nav("ko/")},
            [("en", "English"), ("ko", "한국어")],
        )

        root = files["llms.txt"]
        root_lines = root.splitlines()
        self.assertLessEqual(len(root_lines), 200)
        first_40 = "\n".join(root_lines[:40])
        for marker in ("### C++", "### .NET", "### Java", "### Node.js"):
            self.assertIn(marker, first_40)
        for lang in ("cpp", "dotnet", "java", "node"):
            self.assertIn(f"https://docs.example.test/{lang}/quickstart/index.md", first_40)
            self.assertIn(f"[Server Guide](https://docs.example.test/{lang}/guide/server/index.md)", first_40)
            self.assertIn(f"framework/languages/{lang}/tutorial/", first_40)
            self.assertIn(f"framework/languages/{lang}/templates/", first_40)
            self.assertIn(f"https://github.com/zlinksystems/zlink-{lang}-examples", first_40)
            self.assertIn(f"https://docs.example.test/llms-{lang}.txt", root)
            self.assertIn(f"https://docs.example.test/ko/llms-{lang}.txt", root)
            self.assertIn(f"llms-{lang}.txt", files)
            self.assertIn(f"ko/llms-{lang}.txt", files)

        ko_lines = files["ko/llms.txt"].splitlines()
        self.assertLessEqual(len(ko_lines), 200)
        ko_first_40 = "\n".join(ko_lines[:40])
        self.assertIn("[서버 안내](https://docs.example.test/ko/dotnet/guide/server/index.md)", ko_first_40)
        self.assertIn("[방과 플레이어 튜토리얼](https://github.com/zlinksystems/zlink/tree/main/framework/languages/dotnet/tutorial/)", ko_first_40)
        self.assertIn("https://docs.example.test/dotnet/quickstart/index.md", files["llms-dotnet.txt"])
        self.assertIn("https://docs.example.test/ko/dotnet/quickstart/index.md", files["ko/llms-dotnet.txt"])
        self.assertNotIn("Private contract", files["llms-dotnet.txt"])
        self.assertNotIn("Internal design", files["llms-dotnet.txt"])

    def test_expand_snippets_replaces_directives(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sample = root / "sample.cs"
            sample.write_text(
                "// --8<-- [start:demo]\n    Console.WriteLine(\"hi\");\n// --8<-- [end:demo]\n",
                encoding="utf-8",
            )
            source = '# Demo\n\n```csharp\n--8<-- "sample.cs:demo"\n```\n'
            expanded = markdown_twin.expand_snippets(
                source,
                {"base_path": [str(root)], "dedent_subsections": True},
            )
            self.assertIn('Console.WriteLine("hi");', expanded)
            self.assertNotIn("--8<--", expanded)

    def test_markdown_twin_rewrites_doc_asset_and_locale_links_and_skips_code(self):
        with tempfile.TemporaryDirectory() as directory:
            site_root = Path(directory).resolve()
            doc_file = SimpleNamespace(
                src_uri="dotnet/guide/server/25-location.en.md",
                abs_dest_path=str(site_root / "dotnet/guide/server/25-location/index.html"),
                is_documentation_page=lambda: True,
            )
            img_file = SimpleNamespace(
                src_uri="assets/diagram.png",
                abs_dest_path=str(site_root / "assets/diagram.png"),
                is_documentation_page=lambda: False,
            )
            (site_root / "assets").mkdir(parents=True)
            (site_root / "assets/diagram.png").write_bytes(b"png")
            ko_twin = (site_root / "ko/dotnet/guide/server/03-concepts/index.md").resolve()

            source = (
                "See [Location](25-location.en.md#store-setup), "
                "![Diagram](../../../assets/diagram.png), "
                "[한국어](/ko/dotnet/guide/server/03-concepts/#intro), "
                "`[inline](25-location.en.md)`.\n"
                "```markdown\n"
                "[fenced](25-location.en.md)\n"
                "```\n"
            )
            step1 = markdown_twin.rewrite_relative_links(
                source,
                "dotnet/guide/server/03-concepts.en.md",
                [doc_file, img_file],
                "https://docs.example.test/",
                site_root,
            )
            step2 = markdown_twin.rewrite_root_relative_links(
                step1,
                "https://docs.example.test/",
                site_root,
                {ko_twin},
            )
            self.assertIn(
                "[Location](https://docs.example.test/dotnet/guide/server/25-location/index.md#store-setup)",
                step2,
            )
            self.assertIn("![Diagram](https://docs.example.test/assets/diagram.png)", step2)
            self.assertIn(
                "[한국어](https://docs.example.test/ko/dotnet/guide/server/03-concepts/index.md#intro)",
                step2,
            )
            self.assertIn("`[inline](25-location.en.md)`", step2)
            self.assertIn("[fenced](25-location.en.md)", step2)

    def test_validate_site_checks_markdown_targets_twin_links_and_snippets(self):
        with tempfile.TemporaryDirectory() as directory:
            site_dir = Path(directory)
            qs_md = site_dir / "dotnet" / "quickstart" / "index.md"
            loc_md = site_dir / "dotnet" / "guide" / "server" / "25-location" / "index.md"
            qs_md.parent.mkdir(parents=True)
            loc_md.parent.mkdir(parents=True)
            loc_md.write_text("# Location\n", encoding="utf-8")
            qs_md.write_text(
                "# Quickstart\n\n"
                "See [Location](https://docs.example.test/dotnet/guide/server/25-location/index.md#setup).\n"
                "Inline `[broken](missing.en.md)` is ignored.\n"
                "```markdown\n[fenced](missing.en.md)\n```\n",
                encoding="utf-8",
            )

            (site_dir / "llms-dotnet.txt").write_text(
                "# ZLink — .NET\n\n- [Quickstart](https://docs.example.test/dotnet/quickstart/index.md): Quickstart.\n",
                encoding="utf-8",
            )
            (site_dir / "llms.txt").write_text(
                "# ZLink\n\n> Documentation.\n\n"
                "- [.NET](https://docs.example.test/llms-dotnet.txt): Full .NET index.\n"
                "- [Tutorial](https://github.com/zlinksystems/zlink/tree/main/framework/languages/dotnet/tutorial/): Tutorial.\n"
                "- [Templates](https://github.com/zlinksystems/zlink/tree/main/framework/languages/dotnet/templates/): Templates.\n"
                "- [Examples](https://github.com/zlinksystems/zlink-dotnet-examples): Examples.\n",
                encoding="utf-8",
            )

            self.assertEqual(
                check_llms_txt.validate_site(site_dir, "https://docs.example.test/"),
                [],
            )

            # Broken relative link inside a Markdown twin must fail.
            qs_md.write_text("# Quickstart\n\nSee [Location](25-location.en.md).\n", encoding="utf-8")
            errors = check_llms_txt.validate_site(site_dir, "https://docs.example.test/")
            self.assertTrue(any("target does not exist" in error for error in errors))

            # Unexpanded snippet inside a linked Markdown page must fail.
            qs_md.write_text('# Quickstart\n\n--8<-- "missing.cs"\n', encoding="utf-8")
            errors = check_llms_txt.validate_site(site_dir, "https://docs.example.test/")
            self.assertTrue(any("unexpanded --8<--" in error for error in errors))

            # Missing target inside per-language file must fail.
            qs_md.unlink()
            errors = check_llms_txt.validate_site(site_dir, "https://docs.example.test/")
            self.assertTrue(any("built page does not exist" in error for error in errors))

    def test_url_outside_site_and_line_limit_and_missing_llms_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            site_dir = Path(directory)
            (site_dir / "llms.txt").write_text(
                "# ZLink\n\n- [External](https://other.example.test/page/index.md): External page.\n",
                encoding="utf-8",
            )
            errors = check_llms_txt.validate_site(site_dir, "https://docs.example.test/")
            self.assertTrue(any("outside site_url origin" in error for error in errors))

            md_file = site_dir / "index.md"
            md_file.write_text("# Home\n", encoding="utf-8")
            too_long = ["# ZLink"] + [
                "- [Home](https://docs.example.test/index.md): Home." for _ in range(205)
            ]
            (site_dir / "llms.txt").write_text("\n".join(too_long) + "\n", encoding="utf-8")
            errors = check_llms_txt.validate_site(site_dir, "https://docs.example.test/")
            self.assertTrue(any("exceeds 200 lines" in error for error in errors))

            (site_dir / "llms.txt").unlink()
            errors = check_llms_txt.validate_site(site_dir, "https://docs.example.test/")
            self.assertTrue(any("missing" in error for error in errors))

    def test_description_skips_contract_blockquotes(self):
        page = self._page(
            "DI container",
            "cpp/guide/server/40-di-container.en.md",
            "cpp/guide/server/40-di-container/",
            "# DI container\n\n> The formal contract is elsewhere.\n\n"
            "This chapter explains how to configure the container.\n",
        )

        files = llms_txt.render_llms_files(
            "ZLink",
            "Documentation.",
            "https://docs.example.test/",
            {"en": [self._section("C++", page)]},
            [("en", "English")],
        )

        self.assertIn(": This chapter explains how to configure the container.", files["llms-cpp.txt"])
        self.assertNotIn("formal contract", files["llms-cpp.txt"])


if __name__ == "__main__":
    unittest.main()
