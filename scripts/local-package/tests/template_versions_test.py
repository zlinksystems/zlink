#!/usr/bin/env python3
"""Template version sync tests on a temporary copy of the templates."""
import importlib.util
import json
from pathlib import Path
import re
import shutil
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location(
    'sync_version', SOURCE / 'scripts/local-package/sync-version.py'
)
sync_version = importlib.util.module_from_spec(spec)
# dataclasses resolves annotations through sys.modules.
sys.modules[spec.name] = sync_version
spec.loader.exec_module(sync_version)

TEMPLATE_PARENTS = [f'framework/languages/{language}/templates' for language in ('cpp', 'dotnet', 'java', 'node')]
CONFIG_FILES = {
    'Directory.Packages.props', 'build.gradle.kts', 'package.json', 'package-lock.json', 'bootstrap.cmake',
}


class TemplateVersionTests(unittest.TestCase):
    def setUp(self):
        self.temp = Path(tempfile.mkdtemp(prefix='template-versions-test.'))
        self.addCleanup(shutil.rmtree, self.temp, ignore_errors=True)
        self.root = self.temp / 'repo'
        for parent in TEMPLATE_PARENTS:
            shutil.copytree(
                SOURCE / parent, self.root / parent,
                ignore=shutil.ignore_patterns('.logs', 'bin', 'obj', 'node_modules'),
            )
        shutil.copyfile(
            SOURCE / 'framework/languages/dotnet/VERSION',
            self.root / 'framework/languages/dotnet/VERSION',
        )
        bundle_files = {sync_version.CONNECTOR_EXAMPLE_VERSIONS}
        bundle_files.update(
            f'{sync_version.CONNECTOR_EXAMPLES}/{relative}'
            for relative in [
                *(field.relative for field in sync_version.CONNECTOR_EXAMPLE_FIELDS),
                *sync_version.CONNECTOR_EXAMPLE_LOCKS,
            ]
        )
        for relative in bundle_files:
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(SOURCE / relative, target)
        self.original = self.snapshot()
        previous = sync_version.REPO_ROOT
        sync_version.REPO_ROOT = self.root
        self.addCleanup(setattr, sync_version, 'REPO_ROOT', previous)
        self.pins = sync_version.template_versions()

    def snapshot(self):
        # Bytes: templates also carry binary files such as gradle-wrapper.jar.
        return {
            path.relative_to(self.root).as_posix(): path.read_bytes()
            for parent in TEMPLATE_PARENTS
            for path in sorted((self.root / parent).rglob('*'))
            if path.is_file()
        }

    def edit(self, relative, old, new):
        path = self.root / relative
        text = path.read_text(encoding='utf-8')
        self.assertIn(old, text)
        path.write_text(text.replace(old, new, 1), encoding='utf-8', newline='\n')

    def owner(self, language, framework, binding=None):
        lines = [f'ZLINK_TEMPLATE_FRAMEWORK_VERSION={framework}']
        if binding:
            lines.append(f'ZLINK_TEMPLATE_BINDING_VERSION={binding}')
        if language == 'dotnet':
            lines.extend((
                'ZLINK_TEMPLATE_NETWORK_SYNC_VERSION=0.36.0',
                'ZLINK_TEMPLATE_NETWORK_SYNC_BINDING_VERSION=1.30.1',
            ))
        if language in ('java', 'node'):
            lines.append('ZLINK_TEMPLATE_LOCATION_SERVER_VERSION=0.37.0')
        (self.root / f'framework/languages/{language}/templates/TEMPLATE_VERSIONS').write_text(
            '\n'.join(lines) + '\n', encoding='utf-8', newline='\n'
        )

    def changed(self, write):
        _templates, changed = sync_version.synchronize_template_versions(write, local_packages=True)
        return sorted(path.relative_to(self.root).as_posix() for path in changed)

    def test_current_templates_match_their_owner_files(self):
        self.assertEqual(self.changed(write=False), [])

    def test_check_fails_when_one_template_pins_another_framework(self):
        relative = 'framework/languages/java/templates/kotlin/starter/my-game/build.gradle.kts'
        self.edit(relative, f'extra["frameworkVersion"] = "{self.pins["java"]["framework"]}"',
                  'extra["frameworkVersion"] = "0.0.1"')
        self.assertEqual(self.changed(write=False), [relative])
        self.assertEqual(self.changed(write=True), [relative])
        self.assertEqual(self.snapshot(), self.original)

    def test_write_moves_every_managed_template_pin(self):
        old = {
            language: tuple(pins[key] for key in ('framework', 'binding') if key in pins)
            for language, pins in self.pins.items()
        }
        new = ('9.8.7', '8.7.6')
        for language, pins in old.items():
            self.owner(language, *new[:len(pins)])
        changed = self.changed(write=True)
        self.assertEqual(self.changed(write=False), [])
        after = self.snapshot()

        managed = {
            path for path in self.original
            if path.partition('/my-game/')[2] in CONFIG_FILES | set(sync_version.TEMPLATE_DOCUMENTS)
        }
        managed.update(
            f'{template}/my-game/README.ko.md'
            for template in sync_version.TEMPLATE_KO_README_MENTIONS
        )
        self.assertEqual(len({path.split('/my-game/')[0] for path in managed}), 60)
        mentioned = {
            f'{template}/my-game/{document}'
            for template, counts in sync_version.TEMPLATE_DOCUMENT_MENTIONS.items()
            for document, count in zip(sync_version.TEMPLATE_DOCUMENTS, counts) if sum(count)
        }
        mentioned.update(
            f'{template}/my-game/README.ko.md'
            for template, counts in sync_version.TEMPLATE_KO_README_MENTIONS.items()
            if sum(counts)
        )
        # Every configuration file (60 manifests and one lockfile) and every document
        # that names a pin moved.
        self.assertEqual(changed, sorted({path for path in managed if Path(path).name in CONFIG_FILES} | mentioned))

        for path, before in self.original.items():
            if path.endswith('/TEMPLATE_VERSIONS'):
                continue
            if path not in managed:
                self.assertEqual(after[path], before, path)
                continue
            pins = old[path.split('/')[2]]
            text = after[path].decode('utf-8')
            if path.endswith('/package-lock.json'):
                previous_lock = json.loads(before)
                next_lock = json.loads(text)
                # npm, rather than pin synchronization, owns installed package metadata.
                self.assertEqual(
                    {key: value for key, value in next_lock['packages'].items() if key},
                    {key: value for key, value in previous_lock['packages'].items() if key},
                )
                root = previous_lock['packages']['']
                manifest = json.loads(after[path.removesuffix('package-lock.json') + 'package.json'])
                root['dependencies'] = manifest['dependencies']
                self.assertEqual(next_lock['packages'][''], root)
                continue
            values = '|'.join(re.escape(value) for value in pins)
            # No pin is left at the previous value, apart from milestone mentions.
            self.assertEqual(re.findall(
                rf'(?<![0-9.])(?<!planned for )(?<!scheduled for )(?<!fixed in )({values})'
                rf'(?!\.?[0-9])(?! validation)',
                text,
            ), [], path)
            # Only those pins moved.
            strip = lambda lines: [line for line in lines if not line.lstrip().startswith('"integrity"')]
            before_lines = strip(before.decode('utf-8').splitlines())
            after_lines = strip(text.splitlines())
            self.assertEqual(len(before_lines), len(after_lines), path)
            for previous, line in zip(before_lines, after_lines):
                if previous != line:
                    for old_value, new_value in zip(pins, new):
                        line = line.replace(new_value, old_value)
                    self.assertEqual(line, previous, path)

        # Values that look like versions but are not Framework or binding pins stay.
        def text(path):
            return after[f'framework/languages/{path}'].decode('utf-8')
        self.assertIn('redis:7.2.5', text('cpp/templates/starter/my-game/docker-compose.yml'))
        self.assertIn('eclipse-temurin:25.0.2', text('java/templates/java/starter/my-game/Dockerfile'))
        self.assertIn('"rxjs": "7.8.2"', text('node/templates/starter/my-game/package.json'))
        self.assertIn('kotlin("jvm") version "2.3.21"', text('java/templates/kotlin/starter/my-game/build.gradle.kts'))

        readme = text('cpp/templates/board-tables/my-game/README.md')
        self.assertIn('planned for 0.31.0', readme)
        self.assertIn('not observed in 0.31.0 validation', readme)
        self.assertIn('fixed in 0.31.0', text('node/templates/mmo-megaserver/my-game/README.md'))

        for relative in (
            'cpp/templates/fps-entry-lobby/my-game/README.ko.md',
            'cpp/templates/match-entry-lobby/my-game/README.ko.md',
            'cpp/templates/mmo-megaserver/my-game/README.ko.md',
            'cpp/templates/mmo-world-channels/my-game/README.ko.md',
        ):
            historical = 'Framework 0.31.0 검증에서는 재현되지 않았습니다'
            before = self.original[f'framework/languages/{relative}'].decode('utf-8')
            self.assertEqual(text(relative).count(historical), before.count(historical))

    def test_dotnet_opt_in_pins_follow_template_owner_not_development_version(self):
        version_file = self.root / 'framework/languages/dotnet/VERSION'
        version_file.write_text('ZLINK_FRAMEWORK_VERSION=9.9.9\n', encoding='utf-8')
        owner = self.root / 'framework/languages/dotnet/templates/TEMPLATE_VERSIONS'
        owner.write_text(
            'ZLINK_TEMPLATE_FRAMEWORK_VERSION=0.35.0\n'
            'ZLINK_TEMPLATE_BINDING_VERSION=1.27.0\n'
            'ZLINK_TEMPLATE_NETWORK_SYNC_VERSION=8.8.8\n'
            'ZLINK_TEMPLATE_NETWORK_SYNC_BINDING_VERSION=7.7.7\n',
            encoding='utf-8', newline='\n',
        )

        relative = 'framework/languages/dotnet/templates/fps-entry-lobby/my-game/Directory.Packages.props'
        self.assertEqual(self.changed(write=True), [relative])
        content = (self.root / relative).read_text(encoding='utf-8')
        self.assertIn('<NetworkSyncPackageVersion>8.8.8</NetworkSyncPackageVersion>', content)
        self.assertIn('<NetworkSyncBindingVersion>7.7.7</NetworkSyncBindingVersion>', content)
        self.assertNotIn('9.9.9', content)

    def test_location_server_pin_goes_only_into_the_compose_files(self):
        for language in ('java', 'node'):
            owner = f'framework/languages/{language}/templates/TEMPLATE_VERSIONS'
            previous = self.pins[language]['location_server']
            self.edit(owner, f'LOCATION_SERVER_VERSION={previous}', 'LOCATION_SERVER_VERSION=9.8.7')
            expected = sorted(
                f'{template}/my-game/docker-compose.yml'
                for template in sync_version.template_directories(language)
            )
            self.assertEqual(self.changed(write=False), expected)
            self.assertEqual(self.changed(write=True), expected)
            self.assertEqual(self.changed(write=False), [])
            for relative in expected:
                before = self.original[relative].decode('utf-8')
                after = (self.root / relative).read_bytes().decode('utf-8')
                self.assertEqual(after, before.replace(f'zlink-location:{previous}', 'zlink-location:9.8.7'))
            self.edit(owner, 'LOCATION_SERVER_VERSION=9.8.7', f'LOCATION_SERVER_VERSION={previous}')
            self.changed(write=True)

    def test_korean_template_readme_check_detects_stale_pin(self):
        relative = 'framework/languages/cpp/templates/starter/my-game/README.ko.md'
        self.edit(relative, 'framework-cpp/v0.35.0', 'framework-cpp/v0.0.1')
        with self.assertRaisesRegex(sync_version.SyncError, 'version mention'):
            self.changed(write=False)

    def test_connector_bundle_has_independent_pins(self):
        owner = sync_version.CONNECTOR_EXAMPLE_VERSIONS
        previous = (self.root / owner).read_text(encoding='utf-8').splitlines()[0].split('=')[1]
        self.edit(owner, previous, '9.8.7')
        base = sync_version.CONNECTOR_EXAMPLES
        expected = sorted(f'{base}/{relative}' for relative in (
            'server/package.json', 'server/package-lock.json',
            'client/typescript/package.json', 'client/typescript/package-lock.json',
            'client/csharp/ConnectorExample.csproj', 'client/java/build.gradle.kts',
        ))
        self.assertEqual(self.changed(write=False), expected)
        self.assertEqual(self.changed(write=True), expected)
        self.assertEqual(self.changed(write=False), [])

    def test_unregistered_template_fails(self):
        shutil.copytree(
            self.root / 'framework/languages/node/templates/starter',
            self.root / 'framework/languages/node/templates/extra',
        )
        with self.assertRaisesRegex(sync_version.SyncError, r"node/templates/extra"):
            self.changed(write=False)


if __name__ == '__main__':
    unittest.main()
