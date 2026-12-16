#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import pathlib
import shutil


def copy_mutation_source(source, target_root):
    source = pathlib.Path(source).resolve()
    target_root = pathlib.Path(target_root).resolve()
    shutil.rmtree(target_root, ignore_errors=True)
    target_root.mkdir(parents=True)

    mutated_source = target_root / "udp"
    shutil.copytree(source.parent / "connect-token", target_root / "connect-token")
    ignored_paths = shutil.ignore_patterns(
        "build", "build-*", "cross", "CMakeFiles", "CMakeCache.txt"
    )

    def ignore_source_external(directory, names):
        ignored = set(ignored_paths(directory, names))
        if pathlib.Path(directory) == source:
            ignored.add("external")
        return ignored

    shutil.copytree(
        source,
        mutated_source,
        ignore=ignore_source_external,
    )
    mutated_external = target_root / "external"
    shutil.copytree(source / "external", mutated_external)
    (mutated_source / "cmake/paths.cmake").write_text(
        f'set(ZLINK_UDP_EXTERNAL_DIR "{mutated_external}")\n'
        f'set(ZLINK_UDP_BOOST_DIR "{source.parents[0] / "external/boost"}")\n'
    )
    return mutated_source, mutated_external
