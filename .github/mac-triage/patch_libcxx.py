#!/usr/bin/env python3
"""Copies the SDK's libc++ headers and makes one behaviour of std::function switchable at run time.

libc++ keeps the target in the source when a small std::function is moved from; libstdc++ and MSVC
leave the source empty. With ZLINK_TRIAGE_FN_MOVE=1 the copy empties the source as well. Without it
the copy behaves like the SDK. Diagnosis only.
"""
import pathlib
import re
import shutil
import sys

SWITCH = '''
extern "C" char* getenv(const char*);
namespace zlink_triage {
inline bool function_move_empties() noexcept {
  static const bool value = ::getenv("ZLINK_TRIAGE_FN_MOVE") != nullptr;
  return value;
}
}
'''
EMPTY = ('  if (::zlink_triage::function_move_empties()) {\n'
         '        __f.__f_->destroy();\n        __f.__f_ = nullptr;\n      }\n    ')


def patch_function(text):
    for head in ('__value_func(__value_func&& __f)', 'operator=(__value_func&& __f)'):
        start = text.index(head)
        end = re.compile(r'\}\s*else\s*\{').search(text, start).start()
        body = text[start:end]
        if body.count('->__clone(') != 1:
            raise SystemExit(f'unexpected libc++ source after {head}:\n{body}')
        text = text[:end] + EMPTY + text[end:]
    first = text.index('_LIBCPP_BEGIN_NAMESPACE_STD')
    return text[:first] + SWITCH + text[first:]


def main():
    source, target = map(pathlib.Path, sys.argv[1:3])
    copy = sys.argv[3] if len(sys.argv) > 3 else ''  # queue or lane
    shutil.copytree(source, target, symlinks=False)
    header = target / '__functional' / 'function.h'
    text = patch_function(header.read_text())
    if copy:
        # Another variable and another name, so the two copies can live in one program.
        text = text.replace('ZLINK_TRIAGE_FN_MOVE', 'ZLINK_TRIAGE_FN_MOVE_' + copy.upper())
        text = text.replace('function_move_empties', 'function_move_empties_' + copy)
    header.write_text(text)
    # Inline functions of the dependencies carry the SDK's tag. A different tag keeps the linker from
    # merging them with the switchable ones.
    config = target / '__config'
    text = config.read_text()
    patched, count = re.subn(r'(#\s*define _LIBCPP_ODR_SIGNATURE\s*\\\n\s*)(.*)',
                             r'\1_LIBCPP_CONCAT(\2, ' + {'': 'zt', 'queue': 'zq', 'lane': 'zl'}[copy] + ')', text)
    if count:
        config.write_text(patched)
    print(f'patched {header}; separate inline tag: {bool(count)}')


if __name__ == '__main__':
    main()
