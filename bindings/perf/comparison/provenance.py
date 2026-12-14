"""Build-time source and measured runtime hashes for binding comparisons."""
import hashlib
from pathlib import Path
import subprocess
import zipfile

ROOT = Path(__file__).resolve().parents[3]


def sha256(path):
    file, separator, member = str(path).partition('!')
    if separator:
        with zipfile.ZipFile(file) as archive:
            data = archive.read(member)
    else:
        data = Path(file).read_bytes()
    return hashlib.sha256(data).hexdigest()


def source_state():
    commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    dirty = bool(subprocess.check_output(
        ['git', 'status', '--porcelain', '--untracked-files=normal'], cwd=ROOT))
    return {'sourceCommit': commit, 'sourceDirty': dirty}


def runtime_hashes(paths):
    return {str(path): sha256(path) for path in paths}


def verify_runtime_hashes(build):
    hashes = build.get('runtimeSha256')
    if not isinstance(hashes, dict) or not hashes:
        raise ValueError('runtime SHA coverage is missing')
    for path, expected in hashes.items():
        if expected != sha256(path):
            raise ValueError(f'runtime SHA mismatch: {path}')
