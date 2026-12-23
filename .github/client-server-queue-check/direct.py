# direct.py <cpp root> <changed files>: test sources that name a changed private header themselves or through a support header
import os, re, subprocess, sys
root, changed = sys.argv[1], [l.strip() for l in open(sys.argv[2])]
names = {c.split("framework/src/")[-1] for c in changed if c.endswith(".hpp") and "/include/" not in c}
def text(p): return open(os.path.join(root, p), encoding="utf8", errors="replace").read()
files = [os.path.relpath(os.path.join(a, n), root).replace(os.sep, "/") for a, _, ns in os.walk(os.path.join(root, "tests")) for n in ns if n.endswith((".cpp", ".hpp"))]
hit = lambda p: any(i in names or os.path.basename(i) in {os.path.basename(n) for n in names if n.startswith("tests/")} for i in re.findall(r'#\s*include\s*"([^"]+)"', text(p)))
support = {os.path.basename(p) for p in files if p.endswith(".hpp") and hit(p)}
for p in sorted(files):
    if p.endswith(".cpp") and (hit(p) or any(os.path.basename(i) in support for i in re.findall(r'#\s*include\s*"([^"]+)"', text(p)))):
        print(p)
