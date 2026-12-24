"""run.py <platform>: installs the .NET Framework packages with the commands of the guide, in empty folders."""
import json, os, pathlib, re, subprocess, sys, tempfile, time
plat = sys.argv[1]; win = plat.startswith('windows')
here = pathlib.Path(__file__).resolve().parent; docs = here.parent / 'framework/doc/framework'
FV, BV = os.environ['FV'], os.environ['BV']
ORG = 'https://api.nuget.org/v3/index.json'
PACKAGES = ['Zlink.Framework', 'Zlink.Framework.AspNetCore', 'Zlink.Framework.Contracts', 'Zlink.Framework.Provider.Abstractions',
            'Zlink.Framework.Codecs.MessagePack', 'Zlink.Framework.Codecs.Protobuf', 'Zlink.Framework.Locations.Redis',
            'Zlink.Framework.Locations.Etcd', 'Zlink.Framework.Locations.Postgresql', 'Zlink.Stream.Connector', 'Zlink.HttpClient',
            'Zlink.NetworkSync', 'Zlink.NetworkSync.Server']
TOOL = 'zlink-location-postgresql-admin'
NUGET_CONFIG = f'''<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="nuget.org" value="{ORG}" />
  </packageSources>
</configuration>
'''
root = pathlib.Path(tempfile.mkdtemp(prefix='app'))
summary = []

class Failed(Exception): pass

def sh(cmd, cwd, timeout=400, check=True):
    print('--- run\n' + cmd.strip(), flush=True)
    if win:
        f = root / 'step.ps1'; f.write_text("$ErrorActionPreference='Stop'\n" + cmd + '\nexit $LASTEXITCODE\n', encoding='utf-8')
        argv = ['pwsh', '-NoProfile', '-File', str(f)]
    else: argv = ['bash', '-e', '-c', cmd]
    rc = subprocess.run(argv, cwd=cwd, timeout=timeout).returncode
    if rc and check: raise Failed(f'rc={rc}: {cmd.strip().splitlines()[0]}')
    return rc

def fresh(name, sdk):
    """An empty folder with its own empty package cache and nuget.org as the only source."""
    d = root / name; d.mkdir()
    os.environ['NUGET_PACKAGES'] = str(root / (name + '-packages')); os.environ['NUGET_HTTP_CACHE_PATH'] = str(root / (name + '-http'))
    (d / 'nuget.config').write_text(NUGET_CONFIG, encoding='utf-8')
    if sdk: (d / 'global.json').write_text(json.dumps({'sdk': {'version': sdk, 'rollForward': 'latestFeature'}}))
    sh('dotnet --version', d)
    return d

def resolved(project):
    libs = json.loads((project / 'obj/project.assets.json').read_text(encoding='utf-8'))['libraries']
    got = dict(x.split('/') for x in libs if x.lower().startswith('zlink'))
    print('resolved in', project.name, json.dumps(got, indent=1, sort_keys=True), flush=True)
    for name, version in got.items():
        want = BV if name == 'Zlink' else FV
        if version != want: raise Failed(f'{name} resolved to {version}, expected {want}')
        meta = pathlib.Path(os.environ['NUGET_PACKAGES']) / name.lower() / version / '.nupkg.metadata'
        source = json.loads(meta.read_text(encoding='utf-8'))['source']
        if source != ORG: raise Failed(f'{name} came from {source}')
    print(f'all {len(got)} came from {ORG}', flush=True)
    return got

def guide_commands():
    text = (docs / 'dotnet/quickstart.en.md').read_text(encoding='utf-8')
    quick = [l for l in text.splitlines() if l.startswith('dotnet add package ')]
    tab = (docs / 'install.en.md').read_text(encoding='utf-8').split('=== "C#/.NET"')[1].split('\n=== ')[0]
    inst = [l.strip() for l in tab.splitlines() if l.strip().startswith('dotnet add package ')]
    print('quickstart commands:', quick, '\ninstall page commands:', inst, flush=True)
    if not quick or not inst: raise Failed('no install commands found in the guide')
    return quick, inst

def app(tfm, sdk, commands):
    d = fresh('app-' + tfm, sdk)
    for n in ('Server', 'Client'):
        sh(f'dotnet new console -n {n} -o {n} -f {tfm}', d)
        p = d / n; proj = p / f'{n}.csproj'
        # The guide's projects use the Web SDK.
        proj.write_text(proj.read_text(encoding='utf-8-sig').replace('Sdk="Microsoft.NET.Sdk"', 'Sdk="Microsoft.NET.Sdk.Web"'), encoding='utf-8')
        for c in commands: sh(c, p)
        (p / 'Program.cs').write_text((here / f'{n}.cs').read_text(encoding='utf-8'), encoding='utf-8')
        (p / 'Shared.cs').write_text((here / 'Shared.cs').read_text(encoding='utf-8'), encoding='utf-8')
        sh('dotnet build -c Release', p); resolved(p)
    dll = lambda n: ['dotnet', str(d / n / f'bin/Release/{tfm}/{n}.dll')]
    log = open(d / 'server.log', 'w', encoding='utf-8')
    server = subprocess.Popen(dll('Server'), cwd=d / 'Server', stdout=log, stderr=subprocess.STDOUT)
    try:
        rc = subprocess.run(dll('Client'), cwd=d / 'Client', timeout=180).returncode
        alive = server.poll() is None
    finally:
        server.kill(); server.wait(30); log.close()
        text = (d / 'server.log').read_text(encoding='utf-8', errors='replace'); print('--- server.log\n' + text, flush=True)
    if rc: raise Failed(f'client rc={rc}')
    if not alive: raise Failed('server ended early')
    if 'server versions OK' not in text or text.count('server got one-way') != 20: raise Failed('server log differs')

def packages(tfm, sdk):
    d = fresh('packages-' + tfm, sdk)
    sh(f'dotnet new console -n All -o All -f {tfm}', d); p = d / 'All'
    for n in PACKAGES: sh(f'dotnet add package {n}', p)
    sh('dotnet build -c Release', p); got = resolved(p)
    missing = [n for n in PACKAGES if n not in got]
    if missing: raise Failed(f'not restored: {missing}')
    sh(f'dotnet tool install {TOOL} --tool-path tools', d)
    listed = subprocess.run(['dotnet', 'tool', 'list', '--tool-path', 'tools'], cwd=d, capture_output=True, text=True, timeout=100).stdout; print(listed, flush=True)
    if not re.search(rf'{TOOL}\s+{re.escape(FV)}\s', listed): raise Failed(f'{TOOL} is not {FV}')
    # Without arguments the tool reports a usage error and ends with 1: this shows that it starts.
    r = subprocess.run([str(d / 'tools' / (TOOL + ('.exe' if win else '')))], capture_output=True, text=True, timeout=100)
    print('tool rc', r.returncode, r.stderr.strip(), flush=True)
    if r.returncode != 1 or 'Invalid command or arguments.' not in r.stderr: raise Failed(f'{TOOL} did not start')
    print(f'restored {len(PACKAGES)} packages and 1 tool: {len(PACKAGES) + 1} of 14', flush=True)

def quickstart():
    d = fresh('quickstart', '8.0.100')
    sh('git clone --depth 1 https://github.com/zlinksystems/zlink-dotnet-examples.git', d)
    q = d / 'zlink-dotnet-examples/quickstart'
    f = q / 'Directory.Packages.props'; t = f.read_text(encoding='utf-8')
    print('versions in the examples repository:', re.findall(r'Include="(Zlink[^"]*)" Version="([^"]*)"', t), flush=True)
    f.write_text(re.sub(r'(Include="Zlink[^"]*" Version=")[^"]*', rf'\g<1>{FV}', t), encoding='utf-8')
    readme = (q / 'README.md').read_text(encoding='utf-8'); title = 'windows' if win else 'linux'
    def block(section):
        body = readme.split(f'\n## {section}\n')[1].split('\n## ')[0]
        return re.search(rf'```\w+ title="{title}"\n(.*?)```', body, re.S).group(1)
    sh(block('Build'), q); resolved(q / 'Server'); resolved(q / 'Client')
    try: sh(block('Run'), q); sh(block('Verify'), q)
    finally:
        sh(block('Stop'), q, check=False)
        for n in ('server.log', 'client.log'):
            if (q / n).exists(): print(f'--- {n}\n' + (q / n).read_text(encoding='utf-8', errors='replace'), flush=True)

def step(name, f, *a):
    start = time.time(); print(f'=== {name}', flush=True)
    try: f(*a); result = 'OK'
    except Exception as e: result = f'FAIL {type(e).__name__}: {e}'
    summary.append((name, result)); print(f'=== {name}: {result} ({time.time() - start:.0f}s)', flush=True)

quick, inst = guide_commands()
step('app net8.0 (quickstart commands)', app, 'net8.0', '8.0.100', quick)
step('app net10.0 (install page command)', app, 'net10.0', None, inst)
step('packages net8.0', packages, 'net8.0', '8.0.100')
step('packages net10.0', packages, 'net10.0', None)
step('quickstart project net8.0', quickstart)
print('\nSUMMARY', plat)
for n, r in summary: print(f'{n}: {r}')
sys.exit(any(r != 'OK' for _, r in summary))
