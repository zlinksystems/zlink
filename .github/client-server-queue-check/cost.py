# cost.py <directory with new/ and base/ programs> <calls.so> <rounds>: cost of one 1 KB message in the measured process
import os, re, statistics, subprocess, sys

where, calls, rounds = sys.argv[1], sys.argv[2], int(sys.argv[3])
port = 24000


def run(label, side, mode, messages, how):
    """Runs both sides; `side` is measured. Returns [instructions] or [allocations, bytes, locks]."""
    global port
    port += 1
    out = f"{where}/out.{port}"
    program = f"{where}/{label}/measure_client_server_cost"
    env = {**os.environ, "CALLS_OUT": out}
    front = []
    if how == "instructions":
        front = ["valgrind", "--tool=callgrind", "--fair-sched=yes", f"--callgrind-out-file={out}"]
    else:
        env["LD_PRELOAD"] = calls
    processes = {}
    for role in ("server", "client"):
        mine = role == side
        processes[role] = subprocess.Popen(
            [*(front if mine else []), program, role, mode, str(port), str(messages), "1024"],
            env=env if mine else os.environ, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    text = {}
    try:
        for role in ("client", "server"):
            text[role] = processes[role].communicate(timeout=300)[0]
    except subprocess.TimeoutExpired:
        for process in processes.values():
            process.kill()
        raise RuntimeError(f"no end: {label} {side} {mode} {messages} {how}")
    codes = {role: process.returncode for role, process in processes.items()}
    if any(codes.values()):
        raise RuntimeError(f"{label} {side} {mode} {messages} {how}: {codes}\n" + "\n".join(t[-1500:] for t in text.values()))
    found = open(out).read()
    os.remove(out)
    if how == "instructions":
        return [int(re.search(r"^(?:summary|totals): (\d+)", found, re.M)[1])]
    return [int(v) for v in found.split()]


few, many = {"instructions": 500, "calls": 2000}, {"instructions": 3500, "calls": 12000}
cells = {}
for _ in range(rounds):
    for mode in ("send", "request"):
        for side in ("server", "client"):
            for how in ("instructions", "calls"):
                for label in ("base", "new"):
                    low, high = run(label, side, mode, few[how], how), run(label, side, mode, many[how], how)
                    per = [(b - a) / (many[how] - few[how]) for a, b in zip(low, high)]
                    for name, value in zip(["instructions"] if how == "instructions" else ["allocations", "bytes", "locks"], per):
                        cells.setdefault((mode, side, name), {}).setdefault(label, []).append(value)
bad = []
for (mode, side, name), values in cells.items():
    base, new = (statistics.median(values[k]) for k in ("base", "new"))
    ratio = new / base if base else float("nan")
    spread = max((max(v) - min(v)) / max(v) if max(v) else 0 for v in values.values())
    print(f"cost {mode} {'receiving' if side == 'server' else 'sending'} {name}: base {base:.1f}, new {new:.1f}, "
          f"ratio {ratio:.3f}, widest spread {spread * 100:.1f}%")
    main_cell = mode == "send" and side == "server"
    limit = {"instructions": 0.85, "allocations": 0.5}.get(name) if main_cell else {"instructions": 1.02}.get(name)
    if limit and not ratio < limit:
        bad.append(f"{mode} {side} {name}: ratio {ratio:.3f}, limit {limit}")
for line in bad:
    print("cost NOT MET " + line)
print("cost: " + ("every limit met" if not bad else f"{len(bad)} limits not met"))
sys.exit(1 if bad else 0)
