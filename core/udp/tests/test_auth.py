#!/usr/bin/env python3
import os, pathlib, socket, subprocess, sys, tempfile, time, signal

server, issuer, probe = map(str, sys.argv[1:4])
lifecycle = str(sys.argv[4]) if len(sys.argv) > 4 else None
backpressure = str(sys.argv[5]) if len(sys.argv) > 5 else None
key = "00" * 32
protocol, client_id = 0x11223344556677, 0x1020304050607080
if os.getenv("ZLINK_UDP_AUTH_TRAFFIC") != "1":
    raise RuntimeError("증폭 계측 꺼짐: test_auth requires ZLINK_UDP_AUTH_TRAFFIC=1")
children = []

def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]

def make_token(directory, port, lifetime=60, proto=protocol, token_key=key, address=None, suffix="t", ident=client_id):
    path = pathlib.Path(directory) / (suffix + ".token")
    subprocess.run([issuer, address or f"127.0.0.1:{port}", str(lifetime), str(ident), str(proto), token_key, str(path)],
                   check=True, timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    return path

def run_probe(port, token, expect, hold=500, extra=None, env=None, ident=client_id):
    args = [probe, "127.0.0.1", str(port), hex(protocol), hex(ident), str(token), "1" if expect else "0", str(hold)]
    if extra: args.extend(extra)
    return subprocess.run(args, timeout=8, env=env).returncode

def assert_case(name, ok, observed):
    if not ok: raise RuntimeError(f"{name}: failed; observed={observed}")
    print(f"PASS {name}: {observed}", flush=True)

def reject_probe(port, token, process, **kwargs):
    rc=run_probe(port,token,False,**kwargs)
    if process.poll() is not None: raise RuntimeError(f"rejection probe invalid: server exited {process.returncode}")
    return rc==0

def echo_count(path):
    try: return int(path.read_text())
    except (OSError, ValueError): return 0

def launch(port):
    p = subprocess.Popen([server, str(port), hex(protocol), key], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    children.append(p)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if p.poll() is not None: raise RuntimeError(f"server failed at startup: {p.returncode}")
        time.sleep(.01)
    return p

with tempfile.TemporaryDirectory(prefix="udp-auth-") as tmp:
    port, other_port = free_port(), free_port()
    srv = other_srv = None
    try:
        srv = launch(port)
        other_srv = launch(other_port)
        good = make_token(tmp, port, suffix="good")
        expired = make_token(tmp, port, lifetime=1, suffix="expired")
        expiry_deadline = time.monotonic() + 1
        other_addr_good = make_token(tmp, other_port, suffix="address-valid")
        assert_case("valid other-address control", run_probe(other_port, other_addr_good, True)==0, "connected+echo on target server")
        other_addr = make_token(tmp, other_port, suffix="address-reject", ident=client_id+1)
        assert_case("normal token", run_probe(port, good, True)==0, "connected; reliable+unreliable echoes received")
        if os.getenv("ZLINK_UDP_TEST_KILL_SERVER_BEFORE_REJECTION") == "1":
            srv.kill(); srv.wait(timeout=2)
        time.sleep(max(0, expiry_deadline - time.monotonic()))
        assert_case("expired token", reject_probe(port, expired, srv), "no connected event; server remained alive")
        wrong_key = make_token(tmp, port, token_key="01" * 32, suffix="wrong-key")
        assert_case("wrong-key token", reject_probe(port, wrong_key, srv), "no connected event; server remained alive")
        addr_capture=pathlib.Path(tmp)/"address-request.bin"
        addr_env=dict(os.environ,ZLINK_UDP_CAPTURE_REQUEST=str(addr_capture),ZLINK_UDP_DROP_PACKETS="1")
        addr_probe=subprocess.Popen([probe,"127.0.0.1",str(other_port),hex(protocol),hex(client_id+1),str(other_addr),"1","1200"],env=addr_env)
        children.append(addr_probe)
        deadline=time.monotonic()+2
        while not addr_capture.exists() and time.monotonic()<deadline: time.sleep(.01)
        assert_case("valid other-server token captured",addr_capture.exists(),"fresh token request captured while target server is running")
        addr_probe.terminate(); addr_probe.wait(timeout=2)
        address_sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); address_sock.bind(("127.0.0.1",0)); address_sock.settimeout(.4)
        address_sock.sendto(addr_capture.read_bytes(),("127.0.0.1",port))
        try: address_response=address_sock.recvfrom(65535)[0]
        except socket.timeout: address_response=b""
        assert_case("other running server address rejected",len(address_response)==0,f"valid token targeted at running server {other_port}; wrong-server response={len(address_response)}B")
        address_sock.close()
        if lifecycle:
            first=make_token(tmp,port,suffix="life-a",ident=client_id+20)
            second=make_token(tmp,port,suffix="life-b",ident=client_id+21)
            result=subprocess.run([lifecycle,"127.0.0.1",str(port),hex(protocol),str(client_id+20),str(first),str(second)],timeout=8)
            assert_case("two-client process lifetime",result.returncode==0,f"pre-connect send rejected; second client echoed after first destroy; exit={result.returncode}")
        if backpressure:
            # A dedicated server, killed mid-test, so the client's timeout is deterministic.
            bp_port=free_port(); bp_srv=launch(bp_port)
            bp=make_token(tmp,bp_port,suffix="backpressure",ident=client_id+30)
            ready=pathlib.Path(tmp)/"bp.ready"; go=pathlib.Path(tmp)/"bp.go"
            bp_proc=subprocess.Popen([backpressure,hex(protocol),str(client_id+30),str(bp),str(ready),str(go)],
                                     env=dict(os.environ,ZLINK_UDP_MAX_EVENTS="3"))
            children.append(bp_proc)
            deadline=time.monotonic()+8
            while not ready.exists() and bp_proc.poll() is None and time.monotonic()<deadline: time.sleep(.01)
            bp_srv.kill(); bp_srv.wait(timeout=2); go.touch()
            bp_rc=bp_proc.wait(timeout=8)
            assert_case("full event queue keeps reliable messages and status events",ready.exists() and bp_rc==0,
                        f"ready={ready.exists()} exit={bp_rc}")

        held_token = make_token(tmp, port, suffix="held", ident=client_id+4)
        held_ready = pathlib.Path(tmp)/"held.ready"
        held_env = dict(os.environ, ZLINK_UDP_AUTH_READY_FILE=str(held_ready))
        held = subprocess.Popen([probe,"127.0.0.1",str(port),hex(protocol),hex(client_id+4),str(held_token),"1","3500","--hold"], env=held_env)
        children.append(held)
        deadline=time.monotonic()+2
        while not held_ready.exists() and time.monotonic()<deadline:
            if held.poll() is not None: raise RuntimeError(f"held client exited before connect: {held.returncode}")
            time.sleep(.01)
        assert_case("held client ready", held_ready.exists(), "connected event and ready file")
        assert_case("same token while active", reject_probe(port, held_token, srv), "no connected event; server and first client process remained alive")
        assert_case("held client remained connected", held.poll() is None, "process alive after token reuse attempt")
        held.wait(timeout=5); assert_case("held client completed hold", held.returncode==0, f"exit={held.returncode}")
        assert_case("same token after disconnect", reject_probe(port, held_token, srv), "no connected event; server remained alive")

        # A live held client and malformed packet stream exercise the ReceivePacket drain path.
        live_token=make_token(tmp,port,suffix="live",ident=client_id+5)
        live_ready=pathlib.Path(tmp)/"live.ready"
        echo_file=pathlib.Path(tmp)/"live.echoes"
        live_env=dict(os.environ,ZLINK_UDP_AUTH_READY_FILE=str(live_ready),ZLINK_UDP_AUTH_ECHO_FILE=str(echo_file))
        live=subprocess.Popen([probe,"127.0.0.1",str(port),hex(protocol),hex(client_id+5),str(live_token),"1","3000","--hold"],env=live_env)
        children.append(live)
        deadline=time.monotonic()+2
        while not live_ready.exists() and time.monotonic()<deadline: time.sleep(.01)
        assert_case("attack client connected",live_ready.exists(),"ready file observed")
        time.sleep(.15)
        before=echo_count(echo_file)
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
            for _ in range(200): sock.sendto(b"",("127.0.0.1",port)); sock.sendto(b"x"*1301,("127.0.0.1",port))
        # Heartbeats go out every 100 ms. A drain that stalls on bad datagrams stays stuck for
        # ~400 packets / 60 Hz = ~6.7 s; a healthy drain resumes as soon as a heartbeat (or its
        # reliable resend, 100 ms) gets through, even if the kernel dropped some under the burst.
        burst_end=time.monotonic(); after=before
        while after<=before and time.monotonic()-burst_end<1.5:
            time.sleep(.02); after=echo_count(echo_file)
        resumed_ms=int((time.monotonic()-burst_end)*1000)
        assert_case("no normal-client delay during malformed burst",after>before,f"heartbeat echoes before={before} after={after} resumed_after={resumed_ms}ms (limit 1500ms)")

        # A fresh, valid connect request is captured for a source that has not connected.
        capture=pathlib.Path(tmp)/"spoof-request.bin"
        capture.unlink(missing_ok=True)
        drop_env=dict(os.environ,ZLINK_UDP_CAPTURE_REQUEST=str(capture),ZLINK_UDP_DROP_PACKETS="1")
        spoof_token=make_token(tmp,port,suffix="spoof",ident=client_id+6)
        dropped=subprocess.Popen([probe,"127.0.0.1",str(port),hex(protocol),hex(client_id+6),str(spoof_token),"1","3000"],env=drop_env)
        children.append(dropped)
        deadline=time.monotonic()+2
        while not capture.exists() and time.monotonic()<deadline: time.sleep(.01)
        assert_case("fresh request captured",capture.exists(),"unique process capture path exists")
        request=capture.read_bytes(); dropped.terminate(); dropped.wait(timeout=2)
        sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); sock.bind(("127.0.0.1",0)); sock.settimeout(2)
        sock.sendto(request,("127.0.0.1",port))
        try: response,source=sock.recvfrom(65535)
        except socket.timeout: response=b""
        assert_case("valid token spoof-source response",len(response)<=len(request) and len(response)==333,
                    f"request={len(request)}B response={len(response)}B from={source if response else 'none'}")
        sock.close()

        # Independent sockets observe each attacker's response bytes rather than trusting server counters.
        attack=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); attack.bind(("127.0.0.1",0)); attack.settimeout(.25)
        for payload in (b"bad", b"x"*1301): attack.sendto(payload,("127.0.0.1",port))
        received=0
        try:
            while True: received += len(attack.recvfrom(65535)[0])
        except socket.timeout: pass
        assert_case("attacker response bounded",received<=1304,f"request=1304B response={received}B")
        attack.close()

        def attack_bytes(label, source_ip, packets):
            sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); sock.bind((source_ip,0)); sock.settimeout(.2)
            sent_bytes=0
            for payload in packets:
                sock.sendto(payload,("127.0.0.1",port)); sent_bytes+=len(payload)
            response_bytes=0
            try:
                while True: response_bytes+=len(sock.recvfrom(65535)[0])
            except socket.timeout: pass
            sock.close()
            assert_case(label,response_bytes<=sent_bytes,f"packets={len(packets)} request={sent_bytes}B response={response_bytes}B")
        attack_bytes("source-port spoof", "127.0.0.1", [request])
        attack_bytes("source-address spoof", "127.0.0.2", [request])
        attack_bytes("request replay", "127.0.0.1", [request]*8)
        attack_bytes("request flood", "127.0.0.1", [request]*3000)
        final_echoes=echo_count(echo_file)
        assert_case("normal client survives attacks",live.poll() is None,"held client process alive through malformed/spoof/replay/flood packets")
        assert_case("normal client remains connected through attacks",live.returncode is None and final_echoes>after,
                    f"process_alive={live.poll() is None} heartbeat echoes after malformed={after} final={final_echoes}")
        live.wait(timeout=5)
        assert_case("held attack client completes",live.returncode==0,f"exit={live.returncode}")
        if srv.poll() is not None: raise RuntimeError(f"server exited during attacks: {srv.returncode}")
    finally:
        had_test_error = sys.exc_info()[0] is not None
        for p in children:
            if p is None: continue
            if p.poll() is None: p.send_signal(signal.SIGTERM)
        outputs={}
        for p in children:
            try: outputs[p]=p.communicate(timeout=5)[1]
            except subprocess.TimeoutExpired:
                p.kill(); outputs[p]=p.communicate()[1]
        for p in (srv,other_srv):
            if p is None: continue
            out=outputs.get(p,"")
            if had_test_error: continue
            if p.returncode!=0: raise RuntimeError(f"server exit={p.returncode}; output={out[-2000:]}")
            lines=[line for line in out.splitlines() if line.startswith("TRAFFIC ")]
            if not lines: raise RuntimeError("증폭 계측 꺼짐: missing TRAFFIC lines")
            if any("AMPLIFICATION_FAIL" in line for line in out.splitlines()):
                raise RuntimeError("amplification accounting exceeded request bytes")
            for line in lines: print("OBS "+line,flush=True)
