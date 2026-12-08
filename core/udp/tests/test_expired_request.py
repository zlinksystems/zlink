import os, pathlib, socket, subprocess, sys, tempfile, time, signal
server,issuer,probe=sys.argv[1:4]
expect_response=sys.argv[4]=="1"
key="00"*32; protocol=0x11223344556677; client_id=0x1020304050607080
def free_port():
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1",0)); return s.getsockname()[1]
with tempfile.TemporaryDirectory(prefix="udp-expired-request-") as d:
    server_port,proxy_port=free_port(),free_port()
    server_env=os.environ.copy(); server_env["ZLINK_UDP_AUTH_TRACE"]="1"
    srv=subprocess.Popen([server,str(server_port),hex(protocol),key],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True,env=server_env)
    raw=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); raw.bind(("127.0.0.1",proxy_port)); raw.settimeout(2)
    try:
        time.sleep(.12)
        token=pathlib.Path(d)/"token"
        subprocess.run([issuer,f"127.0.0.1:{server_port}","35",hex(client_id),hex(protocol),key,str(token)],check=True,timeout=3)
        deadline=time.time()+35.2
        capture=pathlib.Path(d)/"request.bin"
        env=os.environ.copy(); env["ZLINK_UDP_CAPTURE_REQUEST"]=str(capture); env["ZLINK_UDP_DROP_PACKETS"]="1"
        client=subprocess.run([probe,"127.0.0.1",str(server_port),hex(protocol),hex(client_id),str(token),"0","1800"],env=env,timeout=4)
        if not capture.exists(): raise RuntimeError("failed to capture a connection request")
        packet=capture.read_bytes()
        time.sleep(max(0,deadline-time.time()+.3))
        raw.sendto(packet,("127.0.0.1",server_port))
        received=False
        try:
            raw.recvfrom(2048); received=True
        except socket.timeout: pass
        if received != expect_response:
            raise RuntimeError(f"expired raw request response expected={expect_response}, observed={received}")
        label="expired request accepted after mutation" if received else "expired request rejected by server"
        print(f"PASS {label}: request_bytes={len(packet)} response_bytes={1 if received else 0}",flush=True)
    finally:
        raw.close(); srv.send_signal(signal.SIGTERM); server_log=srv.communicate(timeout=3)[1]
        for line in server_log.splitlines():
            if "connection request" in line or line.startswith("TRAFFIC "): print("SERVER "+line,flush=True)
