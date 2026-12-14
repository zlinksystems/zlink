import os, select, signal, socket, subprocess, sys, time
server=sys.argv[1]
with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
    s.bind(("127.0.0.1",0)); port=s.getsockname()[1]
p=subprocess.Popen([server,str(port),"0x11223344556677","00"*32,"--amplification-mutation-test"],
                   stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
try:
    # Read the pipe directly and split lines here: a buffered readline after select can
    # take several lines at once and leave the expected one unseen by the next select.
    deadline=time.monotonic()+3
    line=""
    pending=b""
    found=False
    while not found and time.monotonic()<deadline:
        ready,_,_=select.select([p.stderr],[],[],max(0,deadline-time.monotonic()))
        if not ready: break
        chunk=os.read(p.stderr.fileno(),4096)
        if not chunk: break
        *lines,pending=(pending+chunk).split(b"\n")
        for raw in lines:
            line=raw.decode(errors="replace").strip()
            if "AMPLIFICATION_FAIL" in line:
                found=True
                break
    if "AMPLIFICATION_FAIL 127.0.0.1:9 request=1 response=2" not in line:
        raise RuntimeError("one-byte response mutation did not trip the server assertion: "+line)
    print("PASS +1-byte response mutation rejected: "+line,flush=True)
finally:
    p.send_signal(signal.SIGTERM)
    p.communicate(timeout=3)
