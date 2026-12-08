#!/usr/bin/env python3
import os, pathlib, subprocess, sys
from mutation_source import copy_mutation_source

source=pathlib.Path(sys.argv[1]).resolve()
job=pathlib.Path(sys.argv[2]).resolve()
root=job/"mutations"
root.mkdir(parents=True,exist_ok=True)
log=[]

def run(args, timeout=180, env=None, output=None):
    result=subprocess.run(args,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout,env=env)
    if output: pathlib.Path(output).write_text(result.stdout)
    return result

def copy_source(name):
    return copy_mutation_source(source, root/name)[0]

def build(source_dir, build_dir, extra=()):
    cfg=run(["cmake","-S",str(source_dir),"-B",str(build_dir),"-DZLINK_UDP_CRYPTO=sodium","-DCMAKE_BUILD_TYPE=Debug",*extra],output=build_dir.parent/(build_dir.name+"-configure.log"))
    if cfg.returncode: raise RuntimeError(f"configure failed: {build_dir}")
    result=run(["cmake","--build",str(build_dir),"--target","zlink_udp_server","udp_token_issuer","udp_auth_probe","udp_client_lifecycle_tests","-j8"],timeout=240,output=build_dir.parent/(build_dir.name+"-build.log"))
    if result.returncode: raise RuntimeError(f"build failed: {build_dir}")

def expect_failure(name, command, env=None):
    result=run(command,timeout=90,env=env,output=root/(name+".log"))
    if result.returncode==0: raise RuntimeError(f"mutation escaped detection: {name}")
    first=next((line for line in result.stdout.splitlines() if "RuntimeError" in line or "FAIL" in line or "failed" in line.lower()),"nonzero exit observed")
    log.append(f"PASS {name}: mutation was detected ({first})")

mut1=copy_source("receive-zero")
message=mut1/"server/message.hpp"
body=message.read_text()
needle="packet.data.size() > MaxDatagramBytes) continue;"
assert body.count(needle)==1
message.write_text(body.replace(needle,"packet.data.size() > MaxDatagramBytes) return 0;"))
b1=root/"receive-zero-build"; build(mut1,b1)
expect_failure("receive-packet-zero",[sys.executable,str(mut1/"tests/test_auth.py"),str(b1/"zlink_udp_server"),str(b1/"udp_token_issuer"),str(b1/"udp_auth_probe"),str(b1/"udp_client_lifecycle_tests")])

mut2=copy_source("address-check")
netcode=mut2.parent/"external/yojimbo/netcode/netcode.c"
body=netcode.read_text(); needle="if ( !found_server_address )"; assert body.count(needle)==1
netcode.write_text(body.replace(needle,"if ( 0 && !found_server_address )"))
b2=root/"address-check-build"; build(mut2,b2)
expect_failure("server-address-check",[sys.executable,str(mut2/"tests/test_auth.py"),str(b2/"zlink_udp_server"),str(b2/"udp_token_issuer"),str(b2/"udp_auth_probe"),str(b2/"udp_client_lifecycle_tests")])

b3=root/"response-plus-one-build"
cfg=run(["cmake","-S",str(source),"-B",str(b3),"-DZLINK_UDP_CRYPTO=sodium","-DZLINK_UDP_AUTH_MUTATION_INFLATE=ON","-DCMAKE_BUILD_TYPE=Debug"],output=root/"response-plus-one-configure.log")
if cfg.returncode: raise RuntimeError("response mutation configure failed")
res=run(["cmake","--build",str(b3),"--target","zlink_udp_server","udp_token_issuer","udp_auth_probe","udp_client_lifecycle_tests","-j8"],timeout=240,output=root/"response-plus-one-build.log")
if res.returncode: raise RuntimeError("response mutation build failed")
expect_failure("response-packet-plus-one-byte",[sys.executable,str(source/"tests/test_auth.py"),str(b3/"zlink_udp_server"),str(b3/"udp_token_issuer"),str(b3/"udp_auth_probe"),str(b3/"udp_client_lifecycle_tests")])

baseline=job/"build"
env=dict(os.environ,ZLINK_UDP_TEST_KILL_SERVER_BEFORE_REJECTION="1")
expect_failure("server-death-is-not-rejection",[sys.executable,str(source/"tests/test_auth.py"),str(baseline/"zlink_udp_server"),str(baseline/"udp_token_issuer"),str(baseline/"udp_auth_probe"),str(baseline/"udp_client_lifecycle_tests")],env)

(job/"mutation.log").write_text("\n".join(log)+"\n")
print("\n".join(log))
