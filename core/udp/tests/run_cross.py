#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import os
import pathlib
import subprocess
import sys
import time
import socket
import tempfile
from mutation_source import copy_mutation_source


def run(command, timeout=120, env=None):
    try:
        return subprocess.run(command, check=True, text=True, capture_output=True, timeout=timeout, env=env)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(f"command failed ({error.returncode}): {command}\nstdout:\n{error.stdout}\nstderr:\n{error.stderr}") from None
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"command timed out after {timeout}s: {command}\nstdout:\n{error.stdout}\nstderr:\n{error.stderr}") from None


def cross_crypto(openssl_probe, sodium_probe):
    for cipher in ("chacha", "xchacha"):
        os_ct = run([openssl_probe, "encrypt", cipher]).stdout.strip()
        so_ct = run([sodium_probe, "encrypt", cipher]).stdout.strip()
        if os_ct != so_ct:
            raise RuntimeError(f"{cipher}: OpenSSL and sodium ciphertext bytes differ")
        for source, target, label in ((openssl_probe, sodium_probe, "OpenSSL -> sodium"),
                                      (sodium_probe, openssl_probe, "sodium -> OpenSSL")):
            plain = run([target, "decrypt", cipher, run([source, "encrypt", cipher]).stdout.strip()]).stdout.strip()
            expected = "4f70656e53534c20616e6420736f6469756d206d7573742073686172652065786163742077697265206279746573"
            if plain != expected:
                raise RuntimeError(f"{cipher}: {label} plaintext mismatch")
        print(f"PASS {cipher} cross-backend ciphertext and decrypt")


def cross_issuer_open(openssl_probe, sodium_probe):
    # Opens the same token with the OpenSSL and sodium issuer builds; the sealed claims must match.
    for issuer, label in ((openssl_probe, "OpenSSL"), (sodium_probe, "sodium")):
        token = run([issuer, "issue"]).stdout.strip()
        opened = [run([probe, "open", token]).stdout.strip() for probe in (openssl_probe, sodium_probe)]
        if opened[0] != opened[1] or "client_id=424242" not in opened[0] or "spot=203.0.113.7:40000" not in opened[0]:
            raise RuntimeError(f"{label}-issued token opens differently:\nOpenSSL: {opened[0]}\nsodium: {opened[1]}")
        print(f"PASS {label}-issued connect token opens identically with OpenSSL and sodium zlink_udp_open_connect_token")


def yojimbo_interop(server, client):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    server_proc = subprocess.Popen([server, port], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    client_proc = None
    deadline = time.monotonic() + 60.0
    try:
        client_proc = subprocess.Popen([client, port], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        while time.monotonic() < deadline:
            if client_proc.poll() is not None and server_proc.poll() is not None:
                break
            if client_proc.poll() is not None and client_proc.returncode != 0:
                break
            time.sleep(0.01)
        if client_proc.poll() is None:
            client_proc.kill()
        if server_proc.poll() is None:
            server_proc.kill()
        client_out = client_proc.communicate(timeout=1)[0]
        server_out = server_proc.communicate(timeout=1)[0]
        if (client_proc.returncode != 0 or "client verified reliable=10000 unreliable_last=10000" not in client_out
                or "simulator_loss=5% rtt=80ms bandwidth=0" not in client_out):
            raise RuntimeError(f"yojimbo client failed ({client_proc.returncode}):\n{client_out}\n{server_out}")
        if (server_proc.returncode != 0 or "server verified reliable=10000" not in server_out
                or "unreliable_last=10000" not in server_out
                or "simulator_loss=5% rtt=80ms bandwidth=0" not in server_out):
            raise RuntimeError(f"yojimbo server failed ({server_proc.returncode}):\n{server_out}\n{client_out}")
        print("PASS yojimbo OpenSSL server <-> sodium client; reliable=10000 ordered (max frame=65536B), unreliable monotonic/final, simulator loss=5% RTT=80ms")
    finally:
        for proc in (client_proc, server_proc):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait()


def main():
    source = pathlib.Path(sys.argv[1]).resolve()
    build = pathlib.Path(sys.argv[2]).resolve()
    cmake_options = sys.argv[3:]
    build.mkdir(parents=True, exist_ok=True)
    dirs = {backend: build / backend for backend in ("openssl", "sodium")}
    for backend, directory in dirs.items():
        run(["cmake", "-S", str(source), "-B", str(directory),
             f"-DZLINK_UDP_CRYPTO={backend}", "-DZLINK_UDP_CROSS_CHILD=ON",
             "-DCMAKE_BUILD_TYPE=Release", *cmake_options])
    run(["cmake", "--build", str(dirs["openssl"]), "--target", "udp_crypto_probe", "udp_issuer_open_probe", "udp_crypto_tests", "udp_yjmb_server", "zlink_udp_server", "udp_token_issuer", "-j3"])
    run(["cmake", "--build", str(dirs["sodium"]), "--target", "udp_crypto_probe", "udp_issuer_open_probe", "udp_yjmb_client", "zlink_udp_client", "zlink_udp_client_test", "udp_auth_probe", "udp_capacity_probe", "udp_client_lifecycle_tests", "-j3"])
    cross_crypto(str(dirs["openssl"] / "udp_crypto_probe"), str(dirs["sodium"] / "udp_crypto_probe"))
    cross_issuer_open(str(dirs["openssl"] / "udp_issuer_open_probe"), str(dirs["sodium"] / "udp_issuer_open_probe"))
    run([str(dirs["openssl"] / "udp_crypto_tests")])
    print("PASS OpenSSL udp_crypto_tests vectors, tamper rejection, and in-place decrypt")
    yojimbo_interop(str(dirs["openssl"] / "udp_yjmb_server"), str(dirs["sodium"] / "udp_yjmb_client"))
    result = run([sys.executable, str(source / "tests" / "test_auth.py"),
                  str(dirs["openssl"] / "zlink_udp_server"), str(dirs["openssl"] / "udp_token_issuer"),
                  str(dirs["sodium"] / "udp_auth_probe"), str(dirs["sodium"] / "udp_client_lifecycle_tests")],
                 timeout=60, env={**os.environ, "ZLINK_UDP_AUTH_TRAFFIC": "1"})
    print(result.stdout, end="")
    result = run([sys.executable, str(source / "tests" / "test_server_capacity.py"),
                  str(dirs["openssl"] / "zlink_udp_server"), str(dirs["openssl"] / "udp_token_issuer"),
                  str(dirs["sodium"] / "udp_auth_probe"), str(dirs["sodium"] / "udp_capacity_probe")],
                 timeout=180)
    print(result.stdout, end="")
    result = run([sys.executable, str(source / "tests" / "test_expired_request.py"),
                  str(dirs["openssl"] / "zlink_udp_server"), str(dirs["openssl"] / "udp_token_issuer"),
                  str(dirs["sodium"] / "udp_auth_probe"), "0"], timeout=50)
    print(result.stdout, end="")

    with tempfile.TemporaryDirectory(prefix="udp-expiry-mutation-") as temp_source:
        temp_source = pathlib.Path(temp_source)
        mutated_source, mutated_external = copy_mutation_source(source, temp_source)
        netcode = mutated_external / "yojimbo/netcode/netcode.c"
        contents = netcode.read_text()
        original = "if ( packet_connect_token_expire_timestamp <= current_timestamp )"
        assert contents.count(original) == 1
        netcode.write_text(contents.replace(original, "if ( 0 && packet_connect_token_expire_timestamp <= current_timestamp )"))
        expiry_build = temp_source / "build"
        run(["cmake", "-S", str(mutated_source), "-B", str(expiry_build),
             "-DZLINK_UDP_CRYPTO=openssl", "-DZLINK_UDP_CROSS_CHILD=ON", "-DCMAKE_BUILD_TYPE=Release",
             f"-DZLINK_UDP_EXTERNAL_DIR={mutated_external}",
             f"-DZLINK_UDP_BOOST_DIR={pathlib.Path(source).parents[0] / 'external/boost'}",
             *cmake_options])
        run(["cmake", "--build", str(expiry_build), "--target", "zlink_udp_server", "udp_token_issuer", "-j3"])
        result = run([sys.executable, str(source / "tests" / "test_expired_request.py"),
                      str(expiry_build / "zlink_udp_server"), str(expiry_build / "udp_token_issuer"),
                      str(dirs["sodium"] / "udp_auth_probe"), "1"], timeout=50)
        print(result.stdout, end="")

    response_mutation_build = build / "response-mutation"
    run(["cmake", "-S", str(source), "-B", str(response_mutation_build),
         "-DZLINK_UDP_CRYPTO=openssl", "-DZLINK_UDP_CROSS_CHILD=ON",
         "-DZLINK_UDP_AUTH_MUTATION_INFLATE=ON", "-DCMAKE_BUILD_TYPE=Release", *cmake_options])
    run(["cmake", "--build", str(response_mutation_build), "--target", "zlink_udp_server", "-j3"])
    result = run([sys.executable, str(source / "tests" / "test_inflate_mutation.py"),
                  str(response_mutation_build / "zlink_udp_server")], timeout=5)
    print(result.stdout, end="")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        raise
