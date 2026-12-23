#!/usr/bin/env bash
# WSL2 배포판 안에서 root로 돈다. start-docker.ps1이 부른다.
#   packages  Docker 공식 apt 저장소에서 Docker Engine을 설치한다
#             (https://docs.docker.com/engine/install/ubuntu/)
#   daemon    dockerd가 TCP도 듣게 한다
#             (https://docs.docker.com/engine/daemon/remote-access/)
#   address   Windows에서 닿는 WSL 가상망 주소를 찍는다
#   diagnose  실패했을 때 볼 상태를 찍는다
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

address() {
  ip -4 -o addr show dev eth0 | awk 'NR == 1 { sub("/.*", "", $4); print $4 }'
}

case "${1:-}" in
  packages)
    # 처음 켠 Ubuntu는 스스로 apt를 돌릴 수 있다. 그 lock이 풀리기를 기다린다.
    apt=(apt-get -o DPkg::Lock::Timeout=180 -y -q)
    "${apt[@]}" update
    "${apt[@]}" install --no-install-recommends ca-certificates curl
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
    chmod a+r /etc/apt/keyrings/docker.asc
    . /etc/os-release
    cat > /etc/apt/sources.list.d/docker.sources <<SOURCES
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: ${UBUNTU_CODENAME:-$VERSION_CODENAME}
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
SOURCES
    "${apt[@]}" update
    "${apt[@]}" install --no-install-recommends docker-ce docker-ce-cli containerd.io
    ;;
  daemon)
    # TCP는 배포판의 loopback과 WSL 가상망 주소에서만 듣는다. 둘 다 이 러너 밖에서는 닿지 않는다.
    # --tls=false: TLS 없이 연다고 밝히지 않으면 dockerd가 시작을 15초 늦춘다.
    ip="$(address)"
    test -n "${ip}"
    install -m 0755 -d /etc/systemd/system/docker.service.d
    cat > /etc/systemd/system/docker.service.d/tcp.conf <<UNIT
[Service]
ExecStart=
ExecStart=/usr/bin/dockerd -H fd:// --containerd=/run/containerd/containerd.sock -H tcp://127.0.0.1:2375 -H tcp://${ip}:2375 --tls=false
UNIT
    systemctl daemon-reload
    systemctl restart docker
    systemctl --no-pager --lines=0 status docker
    ;;
  address)
    address
    ;;
  diagnose)
    set +e
    ps -p 1 -o comm=
    ip -4 addr
    ss -ltnp
    journalctl --no-pager -u docker -u containerd -n 200
    dmesg | tail -n 60
    ;;
  *)
    echo "usage: $0 packages|daemon|address|diagnose" >&2
    exit 2
    ;;
esac
