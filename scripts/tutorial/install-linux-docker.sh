#!/usr/bin/env bash
# WSL2 배포판 안에서 root로 돈다. start-linux-docker.ps1이 부른다.
#   packages  Docker 공식 apt 저장소에서 Docker Engine을 설치한다
#             (https://docs.docker.com/engine/install/ubuntu/)
#   daemon    dockerd가 WSL의 주소에서도 듣게 하고 그 주소만 찍는다
#             (https://docs.docker.com/engine/daemon/remote-access/)
#   diagnose  실패했을 때 볼 상태를 찍는다
set -euo pipefail

case "${1:-}" in
  packages)
    export DEBIAN_FRONTEND=noninteractive
    # 처음 켠 Ubuntu는 스스로 apt를 돌릴 수 있다. 그 lock이 풀리기를 기다린다.
    apt=(apt-get -o DPkg::Lock::Timeout=180 -y -q)
    "${apt[@]}" update
    "${apt[@]}" install --no-install-recommends ca-certificates curl
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
    . /etc/os-release
    echo "deb [signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
      > /etc/apt/sources.list.d/docker.list
    "${apt[@]}" update
    "${apt[@]}" install --no-install-recommends docker-ce docker-ce-cli containerd.io
    ;;
  daemon)
    # WSL의 주소는 이 러너 밖에서 닿지 않는다.
    # --tls=false: TLS 없이 연다고 밝히지 않으면 dockerd가 시작을 15초 늦춘다.
    ip="$(ip -4 -o addr show dev eth0 | awk 'NR == 1 { sub("/.*", "", $4); print $4 }')"
    test -n "${ip}"
    mkdir -p /etc/systemd/system/docker.service.d
    cat > /etc/systemd/system/docker.service.d/tcp.conf <<UNIT
[Service]
ExecStart=
ExecStart=/usr/bin/dockerd -H fd:// --containerd=/run/containerd/containerd.sock -H tcp://${ip}:2375 --tls=false
UNIT
    systemctl daemon-reload
    systemctl restart docker
    echo "${ip}"
    ;;
  diagnose)
    set +e
    ip -4 addr
    ss -ltnp
    journalctl --no-pager -u docker -u containerd -n 100
    ;;
  *)
    echo "usage: $0 packages|daemon|diagnose" >&2
    exit 2
    ;;
esac
