#!/bin/bash
bash <<'IMAGE' || exit 8
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
export LOCATION_SERVER_VERSION=0.37.0
tag=ghcr.io/zlinksystems/zlink-location:0.37.0
mkdir -p .artifacts/go .artifacts/location-dist
time docker run --rm --name jls-go-build -u "$(id -u):$(id -g)" -v "${PWD}:/src" -w /src -e HOME=/tmp -e GOPATH=/src/.artifacts/go -e GOFLAGS=-modcacherw -e LOCATION_SERVER_VERSION -e LOCATION_DIST=/src/.artifacts/location-dist golang:1.27.5 bash scripts/location-server/build.sh linux-x64
bash scripts/location-server/image.sh "$tag" linux/amd64 .artifacts/location-dist/linux-x64
docker image inspect -f '{{.Id}} {{.Size}}' "$tag"
IMAGE
# ShoppingMall starts orders while one node relocates. How often does the relocation fail?
O=/tmp/jls-rep; mkdir -p $O
for i in 1 2 3 4 5 6; do for l in java kotlin; do
  t=$SECONDS; timeout -k 20 400 bash samples/$l/ShoppingMall/run_sample.sh > $O/$l-$i.log 2>&1; rc=$?
  echo "RESULT after $l $i rc=$rc sec=$((SECONDS-t)) changed=$(grep -c 'workload changed during host preflight' $O/$l-$i.log)"
  [ $rc = 0 ] || { grep -nE 'Exception:|relocation failed|Timed out|error:|^e: ' $O/$l-$i.log | sort -u -k2 | head -n 6 | cut -c1-260; tail -n 4 $O/$l-$i.log | cut -c1-260; }
done; done
docker ps -a --format 'LEFT {{.Names}}'
