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
L=java; SAMPLES="GameQuest ShoppingMall"
tag=$(cat location-server-image.txt)
docker image inspect -f 'image {{.Id}}' "$tag" || exit 8
B=$HOME/ai/jls-bin-$L; O=$HOME/ai/jls-out-$L; mkdir -p "$B" "$O"
real=$(command -v docker)
cat > "$B/docker" <<W
#!/bin/bash
a=(); for x in "\$@"; do [[ \$x =~ ^zlink-(redis|location)- ]] && x="jls-\$x"; a+=("\$x"); done
[ "\${a[0]}" != create ] || echo "\${a[*]}" >> "$O/created.txt"
exec $real "\${a[@]}"
W
chmod +x "$B/docker"; export PATH="$B:$PATH"; : > "$O/created.txt"
left() { docker ps -a --filter "name=jls-zlink-.*-$L-sample" --format '{{.Names}} {{.Status}}'; }
for s in $SAMPLES; do
  : > "$O/created.txt"; t=$SECONDS
  timeout -k 20 600 bash samples/$L/$s/run_sample.sh > "$O/$s.log" 2>&1; rc=$?
  echo "RESULT $L $s rc=$rc sec=$((SECONDS-t)) location=$(grep -c zlink-location- "$O/created.txt") redis=$(grep -c zlink-redis- "$O/created.txt") left=$(left | wc -l)"
  if [ $rc != 0 ]; then echo "--- $s"; grep -n -iE 'error|exception|fail|what went wrong' "$O/$s.log" | head -n 15; tail -n 40 "$O/$s.log" | cut -c1-300; fi
done

# A run that fails after the containers start, and a run that is interrupted, both remove their containers.
B=$HOME/ai/jls-bin-java; O=$HOME/ai/jls-out-java; export PATH="$B:$PATH"
left() { docker ps -a --filter "name=jls-zlink-.*-java-sample" --format '{{.Names}} {{.Status}}'; }
echo "before left=$(left | wc -l)"
F=samples/java/GameQuest/run_sample.sh; cp $F $O/keep.sh
awk '{print} /^redis_endpoint=/{print "echo injected failure >&2; exit 7"}' $O/keep.sh > $F
: > $O/created.txt; bash $F > $O/fail.log 2>&1; echo "FAILED-RUN rc=$? created=$(wc -l < $O/created.txt) left=$(left | wc -l)"
cat $O/keep.sh > $F
for sig in TERM INT; do
  : > $O/created.txt
  setsid python3 -c 'import signal,os,sys; signal.signal(signal.SIGINT, signal.SIG_DFL); os.execvp("bash", ["bash"]+sys.argv[1:])' $F > $O/int-$sig.log 2>&1 & p=$!
  for i in $(seq 1 600); do grep -q location_started $O/int-$sig.log && [ "$(wc -l < $O/created.txt)" -ge 2 ] && break; sleep 0.1; done
  sleep 2; during=$(left | wc -l); kill -$sig -- -$p; wait $p; echo "INTERRUPTED $sig rc=$? created=$(wc -l < $O/created.txt) during=$during left=$(left | wc -l)"
done
left; tail -n 5 $O/fail.log
