#!/usr/bin/env bash
# fetch-wire.sh의 검증 동작을 임시 저장소로 확인한다(네트워크·zlink-wire 불필요).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT
mkdir -p "$T/repo" "$T/work/scripts/wire" "$T/work/framework"
cp "$ROOT/scripts/wire/fetch-wire.sh" "$T/work/scripts/wire/"
g() { git -C "$T/repo" -c user.name=t -c user.email=t@t "$@"; }
git init -q "$T/repo"; mkdir "$T/repo/generated"; printf 'a\n' > "$T/repo/generated/a.txt"; printf 'b\n' > "$T/repo/README.md"
g add -A; g commit -q -m init; g tag v1.0.0
export ZLINK_WIRE_REPO="$T/repo"
run() { bash "$T/work/scripts/wire/fetch-wire.sh" "$@" >/dev/null 2>&1 && echo 0 || echo $?; }
expect() { [ "$2" = "$3" ] || { echo "FAIL $1: rc=$2 (기대 $3)"; exit 1; }; echo "ok $1"; }
LOCK="$T/work/framework/wire.lock"
expect "잠금 없음은 1" "$(run)" 1
expect "update" "$(run --update v1.0.0)" 0
expect "정상 가져오기" "$(run)" 0
[ -f "$T/work/framework/runtime/wire/generated/a.txt" ] && [ -f "$T/work/framework/runtime/wire/.verified-commit" ] || { echo "FAIL 풀린 파일"; exit 1; }
cp "$LOCK" "$T/ok.lock"
sed -i 's/^commit=./commit=x/' "$LOCK"; expect "commit 불일치는 2" "$(run)" 2
cp "$T/ok.lock" "$LOCK"; sed -i 's/^sha256=./sha256=x/' "$LOCK"; expect "sha256 불일치는 3" "$(run)" 3
cp "$T/ok.lock" "$LOCK"; sed -i 's/^tag=.*/tag=v9.9.9/' "$LOCK"; expect "없는 tag는 4" "$(run)" 4
cp "$T/ok.lock" "$LOCK"; sed -i '/^sha256=/d' "$LOCK"; expect "값 누락은 1" "$(run)" 1

# 앞부분만 읽고 닫는 tar(macOS bsdtar SIGPIPE 141 재현): 파이프로 넘기면 141, 파일로 풀면 0.
cp "$T/ok.lock" "$LOCK"
dd if=/dev/zero bs=1024 count=256 of="$T/repo/generated/pad.bin" 2>/dev/null
g add -A; g commit -q -m pad; g tag v1.1.0
expect "pad update" "$(run --update v1.1.0)" 0
REAL_TAR="$(command -v tar)"
mkdir -p "$T/fakebin"
cat > "$T/fakebin/tar" <<EOF
#!/usr/bin/env bash
for arg in "\$@"; do
  case "\$arg" in
    -f|-*f*) exec "$REAL_TAR" "\$@" ;;
  esac
done
dd bs=1 count=1 >/dev/null 2>&1 || true
exit 0
EOF
chmod +x "$T/fakebin/tar"
rm -rf "$T/work/framework/runtime/wire"
expect "조기 종료 tar에서도 SIGPIPE 없이 성공" "$(PATH="$T/fakebin:$PATH" run)" 0
[ -f "$T/work/framework/runtime/wire/generated/pad.bin" ] || { echo "FAIL pad.bin 미추출"; exit 1; }
echo "PASS"
