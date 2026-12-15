#!/usr/bin/env bash
# zlink-wire 생성 모듈을 가져와 framework/runtime/wire/ 에 푼다(zlink#6532).
#
#   bash scripts/wire/fetch-wire.sh                 # framework/wire.lock 대로 가져와 검증하고 푼다
#   bash scripts/wire/fetch-wire.sh --update vX.Y.Z # 새 tag의 commit·sha256을 wire.lock에 쓴다(풀지 않는다)
#   ZLINK_WIRE_REPO=<경로 또는 URL> ...             # 기본값은 GitHub의 zlinksystems/zlink-wire
#
# 태그 발행 전에는 --update refs/heads/<branch>로 브랜치의 commit과 sha256을 고정한다.
# 검증은 세 값(ref·commit·sha256)을 모두 한다. 하나라도 다르면 폴더를 건드리지 않고 비영 종료한다.
#   종료 코드: 1 사용법·잠금 파일 오류, 2 tag가 가리키는 commit 불일치, 3 묶음 sha256 불일치, 4 내려받기 실패
# sha256은 `git ls-tree -r --full-tree HEAD`(모드·blob SHA·경로) 출력의 sha256이다. git 객체 기준이라
# 줄바꿈·체크아웃 설정·압축 형식·플랫폼과 무관하게 같은 값이 나온다.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOCK="$ROOT/framework/wire.lock"
DEST="$ROOT/framework/runtime/wire"
REPO="${ZLINK_WIRE_REPO:-https://github.com/zlinksystems/zlink-wire.git}"
[ -d "$REPO" ] && REPO="file://$(cd "$REPO" && pwd)"

die() { echo "fetch-wire: $2" >&2; exit "$1"; }

if command -v sha256sum >/dev/null; then SHA=sha256sum; else SHA="shasum -a 256"; fi

lock_get() { sed -n "s/^$1=//p" "$LOCK" | head -n 1; }

mode=fetch
if [ "${1:-}" = "--update" ]; then
  mode=update; ref="${2:-}"
else
  [ -f "$LOCK" ] || die 1 "잠금 파일이 없다: $LOCK"
  ref="$(lock_get tag)"; branch="$(lock_get branch)"
  if [ -n "$branch" ]; then
    [ -z "$ref" ] || die 1 "tag와 branch를 함께 지정할 수 없다"
    ref="refs/heads/$branch"
  fi
  want_commit="$(lock_get commit)"; want_sha="$(lock_get sha256)"
  [ -n "$want_commit" ] && [ -n "$want_sha" ] || die 1 "잠금 파일에 commit과 sha256이 필요하다"
fi
case "$ref" in
  v[0-9]*.[0-9]*.[0-9]*) kind=tag; name="$ref" ;;
  refs/heads/*) kind=branch; name="${ref#refs/heads/}"
    git check-ref-format "$ref" || die 1 "유효하지 않은 branch: $ref" ;;
  *) die 1 "vMAJOR.MINOR.PATCH 또는 refs/heads/<branch>가 필요하다: $ref" ;;
esac

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
git -c core.autocrlf=false -c core.safecrlf=false clone -q --depth 1 --branch "$name" "$REPO" "$tmp/src" 2>"$tmp/clone.err" \
  || die 4 "내려받지 못했다(오프라인이거나 읽기 권한이 없다): $(tail -n 1 "$tmp/clone.err" | sed 's#//[^@/]*@#//***@#')"

commit="$(git -C "$tmp/src" rev-parse HEAD)"
sha="$(git -C "$tmp/src" ls-tree -r --full-tree HEAD | $SHA | cut -d' ' -f1)"

if [ "$mode" = update ]; then
  printf 'repo=zlinksystems/zlink-wire\n%s=%s\ncommit=%s\nsha256=%s\n' "$kind" "$name" "$commit" "$sha" > "$LOCK"
  echo "fetch-wire: $LOCK 를 $ref ($commit) 로 갱신했다. diff를 리뷰한다."
  exit 0
fi

[ "$commit" = "$want_commit" ] || die 2 "$ref 가 가리키는 commit($commit)이 잠금 파일($want_commit)과 다르다"
[ "$sha" = "$want_sha" ] || die 3 "묶음 sha256($sha)이 잠금 파일($want_sha)과 다르다. 풀지 않는다"

rm -rf "$DEST"; mkdir -p "$DEST"
git -C "$tmp/src" archive HEAD | tar -x -C "$DEST"
printf '%s\n' "$commit" > "$DEST/.verified-commit"
echo "fetch-wire: $ref ($commit)을 검증하고 $DEST 에 풀었다."
