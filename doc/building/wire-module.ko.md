# wire 생성 모듈 가져오기

이 문서는 Runtime을 빌드하는 사람이 `zlink-wire` 저장소의 생성 모듈을 어떻게 가져오고, tag를 어떻게 고정하고 갱신하며, 가져오기가 실패하면 무엇을 보는지 설명한다. 저장소 경계의 계약은 [저장소 경계와 버전 고정](../../framework/doc/framework/common/spec/server/02-channel-transport/06-wire-protocol.ko.md)이 소유하며, 이 문서는 그 계약을 지키는 빌드 절차만 정한다.

## 가져오는 방식

`framework/wire.lock`이 고정한 tag의 묶음을 가져오기 스크립트(`bash scripts/wire/fetch-wire.sh`)가 `framework/runtime/wire/`에 푼다. 이 폴더는 git이 추적하지 않는다. 각 언어 Runtime의 빌드는 이 폴더 하나만 참조하며, 언어마다 이 경로를 정하는 곳은 빌드 설정 안에 한 곳이다.

가져오는 방식을 패키지 게시로 바꾸더라도 Runtime의 참조 지점은 언어당 한 곳이므로 그 한 곳만 바뀐다.

## 잠금 파일 형식

`framework/wire.lock`은 다음 세 값을 모두 적는다.

| 값 | 의미 | 필요한 이유 |
|---|---|---|
| `tag` | `zlink-wire`의 버전 tag(`vMAJOR.MINOR.PATCH`) | 사람이 읽는 버전이다 |
| `commit` | tag가 가리키는 커밋 SHA | tag는 다른 커밋으로 옮겨질 수 있어서 커밋으로 대조한다 |
| `sha256` | 묶음의 sha256(`git ls-tree -r --full-tree HEAD` 출력의 sha256) | 같은 커밋에서 만든 묶음이 변조되지 않았는지 확인한다. git 객체 기준이라 줄바꿈·체크아웃 설정·플랫폼에 따라 달라지지 않는다 |

스크립트는 세 값을 모두 검증한다. 하나라도 다르면 묶음을 풀지 않고 비영 종료 코드(2: commit 불일치, 3: sha256 불일치, 4: 내려받기 실패, 1: 잠금 파일 오류)로 끝난다. 검증을 통과해 푼 폴더에는 `.verified-commit` 파일이 남는다.

## 갱신 절차

1. `zlink-wire`에서 schema 변경을 검토하고 새 tag를 만든다.
2. 이 저장소에서 `bash scripts/wire/fetch-wire.sh --update vX.Y.Z`를 실행해 새 tag의 커밋 SHA와 묶음 sha256을 `framework/wire.lock`에 쓴다.
3. 잠금 파일의 diff를 리뷰한다. diff는 세 값의 변경뿐이어야 한다.
4. 네 언어의 codec 시험이 새 tag의 golden fixture로 통과하는지 확인한다.

## 가져오기가 실패할 때

가져오기 스크립트는 실패를 조용히 넘기지 않고 비영 종료 코드로 끝난다.

| 상황 | 동작 |
|---|---|
| tag가 잠금 파일의 `commit`과 다른 커밋을 가리킨다 | 중단한다. tag가 옮겨졌는지 `zlink-wire`에서 확인한다 |
| 내려받은 묶음의 sha256이 `sha256`과 다르다 | 중단한다. 묶음을 풀지 않는다 |
| 오프라인이거나 CI 캐시에 묶음이 없다 | 중단한다. 이전에 풀어 둔 폴더가 있어도 잠금 파일과 대조하지 않은 폴더는 쓰지 않는다 |
| `zlink-wire` 읽기 권한이 없다 | 중단한다. 가져오는 데 쓰는 토큰은 로그에 출력하지 않는다 |

[Framework 작업 공간 구성](./framework-workspace.ko.md)의 기본 빌드는 이 폴더가 있어야 시작할 수 있으므로, 빌드 전에 가져오기 스크립트를 실행한다.
