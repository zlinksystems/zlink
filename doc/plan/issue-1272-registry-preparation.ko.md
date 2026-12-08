# #1272 Go·Python·Rust registry 게시 준비 초안

이 문서는 게시 이름과 경로 결정을 위한 작업 초안이다. registry에 실제로 게시하거나
공개 계약을 확정하지 않는다.

## 이름 조사

2026-12-04 조회 결과:

| Registry | 현재 이름 | 조사 결과 | 준비 후보 |
| --- | --- | --- | --- |
| crates.io | `zlink` | `Async Varlink API` 프로젝트가 사용 중 | `zlink-systems` (조회 시 404) |
| PyPI | `zlink` | Patrick Gillan의 zettelkasten 도구가 사용 중 | `zlink-systems` (조회 시 404) |

이름 조회는 점유 여부를 보장하지 않는다. 게시 직전에 다시 확인하고 대표 계정으로
이름을 확보해야 한다. Python 배포 이름은 `zlink-systems`로 바꾸되 Python import
패키지 `zlink`는 유지할 수 있다. Rust는 Cargo package 이름을 `zlink-systems`로
하고 `[lib] name = "zlink"`를 유지하면 Rust 소스의 `zlink::` 경로를 보존할 수 있다.
두 변경은 아직 적용하지 않았다.

## Go vanity 경로 제안

현재 `https://zlink.systems/zlink?go-get=1`은 404다. Go module은 저장소의
`bindings/go` 하위 디렉터리에 있다. 제안 경로는 `zlink.systems/zlink/go`이며,
모듈 경로도 이 값으로 맞추고 module subdirectory에 맞는 `go/vX.Y.Z` 태그를
사용한다. Vanity 응답은 해당 경로에 다음 메타를 제공하고 저장소 루트를 지정해야 한다.

```html
<meta name="go-import" content="zlink.systems/zlink/go git https://github.com/zlink-systems/zlink">
```

이 안은 Go 모듈 경로와 사용자 import 경로를 변경한다. 기존 `zlink.systems/zlink`
경로 호환 여부와 도메인 사이트의 배포 위치를 확인한 뒤 최종 결정해야 한다. 현재
문서 사이트는 `docs.zlink.systems`를 사용하므로 `zlink.systems`의 vanity 응답을
누가 어디에 배포할지도 확인이 필요하다.

## Release workflow

현재 workflow는 `PYPI_API_TOKEN` 또는 `CRATES_IO_TOKEN`이 없으면 해당 게시를 건너뛰고 성공으로 끝난다.
토큰이 없을 때 실패로 바꿀지는 결정이 필요하다(릴리즈를 막을 수 있어 이 문서는 바꾸지 않았다).
Go 게시 방식과 Python/Rust package 이름은 결정 전이므로 workflow의 게시 구현은 추가하지 않았다.

## 대표님 결정/준비 필요

- PyPI 및 crates.io 이름을 `zlink-systems`로 사용할지 확정하고 두 계정에서 이름 확보.
- PyPI `PYPI_API_TOKEN`, crates.io `CRATES_IO_TOKEN`을 release 저장소 secret에 등록.
- Rust package 이름과 Python distribution 이름을 `zlink-systems`로 바꾸고 기존
  코드 import 이름(`zlink`)을 유지하는 안 승인.
- Go 경로 `zlink.systems/zlink/go`와 import 경로 변경 승인, vanity meta 배포 담당 및
  호스팅 위치 확정.
- Go `go/vX.Y.Z` 태그와 release 태그 자동 생성/수동 생성 책임 확정. 실제 게시 전
  공개 설치·import·버전 확인 절차와 새 환경 검증을 수행.
- 세 registry의 이름 점유 상태를 실제 게시 직전에 다시 확인.
