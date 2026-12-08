[English](./framework-cpp-0.35.1.md) | [한국어](./framework-cpp-0.35.1.ko.md)

# ZLink C++ Framework 0.35.1 릴리스 노트

Framework 0.35.1은 C++ binding 1.27.0과 Core 1.27.0을 사용합니다.

## 결함 수정

- 준비 유효시간이 지나 target에서 제거된 Actor Join 준비에 Restore 요청이 도착하면 source Join을 `Unavailable`로 끝냅니다. (#6572, #6580)

## 검증 및 내부 정리

- Ready command 시험을 전용 파일로 옮기고 host relocation fixture를 공유합니다. (#6579)
- Join completion 경로에서 사용하지 않는 source Spot 인자를 제거했습니다. 공개 API와 wire 형식은 바뀌지 않습니다. (#6583)
- Source Preserve의 aborted participant record 구성을 Location codec 한 곳으로 모았습니다. 공개 API와 wire 형식은 바뀌지 않습니다. (#6611)
- C++ 템플릿은 게시된 Framework 0.35.0을 사용합니다. 일부 e2e 시나리오의 실행 기한을 시나리오마다 새로 계산했습니다. (#6586)

## 설치

플랫폼에 맞는 Framework archive를 [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.1)에서 선택하십시오.

릴리스 태그는 [`framework-cpp/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.1)입니다.
