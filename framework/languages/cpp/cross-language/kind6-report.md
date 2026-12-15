# STREAM kind 6 교차 언어 하니스 (#29)

기본 행렬은 .NET·Java·Node.js·C++ 서버에 .NET·Java·C++ connector를 TCP로 연결하는
12개 셀과 Chromium의 TypeScript connector를 WS로 연결하는 4개 셀이다. 각 언어의
자체 조합을 대조군에 포함한다. `--extended`는 native connector의 WS 12개 셀을 추가한다.
TLS와 WSS에는 암호화 전 평문 관측 지점이 필요하다. Kotlin과 Unity WebGL은 별도 공개
표면이므로 이 행렬의 범위에서 제외한다.

## 배치와 변경 이유

기존 smoke에 stage를 추가하면 호스트 기동과 로그 처리를 재사용할 수 있다. 별도 실행기는
하나의 SHA에서 Core와 binding을 빌드하고 단일 셀의 관측 증거를 보존할 수 있다.
#29에서 채택한 별도 실행기를 C++ `cross-language`의 기존 시나리오 스크립트 옆에 두고,
언어별 드라이버는 각 언어의 `cross-language` 트리에 둔다.

| 구성 | 경로와 역할 |
|---|---|
| 공용 실행기 | `run-xlang.sh`와 `run-xlang.py`가 SHA·셀·빌드 대상을 선택하고 증거를 판정한다. `build-xlang.sh`는 기존 wire fetch 및 local-package 스크립트를 호출한다. |
| 중계 및 관측 | `kind6-driver`가 `kind6-scenario.py`를 실행한다. `observe-write.c`가 대상 loopback 소켓의 쓰기를 관측한다. `kind6_contract.py`는 시나리오와 판정기에 공통 입력 데이터를 제공한다. |
| C++ | `kind6.cpp`가 공개 STREAM의 `write_packet`, `unreliable`, connector `on<T>`를 사용한다. `kind6.cmake`가 이 시험의 실행 파일을 기존 Framework 및 stream e2e client 타깃에 링크한다. |
| .NET | `../../dotnet/cross-language/Kind6/`의 프로젝트가 공개 `IZLinkSessionContext.Client.Send`·`Unreliable(byte)`와 connector `On<T>`를 사용한다. |
| Java | `../../java/cross-language/Host`의 kind 6 fixture가 공개 Spring configurer와 STREAM send·connector API를 사용한다. `kind6.init.gradle`은 시험 빌드의 launcher 진입점을 설정한다. |
| Node.js / TS | `../../node/cross-language/`의 서버 드라이버가 Nest STREAM session의 공개 API를 사용한다. Chromium 드라이버는 공개 TS connector의 콜백과 오류를 수집한다. |

기존 하니스의 아카이브는 패키지 스크립트가 필요로 하는 Git 메타데이터를 포함하지
않았다. 실행기는 대상 커밋에 고정된 임시 Git 작업 사본을 만들고 로컬 Git 객체를
참조한다. 기존 패키지 스크립트와 Core provenance 생성기를 그대로 호출한다. 하니스
체크아웃의 드라이버를 사용하므로 하니스가 들어가기 전의 커밋도 지정할 수 있다.
Java와 C++은 시험 전용 Gradle·CMake 설정으로 드라이버를 빌드한다. workflow는
저장소 소스를 사용하며 이전 초안의 외부 하니스 아티팩트 입력은 제거했다.

## 판정 기준

1. 공개 connector에 push handler를 등록하고 제어 요청의 nonce 응답으로 동일 session을
   확인한다. 자동 재접속과 heartbeat를 끈다.
2. 중계의 서버 송신 방향 읽기를 정지하고 8 MiB padding을 포함한 신뢰 `R/0`을
   제출한다. 서버 소켓의 송신 큐에 바이트가 남고 TCP 수신 창이 닫혔으며 마지막 쓰기에
   미수락 바이트가 있을 때 차단을 확인한다. 신뢰 `R/1`부터 `R/5`까지의 5건과 비신뢰
   300건을 제출한다. 300건은 채널 0·200·255에 각각 순번 0–99로 제출한다.
   중계 읽기 재개 전에 모든 송신 수락을 확인한다.
3. 재개 뒤 캡처한 `R/0` 헤더와 payload의 범위 안에 차단된 쓰기가 속하는지 확인한다.
   차단은 첫 제출보다 앞서야 한다. 차단부터 읽기 재개까지 추가 쓰기 진행이 없어야 하고,
   해당 프레임의 마지막 바이트는 재개 뒤에 쓰여야 한다. 전체 쓰기 바이트와 중계 캡처
   크기가 일치해야 한다.
4. TCP의 바이트 스트림과 WS data frame에서 STREAM 헤더를 읽는다. 각 payload의 codec,
   kind, 채널, 세대, 압축 플래그와 actor·request 필드 부재를 확인한다. 비신뢰 프레임은
   kind 6, unbound generation 0이며 STREAM body가 890바이트 이하여야 한다.
5. 신뢰 6건의 FIFO와 비신뢰 채널별 마지막 값 한 건을 확인한다. 두 큐에 데이터가
   남아 있는 동안 전송이 교대해야 한다. 처음 선택한 큐의 두 경우를 모두 허용한다.
   교대는 packet 이름이 아니라 큐 단위로 판정한다. 서버 heartbeat ping 같은 control
   frame도 신뢰 큐의 한 차례로 센다(`evidence.json`의 `queue_order`).
   신뢰 `END`와 마지막 nonce 응답까지 확인한 뒤 공개 API로 닫는다. 종료까지
   수집한 connector 콜백의 순서·개수·payload는 wire 캡처와 같아야 한다.

`evidence.json`은 송신 수락, 차단·해제 시각, 오프셋, wire 헤더·payload, 콜백 순서와
종료 이유를 기록한다. `server.bin`은 서버 원본 바이트이며 `write.trace`는 쓰기 관측
기록이다. 실패 이유는 `verdict.txt`에 남는다. 실행·빌드 로그는 같은 실행 디렉터리에
보존한다.

## Core 패키지와 실행 절차

기본 실행은 대상 커밋에서 Core를 빌드한다. `XLANG_CORE_PREFIX`로 제공하는 패키지는
검증된 manifest, 대상과 동일한 버전, 변경 사항이 없는 source revision을 가져야 한다.
다른 revision에서 만든 패키지라면 두 커밋의 `core` Git tree도 같아야 한다. .NET
fixture의 native 라이브러리는 이 패키지의 `libzlink`와 바이트 단위로 비교한다.

[실행 방법과 수동 workflow 사용법](./README.ko.md#stream-kind-6-교차-언어-행렬)
