---
title: "로그인 버스트에서 인증 입장 제한 값 정하기 · Node/TypeScript"
---

<!-- generated:start -->
<!-- 이 파일은 `common/guide/server/40-login-admission.ko.md`에서 생성한다. 직접 고치지 않는다.
     고칠 곳은 공통 소스이고, `python3 doc/site/scripts/generate_language_guides.py`로 다시 만든다. -->
<!-- generated:end -->

# 로그인 버스트에서 인증 입장 제한 값 정하기

<!-- framework-adapter-nav:start -->
[가이드 홈](README.ko.md) | [이전: 12. 운영 — 런타임 메트릭 · graceful drain · readiness](12-operations.ko.md) | [다음: 옵션과 기본값](16-options.ko.md)
<!-- framework-adapter-nav:end -->

!!! info "이 장을 읽고 나면"

    인증 백엔드가 감당할 로그인 속도를 동시 인증 상한으로 바꾸고, 실제 버스트에서 상한과 대기 제한을 조정할 수 있습니다.

로그인 입장 제한은 인증 request가 인증 handler에 동시에 들어가는 수를 제한합니다. 먼저 백엔드의 지속 처리량과 인증 시간으로 동시 상한의 시작값을 계산하고, 부하 측정으로 그 값을 검증합니다. [인증 입장 제한 스펙](../../../common/spec/server/04-session/03-authentication-admission.ko.md)은 동작과 기본값을 정하며 이 가이드는 측정 방법을 설명합니다.

## 1. 제한이 적용되는 범위

1단계의 `MaxConcurrentAuthentications`는 한 node에서 동시에 처리하는 인증 request 수를 제한합니다. 대상은 설정한 `AuthenticationPacketName`과 이름이 같은 Request packet입니다. handler가 DB 조회나 Actor 생성을 기다리는 시간도 처리 중 수에 포함됩니다. 한도를 넘긴 요청은 handler에 들어가지 않고 거절되며, DB 조회와 Actor 생성도 시작하지 않습니다.

2단계 로그인 대기열은 선택 기능입니다. 대기열은 mesh 전체 FIFO 순번과 `estimatedWaitMs`를 client에 보여 주고 입장 ticket을 발급합니다. 실제 인증 수락은 여전히 1단계가 판정합니다. `AdmissionGlobalLimit`을 설정하면 mesh 전체의 동시 인증 실행 수도 제한합니다. 미설정 시에는 node별 예산을 사용합니다.

`estimatedWaitMs`는 최근 30초의 ticket 발급 속도로 계산한 대기 추정값입니다. 인증 처리량을 보장하거나 특정 대기자의 완료 시각을 보장하지 않습니다. Connector의 `MaxAdmissionWait`는 처음 거절을 받은 시각부터 기다릴 수 있는 상한이며, 원래 request deadline보다 늦게 기다리지는 않습니다. 설정하지 않으면 원래 request timeout이 상한입니다.

## 2. 백엔드 처리량에서 시작값 계산하기

인증 한도는 CPU 수만 보고 정하지 말고, DB와 인증 backend가 안정적으로 감당하는 지속 로그인 처리량에서 시작합니다. 먼저 실제 인증 handler 경로를 사용해 지속 처리량 `R`(로그인/초)과 인증 요청의 평균 처리 시간 `T`(초)를 측정합니다. 안정 처리량 지점에서 동시에 처리 중일 평균 요청 수는 다음 근사로 계산할 수 있습니다.

```text
동시 인증 시작값 C ≈ R × T
```

예를 들어 backend가 지속적으로 초당 80건을 처리하고 인증 handler의 평균 시간이 0.25초라면 `C ≈ 80 × 0.25 = 20`입니다. 이 값은 측정 시작점이지 보장값이 아닙니다. tail latency, DB connection pool, 다른 workload, node 수를 포함해 버스트 시험에서 확인하고 조정합니다. `AdmissionGlobalLimit`을 쓸 때는 mesh 전체 한도로 backend의 총 처리량을 보호하고, node별 `MaxConcurrentAuthentications`도 각각 설정합니다.

대기 상한은 인증 용량을 늘리지 않습니다. 제품이 허용하는 로그인 대기 시간과 client의 원래 request deadline 안에서 `MaxAdmissionWait`를 정합니다. 예를 들어 최대 12초 대기를 허용하고 request timeout이 30초라면 `MaxAdmissionWait`를 12초로 둘 수 있습니다. 반대로 request timeout이 8초면 12초 대기 상한을 설정해도 실제 대기는 8초에서 끝납니다.

## 3. 버스트 측정 절차

1. 운영과 같은 DB·인증 backend, connection pool, node 수, 인증 handler 경로로 기준 부하를 실행합니다. 먼저 backend가 오류나 지연 악화 없이 지속하는 로그인/초와 인증 처리 시간을 기록합니다.
2. 동시 접속 수를 낮은 단계부터 올립니다. 각 단계에서 일정한 로그인 속도를 유지해 backend의 지속 처리량, 응답 지연, 오류율을 기록합니다. 지속 처리량이 더 늘지 않거나 지연·오류가 급증하기 직전의 안정 구간을 backend 용량으로 삼습니다.
3. 그 안정 구간에서 짧은 로그인 버스트를 단계적으로 높입니다. 각 단계에서 `zlink.host.authentication_admission.in_flight`의 최대값과 `zlink.host.authentication_admission.rejections` 증가량을 기록합니다. 이 계기는 각각 처리 중 인증 수와 입장 제한 거절 수입니다.
4. 대기열을 켠 시험에서는 client가 받은 position과 `estimatedWaitMs`, 실제 ticket 발급 속도와 실제 대기 시간을 함께 기록합니다. `estimatedWaitMs`는 최근 ticket 발급 속도 기반 추정치이므로 실제 대기 시간과 비교해 운영 기대를 확인합니다.
5. `MaxConcurrentAuthentications`를 조정한 뒤 같은 부하 단계를 다시 실행해 backend 지연·오류와 거절량을 비교합니다. 여러 node를 쓸 때는 node별 in-flight와 전체 처리량을 확인하고, 필요한 경우 `AdmissionGlobalLimit`도 측정으로 정합니다.
6. 측정에서 관찰한 대기 시간과 원래 request deadline을 바탕으로 `MaxAdmissionWait`를 정합니다. 선택한 값, node 수, backend 구성, 지속 처리량, 평균 인증 시간, 각 버스트 단계의 동시 요청·거절·지연을 기록해 재현할 수 있게 합니다.

로그인 버스트를 측정하거나 배포하기 전에 파일 descriptor(`nofile`), listen backlog, 단일 출발 IP에서 목적지 `IP:포트`로 사용할 수 있는 임시 포트 수를 확인합니다. 대기 중인 연결도 동시 접속 목표에 포함하고, 부하 시험기·proxy·NAT gateway의 출발 포트 한도도 점검합니다. 확인 지점은 [운영체제 연결 한도](12-operations.ko.md#os-connection-limits)를 따릅니다.

## 4. 언어별 설정 위치

인증 설정은 서버의 STREAM node/session 등록에 둡니다. `MaxAdmissionWait`는 client 쪽 Stream Connector 옵션입니다. 옵션 자체는 공통 스펙에서 정의하며 언어별 표기는 다음과 같습니다.

| 언어 | 서버 STREAM 등록 | Connector 대기 상한 |
|---|---|---|
| C++ | `set_authentication_packet_name`, `set_max_concurrent_authentications`, 선택적으로 `set_admission_global_limit` | `max_admission_wait` |
| .NET | `AuthenticationPacketName`, `MaxConcurrentAuthentications`, 선택적으로 `AdmissionGlobalLimit` | `MaxAdmissionWait` |
| Java | `authenticationPacketName`, `maxConcurrentAuthentications`, 선택적으로 `admissionGlobalLimit` | `maxAdmissionWait` |
| Kotlin | Java Framework STREAM 등록 builder의 `authenticationPacketName`, `maxConcurrentAuthentications`, 선택적으로 `admissionGlobalLimit` | Java Stream Connector의 `maxAdmissionWait` |
| Node.js | STREAM 등록 options의 `authenticationPacketName`, `maxConcurrentAuthentications`, 선택적으로 `admissionGlobalLimit` | `maxAdmissionWaitMs` |

2단계 대기열을 켜려면 `AdmissionQueueEnabled`와 ticket key 등 추가 설정이 필요합니다. 필수 항목과 기본값은 [인증 입장 제한 스펙 §3.5.0](../../../common/spec/server/04-session/03-authentication-admission.ko.md#350-2단계-설정)을 따릅니다.

## 5. 흔한 실수

- `MaxConcurrentAuthentications`를 backend의 초당 처리량과 같은 숫자로 설정합니다. 이 값은 초당 건수가 아니라 동시에 실행할 인증 수입니다.
- CPU 코어 수 기본값을 DB 용량으로 간주합니다. 기본값은 `유효 CPU 코어 수 × 8`이며 backend 측정 결과와 같다는 뜻은 아닙니다.
- `estimatedWaitMs`를 완료 시각 보장으로 취급합니다. 이는 최근 ticket 발급 속도로 계산한 안내값입니다.
- `MaxAdmissionWait`를 더 크게 설정해도 처리량이 증가한다고 기대합니다. 이 설정은 Connector의 대기 시간만 제한합니다.
- node별 한도만 보고 mesh 총량을 놓칩니다. 여러 node가 같은 backend를 쓴다면 전체 동시 처리량을 측정하고 필요할 때 `AdmissionGlobalLimit`을 설정합니다.
- 부하 시험에서 다른 DB pool 크기나 handler 경로를 사용합니다. 측정 환경이 달라지면 한도 산정의 근거도 달라집니다.

## 근거 문서

- [인증 입장 제한](../../../common/spec/server/04-session/03-authentication-admission.ko.md)
- [Runtime metrics](../../../common/spec/server/06-observability/02-runtime-metrics.ko.md#3-host-core-hwm과-application-job-queue)
- [Stream Connector 입장 대기와 자동 재시도](../../../common/spec/stream-connector/32-stream-connector.ko.md#58-입장-대기와-자동-재시도)
