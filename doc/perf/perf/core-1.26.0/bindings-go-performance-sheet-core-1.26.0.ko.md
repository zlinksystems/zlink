# core 1.26.0 Go binding 성능 측정 시트

> Core 기준 runtime: **1.26.0** release. 공식 측정은 runner에 `--core-version 1.26.0`을 준다.
>
> 이 시트는 [template](../bindings-library-performance-improvement-plan-core-template.ko.md)을 Core 1.26.0으로 채운 Go 시트다(PERF_POLICY.md:56-60). 규칙은 template를 따르고,
> 이 시트에는 이 언어의 목표, 측정 크기, 절차에서 이 언어에 쓰는 값, 측정값과 판정만 둔다.
> 실행 명령, 후보 검토, 프로파일은 이 폴더의 `log/`와 #5748에 남긴다.

## 1. 목표 (template §2)

**새 크기 목표 (2026-12-01 확정, template §2.1 새 크기 처리량 목표):** Go는 Java와 같은 목표를 쓴다. 목표는 Java가 낸 C 대비 비율의 분류별 평균(소수점 아래 버림, 100% 상한)이다. 비교 기준은 C다. 1KiB 이하 = 64·256·1024 칸, 1KiB 초과 = 4096·16384·65536 칸의 평균이고, 판정은 이 언어의 같은 분류·구간 평균으로 한다. `inproc` 판정 제외. latency는 목표가 아니고 기준값 대비 2배 초과를 회귀로 보고한다(template §2.2).

Single suite:

| 언어 | 목표 숫자 출처 | 단순 one-way 1KiB 이하 / 1KiB 초과 | routed one-way 1KiB 이하 / 1KiB 초과 | socket request/reply 1KiB 이하 / 1KiB 초과 |
|------|------|------|------|------|
| Go | Java와 같은 목표 | 81% / 98% | 81% / 96% | 73% / 99% |

Multi suite:

| 언어 | 목표 숫자 출처 | 단순 one-way 1KiB 이하 / 1KiB 초과 | routed one-way 1KiB 이하 / 1KiB 초과 | socket request/reply 1KiB 이하 / 1KiB 초과 |
|------|------|------|------|------|
| Go | Java와 같은 목표 | 66% / 84% | 38% / 100% | 86% / 100% |

**옛 크기 목표 (기록):** 비율은 같은 Core 1.26.0 runtime의 `bindings/c/perf` 결과 대비 처리량이다(template §2). 값은 `셀 최소 / transport 크기 평균 목표`다.

| 언어 | 단순 one-way | routed one-way | socket request/reply | multi routed echo |
| ------ | --------------- | ---------------- | ---------------------- | ------------------- |
| Go | 70% / 90% | 75% / 85% | 50% / 70% | 50% / 70% |

| Pattern 그룹 | 포함 pattern |
|--------------|--------------|
| 단순 one-way | `PAIR`, `PUBSUB`, `DEALER_DEALER`, `MULTI_PUBSUB`, `MULTI_STREAM` |
| routed one-way | `DEALER_ROUTER`, `ROUTER_ROUTER` |
| socket request/reply | `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`, `MULTI_DEALER_ROUTER_REQREP`, `MULTI_ROUTER_ROUTER_REQREP` |
| multi routed echo | `MULTI_DEALER_ROUTER_SENDSEND`, `MULTI_ROUTER_ROUTER_SENDSEND` |

평균 latency(C 대비 크기 평균) 상한: **3.0배**(template:237). 판정은 transport별 크기 비율의 산술평균으로 한다(template §2.1, §2.2).

Go는 Java와 같은 목표를 쓴다(template:169-171, 2026-11-28 결정).

## 2. 측정 크기 (template §3)

### Single suite

Single 기본 크기는 64, 256, 1024, 4096, 16384, 65536 bytes다.

| 표시 | bytes |
|------|-------|
| 64 B | 64 |
| 256 B | 256 |
| 1 KiB | 1024 |
| 4 KiB | 4096 |
| 16 KiB | 16384 |
| 64 KiB | 65536 |

### Multi suite

Multi 기본 크기는 Single과 같게 정렬한다. 크기 변경 이유는 [Single 정책 §6.2](../../PERF_SINGLE_TEST_POLICY.md)에서 설명한다.

| 표시 | bytes | 상태 |
|------|-------|------|
| 64 B | 64 | 측정 |
| 256 B | 256 | 측정 |
| 1 KiB | 1024 | 측정 |
| 4 KiB | 4096 | 새로 추가 |
| 16 KiB | 16384 | 측정 |
| 64 KiB | 65536 | 측정 |

`MULTI_STREAM`은 대량 동시 연결 환경에서 65536B까지만 측정하며 별도 기본 목록을 사용한다.
따라서 상세 표에서 4096과 16384 셀은 `해당 없음`으로 시작한다.

## 3. 절차 (template §7)

절차는 [template §7](../bindings-library-performance-improvement-plan-core-template.ko.md)을 그대로 따른다. 이 언어에 쓰는 값만 적는다.

- runner: C `bindings/c/perf/run_benchmarks.sh`·`run_benchmarks_multi.sh`, Go `bindings/go/perf/run_benchmarks.sh`·`run_benchmarks_multi.sh`(§7)
- 한 번에 `Go + suite + pattern + transport` 하나만 고르고 그 transport의 모든 크기를 C 다음 Go 순서로 잰다. perf process는 한 번에 하나, `--pin-cpu`를 쓰지 않는다(§7.0, §7.4)
- 같은 session tag·duration·runs·client 수·I/O thread 수를 C와 맞춘다. 결과 폴더는 언어마다 따로 둔다(§7.3)
- Single transport 순서는 tcp, ws, wss, tls, inproc, ipc다(§7.4 5). 기본 판정은 1회, 크기 평균이 목표 ±5%p 안이면 3회(§7.2)
- 미달 대상은 자체 개선 pass 1회와 리뷰 기반 개선 pass 1회 뒤에도 공개 계약을 지킨 후보가 없으면 `보류`로 하고 다음 transport로 간다(§7.4 10-16, §7.5)
- 개선 후보는 [최적화 가이드](../../BINDINGS_OPTIMIZATION_GUIDE.ko.md) §2 카탈로그에서 고르고, §5 기각 후보를 먼저 확인하고, §6 절차로 적용한다. 아래 §4 표가 이 언어의 시작점이다
- pattern을 끝내면 커밋·푸시한 뒤 다음 pattern으로 간다. 언어 완료는 Single과 Multi 모든 pattern이 `통과` 또는 `보류`일 때다(§7.4 17-20)
- 준비: 새 worktree는 `bindings/go/native/linux-x86_64`가 비어 있어 RUNPATH로 Core를 찾지 못한다. 이때 시스템에 깔린 다른 버전 libzlink를 불러올 수 있으므로 `LD_LIBRARY_PATH=<core prefix>/lib`로 1.26.0을 지정하고 보고서 runtime 버전을 확인한다(#6226).

## 4. 개선 아이템 현황 (최적화 가이드 §3 Go 열)

가이드 §3(doc/perf/BINDINGS_OPTIMIZATION_GUIDE.ko.md:78-98)의 Go 열을 옮겼다. `·`(기록 없음)인 아이템은 §6 2단계에서 코드로 먼저 판정한다.

| 아이템 | 가이드 §3 | 뜻 |
|---|:-:|---|
| S1 completion/Promise/map 미등록 | ● | 적용·소스 검증 |
| S2 poller/goroutine 미생성 | ● | 적용·소스 검증 |
| S3 payload 무복사(거절시점 snapshot) | ● | 적용·소스 검증 |
| S4 shared submit RwLock | · | 기록 없음 → 미판정 |
| S5 2-part inline/stack/scratch | · | 기록 없음 → 미판정 |
| R1 O(1) 키 조회 | · | 기록 없음 → 미판정 |
| R2 보류 WRITABLE 재생 | · | 기록 없음 → 미판정 |
| D1 spin 금지(blocking wake) | ● | 적용·소스 검증 |
| D2 stray WRITABLE 분리 drain | ○ | 다른 방식으로 대체·구조상 무관 |
| D3 POLLOUT hint 관리 | · | 기록 없음 → 미판정 |
| D4 runtime owner lazy/idle 종료 | ● | 적용·소스 검증 |
| D5 EINTR≠종료 typed | · | 기록 없음 → 미판정 |
| V1 direct reply | ○ | 다른 방식으로 대체·구조상 무관 |
| V2 수신 wrapper 재사용·payload 캐시 | · | 기록 없음 → 미판정 |
| V3 소유 msg_t zero-copy 제출 | · | 기록 없음 → 미판정 |
| V4 wrapper storage 초기화 생략 | · | 기록 없음 → 미판정 |
| E1 TERMINAL typed 매핑 | ● | 적용·소스 검증 |
| E2 close 1회 해제·handle 취소 | · | 기록 없음 → 미판정 |
| X1 routed 단일 native materialize | · | 기록 없음 → 미판정 |

Core 1.26.0에서 병합한 Go 성능 PR(러너 포함):

- #6203(b9fb094240) 러너 송신 본문을 미리 채운 버퍼에서 생성
- #6206(af3f657ded) single admission에서 socket PollCompletion poller 구동
- #6217(3639167c5f) 송신 성공 경로가 재시도 staging record를 만들지 않음
- #6223(70aadaee67) request 성공 경로 같은 처리

## 5. 측정 표 (template §9)

상태 값과 기록 방법은 template §8을 따른다. 셀 값은 C 대비 처리량 비율이고, 메모는 `상태 크기평균/latency 크기평균 · 측정 기록`이다.

- perf 경로: `bindings/go/perf`
- Single 상태: `새 크기 기준값 측정 끝(b80, ws1 2026-11-30). 판정은 §5.1 분류별 평균표. 미달: 단순 one-way 1KiB 이하·단순 one-way 1KiB 초과·routed one-way 1KiB 이하`
- Multi 상태: `새 크기 기준값 측정 끝(b85, ws1 2026-12-01). 판정은 §5.2 분류별 평균표. 미달: 단순 one-way 1KiB 이하·단순 one-way 1KiB 초과·routed one-way 1KiB 이하·socket request/reply 1KiB 이하`
- 다음 작업: Single 미달 3개(단순 one-way 두 구간, routed one-way 1KiB 이하), Multi 미달 4개(§5.2). Single 개선 2회(직접 수신, 프로파일 진단)는 이득이 없어 보류다(#5748). Multi hot-path(브랜치 0c0343fa59)를 ws1 tcp A/B로 판정한다.

### 5.1 Single suite

판정(§1 목표, 분류별 평균):

| 분류 | 1KiB 이하 평균 | 1KiB 초과 평균 |
|------|------|------|
| 단순 one-way | 65.3% (목표 81%) 미달 | 93.3% (목표 98%) 미달 |
| routed one-way | 60.3% (목표 81%) 미달 | 96.9% (목표 96%) 통과 |
| socket request/reply | 73.8% (목표 73%) 통과 | 99.8% (목표 99%) 통과 |

| Transport | Pattern | 64 | 256 | 1024 | 4096 | 16384 | 65536 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|-------|------------------|
| `tcp` | `PAIR` | 35.9% | 67.0% | 94.1% | 92.8% | 91.8% | 88.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `PUBSUB` | 42.9% | 66.0% | 96.1% | 91.5% | 90.6% | 93.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_DEALER` | 36.7% | 63.2% | 98.5% | 99.2% | 93.0% | 92.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_ROUTER` | 34.7% | 58.4% | 100.3% | 97.8% | 93.5% | 93.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_ROUTER_REQREP` | 33.1% | 47.1% | 107.6% | 102.2% | 89.5% | 92.9% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER` | 29.5% | 56.1% | 79.5% | 110.0% | 95.0% | 95.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER_REQREP` | 32.5% | 42.2% | 92.8% | 100.0% | 104.7% | 90.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `PAIR` | 35.7% | 66.2% | 96.6% | 89.7% | 90.3% | 91.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `PUBSUB` | 42.0% | 47.2% | 84.5% | 71.0% | 93.6% | 90.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_DEALER` | 37.1% | 62.8% | 97.1% | 105.8% | 93.5% | 93.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_ROUTER` | 35.2% | 62.3% | 88.1% | 103.6% | 95.2% | 96.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_ROUTER_REQREP` | 141.6% | 141.3% | 35.6% | 102.6% | 97.9% | 91.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `ROUTER_ROUTER` | 34.3% | 55.2% | 87.2% | 104.1% | 98.2% | 99.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `ROUTER_ROUTER_REQREP` | 143.7% | 172.0% | 39.9% | 110.2% | 112.9% | 93.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `PAIR` | 38.5% | 67.0% | 92.2% | 90.9% | 91.4% | 97.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `PUBSUB` | 43.5% | 56.2% | 93.0% | 96.1% | 97.7% | 95.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_DEALER` | 33.7% | 61.1% | 90.5% | 99.5% | 90.8% | 96.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_ROUTER` | 33.7% | 57.2% | 92.2% | 94.5% | 91.7% | 96.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_ROUTER_REQREP` | 86.7% | 156.7% | 39.2% | 91.3% | 91.4% | 97.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `ROUTER_ROUTER` | 34.2% | 54.8% | 93.7% | 96.4% | 93.3% | 99.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `ROUTER_ROUTER_REQREP` | 88.2% | 160.7% | 40.0% | 99.6% | 89.9% | 94.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `PAIR` | 39.6% | 79.5% | 92.7% | 92.0% | 91.9% | 95.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `PUBSUB` | 42.2% | 77.6% | 97.0% | 96.8% | 94.5% | 94.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_DEALER` | 36.7% | 70.1% | 97.9% | 100.9% | 92.5% | 97.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_ROUTER` | 35.8% | 69.5% | 99.7% | 101.9% | 92.5% | 95.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_ROUTER_REQREP` | 32.7% | 51.2% | 79.1% | 111.7% | 105.9% | 96.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `ROUTER_ROUTER` | 33.0% | 54.8% | 94.1% | 97.4% | 90.5% | 97.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `ROUTER_ROUTER_REQREP` | 35.5% | 63.8% | 66.7% | 135.3% | 102.3% | 93.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `PAIR` | 37.0% | 45.7% | 50.6% | 50.2% | 65.9% | 18.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `PUBSUB` | 38.7% | 43.7% | 44.5% | 46.8% | 64.7% | 23.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_DEALER` | 37.4% | 47.2% | 45.1% | 42.9% | 62.2% | 55.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_ROUTER` | 36.5% | 48.4% | 50.5% | 51.2% | 65.0% | 35.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_ROUTER_REQREP` | 35.1% | 35.7% | 35.6% | 37.1% | 16.8% | 39.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER` | 32.7% | 39.8% | 41.7% | 45.5% | 61.8% | 88.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER_REQREP` | 33.6% | 33.8% | 34.7% | 35.0% | 3.8% | 14.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `PAIR` | 32.7% | 56.1% | 92.8% | 95.7% | 92.2% | 91.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `PUBSUB` | 38.3% | 57.6% | 89.8% | 95.6% | 83.7% | 92.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_DEALER` | 33.6% | 53.5% | 105.0% | 105.1% | 86.9% | 91.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_ROUTER` | 33.1% | 50.4% | 102.3% | 107.2% | 88.6% | 88.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_ROUTER_REQREP` | 32.7% | 37.3% | 80.5% | 110.9% | 87.2% | 92.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER` | 28.0% | 45.3% | 75.5% | 103.3% | 96.2% | 92.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER_REQREP` | 31.9% | 36.2% | 65.9% | 126.5% | 90.6% | 87.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |

#### 옛 크기(64, 256, 1024, 65536, 131072, 262144) 기록

기존 측정값은 당시 Single 크기 기준 결과이므로 보존한다. 새 크기 표는 전 셀 `미측정`으로 시작한다.

| Transport | Pattern | 64 | 256 | 1024 | 65536 | 131072 | 262144 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|-------|--------|--------|------------------|
| `tcp` | `PAIR` | 24.7% | 46.9% | 94.3% | 92.3% | 117.2% | 104.4% | 미달 80.0%/lat0.67× · p3go(af3f657ded, 3회 중앙값). 64B 재측정 37.9%(d36go 96ff07120a, #6217·#6223 뒤) |
| `tcp` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `PAIR` | 24.2% | 44.7% | 68.2% | 92.3% | 97.0% | 101.2% | 미달 71.3%/lat1.53× · p3go(af3f657ded, 3회 중앙값) |
| `ws` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `PAIR` | 26.3% | 48.5% | 92.1% | 98.4% | 98.1% | 97.5% | 미달 76.8%/lat1.16× · p3go(af3f657ded, 3회 중앙값) |
| `wss` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `PAIR` | 29.8% | 62.8% | 90.5% | 94.7% | 97.4% | 100.9% | 미달 79.4%/lat0.72× · p3go(af3f657ded, 3회 중앙값) |
| `tls` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `PAIR` | 21.4% | 23.2% | 23.5% | 18.8% | 37.1% | 42.1% | 미달 27.7%/lat2.26× · p3go(af3f657ded, 3회 중앙값). 64B 재측정 39.8%(d36go 96ff07120a, #6217·#6223 뒤) |
| `inproc` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `PAIR` | 22.5% | 36.2% | 67.4% | 92.4% | 99.3% | 90.8% | 미달 68.1%/lat0.54× · p3go(af3f657ded, 3회 중앙값) |
| `ipc` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |

### 5.2 Multi suite

판정(§1 목표, 분류별 평균):

| 분류 | 1KiB 이하 평균 | 1KiB 초과 평균 |
|------|------|------|
| 단순 one-way | 58.5% (목표 66%) 미달 | 83.0% (목표 84%) 미달 |
| routed one-way | 37.5% (목표 38%) 미달 | 109.4% (목표 100%) 통과 |
| socket request/reply | 56.6% (목표 86%) 미달 | 113.5% (목표 100%) 통과 |

| Transport | Pattern | 64 | 256 | 1024 | 4096 | 16384 | 65536 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|--------|------------------|
| `tcp` | `MULTI_DEALER_DEALER` | 30.3% | 44.4% | 48.4% | 55.5% | 103.1% | 90.0% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_DEALER_ROUTER_SENDSEND` | 24.2% | 36.6% | 30.5% | 56.9% | 108.7% | 236.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_DEALER_ROUTER_REQREP` | 54.5% | 43.3% | 45.3% | 47.9% | 44.9% | 55.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_ROUTER_ROUTER_SENDSEND` | 30.9% | 31.4% | 45.0% | 84.1% | 101.2% | 122.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_ROUTER_ROUTER_REQREP` | 49.9% | 50.4% | 51.2% | 53.8% | 46.9% | 62.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_PUBSUB` | 36.4% | 42.7% | 53.1% | 63.7% | 108.3% | 85.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_STREAM` | 86.4% | 72.3% | 67.1% | 해당 없음 | 해당 없음 | 46.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_DEALER` | 37.1% | 42.5% | 42.5% | 41.1% | 143.3% | 111.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_ROUTER_SENDSEND` | 26.1% | 30.1% | 41.8% | 86.4% | 97.9% | 137.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_ROUTER_REQREP` | 52.4% | 51.3% | 63.6% | 148.0% | 247.5% | 196.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_ROUTER_ROUTER_SENDSEND` | 35.3% | 34.8% | 43.8% | 93.5% | 99.6% | 107.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_ROUTER_ROUTER_REQREP` | 54.5% | 59.1% | 69.7% | 134.3% | 224.2% | 177.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_PUBSUB` | 44.0% | 50.7% | 51.2% | 68.0% | 92.7% | 35.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_STREAM` | 91.6% | 82.8% | 87.9% | 해당 없음 | 해당 없음 | 81.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_DEALER` | 33.3% | 42.9% | 55.9% | 72.2% | 102.6% | 100.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_ROUTER_SENDSEND` | 31.2% | 35.9% | 43.3% | 130.5% | 107.8% | 111.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_ROUTER_REQREP` | 46.3% | 55.0% | 83.1% | 131.2% | 208.3% | 120.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_ROUTER_ROUTER_SENDSEND` | 41.7% | 41.4% | 47.7% | 110.1% | 136.6% | 105.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_ROUTER_ROUTER_REQREP` | 52.2% | 57.9% | 78.8% | 124.1% | 185.4% | 123.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_PUBSUB` | 42.3% | 49.1% | 52.4% | 56.5% | 90.8% | 111.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_STREAM` | 102.9% | 88.5% | 91.3% | 해당 없음 | 해당 없음 | 74.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_DEALER` | 37.0% | 44.0% | 50.9% | 63.5% | 105.0% | 106.3% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_ROUTER_SENDSEND` | 29.2% | 47.0% | 36.3% | 96.1% | 86.4% | 97.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_ROUTER_REQREP` | 54.9% | 50.6% | 61.3% | 54.2% | 76.2% | 58.3% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_ROUTER_ROUTER_SENDSEND` | 41.1% | 41.1% | 54.1% | 100.6% | 114.9% | 97.3% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_ROUTER_ROUTER_REQREP` | 56.1% | 63.2% | 52.7% | 56.6% | 74.6% | 71.3% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_PUBSUB` | 42.1% | 48.1% | 53.3% | 48.3% | 102.0% | 90.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_STREAM` | 86.0% | 94.2% | 78.6% | 해당 없음 | 해당 없음 | 72.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |

#### 옛 Multi 크기(64, 256, 1024, 4096, 65536, 131072) 기록


| Transport | Pattern | 64 | 256 | 1024 | 4096 | 65536 | 131072 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|--------|------------------|
| `tcp` | `MULTI_DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `MULTI_DEALER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `MULTI_DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `MULTI_ROUTER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `MULTI_ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `MULTI_PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `MULTI_STREAM` | 미측정 | 미측정 | 미측정 | 해당 없음 | 미측정 | 해당 없음 |  |
| `ws` | `MULTI_DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `MULTI_DEALER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `MULTI_DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `MULTI_ROUTER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `MULTI_ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `MULTI_PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `MULTI_STREAM` | 미측정 | 미측정 | 미측정 | 해당 없음 | 미측정 | 해당 없음 |  |
| `wss` | `MULTI_DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `MULTI_DEALER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `MULTI_DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `MULTI_ROUTER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `MULTI_ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `MULTI_PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `MULTI_STREAM` | 미측정 | 미측정 | 미측정 | 해당 없음 | 미측정 | 해당 없음 |  |
| `tls` | `MULTI_DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `MULTI_DEALER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `MULTI_DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `MULTI_ROUTER_ROUTER_SENDSEND` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `MULTI_ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `MULTI_PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `MULTI_STREAM` | 미측정 | 미측정 | 미측정 | 해당 없음 | 미측정 | 해당 없음 |  |
