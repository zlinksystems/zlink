# core 1.26.0 Python binding 성능 측정 시트

> Core 기준 runtime: **1.26.0** release. 공식 측정은 runner에 `--core-version 1.26.0`을 준다.
>
> 이 시트는 [template](../bindings-library-performance-improvement-plan-core-template.ko.md)을 Core 1.26.0으로 채운 Python 시트다(PERF_POLICY.md:56-60). 규칙은 template를 따르고,
> 이 시트에는 이 언어의 목표, 측정 크기, 절차에서 이 언어에 쓰는 값, 측정값과 판정만 둔다.
> 실행 명령, 후보 검토, 프로파일은 이 폴더의 `log/`와 #5748에 남긴다.

## 1. 목표 (template §2)

**새 크기 목표 (2026-12-01 확정, template §2.1 새 크기 처리량 목표):** Python는 Node와 같은 목표를 쓴다. 목표는 Node가 낸 C 대비 비율의 분류별 평균(소수점 아래 버림, 100% 상한)이다. 비교 기준은 C다. 1KiB 이하 = 64·256·1024 칸, 1KiB 초과 = 4096·16384·65536 칸의 평균이고, 판정은 이 언어의 같은 분류·구간 평균으로 한다. `inproc` 판정 제외. latency는 목표가 아니고 기준값 대비 2배 초과를 회귀로 보고한다(template §2.2).

Single suite:

| 언어 | 목표 숫자 출처 | 단순 one-way 1KiB 이하 / 1KiB 초과 | routed one-way 1KiB 이하 / 1KiB 초과 | socket request/reply 1KiB 이하 / 1KiB 초과 |
|------|------|------|------|------|
| Python | Node와 같은 목표 | 46% / 100% | 29% / 100% | 30% / 100% |

Multi suite:

| 언어 | 목표 숫자 출처 | 단순 one-way 1KiB 이하 / 1KiB 초과 | routed one-way 1KiB 이하 / 1KiB 초과 | socket request/reply 1KiB 이하 / 1KiB 초과 |
|------|------|------|------|------|
| Python | Node와 같은 목표 | 38% / 55% | 16% / 85% | 41% / 81% |

**옛 크기 목표 (기록):** 비율은 같은 Core 1.26.0 runtime의 `bindings/c/perf` 결과 대비 처리량이다(template §2). 값은 `셀 최소 / transport 크기 평균 목표`다.

| 언어 | 단순 one-way | routed one-way | socket request/reply | multi routed echo |
| ------ | --------------- | ---------------- | ---------------------- | ------------------- |
| Python | 35% / 60% | 33% / 60% | 30% / 60% | 30% / 60% |

| Pattern 그룹 | 포함 pattern |
|--------------|--------------|
| 단순 one-way | `PAIR`, `PUBSUB`, `DEALER_DEALER`, `MULTI_PUBSUB`, `MULTI_STREAM` |
| routed one-way | `DEALER_ROUTER`, `ROUTER_ROUTER` |
| socket request/reply | `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`, `MULTI_DEALER_ROUTER_REQREP`, `MULTI_ROUTER_ROUTER_REQREP` |
| multi routed echo | `MULTI_DEALER_ROUTER_SENDSEND`, `MULTI_ROUTER_ROUTER_SENDSEND` |

평균 latency(C 대비 크기 평균) 상한: **5.0배**(template:238). 판정은 transport별 크기 비율의 산술평균으로 한다(template §2.1, §2.2).

Python 목표는 Node와 같다(template:156-161). 2026-11-29 대표님이 1.26.0 PAIR 소형 셀 결과(64B C 대비 약 6%)를 받아들이지 않았다. 목표를 낮추는 #6198은 결정하지 않고 보류했다. 이 시트는 지금 template의 목표를 쓴다.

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

- runner: C `bindings/c/perf/run_benchmarks.sh`·`run_benchmarks_multi.sh`, Python `bindings/python/perf/run_benchmarks.sh`·`run_benchmarks_multi.sh`(§7)
- 한 번에 `Python + suite + pattern + transport` 하나만 고르고 그 transport의 모든 크기를 C 다음 Python 순서로 잰다. perf process는 한 번에 하나, `--pin-cpu`를 쓰지 않는다(§7.0, §7.4)
- 같은 session tag·duration·runs·client 수·I/O thread 수를 C와 맞춘다. 결과 폴더는 언어마다 따로 둔다(§7.3)
- Single transport 순서는 tcp, ws, wss, tls, inproc, ipc다(§7.4 5). 기본 판정은 1회, 크기 평균이 목표 ±5%p 안이면 3회(§7.2)
- 미달 대상은 자체 개선 pass 1회와 리뷰 기반 개선 pass 1회 뒤에도 공개 계약을 지킨 후보가 없으면 `보류`로 하고 다음 transport로 간다(§7.4 10-16, §7.5)
- 개선 후보는 [최적화 가이드](../../BINDINGS_OPTIMIZATION_GUIDE.ko.md) §2 카탈로그에서 고르고, §5 기각 후보를 먼저 확인하고, §6 절차로 적용한다. 아래 §4 표가 이 언어의 시작점이다
- pattern을 끝내면 커밋·푸시한 뒤 다음 pattern으로 간다. 언어 완료는 Single과 Multi 모든 pattern이 `통과` 또는 `보류`일 때다(§7.4 17-20)
- 준비: Python 확장은 Core release payload를 `bindings/python/src/zlink/native/linux-x86_64/`에 복사한 뒤 `ZLINK_CORE_PREFIX=<core prefix> python3 setup.py build_ext --inplace --force`(bindings/python/setup.py:117-150의 payload 요구).
- 준비: 러너가 쓰는 libzlink는 `ZLINK_LIBRARY_PATH`로 정해진다(bindings/python/perf/perf_runtime.py:64-67,101). 보고서의 runtime 경로와 버전이 1.26.0인지 확인한다(template:22-34).

## 4. 개선 아이템 현황 (최적화 가이드 §3 Python 열)

가이드 §3(doc/perf/BINDINGS_OPTIMIZATION_GUIDE.ko.md:78-98)의 Python 열을 옮겼다. `·`(기록 없음)인 아이템은 §6 2단계에서 코드로 먼저 판정한다.

| 아이템 | 가이드 §3 | 뜻 |
|---|:-:|---|
| S1 completion/Promise/map 미등록 | · | 기록 없음 → 미판정 |
| S2 poller/goroutine 미생성 | · | 기록 없음 → 미판정 |
| S3 payload 무복사(거절시점 snapshot) | ● | 적용·소스 검증 |
| S4 shared submit RwLock | · | 기록 없음 → 미판정 |
| S5 2-part inline/stack/scratch | · | 기록 없음 → 미판정 |
| R1 O(1) 키 조회 | ● | 적용·소스 검증 |
| R2 보류 WRITABLE 재생 | · | 기록 없음 → 미판정 |
| D1 spin 금지(blocking wake) | ● | 적용·소스 검증 |
| D2 stray WRITABLE 분리 drain | ○ | 다른 방식으로 대체·구조상 무관 |
| D3 POLLOUT hint 관리 | · | 기록 없음 → 미판정 |
| D4 runtime owner lazy/idle 종료 | ○ | 다른 방식으로 대체·구조상 무관 |
| D5 EINTR≠종료 typed | · | 기록 없음 → 미판정 |
| V1 direct reply | ○ | 다른 방식으로 대체·구조상 무관 |
| V2 수신 wrapper 재사용·payload 캐시 | · | 기록 없음 → 미판정 |
| V3 소유 msg_t zero-copy 제출 | · | 기록 없음 → 미판정 |
| V4 wrapper storage 초기화 생략 | · | 기록 없음 → 미판정 |
| E1 TERMINAL typed 매핑 | · | 기록 없음 → 미판정 |
| E2 close 1회 해제·handle 취소 | · | 기록 없음 → 미판정 |
| X1 routed 단일 native materialize | · | 기록 없음 → 미판정 |

Core 1.26.0에서 병합한 Python 성능 PR(러너 포함):

- #6181(826f58ce9f) PAIR 송수신 메시지당 작업 축소
- #6194(9daa0f993f) `ReceivedMessage.read_into` — 수신 header만 복사
- #6210(9421fadc80) ctypes 수신 owner의 `read_into`

## 5. 측정 표 (template §9)

상태 값과 기록 방법은 template §8을 따른다. 셀 값은 C 대비 처리량 비율이고, 메모는 `상태 크기평균/latency 크기평균 · 측정 기록`이다.

- perf 경로: `bindings/python/perf`
- Single 상태: `새 크기 기준값 측정 끝(b80, ws1 2026-11-30). 판정은 §5.1 분류별 평균표. 미달: 단순 one-way 1KiB 이하·단순 one-way 1KiB 초과·routed one-way 1KiB 이하·routed one-way 1KiB 초과·socket request/reply 1KiB 이하·socket request/reply 1KiB 초과`
- Multi 상태: `새 크기 기준값 측정 끝(b85, ws1 2026-12-01). 판정은 §5.2 분류별 평균표. 미달: 단순 one-way 1KiB 이하·routed one-way 1KiB 이하·socket request/reply 1KiB 이하·socket request/reply 1KiB 초과`
- 다음 작업: Single 6개 전부 미달, Multi 미달 4개(§5.2). Multi `PUBSUB` 64B 4칸은 receive drain timeout으로 처리량이 없어 원인을 본다. 소형 메시지 호출 비용 개선(C send builder 빠른 길, 브랜치 perf/python-small-callcost)을 ws1 tcp A/B로 판정한다.

### 5.1 Single suite

판정(§1 목표, 분류별 평균):

| 분류 | 1KiB 이하 평균 | 1KiB 초과 평균 |
|------|------|------|
| 단순 one-way | 17.4% (목표 46%) 미달 | 93.9% (목표 100%) 미달 |
| routed one-way | 14.5% (목표 29%) 미달 | 89.8% (목표 100%) 미달 |
| socket request/reply | 6.3% (목표 30%) 미달 | 67.3% (목표 100%) 미달 |

| Transport | Pattern | 64 | 256 | 1024 | 4096 | 16384 | 65536 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|-------|------------------|
| `tcp` | `PAIR` | 7.3% | 14.7% | 34.1% | 87.8% | 100.5% | 128.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `PUBSUB` | 9.6% | 15.6% | 32.3% | 84.7% | 100.6% | 101.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_DEALER` | 7.5% | 14.1% | 32.3% | 81.6% | 100.3% | 101.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_ROUTER` | 7.4% | 12.8% | 30.6% | 82.6% | 100.5% | 94.9% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_ROUTER_REQREP` | 2.0% | 2.9% | 6.8% | 24.6% | 71.2% | 71.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER` | 6.4% | 12.4% | 18.0% | 44.0% | 106.9% | 102.9% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER_REQREP` | 2.0% | 2.7% | 6.4% | 28.2% | 75.5% | 72.9% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `PAIR` | 7.9% | 15.2% | 21.5% | 53.8% | 108.1% | 99.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `PUBSUB` | 10.2% | 12.9% | 20.7% | 42.4% | 158.5% | 99.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_DEALER` | 8.6% | 14.6% | 21.1% | 52.3% | 104.4% | 100.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_ROUTER` | 7.9% | 13.2% | 20.1% | 51.3% | 107.8% | 100.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_ROUTER_REQREP` | 9.9% | 16.1% | 4.8% | 52.1% | 86.4% | 79.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `ROUTER_ROUTER` | 7.5% | 12.2% | 19.4% | 49.0% | 110.6% | 102.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `ROUTER_ROUTER_REQREP` | 9.5% | 16.8% | 7.3% | 51.3% | 91.3% | 79.9% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `PAIR` | 8.6% | 15.2% | 27.9% | 75.8% | 100.8% | 100.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `PUBSUB` | 9.9% | 14.5% | 25.5% | 70.7% | 99.5% | 98.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_DEALER` | 7.8% | 14.2% | 26.0% | 77.9% | 100.3% | 99.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_ROUTER` | 7.3% | 13.5% | 24.8% | 77.5% | 100.7% | 102.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_ROUTER_REQREP` | 6.0% | 14.5% | 7.3% | 66.3% | 101.2% | 82.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `ROUTER_ROUTER` | 7.1% | 12.2% | 24.7% | 73.3% | 102.8% | 99.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `ROUTER_ROUTER_REQREP` | 5.7% | 14.0% | 9.3% | 67.5% | 99.1% | 85.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `PAIR` | 7.8% | 17.2% | 44.8% | 101.1% | 100.3% | 99.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `PUBSUB` | 10.5% | 18.2% | 44.9% | 97.7% | 100.1% | 96.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_DEALER` | 8.2% | 16.6% | 42.0% | 99.5% | 100.3% | 101.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_ROUTER` | 8.0% | 15.0% | 40.4% | 100.5% | 99.9% | 99.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_ROUTER_REQREP` | 2.3% | 4.2% | 8.8% | 52.8% | 114.2% | 83.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `ROUTER_ROUTER` | 6.8% | 12.7% | 24.0% | 62.1% | 100.4% | 100.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `ROUTER_ROUTER_REQREP` | 2.5% | 4.4% | 6.8% | 52.8% | 95.6% | 84.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `PAIR` | 7.2% | 10.7% | 11.3% | 11.4% | 13.2% | 121.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `PUBSUB` | 7.8% | 9.2% | 9.5% | 10.8% | 13.9% | 67.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_DEALER` | 7.7% | 9.8% | 9.0% | 9.0% | 12.8% | 60.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_ROUTER` | 7.4% | 10.0% | 9.7% | 8.4% | 12.7% | 71.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_ROUTER_REQREP` | 2.5% | 2.5% | 2.5% | 2.7% | 6.2% | 17.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER` | 5.9% | 7.3% | 7.3% | 7.5% | 13.3% | 31.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER_REQREP` | 2.5% | 2.5% | 2.6% | 2.7% | 5.1% | 17.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `PAIR` | 6.5% | 11.4% | 22.4% | 62.9% | 104.1% | 99.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `PUBSUB` | 8.4% | 12.7% | 21.1% | 55.1% | 104.6% | 104.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_DEALER` | 6.8% | 11.4% | 22.2% | 61.4% | 102.7% | 104.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_ROUTER` | 6.5% | 10.5% | 20.9% | 58.2% | 101.0% | 104.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_ROUTER_REQREP` | 1.9% | 2.3% | 4.9% | 16.3% | 48.0% | 61.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER` | 5.7% | 9.9% | 15.8% | 43.8% | 107.4% | 105.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER_REQREP` | 2.0% | 2.4% | 4.1% | 14.6% | 46.9% | 62.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |

#### 옛 크기(64, 256, 1024, 65536, 131072, 262144) 기록

기존 측정값은 당시 Single 크기 기준 결과이므로 보존한다. 새 크기 표는 전 셀 `미측정`으로 시작한다.

| Transport | Pattern | 64 | 256 | 1024 | 65536 | 131072 | 262144 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|-------|--------|--------|------------------|
| `tcp` | `PAIR` | 6.7% | 12.9% | 30.4% | 102.3% | 109.0% | 106.2% | 보류 61.245%/lat0.534× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(1차 send 계층 축소 무효·숫자만, 2차 러너 hot loop #6254) 뒤 소형·inproc 미달 · POSDDD: 러너 송신 transient 처리·frame 판정 중복 제거(#6254), 패스스루 `run_one_way_receiver_public_recv` 남음(시험 1) |
| `tcp` | `PUBSUB` | 8.3% | 13.7% | 27.7% | 103.1% | 98.5% | 117.5% | 보류 61.459%/lat0.522× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(SUB 다중 part native 수신 #6252, PUB 송신 검사 축소 #6256) 뒤 소형·inproc 미달 · POSDDD: 수신 용량 재시도 판정 3곳 → helper 1곳(#6252), C 확장의 topic 256B 초과 Python helper 호출 결합 남음(운영 1), PUB 초기화 사본은 slot 비교 시험으로 묶음(#6256) |
| `tcp` | `DEALER_DEALER` | 6.9% | 11.7% | 28.0% | 126.4% | 146.1% | 131.1% | 미달 75.044%/lat0.430× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tcp` | `DEALER_ROUTER` | 5.8% | 10.0% | 24.0% | 102.9% | 148.8% | 92.9% | 미달 64.054%/lat0.506× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tcp` | `DEALER_ROUTER_REQREP` | 1.3% | 1.9% | 4.7% | 58.0% | 87.0% | 101.0% | 미달 42.302%/lat1.000× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER` | 5.4% | 9.7% | 12.9% | 107.1% | 143.2% | 99.5% | 미달 62.974%/lat0.462× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER_REQREP` | 1.3% | 1.8% | 4.2% | 61.2% | 86.2% | 105.8% | 미달 43.424%/lat0.894× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ws` | `PAIR` | 8.0% | 13.0% | 18.8% | 102.2% | 153.9% | 102.5% | 보류 66.412%/lat0.481× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(1차 send 계층 축소 무효·숫자만, 2차 러너 hot loop #6254) 뒤 소형·inproc 미달 · POSDDD: 러너 송신 transient 처리·frame 판정 중복 제거(#6254), 패스스루 `run_one_way_receiver_public_recv` 남음(시험 1) |
| `ws` | `PUBSUB` | 8.9% | 10.9% | 19.3% | 92.2% | 99.5% | 94.8% | 보류 54.285%/lat0.550× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(SUB 다중 part native 수신 #6252, PUB 송신 검사 축소 #6256) 뒤 소형·inproc 미달 · POSDDD: 수신 용량 재시도 판정 3곳 → helper 1곳(#6252), C 확장의 topic 256B 초과 Python helper 호출 결합 남음(운영 1), PUB 초기화 사본은 slot 비교 시험으로 묶음(#6256) |
| `ws` | `DEALER_DEALER` | 7.4% | 12.7% | 17.8% | 99.9% | 113.9% | 110.2% | 미달 60.313%/lat0.468× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ws` | `DEALER_ROUTER` | 6.5% | 9.7% | 15.2% | 102.2% | 154.5% | 105.9% | 미달 65.651%/lat0.457× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ws` | `DEALER_ROUTER_REQREP` | 5.7% | 7.4% | 2.9% | 68.1% | 79.7% | 107.4% | 미달 45.212%/lat0.626× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ws` | `ROUTER_ROUTER` | 6.3% | 9.7% | 15.2% | 101.1% | 154.7% | 103.1% | 미달 65.032%/lat0.442× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ws` | `ROUTER_ROUTER_REQREP` | 5.8% | 7.6% | 5.7% | 66.4% | 73.3% | 104.7% | 미달 43.909%/lat0.651× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `wss` | `PAIR` | 7.6% | 13.7% | 29.3% | 98.8% | 101.7% | 101.7% | 보류 58.798%/lat0.515× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(1차 send 계층 축소 무효·숫자만, 2차 러너 hot loop #6254) 뒤 소형·inproc 미달 · POSDDD: 러너 송신 transient 처리·frame 판정 중복 제거(#6254), 패스스루 `run_one_way_receiver_public_recv` 남음(시험 1) |
| `wss` | `PUBSUB` | 9.1% | 14.0% | 26.9% | 99.7% | 115.3% | 99.6% | 보류 60.765%/lat0.478× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(SUB 다중 part native 수신 #6252, PUB 송신 검사 축소 #6256) 뒤 소형·inproc 미달 · POSDDD: 수신 용량 재시도 판정 3곳 → helper 1곳(#6252), C 확장의 topic 256B 초과 Python helper 호출 결합 남음(운영 1), PUB 초기화 사본은 slot 비교 시험으로 묶음(#6256) |
| `wss` | `DEALER_DEALER` | 7.0% | 12.4% | 28.0% | 99.8% | 99.6% | 98.9% | 미달 57.636%/lat0.545× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `wss` | `DEALER_ROUTER` | 6.5% | 10.9% | 24.2% | 98.5% | 83.3% | 98.4% | 미달 53.637%/lat0.595× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `wss` | `DEALER_ROUTER_REQREP` | 5.0% | 7.4% | 7.7% | 86.4% | 88.8% | 102.4% | 미달 49.625%/lat0.550× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `wss` | `ROUTER_ROUTER` | 6.2% | 11.2% | 23.8% | 99.7% | 84.6% | 97.6% | 미달 53.849%/lat0.541× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `wss` | `ROUTER_ROUTER_REQREP` | 4.0% | 7.3% | 5.5% | 83.8% | 88.2% | 102.8% | 미달 48.580%/lat0.558× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tls` | `PAIR` | 8.0% | 17.6% | 47.0% | 98.2% | 94.3% | 100.1% | 보류 60.874%/lat0.541× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(1차 send 계층 축소 무효·숫자만, 2차 러너 hot loop #6254) 뒤 소형·inproc 미달 · POSDDD: 러너 송신 transient 처리·frame 판정 중복 제거(#6254), 패스스루 `run_one_way_receiver_public_recv` 남음(시험 1) |
| `tls` | `PUBSUB` | 9.7% | 18.6% | 51.2% | 100.9% | 99.6% | 101.0% | 보류 63.486%/lat0.525× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(SUB 다중 part native 수신 #6252, PUB 송신 검사 축소 #6256) 뒤 소형·inproc 미달 · POSDDD: 수신 용량 재시도 판정 3곳 → helper 1곳(#6252), C 확장의 topic 256B 초과 Python helper 호출 결합 남음(운영 1), PUB 초기화 사본은 slot 비교 시험으로 묶음(#6256) |
| `tls` | `DEALER_DEALER` | 7.8% | 8.4% | 75.9% | 99.6% | 98.3% | 96.5% | 미달 64.400%/lat0.534× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tls` | `DEALER_ROUTER` | 6.7% | 14.6% | 40.5% | 87.0% | 84.6% | 99.7% | 미달 55.529%/lat0.581× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tls` | `DEALER_ROUTER_REQREP` | 1.5% | 3.0% | 6.4% | 81.0% | 88.6% | 102.1% | 미달 47.108%/lat0.572× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tls` | `ROUTER_ROUTER` | 5.8% | 10.2% | 22.1% | 100.0% | 98.3% | 100.1% | 미달 56.092%/lat0.514× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `tls` | `ROUTER_ROUTER_REQREP` | 1.6% | 3.1% | 4.8% | 83.5% | 88.7% | 104.0% | 미달 47.637%/lat0.562× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `inproc` | `PAIR` | 6.5% | 7.2% | 6.4% | 58.0% | 34.2% | 43.9% | 보류 26.054%/lat74.604× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(1차 send 계층 축소 무효·숫자만, 2차 러너 hot loop #6254) 뒤 소형·inproc 미달 · POSDDD: 러너 송신 transient 처리·frame 판정 중복 제거(#6254), 패스스루 `run_one_way_receiver_public_recv` 남음(시험 1) |
| `inproc` | `PUBSUB` | 8.5% | 8.8% | 7.3% | 15.5% | 32.0% | 45.5% | 보류 19.610%/lat9.689× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(SUB 다중 part native 수신 #6252, PUB 송신 검사 축소 #6256) 뒤 소형·inproc 미달 · POSDDD: 수신 용량 재시도 판정 3곳 → helper 1곳(#6252), C 확장의 topic 256B 초과 Python helper 호출 결합 남음(운영 1), PUB 초기화 사본은 slot 비교 시험으로 묶음(#6256) |
| `inproc` | `DEALER_DEALER` | 5.4% | 5.4% | 5.6% | 26.1% | 42.8% | 43.8% | 미달 21.506%/lat3.908× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `inproc` | `DEALER_ROUTER` | 6.0% | 7.4% | 5.4% | 21.9% | 32.7% | 13.4% | 미달 14.467%/lat7.033× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `inproc` | `DEALER_ROUTER_REQREP` | 1.5% | 1.5% | 1.6% | 10.6% | 8.5% | 121.6% | 미달 24.204%/lat7.152× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER` | 4.2% | 4.7% | 4.9% | 68.0% | 31.2% | 47.1% | 미달 26.685%/lat10.505× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER_REQREP` | 1.5% | 1.5% | 1.5% | 10.8% | 36.8% | 104.8% | 미달 26.150%/lat5.760× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ipc` | `PAIR` | 5.5% | 9.1% | 16.7% | 99.1% | 121.7% | 98.5% | 보류 58.428%/lat0.559× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(1차 send 계층 축소 무효·숫자만, 2차 러너 hot loop #6254) 뒤 소형·inproc 미달 · POSDDD: 러너 송신 transient 처리·frame 판정 중복 제거(#6254), 패스스루 `run_one_way_receiver_public_recv` 남음(시험 1) |
| `ipc` | `PUBSUB` | 7.4% | 10.2% | 15.1% | 95.0% | 103.3% | 110.6% | 보류 56.910%/lat0.532× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) · 개선 2회(SUB 다중 part native 수신 #6252, PUB 송신 검사 축소 #6256) 뒤 소형·inproc 미달 · POSDDD: 수신 용량 재시도 판정 3곳 → helper 1곳(#6252), C 확장의 topic 256B 초과 Python helper 호출 결합 남음(운영 1), PUB 초기화 사본은 slot 비교 시험으로 묶음(#6256) |
| `ipc` | `DEALER_DEALER` | 5.6% | 9.0% | 17.0% | 102.5% | 109.6% | 102.7% | 미달 57.745%/lat0.545× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ipc` | `DEALER_ROUTER` | 4.8% | 8.0% | 15.4% | 105.5% | 114.6% | 107.3% | 미달 59.276%/lat0.535× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ipc` | `DEALER_ROUTER_REQREP` | 1.3% | 1.6% | 3.2% | 42.1% | 62.5% | 98.8% | 미달 34.905%/lat1.510× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER` | 4.6% | 7.6% | 10.7% | 103.0% | 128.4% | 108.9% | 미달 60.545%/lat0.666× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER_REQREP` | 1.4% | 1.6% | 2.6% | 44.5% | 64.2% | 97.9% | 미달 35.360%/lat1.486× · p62bpy(main d65ec9d529, C·Python 번갈아 1회) |

### 5.2 Multi suite

판정(§1 목표, 분류별 평균):

| 분류 | 1KiB 이하 평균 | 1KiB 초과 평균 |
|------|------|------|
| 단순 one-way | 13.7% (목표 38%) 미달 | 58.8% (목표 55%) 통과 |
| routed one-way | 8.8% (목표 16%) 미달 | 90.7% (목표 85%) 통과 |
| socket request/reply | 14.0% (목표 41%) 미달 | 55.3% (목표 81%) 미달 |

| Transport | Pattern | 64 | 256 | 1024 | 4096 | 16384 | 65536 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|--------|------------------|
| `tcp` | `MULTI_DEALER_DEALER` | 3.6% | 5.6% | 6.3% | 14.3% | 45.5% | 47.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_DEALER_ROUTER_SENDSEND` | 6.9% | 6.9% | 7.7% | 15.7% | 51.8% | 138.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_DEALER_ROUTER_REQREP` | 11.9% | 12.4% | 13.7% | 12.1% | 18.1% | 35.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_ROUTER_ROUTER_SENDSEND` | 5.6% | 8.5% | 9.8% | 18.6% | 72.7% | 138.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_ROUTER_ROUTER_REQREP` | 11.9% | 13.1% | 15.0% | 12.5% | 19.8% | 39.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_PUBSUB` | 처리량 없음 | 15.2% | 19.8% | 27.2% | 50.1% | 67.9% | receive drain timeout으로 처리량 없음(평균에서 뺌) · b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_STREAM` | 12.4% | 11.8% | 11.8% | 해당 없음 | 해당 없음 | 23.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_DEALER` | 4.5% | 7.9% | 7.3% | 12.3% | 41.2% | 71.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_ROUTER_SENDSEND` | 6.2% | 6.6% | 7.8% | 20.9% | 63.0% | 199.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_ROUTER_REQREP` | 12.1% | 12.1% | 16.4% | 38.7% | 92.6% | 149.3% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_ROUTER_ROUTER_SENDSEND` | 6.2% | 9.4% | 10.6% | 28.4% | 66.2% | 165.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_ROUTER_ROUTER_REQREP` | 11.6% | 14.0% | 18.4% | 32.8% | 84.4% | 143.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_PUBSUB` | 처리량 없음 | 24.0% | 21.2% | 32.0% | 71.0% | 57.8% | receive drain timeout으로 처리량 없음(평균에서 뺌) · b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_STREAM` | 15.2% | 14.4% | 17.5% | 해당 없음 | 해당 없음 | 103.0% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_DEALER` | 4.3% | 6.2% | 7.4% | 21.9% | 82.4% | 129.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_ROUTER_SENDSEND` | 8.8% | 8.6% | 10.6% | 40.7% | 170.9% | 163.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_ROUTER_REQREP` | 13.0% | 13.9% | 16.8% | 36.8% | 96.4% | 88.6% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_ROUTER_ROUTER_SENDSEND` | 7.7% | 9.4% | 12.3% | 39.6% | 141.6% | 114.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_ROUTER_ROUTER_REQREP` | 12.8% | 14.2% | 18.8% | 34.6% | 88.7% | 97.0% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_PUBSUB` | 처리량 없음 | 21.4% | 23.1% | 28.8% | 59.0% | 92.4% | receive drain timeout으로 처리량 없음(평균에서 뺌) · b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_STREAM` | 19.2% | 20.4% | 18.5% | 해당 없음 | 해당 없음 | 96.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_DEALER` | 4.3% | 5.8% | 8.4% | 18.0% | 58.8% | 141.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_ROUTER_SENDSEND` | 9.2% | 9.4% | 13.0% | 29.8% | 91.0% | 142.6% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_ROUTER_REQREP` | 13.9% | 13.8% | 12.9% | 15.1% | 34.0% | 48.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_ROUTER_ROUTER_SENDSEND` | 8.5% | 9.9% | 11.3% | 28.7% | 98.6% | 137.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_ROUTER_ROUTER_REQREP` | 14.5% | 13.4% | 14.7% | 15.7% | 36.8% | 56.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_PUBSUB` | 처리량 없음 | 21.9% | 23.0% | 28.2% | 62.3% | 85.9% | receive drain timeout으로 처리량 없음(평균에서 뺌) · b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_STREAM` | 18.8% | 18.5% | 19.0% | 해당 없음 | 해당 없음 | 75.6% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |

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
