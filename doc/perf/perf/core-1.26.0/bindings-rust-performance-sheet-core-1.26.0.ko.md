# core 1.26.0 Rust binding 성능 측정 시트

> Core 기준 runtime: **1.26.0** release. 공식 측정은 runner에 `--core-version 1.26.0`을 준다.
>
> 이 시트는 [template](../bindings-library-performance-improvement-plan-core-template.ko.md)을 Core 1.26.0으로 채운 Rust 시트다(PERF_POLICY.md:56-60). 규칙은 template를 따르고,
> 이 시트에는 이 언어의 목표, 측정 크기, 절차에서 이 언어에 쓰는 값, 측정값과 판정만 둔다.
> 실행 명령, 후보 검토, 프로파일은 이 폴더의 `log/`와 #5748에 남긴다.

## 1. 목표 (template §2)

**새 크기 목표 (2026-12-01 확정, template §2.1 새 크기 처리량 목표):** Rust는 C++와 같은 목표를 쓴다. 목표는 C++가 낸 C 대비 비율의 분류별 평균(소수점 아래 버림, 100% 상한)이다. 비교 기준은 C다. 1KiB 이하 = 64·256·1024 칸, 1KiB 초과 = 4096·16384·65536 칸의 평균이고, 판정은 이 언어의 같은 분류·구간 평균으로 한다. `inproc` 판정 제외. latency는 목표가 아니고 기준값 대비 2배 초과를 회귀로 보고한다(template §2.2).

Single suite:

| 언어 | 목표 숫자 출처 | 단순 one-way 1KiB 이하 / 1KiB 초과 | routed one-way 1KiB 이하 / 1KiB 초과 | socket request/reply 1KiB 이하 / 1KiB 초과 |
|------|------|------|------|------|
| Rust | C++와 같은 목표 | 91% / 99% | 88% / 100% | 90% / 100% |

Multi suite:

| 언어 | 목표 숫자 출처 | 단순 one-way 1KiB 이하 / 1KiB 초과 | routed one-way 1KiB 이하 / 1KiB 초과 | socket request/reply 1KiB 이하 / 1KiB 초과 |
|------|------|------|------|------|
| Rust | C++와 같은 목표 | 86% / 100% | 79% / 89% | 83% / 92% |

**옛 크기 목표 (기록):** 비율은 같은 Core 1.26.0 runtime의 `bindings/c/perf` 결과 대비 처리량이다(template §2). 값은 `셀 최소 / transport 크기 평균 목표`다.

| 언어 | 단순 one-way | routed one-way | socket request/reply | multi routed echo |
| ------ | --------------- | ---------------- | ---------------------- | ------------------- |
| Rust | 85% / 95% | 80% / 85% | 75% / 85% | 80% / 85% |

| Pattern 그룹 | 포함 pattern |
|--------------|--------------|
| 단순 one-way | `PAIR`, `PUBSUB`, `DEALER_DEALER`, `MULTI_PUBSUB`, `MULTI_STREAM` |
| routed one-way | `DEALER_ROUTER`, `ROUTER_ROUTER` |
| socket request/reply | `DEALER_ROUTER_REQREP`, `ROUTER_ROUTER_REQREP`, `MULTI_DEALER_ROUTER_REQREP`, `MULTI_ROUTER_ROUTER_REQREP` |
| multi routed echo | `MULTI_DEALER_ROUTER_SENDSEND`, `MULTI_ROUTER_ROUTER_SENDSEND` |

평균 latency(C 대비 크기 평균) 상한: **2.0배**(template:236). 판정은 transport별 크기 비율의 산술평균으로 한다(template §2.1, §2.2).

Rust는 C++와 같은 목표를 쓴다(template:135-136).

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

- runner: C `bindings/c/perf/run_benchmarks.sh`·`run_benchmarks_multi.sh`, Rust `bindings/rust/perf/run_benchmarks.sh`·`run_benchmarks_multi.sh`(§7)
- 한 번에 `Rust + suite + pattern + transport` 하나만 고르고 그 transport의 모든 크기를 C 다음 Rust 순서로 잰다. perf process는 한 번에 하나, `--pin-cpu`를 쓰지 않는다(§7.0, §7.4)
- 같은 session tag·duration·runs·client 수·I/O thread 수를 C와 맞춘다. 결과 폴더는 언어마다 따로 둔다(§7.3)
- Single transport 순서는 tcp, ws, wss, tls, inproc, ipc다(§7.4 5). 기본 판정은 1회, 크기 평균이 목표 ±5%p 안이면 3회(§7.2)
- 미달 대상은 자체 개선 pass 1회와 리뷰 기반 개선 pass 1회 뒤에도 공개 계약을 지킨 후보가 없으면 `보류`로 하고 다음 transport로 간다(§7.4 10-16, §7.5)
- 개선 후보는 [최적화 가이드](../../BINDINGS_OPTIMIZATION_GUIDE.ko.md) §2 카탈로그에서 고르고, §5 기각 후보를 먼저 확인하고, §6 절차로 적용한다. 아래 §4 표가 이 언어의 시작점이다
- pattern을 끝내면 커밋·푸시한 뒤 다음 pattern으로 간다. 언어 완료는 Single과 Multi 모든 pattern이 `통과` 또는 `보류`일 때다(§7.4 17-20)
- 준비: `bindings/rust/build.sh`가 `ZLINK_CORE_LIB_DIR`로 `ZLINK_RUST_NATIVE_DIR`을 정한다(build.sh:9). 셸에 남은 `ZLINK_RUST_NATIVE_DIR`·`LD_LIBRARY_PATH`가 다른 Core를 가리키지 않는지 확인하고 보고서 runtime 버전을 확인한다(template:22-34).

## 4. 개선 아이템 현황 (최적화 가이드 §3 Rust 열)

가이드 §3(doc/perf/BINDINGS_OPTIMIZATION_GUIDE.ko.md:78-98)의 Rust 열을 옮겼다. `·`(기록 없음)인 아이템은 §6 2단계에서 코드로 먼저 판정한다.

| 아이템 | 가이드 §3 | 뜻 |
|---|:-:|---|
| S1 completion/Promise/map 미등록 | ● | 적용·소스 검증 |
| S2 poller/goroutine 미생성 | ● | 적용·소스 검증 |
| S3 payload 무복사(거절시점 snapshot) | ◐ | 적용, 기록 형태와 다름(가이드 §4) |
| S4 shared submit RwLock | ● | 적용·소스 검증 |
| S5 2-part inline/stack/scratch | · | 기록 없음 → 미판정 |
| R1 O(1) 키 조회 | · | 기록 없음 → 미판정 |
| R2 보류 WRITABLE 재생 | ● | 적용·소스 검증 |
| D1 spin 금지(blocking wake) | ● | 적용·소스 검증 |
| D2 stray WRITABLE 분리 drain | ○ | 다른 방식으로 대체·구조상 무관 |
| D3 POLLOUT hint 관리 | · | 기록 없음 → 미판정 |
| D4 runtime owner lazy/idle 종료 | ● | 적용·소스 검증 |
| D5 EINTR≠종료 typed | · | 기록 없음 → 미판정 |
| V1 direct reply | ◐ | 적용, 기록 형태와 다름(가이드 §4) |
| V2 수신 wrapper 재사용·payload 캐시 | · | 기록 없음 → 미판정 |
| V3 소유 msg_t zero-copy 제출 | · | 기록 없음 → 미판정 |
| V4 wrapper storage 초기화 생략 | · | 기록 없음 → 미판정 |
| E1 TERMINAL typed 매핑 | · | 기록 없음 → 미판정 |
| E2 close 1회 해제·handle 취소 | · | 기록 없음 → 미판정 |
| X1 routed 단일 native materialize | · | 기록 없음 → 미판정 |

Core 1.26.0에서 병합한 Rust 성능 PR(러너 포함):

- #6178(0797b4b094) send builder parts를 inline/heap enum으로 보관

## 5. 측정 표 (template §9)

상태 값과 기록 방법은 template §8을 따른다. 셀 값은 C 대비 처리량 비율이고, 메모는 `상태 크기평균/latency 크기평균 · 측정 기록`이다.

- perf 경로: `bindings/rust/perf`
- Single 상태: `새 크기 기준값 측정 끝(b80, ws1 2026-11-30). 판정은 §5.1 분류별 평균표. 미달: 없음`
- Multi 상태: `새 크기 기준값 측정 끝(b85, ws1 2026-12-01). 판정은 §5.2 분류별 평균표. 미달: 단순 one-way 1KiB 초과·routed one-way 1KiB 초과·socket request/reply 1KiB 이하`
- 다음 작업: Single은 새 목표(평균)를 모두 통과한다. Multi 미달 3개(단순 one-way 1KiB 초과, routed one-way 1KiB 초과, socket request/reply 1KiB 이하)를 개선한다. REQREP 공유 descriptor 인라인(브랜치 perf/rust-reqrep-small)은 Multi request/reply에 대해 ws1 tcp A/B로 판정한다.

### 5.1 Single suite

판정(§1 목표, 분류별 평균):

| 분류 | 1KiB 이하 평균 | 1KiB 초과 평균 |
|------|------|------|
| 단순 one-way | 95.8% (목표 91%) 통과 | 100.1% (목표 99%) 통과 |
| routed one-way | 90.9% (목표 88%) 통과 | 100.2% (목표 100%) 통과 |
| socket request/reply | 97.0% (목표 90%) 통과 | 101.8% (목표 100%) 통과 |

| Transport | Pattern | 64 | 256 | 1024 | 4096 | 16384 | 65536 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|-------|------------------|
| `tcp` | `PAIR` | 93.1% | 99.2% | 99.4% | 100.0% | 102.1% | 100.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `PUBSUB` | 93.2% | 94.5% | 98.3% | 101.0% | 98.6% | 100.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_DEALER` | 93.6% | 93.2% | 100.0% | 100.7% | 100.5% | 98.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_ROUTER` | 90.3% | 94.4% | 98.7% | 99.8% | 99.5% | 100.1% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `DEALER_ROUTER_REQREP` | 43.7% | 60.7% | 101.9% | 99.2% | 99.4% | 102.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER` | 78.7% | 92.4% | 96.6% | 98.7% | 101.1% | 102.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tcp` | `ROUTER_ROUTER_REQREP` | 43.0% | 55.6% | 100.1% | 100.5% | 100.7% | 102.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `PAIR` | 87.6% | 101.1% | 99.0% | 100.1% | 99.5% | 99.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `PUBSUB` | 84.9% | 90.3% | 117.3% | 98.1% | 98.3% | 98.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_DEALER` | 93.2% | 103.7% | 100.8% | 97.8% | 99.6% | 100.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_ROUTER` | 82.8% | 101.7% | 96.8% | 99.3% | 100.0% | 99.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `DEALER_ROUTER_REQREP` | 161.3% | 255.7% | 58.5% | 94.8% | 110.5% | 105.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `ROUTER_ROUTER` | 80.1% | 96.7% | 93.4% | 101.0% | 99.7% | 102.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ws` | `ROUTER_ROUTER_REQREP` | 165.1% | 264.1% | 93.2% | 85.2% | 112.2% | 103.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `PAIR` | 93.3% | 97.6% | 97.7% | 102.0% | 98.4% | 99.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `PUBSUB` | 81.7% | 86.9% | 102.5% | 112.6% | 101.4% | 100.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_DEALER` | 84.9% | 90.0% | 100.0% | 99.6% | 99.9% | 99.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_ROUTER` | 79.4% | 89.7% | 102.1% | 100.0% | 100.4% | 100.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `DEALER_ROUTER_REQREP` | 108.1% | 153.6% | 65.2% | 89.8% | 106.5% | 101.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `ROUTER_ROUTER` | 77.6% | 91.3% | 95.9% | 98.9% | 100.9% | 100.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `wss` | `ROUTER_ROUTER_REQREP` | 105.0% | 198.4% | 71.1% | 118.1% | 102.6% | 101.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `PAIR` | 100.6% | 101.7% | 101.1% | 97.9% | 100.9% | 99.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `PUBSUB` | 93.0% | 95.8% | 98.8% | 100.9% | 100.3% | 99.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_DEALER` | 99.0% | 98.6% | 98.4% | 101.5% | 100.4% | 102.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_ROUTER` | 93.5% | 93.8% | 98.0% | 102.1% | 97.7% | 100.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `DEALER_ROUTER_REQREP` | 43.5% | 80.6% | 102.6% | 113.7% | 99.3% | 100.9% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `ROUTER_ROUTER` | 85.6% | 88.8% | 97.6% | 99.0% | 96.4% | 99.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `tls` | `ROUTER_ROUTER_REQREP` | 48.9% | 86.2% | 81.7% | 81.3% | 95.5% | 101.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `PAIR` | 79.8% | 94.9% | 111.3% | 99.9% | 87.2% | 52.5% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `PUBSUB` | 82.6% | 94.3% | 99.2% | 91.3% | 90.4% | 226.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_DEALER` | 90.9% | 91.9% | 92.9% | 101.0% | 93.3% | 80.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_ROUTER` | 79.7% | 91.5% | 90.6% | 108.9% | 84.2% | 217.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `DEALER_ROUTER_REQREP` | 37.7% | 40.9% | 37.0% | 38.1% | 68.4% | 123.0% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER` | 81.4% | 89.9% | 88.3% | 85.6% | 84.2% | 294.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `inproc` | `ROUTER_ROUTER_REQREP` | 42.5% | 42.9% | 39.3% | 42.9% | 56.2% | 115.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `PAIR` | 93.7% | 96.0% | 100.2% | 99.9% | 97.2% | 99.8% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `PUBSUB` | 88.1% | 89.2% | 99.0% | 100.6% | 98.0% | 99.3% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_DEALER` | 91.5% | 91.6% | 98.6% | 97.4% | 104.3% | 99.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_ROUTER` | 84.3% | 90.5% | 95.5% | 98.4% | 99.3% | 99.6% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `DEALER_ROUTER_REQREP` | 41.9% | 51.1% | 93.4% | 110.8% | 98.8% | 103.2% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER` | 75.1% | 89.0% | 96.7% | 99.7% | 107.3% | 100.7% | b80(ws1 65a82da233, C·언어 번갈아 1회) |
| `ipc` | `ROUTER_ROUTER_REQREP` | 42.3% | 46.4% | 87.8% | 112.6% | 98.0% | 102.4% | b80(ws1 65a82da233, C·언어 번갈아 1회) |

#### 옛 크기(64, 256, 1024, 65536, 131072, 262144) 기록

기존 측정값은 당시 Single 크기 기준 결과이므로 보존한다. 새 크기 표는 전 셀 `미측정`으로 시작한다.

| Transport | Pattern | 64 | 256 | 1024 | 65536 | 131072 | 262144 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|-------|--------|--------|------------------|
| `tcp` | `PAIR` | 96.3% | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 64B만, 처리량만(latency 미기록) · b13rr(#6178 head 2b25df6cb4, 3회 중앙값) |
| `tcp` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tcp` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `PAIR` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ws` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `PAIR` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `wss` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `PAIR` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `tls` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `PAIR` | 91.4% | 92.8% | 90.1% | 미측정 | 미측정 | 미측정 | 3크기만, 처리량만(latency 미기록) · b13rr(#6178 head 2b25df6cb4, 5회 중앙값) |
| `inproc` | `PUBSUB` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `DEALER_DEALER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `DEALER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `DEALER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `ROUTER_ROUTER` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `inproc` | `ROUTER_ROUTER_REQREP` | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 |  |
| `ipc` | `PAIR` | 92.2% | 미측정 | 미측정 | 미측정 | 미측정 | 미측정 | 64B만, 처리량만(latency 미기록) · b13rr(#6178 head 2b25df6cb4, 3회 중앙값) |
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
| 단순 one-way | 91.4% (목표 86%) 통과 | 95.0% (목표 100%) 미달 |
| routed one-way | 79.5% (목표 79%) 통과 | 83.1% (목표 89%) 미달 |
| socket request/reply | 74.7% (목표 83%) 미달 | 165.8% (목표 92%) 통과 |

| Transport | Pattern | 64 | 256 | 1024 | 4096 | 16384 | 65536 | 결과 파일 / 메모 |
|-----------|---------|----|-----|------|------|-------|--------|------------------|
| `tcp` | `MULTI_DEALER_DEALER` | 80.9% | 106.2% | 102.2% | 100.7% | 97.5% | 90.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_DEALER_ROUTER_SENDSEND` | 76.6% | 73.6% | 72.5% | 101.3% | 97.8% | 96.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_DEALER_ROUTER_REQREP` | 73.3% | 57.9% | 72.4% | 66.5% | 90.7% | 102.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_ROUTER_ROUTER_SENDSEND` | 71.9% | 119.3% | 84.6% | 66.5% | 67.7% | 141.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_ROUTER_ROUTER_REQREP` | 67.8% | 77.1% | 78.3% | 58.5% | 95.5% | 91.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_PUBSUB` | 85.8% | 91.6% | 93.8% | 97.5% | 106.4% | 87.0% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tcp` | `MULTI_STREAM` | 95.9% | 99.2% | 90.9% | 해당 없음 | 해당 없음 | 83.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_DEALER` | 63.8% | 100.5% | 84.5% | 55.5% | 89.8% | 91.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_ROUTER_SENDSEND` | 74.9% | 76.6% | 68.2% | 136.4% | 33.4% | 93.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_DEALER_ROUTER_REQREP` | 72.5% | 70.5% | 99.2% | 196.1% | 418.6% | 399.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_ROUTER_ROUTER_SENDSEND` | 80.3% | 73.8% | 16.1% | 58.1% | 24.7% | 83.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_ROUTER_ROUTER_REQREP` | 60.4% | 79.5% | 114.6% | 209.3% | 350.7% | 270.3% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_PUBSUB` | 87.5% | 86.4% | 81.8% | 101.1% | 99.0% | 34.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `ws` | `MULTI_STREAM` | 90.8% | 80.2% | 98.5% | 해당 없음 | 해당 없음 | 111.8% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_DEALER` | 83.4% | 103.7% | 81.5% | 99.6% | 99.5% | 104.4% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_ROUTER_SENDSEND` | 67.9% | 66.8% | 93.5% | 45.0% | 55.5% | 103.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_DEALER_ROUTER_REQREP` | 77.7% | 59.2% | 90.0% | 160.1% | 250.0% | 159.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_ROUTER_ROUTER_SENDSEND` | 80.3% | 92.4% | 86.5% | 74.4% | 52.1% | 98.0% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_ROUTER_ROUTER_REQREP` | 61.3% | 65.4% | 79.3% | 150.1% | 232.0% | 161.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_PUBSUB` | 88.0% | 90.5% | 92.5% | 87.1% | 100.1% | 98.2% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `wss` | `MULTI_STREAM` | 113.5% | 99.2% | 98.2% | 해당 없음 | 해당 없음 | 109.1% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_DEALER` | 75.0% | 97.2% | 84.8% | 103.6% | 97.0% | 103.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_ROUTER_SENDSEND` | 90.3% | 91.1% | 101.4% | 81.1% | 93.0% | 107.0% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_DEALER_ROUTER_REQREP` | 83.3% | 80.6% | 67.6% | 62.6% | 97.3% | 100.5% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_ROUTER_ROUTER_SENDSEND` | 71.6% | 76.5% | 100.3% | 137.1% | 57.3% | 88.9% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_ROUTER_ROUTER_REQREP` | 80.4% | 62.6% | 61.5% | 69.8% | 95.6% | 91.6% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_PUBSUB` | 88.3% | 90.0% | 94.3% | 96.4% | 111.4% | 94.6% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |
| `tls` | `MULTI_STREAM` | 99.0% | 107.5% | 82.3% | 해당 없음 | 해당 없음 | 108.7% | b85(ws1 main 5368b8db9d + #6333 head 64eb505cfd worktree patch, C·언어 번갈아 1회) |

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
