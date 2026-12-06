# Framework service protocol assets

이 디렉터리는 네 runtime lane이 함께 사용하는 service wire와 durable format 생성 입력의 위치다.
Application 공개 API나 공통 native runtime을 제공하지 않는다.

- `service-wire-v1.schema.json`: command, flag, field, bound와 RouteMesh·ClientServer·fanout liveness profile의 단일
  생성 입력
- `validate-service-wire-schema.mjs`: integer encoding, 재귀 aggregate length capacity, field reference,
  정렬·중복, closed union, TLV 순서, durable checksum·semantic relation과 exact relocation state rule을 확인하는 생성
  전 gate
- `service-wire-schema-model.mjs`: validator와 lowering이 함께 쓰는 named-map 조회, type·bound 해소와
  condition signature 모델
- `service-wire-lowering.mjs`: 검증된 schema의 type·command·flag·semantic 선언을 언어 중립 JSON IR로
  변환하고 coverage를 확인하는 도구
- `service-wire-output-manifest.mjs`: 최종 renderer, runtime 사본, fixture·상수 asset과 4단계까지 유지하는
  legacy pilot 산출물의 단일 output manifest
- `generate-service-wire-codecs.mjs`: lowering부터 네 renderer, fixture index, 상수 asset과 legacy pilot을
  순서대로 생성하고 전체 drift·orphan을 확인하는 통합 진입점
- `render-service-wire-{typescript,dotnet,java,cpp}.mjs`: operation IR을 각 언어의 정적 codec 문법으로
  내는 emitter. 지원하지 않는 operation 키가 있으면 생성을 중단한다.
- `generate-service-wire-pilot-codecs.mjs`: 기존 runtime adapter가 소비하며 4단계 adapter 교체 뒤 제거하는
  legacy codec generator
- `generate-service-wire-fixtures.mjs`: schema가 가리키는 durable·logical·command golden과 operation별
  정상·거부 벡터 catalog를 생성하고 drift를 확인하는 도구
- `golden/durable-authority-v1.json`: 네 runtime이 Ready Instance cold activation recovery pointer를
  읽고 쓰는 golden fixture
- `golden/instance-activation-recovery-v1.json`: target-owned cold activation의 source·target lifecycle,
  operation·reply·deadline, command 39 metadata presence·frame과 complete first application payload를 복원하는
  immutable envelope golden fixture
- `golden/relocation-envelope-v1.json`: 네 runtime이 Relocation Store가 단독 소유하는 non-empty saved work·timer와
  seal한 Session binding bytes를 읽고 쓰는 golden fixture
- `golden/reply-relay-v1.json`: maintenance request의 terminal reply relay command 33과 exact source fence를
  닫는 ACK command 46을 네 runtime codec이 같은 bytes로 읽고 쓰는 golden fixture
- `golden/relocation-control-v1.json`: maintenance relocation의 Ready reply·post-capture ingress Data·one-way
  Cutover·payload Restore Prepare·직접 전송 state chunk command 30·31·34·40·52를 네 runtime codec이 같은
  field 순서와 bytes로 읽고 쓰는 golden fixture. Command 52 malformed 거부 사례를 함께 고정한다. 폐기한
  command 32·35·41은 fixture에 없으며 수신하지 않는다.
- `golden/session-relocation-barrier-v1.json`: exact Session seal request/reply command 42·43과 reply 없는
  commit·pre-cutover abort command 44를 고정한다. 폐기한 completion reply command 45는 fixture에 없으며 수신하지 않는다.
- `golden/authority-key-v1.json`: MeshName과 독립적인 global ActorId·SpotId를 canonical Store key로 만드는
  정상 encoding fixture
- `golden/store-record-v1.json`: Location Store opaque record(21 §2.4, 22 §7)의 key 파생(logical key
  preimage, SHA-256, Redis key 조립)과 value byte 표현(cmsgpack array + `0x01` format tag)을 mesh-node·
  owner-lease·client-server·fanout-publisher·authority record(actor·spot 각각)별로 고정하는 golden fixture. Relocation Store
  raw-bytes blob key(23 §8)도 함께 고정한다. `verify-service-wire-decoder-fixtures.mjs`가 실제 Redis Lua
  `cmsgpack.pack` 출력과 byte 단위로 대조해 만든 독립 decoder로 이 fixture를 검증한다.
- `golden/bound-session-replaced-v1.json`: command 51의 Actor authority source fence, 이전 session owner
  lifecycle·binding identity, malformed record와 재시작 전 lifecycle 거부를 고정하는 golden fixture
- `golden/framework-multipart-v1.json`: Framework 내부에서 opaque message parts를 보관하는 multipart envelope의
  정상·거부 bytes를 네 runtime이 동일하게 검증하는 golden fixture
- `golden/contract-amendment-v1.json`: object role·capacity descriptor, durable creation intent, generic
  Reserve·Commit·Abort fence, User Spot aggregate, bounded Message Follow, exact-ref route와 command 47·48 terminal
  service operation, command 51 session 교체 통지의 공통 golden fixture
- `golden/`: service frame의 정상·경계·오류 fixture를 추가하는 위치
- `generate-service-wire-assets.mjs`: 검증한 schema에서 네 언어 command·flag·Framework wire error·multipart
  profile 상수와 공통 decoder fixture를 생성하고 `--check`로 drift를 차단하는 도구
- `generated/`: C++·.NET·JVM·Node.js runtime이 사용하는 정규 codec·상수, fixture index와 legacy pilot 산출물
- `traces/`: schema 승인 뒤 생성하는 normalized behavior trace

## Operation IR 어휘

Operation IR은 검증·직렬화 의미의 단일 소유자다. Renderer는 다음 닫힌 어휘를 언어별 문법으로만
변환하며 새로운 wire 규칙을 추가하지 않는다.

- scalar와 text: `integer`, `enum`, `length-prefixed`, `text-validation`
- aggregate와 field: `field`, `struct`, `vector`, `versioned-vector`, `bounded-reader`,
  `versioned-length-delimited`
- 선택 layout과 TLV: `discriminator`, `conditional-union`, `tlv32`, `constraint`
- command frame: `command-header`, `flags`, `flag-constraint`, `metadata-flag-frame`, `payload`
- durable·logical: `durable-header`, `checksum`, `encoded-limit`, `logical-stream`
- runtime 연계: `negotiated-bound`, `runtime-predicate`

각 type·command·durable format·logical stream은 비어 있지 않은 `operations` 배열을 가진다. Lowering
self-test는 위 25개 이름 외의 operation을 거부하고, schema의 모든 type과 command가 operation에 도달했는지
검사한다. Field condition은 `when`과 encoder·decoder의 `whenFalse` 동작을 함께 보존한다.
Conditional-union case는 field operation 뒤에 owner path가 있는 `constraint`를 실행한다.
`fieldPresent`는 wire의 zero-length absence sentinel과 내부 null 부재 기준을 함께 가진다. Vector의
`sorted`·`unique` 제약은 comparison별 key를 명시하며 UTF-8 key에서는 length prefix를 제외하고,
authority key에서는 generation과 객체 wire prefix를 제외한 canonical authority key를 사용한다.
`encoded-limit`는 전체 encoded value를 측정하며 TLV에서는 `totalLength` 자체를 포함한다.
`encodeCapacity`는 선언 상한과 단일 배열 표현 상한 `2^31-1` 중 작은 값까지 encode·decode하도록
요구한다. 선언 상한 초과는 protocol error이고 표현 상한 초과는 capacity error이다.
Conditional-union encoder는 선택한 variant와 wire·enclosing·context discriminator의 일치를 검사한다.
Text validation은 BOM을 보존하고 overlong UTF-8·surrogate code point와 encode 입력의 lone surrogate를
거부한다. Durable operation 순서는 checksum 검증 뒤에만 body를 해석하도록 고정한다.
`negotiated-bound`는 encoder·decoder application이 같은 비교 규칙과 context policy를 사용하도록
명시한다. Context 값이 없거나 음수이거나 선언된 absolute maximum을 초과하면 protocol error이며,
유효한 협상값과 실제 content 또는 encoded byte 수를 비교한다.
Fixture catalog v4는 닫힌 25개 operation마다 정상 경계 accept와 단일 규칙 위반 reject를 한 쌍 이상
포함하며, encode 전용 invalid DTO와 큰 입력은 `directions`와 compact byte recipe로 표현한다.
Generated logical-stream decoder는 ordered chunk를 incremental state machine에 직접 공급하며
complete encoded stream 배열을 만들지 않는다. One-shot decode API는 같은 machine의 final-chunk
wrapper다.

Codec table이나 fixture를 생성하기 전에 다음 명령이 성공해야 한다. 현재 gate는 40개 command, 156개 type,
4개 flag, 33개 bound, durable fixture 4개와 logical·JSON·multipart·authority key fixture를 확인한다. `--self-test`는
contract amendment fixture 1개와 257가지 invalid mutation이 실제로
거부되는지도 확인한다. 여기에는 integer overflow, length capacity 초과, 잘못된 정렬 field, enum domain 이탈,
conditional discriminator 오류, TLV 순서·required capability 제약 변경, relocation vector 불일치, durable
magic·version·length·checksum·semantic·order·range 훼손, relocation graph·policy 오류와 fanout socket·beacon·deadline
변경이 포함된다.

`verify-service-wire-decoder-fixtures.mjs`는 위 schema self-test와 별도로 `golden/store-record-v1.json`도
검증한다 — key 파생 6건(sha256 재계산과 Redis key 조립)과 value byte 벡터 5건(cmsgpack member를 schema가 아닌
독립 decoder로 다시 decode해 원본과 byte 단위로 대조하고, JSON layer는 field 단위로 대조)이다. 이 cmsgpack
byte 벡터 자체는 실제 Redis Lua `cmsgpack.pack` 출력과 수기로 대조해 만들었다 — 그 대조는 fixture를 만들 때 한
번 수행한 수작업이며, 이 저장소의 상시 테스트는 아니다(향후 encode 방향 assertion을 추가할 여지가 있다).

Framework error는 `none=0`, 그 외에는 `wire value = public error kind + 1`로 변환한다. Service wire에서
사용하지 않는 public-only error에 대응하는 wire `23..32`는 예약 구간이다. `SpotGenerationStale`은
wire `33`에서 public `32`로, `SpotMoving`은 wire `34`에서 public `33`으로 decode한다.
`RelocationDataLost`는 wire `35`에서 public `34`로 decode하며, decoder fixture가 예약 구간과 이 변환을
함께 검증한다.

```bash
# zlink-wire 저장소 루트에서 실행한다(생성기는 그쪽 gen/ 이 소유한다)
npm ci --prefix gen --ignore-scripts
node gen/validate-service-wire-schema.mjs \
  --self-test schema/service-wire-v1.schema.json
node gen/generate-service-wire-codecs.mjs --write
node gen/generate-service-wire-codecs.mjs --check
node gen/verify-service-wire-decoder-fixtures.mjs
```

Durable fixture의 header는 4-byte magic, version `1`, zero flags, big-endian `u32` body length, exact body와
trailing CRC32C 순서다. CRC32C는 magic부터 body의 마지막 byte까지 포함한다. Location·Relocation Store provider는
이 bytes를 해석하지 않고 opaque value로 저장한다. Validator는 fixture를 semantic value로 decode한 뒤 다시
encode한 body도 원래 bytes와 일치하는지 확인한다.

현재 목표 의미와 validation 순서는
[`51-internal-service-wire-protocol.ko.md`](../../doc/framework/common/spec/server/02-channel-transport/06-wire-protocol.ko.md)가 설명한다. 언어별 상수
파일은 검증한 schema에서 생성하며 직접 편집하지 않는다.

## Aggregate JSON 저장 fixture

`service-wire-v1.schema.json`의 `jsonStorageFormats`는 Location runtime §8.3의 JSON 저장 형식을
표현합니다. Binary `durableFormats`와 분리하며, `records.$defs`는 JSON Schema 2020-12입니다.
`aggregate`, `root`, `page`, `reference`, `entry`를 각 언어에서 같은 field·타입으로 읽습니다.

`golden/aggregate-storage-v1.json`은 항목 0개, 3개와 1,025개의 목록을 담습니다. 각 case의
`aggregate`, `root`, `pages`에는 key, decoded object, JCS UTF-8 문자열(`jcsUtf8`), 저장 bytes의
hex(`jcsHex`), 저장 bytes 전체의 SHA-256이 있습니다. Root의 `digestSha256`은 root 전체의
`sha256`과 다릅니다. `rootDigestInputJcsHex`를 hash하고, `digestSha256` field는 입력에서 뺍니다.
각 언어의 test는 `jcsHex`를 decode하고, re-encode한 bytes와 page reference·root digest를 대조합니다.
`authorityReadCases`는 committed aggregate와 아직 prepared인 participant authority row를 함께 저장한 뒤 authority를
읽는 입력입니다. `expected`의 owner, owner lease, owner generation, descriptor, object generation과 payload는
aggregate commit 결과(§8.1~§8.3)이며, relocation phase와 공개 `StoreVersion`은 대조하지 않습니다.

생성기는 RFC 8785 구현 `canonicalize@2.1.0`을 사용합니다. `participantHashInputs`는 항목에 기록한
확인값의 raw bytes 입력을 hex로 담습니다. Authority payload는 Framework `ZLAU` envelope bytes(스펙 01-location-runtime §3.4 authority record `payload`)이며,
membership 변경은 `aggregate-participant-mutation-bytes` 본문 bytes입니다. 두 record에는 JSON
canonicalization을 적용하지 않습니다. Fixture의 bytes는 hash 입력 예시입니다.
Page는 §8.3에 따라 연속된 항목 또는 reference를 1,024개씩 묶고, page가 둘 이상일 때만
상위 level을 만듭니다. 빈 목록은 page 없이 root의 `totalCount`와 `topLevel`이 0이고 `topPages`가
빈 배열입니다.

```bash
node gen/generate-aggregate-storage-fixtures.mjs --write
node gen/generate-aggregate-storage-fixtures.mjs --check
node --test gen/location-contract.test.mjs
```

Fixture 생성·검사는 `generate-service-wire-codecs.mjs --write|--check`에도 포함됩니다.
