# framework/runtime/protocol

service wire의 schema·golden·생성기·생성 결과는 #6532에서 [zlink-wire](https://github.com/zlink-systems/zlink-wire)
저장소로 옮겼다. 이 저장소는 버전 tag(`framework/wire.lock`)로 고정해 `bash scripts/wire/fetch-wire.sh`로
`framework/runtime/wire/`에 내려받아 쓴다(git 추적하지 않는다). 파일별 설명과 검증 명령은
zlink-wire의 [`docs/service-wire-assets.ko.md`](https://github.com/zlink-systems/zlink-wire/blob/main/docs/service-wire-assets.ko.md)에 있다.

이 디렉터리에 남은 것:

- `etcd/`: etcd v3.6.16 공용 proto 사본([`etcd/README.ko.md`](etcd/README.ko.md))
- `fixtures/`: 아직 zlink-wire로 옮기지 않은 시험용 fixture(`bind-registration-v1.json`,
  `client-server-metadata.json`, `runtime-metrics-v1.json`, `session-owner-identity-v1.json`,
  `source-request-owner.json`)
