[English](./framework-dotnet-0.36.0.md) | [한국어](./framework-dotnet-0.36.0.ko.md)

# ZLink .NET Framework 0.36.0 릴리스 노트

Framework 0.36.0은 .NET binding 1.30.1과 Core 1.30.0을 사용합니다.

## 배포

- linux-x64 및 win-x64 UDP issuer 파일을 `Zlink` binding nupkg의 `runtimes/<RID>/native/`에 포함합니다. `Zlink.Framework` nupkg에는 중복으로 넣지 않습니다. (#6601)
- UDP(실험 기능, 지원하지 않음): 0.37.0에서 QUIC 기반으로 바뀝니다. 지금은 `udp://` 리스너 하나가 동시 연결 64개까지 받고, 65번째는 즉시 거절됩니다(#6819).
- UDP를 쓸 수 없으면 TLS로 연결되고 비신뢰 송신은 일반 송신으로 전달됩니다. 이때 64 KiB를 넘는 비신뢰 메시지를 보내면 연결이 끊깁니다(UDP에서는 송신 오류로 거부). .NET connector의 UDP는 게시 Core 1.30.0에 필요한 함수가 없어 이 버전에서는 항상 TLS로 대체됩니다.

## 결함 수정

- 거부되는 원격 Actor frame은 session 순번 검사 전에 Message wrapper를 할당하지 않습니다. (#6691)
- 수신 입력 검증을 Message 소유권 이전 전에 수행하여 검증 오류가 나면 Message와 payload owner를 해제합니다. (#6725)

## 성능

- membership과 공개 필드가 바뀌지 않은 RouteMesh 조회는 기존 peer·channel topology 투영을 재사용합니다. (#6581)

## 소스 빌드

- 저장소에서 .NET Framework를 빌드하려면 `framework/runtime/wire`의 wire 생성 source와 schema가 필요합니다. 프로젝트는 `ZLinkWireDir`를 통해 이를 참조합니다. .NET 빌드 지침은 빌드 전에 `scripts/wire/fetch-wire.sh`를 실행하도록 합니다. (#6606)

## 알려진 한계

- 원격 Actor Join을 보낼 때 대상 노드와의 연결이 아직 준비되지 않았으면, 준비를 기다리지 않고 바로 `NotFound`로 끝날 수 있습니다(다른 언어는 남은 시간 안에서 기다립니다). 0.37.0에서 고칩니다.

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.0" />
<PackageReference Include="Zlink.HttpClient" Version="0.36.0" />
```

릴리스 태그는 [`framework-dotnet/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-dotnet%2Fv0.36.0)입니다.

## 공개 API 변경

- `ZlinkStreamConnectorOptions`의 `MaxSendPayloadSize`·`MaxReceivePayloadSize`를 제거했습니다. Unity WebGL connector의 같은 옵션도 제거했습니다. connector는 메시지 한 건의 크기에 한도를 두지 않고, 메시지 크기 상한은 서버 `MaxMessageSize`만 둡니다(stream-connector 공통 스펙 §4.7). 0.35.x에서 이 옵션을 쓰던 코드는 그 설정을 지워야 합니다. (#6793, ed0bf8cb4d)
- 같은 변경으로 오류 코드 `ZlinkStreamErrorCode.FrameTooLarge`를 제거했고, `IZlinkStreamCompressionCodec.Decompress(payload, maxDecompressedPayloadSize)`는 `Decompress(payload)`가 됐습니다. 압축 해제 결과에도 크기 상한을 두지 않습니다. (#6793, 556836de58)

## 동작 변화 후보

- 위 connector 크기 옵션 제거 말고는 확인된 공개 API 파괴 변경이 없습니다. #6601은 UDP issuer 파일을 Framework 패키지에서 binding 패키지로 옮깁니다. Framework nupkg의 native 파일을 직접 참조하는 배포 절차는 확인해야 합니다. 일반적인 `Zlink` 의존성 사용에 미치는 영향은 확인되지 않았습니다.
- #6621은 .NET binding의 send 예약을 제거하고 close 경합 판정을 Core에 맡깁니다. 고정된 .NET binding 1.30.1에는 이 변경이 포함됩니다. 사용자에게 오류 차이가 보이는지는 확인되지 않았습니다.
