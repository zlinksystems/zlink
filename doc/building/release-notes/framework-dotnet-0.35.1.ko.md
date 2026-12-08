[English](./framework-dotnet-0.35.1.md) | [한국어](./framework-dotnet-0.35.1.ko.md)

# ZLink .NET Framework 0.35.1 릴리스 노트

Framework 0.35.1은 .NET binding 1.27.0과 Core 1.27.0을 사용합니다.

## 결함 수정

- Actor Join 준비 유효시간은 target이 Join을 `Accepted`로 승인한 때부터 계산합니다. 승인 callback이 오래 걸려도 그 시간은 준비 유효시간에 포함하지 않습니다. 만료 뒤 도착한 Actor Restore 요청은 `Unavailable`로 끝납니다. (#6572, #6575)

## 검증 및 내부 정리

- Actor frozen record의 source, reply, target, payload 해석을 공통 relocation codec으로 모았습니다. 공개 API와 wire 형식은 바뀌지 않습니다. (#6576)
- 교차언어 시험 호스트의 Entry Spot Join 처리기를 복원했습니다. (#6578)
- StartupStoreStall 시험은 owner-counter 키를 운영 코드의 상수로 판별합니다. (#6574)
- .NET 템플릿은 게시된 Framework 0.35.0과 binding 1.27.0을 사용합니다. 일부 e2e 시나리오의 실행 기한을 시나리오마다 새로 계산하고, mmo-world-channels는 해당 플레이어의 존재를 확인합니다. (#6586)

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.35.1" />
<PackageReference Include="Zlink.HttpClient" Version="0.35.1" />
```

릴리스 태그는 [`framework-dotnet/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-dotnet%2Fv0.35.1)입니다.
