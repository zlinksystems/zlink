[English](./framework-dotnet-0.36.3.md) | [한국어](./framework-dotnet-0.36.3.ko.md)

# ZLink .NET Framework 0.36.3 릴리스 노트

Framework 0.36.3은 .NET binding 1.34.2와 Core 1.34.2를 사용합니다. Framework의 공개 API는 0.36.2와 같습니다.

## 버그 수정

- 연결이 끝날 때 Core의 assertion 실패로 host 프로세스가 종료될 수 있던 것을 고쳤습니다. Core 1.34.2에 들어 있는 고침입니다. (#1069)
- ClientServer 서버가 있는 host의 종료가 끝나지 않을 수 있던 것을 고쳤습니다. (#56)
- 주소가 열리는 순간 접속한 Stream client의 첫 요청이 사라질 수 있던 것을 고쳤습니다. (#836)
- 새 Stream 연결에서 곧바로 이어 보낸 메시지가 handler에 다른 순서로 올 수 있던 것을 고쳤습니다. (#846)
- client가 압축해 보낸 패킷을 Session이 Actor로 넘기면 request가 실패하고 send가 전달되지 않던 것을 고쳤습니다. (#56)
- host가 시작한 직후에 처음 만드는 Actor나 Spot이 최대 1초를 기다릴 수 있던 것을 고쳤습니다. (#56)
- 이미 실행 중인 Instance Spot으로 보낸 one-way 메시지가 activation 기한이 지났다는 이유로 버려질 수 있던 것을 고쳤습니다. (#56)
- Actor가 User Spot을 떠날 때 Location Store 쓰기가 실패하면 그 Actor가 Spot에서 사라지던 것을 고쳤습니다. 이제 Actor가 남습니다. (#856)
- Spot으로 publish한 메시지의 metadata가 구독자에게 전달되지 않던 것을 고쳤습니다. (#56)
- MessagePack serializer 안에서 앱 코드가 다른 값을 직렬화하면 바깥 메시지의 내용이 바뀌던 것을 고쳤습니다. (#56)
- Actor와 User Spot 생성이 기한을 넘기면 이제 항상 `DeadlineExceeded`로 끝납니다. 전에는 `TaskCanceledException`이나 `TimeoutException`일 때도 있었습니다. (#56)

## 달라진 동작

Actor가 User Spot을 떠날 때 Location Store 쓰기의 결과를 알 수 없으면, 이제 저장된 값으로 결과가 확인될 때까지 기다립니다. 늦어도 다음 lease 갱신이나 host 종료까지입니다. 0.36.2에서는 바로 실패했습니다.

## 시험

전체 시험은 Windows x64, Linux x64, Linux ARM64에서 통과했습니다. macOS ARM64에서는 시험 하나가 실패해 원인을 확인하고 있습니다.

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.3" />
```

앱이 `Zlink` 패키지의 버전을 직접 적었다면 `1.34.2`로 맞춥니다.

릴리스 태그는 [`framework-dotnet/v0.36.3`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.3)입니다.
