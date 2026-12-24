[English](./framework-dotnet-0.36.2.md) | [한국어](./framework-dotnet-0.36.2.ko.md)

# ZLink .NET Framework 0.36.2 릴리스 노트

Framework 0.36.2는 .NET binding 1.32.0과 Core 1.32.0을 사용합니다. Framework의 공개 API와 코드는 0.36.1과 같습니다.

## 결함 수정

- 응답이 여러 조각이고 보낼 자리가 부족할 때, 자리가 나기를 기다리지 않고 `error code 12 (errno 5)`로 실패할 수 있던 것을 고쳤습니다. 큰 응답과 작은 응답이 함께 오갈 때 가끔 나타났습니다. 이제 `SNDTIMEO` 안에서 기다렸다가 응답 전체를 다시 보냅니다. (#56, #450)

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.2" />
```

앱이 `Zlink` 패키지의 버전을 직접 적었다면 `1.32.0`으로 맞춥니다. **`Zlink` 1.34.0과 함께 쓰지 마세요.** 1,400 KiB 응답에서 멈추는 것을 확인했습니다.

릴리스 태그는 [`framework-dotnet/v0.36.2`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.2)입니다.
