[English](./framework-dotnet-0.36.5.md) | [한국어](./framework-dotnet-0.36.5.ko.md)

# ZLink .NET Framework 0.36.5 릴리스 노트

Framework 0.36.5는 .NET binding 1.34.3과 Core 1.34.3을 사용합니다. Framework의 공개 API는 0.36.4와 같습니다.

## 변경 사항

- `Zlink` 의존성을 `1.34.3`(Core `1.34.3`)으로 올렸습니다. Core `1.34.3`의 결과 값 변경을 포함한 자세한 내용은 [.NET binding 1.34.3 릴리스](https://github.com/zlinksystems/zlink/releases/tag/dotnet%2Fv1.34.3)와 [Core 1.34.3 릴리스](https://github.com/zlinksystems/zlink/releases/tag/core%2Fv1.34.3)를 참고하세요.
- 애플리케이션 작업 큐의 취소 등록을 큐 lane 밖에서 해제합니다.
- 이동 중에 닫히고 있는 객체를 옮길 대상에서 빼는 처리를 고쳤습니다(#1147).

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.5" />
```

앱이 `Zlink` 패키지의 버전을 직접 적었다면 `1.34.3`으로 맞춥니다.

릴리스 태그는 [`framework-dotnet/v0.36.5`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.5)입니다.
