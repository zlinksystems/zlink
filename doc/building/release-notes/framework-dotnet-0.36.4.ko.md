[English](./framework-dotnet-0.36.4.md) | [한국어](./framework-dotnet-0.36.4.ko.md)

# ZLink .NET Framework 0.36.4 릴리스 노트

Framework 0.36.4는 0.36.3과 같은 .NET binding 1.34.2와 Core 1.34.2를 사용합니다. Framework의 공개 API는 0.36.3과 같습니다.

## 버그 수정

- host를 비우는 동안 앱이 닫거나 파괴하는 객체는 옮기지 않고, 나머지 객체를 옮깁니다. (#1147)

`OnClosing` 같은 닫기 callback이 아직 실행 중이면 이동은 그 callback이 끝나기를 기다립니다. callback이 이동의 기한보다 오래 걸리면 결과는 `Blocked`입니다.

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.4" />
```

앱이 `Zlink` 패키지의 버전을 직접 적었다면 `1.34.2`를 그대로 둡니다.

릴리스 태그는 [`framework-dotnet/v0.36.4`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.4)입니다.
