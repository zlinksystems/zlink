[English](./framework-dotnet-0.36.7.md) | [한국어](./framework-dotnet-0.36.7.ko.md)

# ZLink .NET Framework 0.36.7 릴리스 노트

Framework 0.36.7은 0.36.6과 같은 .NET binding 1.34.3과 Core 1.34.3을 사용합니다. Framework의 공개 API는 0.36.6과 같습니다.

## 변경 사항

- User Spot의 Actor가 Session의 요청에 답한 뒤 같은 Session으로 push를 보내면, client에 답이 먼저 가고 push가 그다음에 가도록 고쳤습니다(#1582).

이 수정은 Session과 Actor가 같은 host에 있을 때 적용됩니다.

## 업그레이드

wire와 Location Store에 저장하는 형식은 0.36.6과 같으므로 두 버전의 host를 함께 실행하며 차례로 바꿀 수 있습니다. 애플리케이션 코드는 바꾸지 않아도 됩니다.

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.7" />
```

릴리스 태그는 [`framework-dotnet/v0.36.7`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.7)입니다.
