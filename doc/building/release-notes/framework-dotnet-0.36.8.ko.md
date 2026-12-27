[English](./framework-dotnet-0.36.8.md) | [한국어](./framework-dotnet-0.36.8.ko.md)

# ZLink .NET Framework 0.36.8 릴리스 노트

Framework 0.36.8은 0.36.7과 같은 .NET binding 1.34.3과 Core 1.34.3을 사용합니다. Framework의 공개 API는 0.36.7과 같습니다.

## 변경 사항

- Actor를 Session에 bind한 직후 보낸 push와 Session 닫기 요청이 bind 완료보다 먼저 도착해도 버리지 않고, bind가 끝난 뒤 도착한 순서대로 처리하도록 고쳤습니다(#1589).

이 수정은 Session과 Actor가 서로 다른 host에 있을 때 적용됩니다. 도착한 쪽인 Session의 host를 0.36.8로 올려야 합니다.

## 업그레이드

wire와 Location Store에 저장하는 형식은 0.36.7과 같으므로 두 버전의 host를 함께 실행하며 차례로 바꿀 수 있습니다. 애플리케이션 코드는 바꾸지 않아도 됩니다.

## 설치

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.8" />
```

릴리스 태그는 [`framework-dotnet/v0.36.8`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.8)입니다.
