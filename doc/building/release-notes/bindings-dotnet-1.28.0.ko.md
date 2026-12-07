[English](./bindings-dotnet-1.28.0.md) | [한국어](./bindings-dotnet-1.28.0.ko.md)

# ZLink .NET binding 1.28.0 릴리스 노트

Core 1.28.0을 사용합니다.

## 변경

- UDP issuer를 Zlink binding NuGet 패키지의 `runtimes/<RID>/native/`에 포함합니다(#6601).
- send 예약을 제거하고 close 경합을 Core 한 곳에서 판정합니다(#6621).

## 포함된 Core 1.28.0 변경

- backpressure가 발생한 익명 `DONTWAIT` SEND는 completion slot을 예약하거나 WRITABLE wait token을 등록하지 않고 `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN`을 반환합니다(#6637). 공개 API와 ABI는 변경되지 않았습니다.
