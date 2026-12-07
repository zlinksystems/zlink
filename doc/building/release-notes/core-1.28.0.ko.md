[English](./core-1.28.0.md) | [한국어](./core-1.28.0.ko.md)

# libzlink 1.28.0 릴리스 노트

## 변경

- `user_context_`와 `completion_id_out_`이 모두 NULL인 `DONTWAIT` SEND가 backpressure를 만나면 completion slot을 예약하거나 WRITABLE 대기 토큰을 등록하지 않습니다. 반환값은 계속 `ZLINK_SUBMIT_BACKPRESSURED`, 오류는 `EAGAIN`입니다(#6637).

## 호환

공개 API·ABI 변경은 없으며 linker SOVERSION 0을 유지합니다.
