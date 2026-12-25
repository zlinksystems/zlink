[English](./core-1.34.2.md) | [한국어](./core-1.34.2.ko.md)

# libzlink 1.34.2 릴리스 노트

연결이 끝날 때 ROUTER를 쓰는 프로세스가 죽을 수 있던 결함을 고친 릴리스입니다. **ROUTER를 쓰는 앱과 모든 Framework 앱에 업데이트를 권합니다.** 공개 API는 바뀌지 않았고, 이전 1.34 버전과 서로 연결해 쓸 수 있습니다.

## 고친 것

**ROUTER**

- ROUTER가 `Assertion failed: ok (socket_base_routing.cpp)`로 프로세스를 끝내던 문제를 고쳤습니다(#1069).
- ROUTER를 닫을 때 `Assertion failed: _pipes.empty () (fq.cpp)`로 프로세스가 끝나던 문제와, 이미 끝난 연결의 메모리를 ROUTER가 쓰던 문제를 고쳤습니다. 이 문제는 메모리 오류로도 프로세스를 끝낼 수 있었습니다(#1069).

두 고침은 1.34.2를 쓰는 프로세스에 적용됩니다. ROUTER를 bind하는 쪽부터 업데이트하세요.

**STREAM**

- 모니터가 어떤 연결의 `DISCONNECTED`를 알린 뒤에 시작한 `zlink_send_rid()`는 `ZLINK_SUBMIT_NOT_CONNECTED`를 반환합니다. 전에는 `ZLINK_SUBMIT_OK`를 반환하고 메시지를 잃을 수 있었습니다(#908).
- 잘못된 STREAM packet 때문에 Core가 끊은 연결은 `DISCONNECTED`를 한 번만 알립니다. 전에는 두 번 알릴 수 있었습니다(#908).

**모니터**

- 받아들인 직후에 끊긴 연결이 `CONNECTION_READY`의 준비된 연결 수에 남지 않습니다(#908).

**IPC (Linux, macOS)**

- `TMPDIR`, `TEMPDIR`, `TMP`가 모두 없을 때, 같은 작업 폴더의 여러 프로세스가 동시에 처음으로 `ipc://*`에 bind해도 모두 성공합니다. 전에는 하나가 `EEXIST`로 실패할 수 있었습니다(#1024).

**CMake package (Windows)**

- 설정을 하나로 묶고(`CMAKE_MAP_IMPORTED_CONFIG_DEBUG=Release`) `$<TARGET_RUNTIME_DLLS>`를 복사하는 앱이 다시 configure됩니다. 1.34.0부터 OpenSSL DLL 둘에 그 설정의 위치가 없어서 CMake가 멈췄습니다(#958).

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 이미 받는 HWM(큐의 byte 한도)을 넘으면, 보내는 쪽은 성공을 받아도 받는 쪽은 그 메시지와 그 연결의 뒤 메시지를 받지 못합니다. 이전 버전도 같습니다. 한 part로 보내거나 받는 쪽의 `ZLINK_OPT_RCVHWM`을 키웁니다.

## 호환성

공개 API와 ABI 변경은 없습니다. linker SOVERSION은 0 그대로입니다.
