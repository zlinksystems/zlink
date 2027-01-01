[English](./core-1.35.0.md) | [한국어](./core-1.35.0.ko.md)

# libzlink 1.35.0 릴리스 노트

큰 multipart 메시지를 받지 못하던 문제와, 연결이 끝날 때의 수신, 종료 사유, 재연결을 고친 릴리스입니다. 공개 enum에 값이 하나 늘었고 기존 API와 ABI는 그대로입니다. 이전 1.34 버전과 서로 연결해 쓸 수 있습니다.

## 추가한 것

- `zlink_disconnect_reason_t`에 `ZLINK_DISCONNECT_REASON_MESSAGE_TOO_LARGE`(`6`)를 더했습니다. 준비된 ZMP 연결에서 받은 메시지가 크기 한도를 넘어 Core가 연결을 끝내면, monitor의 `DISCONNECTED`가 이 값을 알립니다(#1016).

## 고친 것

- 마지막 part를 뺀 앞 part들의 합이 이미 받는 HWM(큐의 byte 한도)을 넘으면, 보내는 쪽은 성공을 받아도 받는 쪽은 그 메시지와 그 연결의 뒤 메시지를 받지 못했습니다. 이제 받는 쪽도 보내는 쪽과 같은 규칙을 따라, 앞의 메시지를 모두 받은 뒤에는 그 메시지를 끝까지 받습니다. 1.34.5 릴리스 노트에 알려진 문제로 적었던 것입니다(#1016).
- 준비된 ZMP 연결이 frame 도중에 끊기거나 잘못된 frame 때문에 끝나면, `DISCONNECTED`가 `ZLINK_DISCONNECT_REASON_HANDSHAKE_FAILED`를 알리고 connect한 쪽이 다시 연결하지 않을 수 있었습니다. 이제 `ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR`를 알리고, connect한 쪽은 `ZLINK_OPT_RECONNECT_IVL`에 따라 다시 연결합니다(#1222).
- ROUTER가 `ZLINK_OPT_RECONNECT_IVL`을 0이나 -1로 두고 connect한 연결이 끝나면, 이미 받아 둔 메시지가 사라질 수 있었습니다. 이제 같은 routing ID에 다른 연결이 선택될 때까지 그 메시지를 받을 수 있습니다(ROUTER 스펙 §10.1, #1315).
- Linux와 macOS에서 앱이 `fork`와 `exec`로 띄운 자식 프로세스가 Core와 UDP 클라이언트 라이브러리의 소켓을 더는 물려받지 않습니다. 전에는 자식이 도는 동안 port가 계속 잡혀 있어 다시 bind하면 `EADDRINUSE`로 실패할 수 있었습니다. macOS에서는 소켓을 만든 바로 뒤에 설정하므로, 그 사이에 다른 스레드가 `fork`하면 물려받을 수 있습니다. Windows의 UDP 클라이언트 라이브러리도 소켓 핸들을 자식에게 물려주지 않습니다(#1001, #1225).

## 바뀐 동작

- **메시지 하나의 크기에 한도가 생겼습니다.** `ZLINK_OPT_MAXMSGSIZE`에 제한을 두지 않아도 적용합니다. 한도는 받는 쪽의 payload 상한에 1 MiB를 더한 값이고, part마다 드는 고정 비용도 셉니다. payload 상한은 `ZLINK_OPT_MAXMSGSIZE`이며, 제한이 없으면 4,294,967,295바이트입니다. 한 상대에게 보내는 메시지가 보내는 쪽이 아는 한도를 넘으면 `ZLINK_SUBMIT_INVALID_ARGUMENT`와 `EMSGSIZE`로 끝나고 연결은 유지됩니다. 받는 쪽이 한도를 넘는 메시지를 발견하면 그 연결을 끝냅니다(#1016).
- 여러 스레드가 한 소켓을 함께 쓸 때, 기다리는 호출이 양보하기 전에 소켓을 짧게 다시 확인합니다. 경합이 짧으면 기다리는 시간이 줄어들 수 있습니다(#1902).

## 호환성

- 공개 enum 값이 하나 늘었습니다. 종료 사유를 모두 나열해 처리하는 코드에는 `ZLINK_DISCONNECT_REASON_MESSAGE_TOO_LARGE`를 더합니다.
- 종료 사유가 `ZLINK_DISCONNECT_REASON_HANDSHAKE_FAILED`인지로 잘못된 frame을 가려내던 코드는 `ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR`도 확인해야 합니다. 전송 오류와 시간 초과도 이 값으로 알리므로, 이 값만으로는 잘못된 frame인지 구별할 수 없습니다.
- 기존 enum 값과 함수는 바뀌지 않았습니다. linker SOVERSION은 0 그대로입니다.
