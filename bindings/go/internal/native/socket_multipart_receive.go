// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include <stdlib.h>
#include "zlink.h"

typedef struct {
    zlink_config_result_t result;
    void *data;
    size_t size;
} go_received_slot_t;

static inline go_received_slot_t go_adopt_received_slot(
    zlink_msg_t *dest, zlink_msg_t *parts, size_t count, size_t index) {
    go_received_slot_t slot = {zlink_msg_adopt(dest, &parts[index]), NULL, 0};
    if (slot.result == ZLINK_CONFIG_OK) {
        slot.size = zlink_msg_size(dest);
        if (slot.size != 0)
            slot.data = zlink_msg_data(dest);
        if (index + 1 == count)
            zlink_multipart_close(parts, count);
    }
    return slot;
}
*/
import "C"

import "unsafe"

const nativeRecvInitialCapacity = 8

func recvMultipart(nativeBuffer *[]C.zlink_msg_t, reuse []*Message, flags RecvFlags, recv multipartRecvFunc) ([]*Message, error) {
	if len(*nativeBuffer) == 0 {
		*nativeBuffer = make([]C.zlink_msg_t, nativeRecvInitialCapacity)
	}
	native := *nativeBuffer
	for {
		var partCount C.size_t
		result, cerr := recv(
			&native[0], C.size_t(len(native)), &partCount,
			C.zlink_recv_flags_t(flags),
		)
		if result == C.ZLINK_RECV_BUFFER_TOO_SMALL {
			if partCount <= C.size_t(len(native)) {
				return nil, newRecvError(RecvInternalError, int(C.EPROTO))
			}
			required := int(partCount)
			if required <= 0 {
				return nil, newRecvError(RecvInternalError, int(C.EOVERFLOW))
			}
			if cap(native) >= required {
				native = native[:required]
			} else {
				native = make([]C.zlink_msg_t, required)
			}
			*nativeBuffer = native
			continue
		}
		if err := recvErrorFromCall(result, cerr); err != nil {
			return nil, err
		}
		if partCount == 0 || partCount > C.size_t(len(native)) {
			return nil, newRecvError(RecvInternalError, int(C.EPROTO))
		}
		return adoptReceivedParts(native, int(partCount), reuse)
	}
}

func adoptReceivedParts(native []C.zlink_msg_t, count int, reuse []*Message) ([]*Message, error) {
	parts := reuse[:0]
	for i := 0; i < count; i++ {
		var msg *Message
		if i < len(reuse) {
			msg = reuse[i]
		}
		if msg == nil {
			msg = &Message{}
		}
		msg.cachedData = nil
		slot, cerr := C.go_adopt_received_slot(&msg.msg, &native[0], C.size_t(count), C.size_t(i))
		if err := configErrorFromCall(slot.result, cerr); err != nil {
			msg.closed = true
			closeMessageSlice(parts)
			closeNativeMultipart(native, count)
			return nil, err
		}
		msg.closed = false
		if slot.size != 0 {
			msg.cachedData = unsafe.Slice((*byte)(slot.data), int(slot.size))
		}
		parts = append(parts, msg)
	}
	for i := count; i < len(reuse); i++ {
		reuse[i] = nil
	}
	return parts, nil
}
