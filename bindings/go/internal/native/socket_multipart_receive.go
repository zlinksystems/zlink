// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include <stdbool.h>
#include "zlink.h"

enum { GO_RECV_SKIP_CLOSE, GO_RECV_CLOSE, GO_RECV_CLOSE_FAILED };

// Pointer-free on purpose: Go passes this array to C on every receive, and a
// pointer field would make cgo walk the whole array per call. data is a C
// address (Core payload storage), never a Go pointer.
typedef struct {
    zlink_msg_t msg;
    uintptr_t data;
    size_t size;
    size_t inline_offset;
    int close_state;
} go_received_slot_t;

typedef struct {
    zlink_routing_id_t source;
    zlink_reply_token_t token;
    uint64_t generation;
    size_t count;
    size_t topic_size;
    zlink_config_result_t adopt_result;
    size_t adopt_failure_index;
} go_recv_record_t;

// All pointers are borrowed for the duration of one receive attempt.
#cgo noescape go_recv_record
#cgo nocallback go_recv_record
static inline zlink_recv_result_t go_recv_record(
    void *socket, bool routed, char *topic, size_t topic_capacity,
    zlink_msg_t *parts, go_received_slot_t *slots, size_t capacity,
    size_t previous, zlink_recv_flags_t flags, go_recv_record_t *record) {
    for (size_t i = 0; i < previous; ++i) {
        if (slots[i].close_state == GO_RECV_CLOSE &&
            zlink_msg_close(&slots[i].msg) != ZLINK_CONFIG_OK)
            slots[i].close_state = GO_RECV_CLOSE_FAILED;
    }

    const zlink_routing_id_t *source = NULL;
    zlink_recv_result_t rc;
    if (topic) {
        record->topic_size = topic_capacity;
        rc = zlink_subscribe(socket, &source, topic, topic_capacity,
            &record->topic_size, parts, capacity, &record->count, flags);
    } else if (routed) {
        rc = zlink_router_recv(socket, &source, &record->token, parts,
            capacity, &record->count, flags);
        if (rc == ZLINK_RECV_OK)
            record->generation = zlink_router_recv_route_generation(socket);
    } else {
        rc = zlink_recv(socket, &source, parts, capacity, &record->count, flags);
    }
    if (rc != ZLINK_RECV_OK)
        return rc;

    if (source)
        record->source = *source;

    const size_t count = record->count;
    if (count == 0 || count > capacity)
        return rc; // Go applies the receiver's protocol-error classification.

    for (size_t i = 0; i < count; ++i) {
        go_received_slot_t *slot = &slots[i];
        record->adopt_result = zlink_msg_adopt(&slot->msg, &parts[i]);
        if (record->adopt_result != ZLINK_CONFIG_OK) {
            const int saved_errno = errno;
            record->adopt_failure_index = i;
            for (size_t j = 0; j < i; ++j)
                zlink_msg_close(&slots[j].msg);
            zlink_multipart_close(parts, count);
            errno = saved_errno;
            return rc;
        }

        slot->size = zlink_msg_size(&slot->msg);
        slot->data = 0;
        slot->inline_offset = 0;
        if (slot->size != 0) {
            void *data = zlink_msg_data(&slot->msg);
            const uintptr_t offset = (uintptr_t)data - (uintptr_t)&slot->msg;
            // Go transfers the header into the final Message. Rebase inline
            // payloads there so the view never points into reused scratch.
            if (offset < sizeof(slot->msg))
                slot->inline_offset = offset;
            else
                slot->data = (uintptr_t)data;
        }
    }
    zlink_multipart_close(parts, count);
    return rc;
}
*/
import "C"

import "unsafe"

const nativeRecvInitialCapacity = 8

type receiveBuffer struct {
	native []C.zlink_msg_t
	slots  []C.go_received_slot_t
}

func (b *receiveBuffer) grow(required int) {
	b.native = make([]C.zlink_msg_t, required)
	b.slots = make([]C.go_received_slot_t, required)
}

func (b *receiveBuffer) recv(
	handle unsafe.Pointer, routed bool, topic *[]byte, reuse []*Message, flags RecvFlags,
) (C.go_recv_record_t, []*Message, error) {
	if len(b.native) == 0 {
		b.grow(nativeRecvInitialCapacity)
	}

	for i, part := range reuse {
		slot := &b.slots[i]
		slot.close_state = C.GO_RECV_SKIP_CLOSE
		if part != nil && !part.closed {
			slot.msg = part.msg
			slot.close_state = C.GO_RECV_CLOSE
			// Mark provisionally so aliasing entries close the same Message once.
			part.closed = true
		}
	}
	previous := len(reuse)
	for {
		var topicData *C.char
		var topicCapacity C.size_t
		if topic != nil {
			topicData = (*C.char)(unsafe.Pointer(unsafe.SliceData(*topic)))
			topicCapacity = C.size_t(len(*topic))
		}

		var record C.go_recv_record_t
		result, cerr := C.go_recv_record(handle, C.bool(routed),
			topicData, topicCapacity, &b.native[0], &b.slots[0], C.size_t(len(b.native)),
			C.size_t(previous), C.zlink_recv_flags_t(flags), &record)
		for i, part := range reuse[:previous] {
			switch b.slots[i].close_state {
			case C.GO_RECV_CLOSE:
				part.moved()
			case C.GO_RECV_CLOSE_FAILED:
				part.closed = false
			}
		}
		previous = 0

		if result == C.ZLINK_RECV_BUFFER_TOO_SMALL {
			if topic != nil && record.topic_size > topicCapacity {
				required := int(record.topic_size)
				if required <= 0 {
					return record, nil, newRecvError(RecvInternalError, int(C.EOVERFLOW))
				}
				*topic = make([]byte, required)
				continue
			}
			if record.count <= C.size_t(len(b.native)) {
				return record, nil, newRecvError(RecvInternalError, int(C.EPROTO))
			}
			required := int(record.count)
			if required <= 0 {
				return record, nil, newRecvError(RecvInternalError, int(C.EOVERFLOW))
			}
			b.grow(required)
			continue
		}
		if err := recvErrorFromCall(result, cerr); err != nil {
			return record, nil, err
		}
		if record.count == 0 || record.count > C.size_t(len(b.native)) {
			return record, nil, newRecvError(RecvInternalError, int(C.EPROTO))
		}
		if err := configErrorFromCall(record.adopt_result, cerr); err != nil {
			// Adopted parts up to this point have been closed by the shim.
			return record, nil, err
		}

		parts := reuse[:0]
		for i := range int(record.count) {
			var msg *Message
			if i < len(reuse) {
				msg = reuse[i]
			}
			if msg == nil {
				msg = &Message{}
			}
			slot := &b.slots[i]
			msg.msg = slot.msg
			msg.closed = false
			var data unsafe.Pointer
			if slot.data != 0 {
				// A C address from the shim; Core owns the storage until msg closes.
				data = unsafe.Add(nil, uintptr(slot.data))
			} else if slot.size != 0 {
				data = unsafe.Add(unsafe.Pointer(&msg.msg), slot.inline_offset)
			}
			msg.cachedData = unsafe.Slice((*byte)(data), int(slot.size))
			msg.hasCachedData = true
			parts = append(parts, msg)
		}
		if len(parts) < len(reuse) {
			clear(reuse[len(parts):])
		}
		return record, parts, nil
	}
}
