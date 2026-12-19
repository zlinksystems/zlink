// SPDX-License-Identifier: MPL-2.0

#ifndef ZLINK_GO_RECEIVED_SLOT_H
#define ZLINK_GO_RECEIVED_SLOT_H

#include <stdint.h>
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

static inline zlink_config_result_t go_adopt_received_slots(
    zlink_msg_t *parts, go_received_slot_t *slots, size_t count) {
    for (size_t i = 0; i < count; ++i) {
        go_received_slot_t *slot = &slots[i];
        const zlink_config_result_t result = zlink_msg_adopt(&slot->msg, &parts[i]);
        if (result != ZLINK_CONFIG_OK) {
            const int saved_errno = errno;
            for (size_t j = 0; j < i; ++j)
                zlink_msg_close(&slots[j].msg);
            errno = saved_errno;
            return result;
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
    return ZLINK_CONFIG_OK;
}

#endif
