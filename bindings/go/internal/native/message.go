// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdlib.h>
#include <stddef.h>
#include <string.h>
#include "zlink.h"
_Static_assert(offsetof(zlink_routing_id_t, size) == 0, "routing id size offset");
_Static_assert(offsetof(zlink_routing_id_t, data) == 1, "routing id data offset");

typedef struct {
    void *data;
    size_t size;
} go_msg_view_t;

static inline go_msg_view_t go_msg_view(zlink_msg_t *msg) {
    go_msg_view_t view = {NULL, zlink_msg_size(msg)};
    if (view.size != 0)
        view.data = zlink_msg_data(msg);
    return view;
}
*/
import "C"

import (
	"unsafe"

	"zlink.systems/zlink/contracts"
)

const maxFixedCStringFieldSize = 255

type RoutingID = contracts.RoutingID

var (
	NewRoutingID           = contracts.NewRoutingID
	NewRoutingIDString     = contracts.NewRoutingIDString
	NewRoutingIDUint32     = contracts.NewRoutingIDUint32
	NewRoutingIDUUIDBytes  = contracts.NewRoutingIDUUIDBytes
	NewRoutingIDFromHex    = contracts.NewRoutingIDFromHex
	TryNewRoutingID        = contracts.TryNewRoutingID
	TryNewRoutingIDFromHex = contracts.TryNewRoutingIDFromHex
)

// RoutingID and zlink_routing_id_t have the same fixed layout. These bounds
// make the FFI conversion a value copy without allocating on send or receive.
var _ [int(unsafe.Sizeof(RoutingID{})) - int(C.sizeof_zlink_routing_id_t)]byte
var _ [int(C.sizeof_zlink_routing_id_t) - int(unsafe.Sizeof(RoutingID{}))]byte

func routingIDToC(r RoutingID) C.zlink_routing_id_t {
	return *(*C.zlink_routing_id_t)(unsafe.Pointer(&r))
}

// Core writes only the first size bytes. Clear the rest, because == and map keys
// see the whole array.
func routingIDFromC(raw C.zlink_routing_id_t) RoutingID {
	clear(raw.data[raw.size:])
	return *(*RoutingID)(unsafe.Pointer(&raw))
}

func routingIDFromCPtr(raw *C.zlink_routing_id_t) RoutingID {
	if raw == nil {
		return RoutingID{}
	}
	return routingIDFromC(*raw)
}

type Message struct {
	msg           C.zlink_msg_t
	closed        bool
	hasCachedData bool
	cachedData    []byte
}

func NewMessage(data []byte) (*Message, error) {
	m := &Message{}
	if err := initNativeMessageFromBytes(&m.msg, data); err != nil {
		return nil, err
	}
	return m, nil
}

func NewMessageWithSize(size int) (*Message, error) {
	if size < 0 {
		return nil, validationError("message size must be >= 0")
	}
	m := &Message{}
	rc22, errno22 := C.zlink_msg_init_size(&m.msg, C.size_t(size))
	if err := configErrorFromCall(rc22, errno22); err != nil {
		return nil, err
	}
	return m, nil
}

func NewMessageString(value string) (*Message, error) {
	return NewMessage([]byte(value))
}

func (m *Message) clone() (*Message, error) {
	dup := &Message{}
	rc23, errno23 := C.zlink_msg_init(&dup.msg)
	if err := configErrorFromCall(rc23, errno23); err != nil {
		return nil, err
	}
	rc24, errno24 := C.zlink_msg_copy(&dup.msg, &m.msg)
	if err := configErrorFromCall(rc24, errno24); err != nil {
		_ = dup.Close()
		return nil, err
	}
	return dup, nil
}

func (m *Message) Clone() (*Message, error) {
	if m == nil || m.closed {
		return nil, newConfigError(ConfigInvalidHandle, int(C.EFAULT))
	}
	return m.clone()
}

func (m *Message) Copy() (*Message, error) {
	return m.Clone()
}

func (m *Message) Close() error {
	if m == nil || m.closed {
		return nil
	}
	rc25, errno25 := C.zlink_msg_close(&m.msg)
	if err := configErrorFromCall(rc25, errno25); err != nil {
		return err
	}
	m.moved()
	return nil
}

// Data returns a view of the native message payload.
//
// The returned slice is valid only until the message is closed. Callers that
// need to keep the payload after Close, send it to another goroutine, or store
// it beyond the message lifetime should use Bytes instead.
func (m *Message) Data() []byte {
	if m == nil || m.closed {
		return nil
	}
	if m.hasCachedData {
		return m.cachedData
	}
	view := C.go_msg_view(&m.msg)
	return unsafe.Slice((*byte)(view.data), int(view.size))
}

// Bytes returns a snapshot copy of the message payload.
func (m *Message) Bytes() []byte {
	data := m.Data()
	if len(data) == 0 {
		return nil
	}
	return append([]byte(nil), data...)
}

func (m *Message) Size() int {
	if m == nil || m.closed {
		return 0
	}
	if m.hasCachedData {
		return len(m.cachedData)
	}
	return int(C.zlink_msg_size(&m.msg))
}

func (m *Message) IsEmpty() bool {
	return m.Size() == 0
}

func (m *Message) CopyTo(destination []byte) (int, error) {
	data := m.Data()
	if len(destination) < len(data) {
		return 0, validationError("destination buffer too small")
	}
	return copy(destination, data), nil
}

func (m *Message) TryCopyTo(destination []byte) bool {
	_, err := m.CopyTo(destination)
	return err == nil
}

func (m *Message) Text() string {
	return string(m.Data())
}

func (m *Message) String() string {
	return m.Text()
}

func (m *Message) RefCount() int {
	if m == nil || m.closed {
		return 0
	}
	var result C.zlink_config_result_t
	count := C.zlink_msg_refcnt(&m.msg, &result)
	if result != 0 {
		return 0
	}
	return int(count)
}

func (m *Message) moved() {
	m.closed = true
	m.cachedData = nil
	m.hasCachedData = false
}
