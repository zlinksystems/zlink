// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include <stdlib.h>
#include "zlink.h"
*/
import "C"

import (
	"strings"
	"sync/atomic"
	"time"
	"unsafe"
)

type socketCore struct {
	handle     atomic.Pointer[byte]
	closing    atomic.Bool
	context    *Context
	completion *completionOwner
}

func newSocketCore(ctx *Context, socketType C.zlink_socket_type_t) (*socketCore, error) {
	if ctx == nil || ctx.closed.Load() {
		return nil, newConfigError(ConfigInvalidHandle, int(C.EFAULT))
	}
	handle, cerr := C.zlink_socket(ctx.raw(), socketType)
	if handle == nil {
		return nil, configErrorFromErrno(cgoErrno(cerr))
	}
	core := &socketCore{context: ctx}
	core.handle.Store((*byte)(handle))
	core.completion = newCompletionOwner(handle)
	ctx.registerSocket(core)
	return core, nil
}

func (s *socketCore) raw() unsafe.Pointer {
	if s == nil {
		return nil
	}
	return unsafe.Pointer(s.handle.Load())
}

func (s *socketCore) isClosed() bool {
	return s == nil || s.raw() == nil
}

func (s *socketCore) Bind(endpoint string) error {
	return s.withEndpointCString(endpoint, func(cstr *C.char) error {
		nativeResult0, nativeErr0 := C.zlink_bind(s.raw(), cstr)
		return bindErrorFromCall(nativeResult0, nativeErr0)
	})
}

func (s *socketCore) Connect(endpoint string) error {
	return s.withEndpointCString(endpoint, func(cstr *C.char) error {
		nativeResult1, nativeErr1 := C.zlink_connect(s.raw(), cstr)
		return connectErrorFromCall(nativeResult1, nativeErr1)
	})
}

func (s *socketCore) Unbind(endpoint string) error {
	return s.withEndpointCString(endpoint, func(cstr *C.char) error {
		nativeResult2, nativeErr2 := C.zlink_unbind(s.raw(), cstr)
		return connectErrorFromCall(nativeResult2, nativeErr2)
	})
}

func (s *socketCore) Disconnect(endpoint string) error {
	return s.withEndpointCString(endpoint, func(cstr *C.char) error {
		nativeResult3, nativeErr3 := C.zlink_disconnect(s.raw(), cstr)
		return connectErrorFromCall(nativeResult3, nativeErr3)
	})
}

func (s *socketCore) DisconnectRID(peerRID RoutingID) error {
	rid := routingIDToC(peerRID)
	nativeResult4, nativeErr4 :=
		C.zlink_disconnect_rid(
			s.raw(),
			(*C.zlink_routing_id_t)(unsafe.Pointer(&rid)),
		)
	return connectErrorFromCall(nativeResult4, nativeErr4)
}

func (s *socketCore) Close() error {
	if s == nil {
		return nil
	}
	if !s.closing.CompareAndSwap(false, true) {
		return nil
	}
	defer s.closing.Store(false)
	if s.raw() == nil {
		return nil
	}
	handle := s.raw()
	nativeResult5, nativeErr5 := C.zlink_close(handle)
	closeErr := closeErrorFromCall(nativeResult5, nativeErr5)
	if closeErr != nil {
		return closeErr
	}
	s.handle.Store(nil)
	s.completion.shutdownOwner()
	if s.context != nil {
		s.context.unregisterSocket(s)
	}
	return nil
}

func (s *socketCore) completionDrainOwner() *completionOwner {
	if s == nil {
		return nil
	}
	return s.completion
}

func (s *socketCore) setIntOption(option C.zlink_option_t, value int32) error {
	return s.setOption(option, unsafe.Pointer(&value), C.size_t(C.sizeof_int))
}

func (s *socketCore) setUint64Option(option C.zlink_option_t, value uint64) error {
	raw := C.uint64_t(value)
	return s.setOption(option, unsafe.Pointer(&raw), C.size_t(unsafe.Sizeof(raw)))
}

func (s *socketCore) getIntOption(option C.zlink_option_t) (int32, error) {
	var value C.int
	size := C.size_t(C.sizeof_int)
	nativeResult6, nativeErr6 := C.zlink_get_option(s.raw(), option, unsafe.Pointer(&value), &size)
	err := configErrorFromCall(nativeResult6, nativeErr6)
	return int32(value), err
}

func (s *socketCore) getUint64Option(option C.zlink_option_t) (uint64, error) {
	var value C.uint64_t
	size := C.size_t(unsafe.Sizeof(value))
	nativeResult7, nativeErr7 := C.zlink_get_option(s.raw(), option, unsafe.Pointer(&value), &size)
	err := configErrorFromCall(nativeResult7, nativeErr7)
	return uint64(value), err
}

func (s *socketCore) setInt64Option(option C.zlink_option_t, value int64) error {
	raw := C.int64_t(value)
	return s.setOption(option, unsafe.Pointer(&raw), C.size_t(unsafe.Sizeof(raw)))
}

func (s *socketCore) getInt64Option(option C.zlink_option_t) (int64, error) {
	var value C.int64_t
	size := C.size_t(unsafe.Sizeof(value))
	nativeResult8, nativeErr8 := C.zlink_get_option(s.raw(), option, unsafe.Pointer(&value), &size)
	err := configErrorFromCall(nativeResult8, nativeErr8)
	return int64(value), err
}

func (s *socketCore) setBoolOption(option C.zlink_option_t, value bool) error {
	var raw C.int
	if value {
		raw = 1
	}
	return s.setOption(option, unsafe.Pointer(&raw), C.size_t(C.sizeof_int))
}

func (s *socketCore) getBoolOption(option C.zlink_option_t) (bool, error) {
	value, err := s.getIntOption(option)
	return value != 0, err
}

func (s *socketCore) setStringOption(option C.zlink_option_t, value string) error {
	if strings.IndexByte(value, 0) >= 0 {
		return validationError("string contains null byte")
	}
	cstr := C.CString(value)
	defer C.free(unsafe.Pointer(cstr))
	return s.setOption(option, unsafe.Pointer(cstr), C.size_t(len(value)))
}

const defaultOptionBufferSize = 256

func (s *socketCore) getStringOption(option C.zlink_option_t, capHint int) (string, error) {
	if capHint <= 0 {
		capHint = defaultOptionBufferSize
	}
	buf := make([]byte, capHint)
	size := C.size_t(len(buf))
	nativeResult9, nativeErr9 := C.zlink_get_option(s.raw(), option, unsafe.Pointer(&buf[0]), &size)
	err := configErrorFromCall(nativeResult9, nativeErr9)
	if err != nil {
		return "", err
	}
	// Core reports the size including the terminating NUL.
	return strings.TrimSuffix(string(buf[:int(size)]), "\x00"), nil
}

func (s *socketCore) setOption(option C.zlink_option_t, ptr unsafe.Pointer, size C.size_t) error {
	if s == nil {
		return newConfigError(ConfigInvalidHandle, int(C.EFAULT))
	}
	return setNativeOption(s.raw(), s.isClosed(), option, ptr, size)
}

func (s *socketCore) setDurationOption(option C.zlink_option_t, value time.Duration) error {
	return setNativeDurationOption(s.raw(), s.isClosed(), option, value)
}

func (s *socketCore) getDurationOption(option C.zlink_option_t) (time.Duration, error) {
	value, err := s.getIntOption(option)
	return time.Duration(value) * time.Millisecond, err
}

func (s *socketCore) withCString(value string, fn func(*C.char) error) error {
	return s.withValidatedCString(value, validateCString, fn)
}

func (s *socketCore) withEndpointCString(endpoint string, fn func(*C.char) error) error {
	return s.withValidatedCString(endpoint, validateEndpointString, fn)
}

func (s *socketCore) withValidatedCString(value string, validate func(string) error, fn func(*C.char) error) error {
	if s.isClosed() {
		return newConfigError(ConfigInvalidHandle, int(C.EFAULT))
	}
	if err := validate(value); err != nil {
		return err
	}
	cstr := C.CString(value)
	defer C.free(unsafe.Pointer(cstr))
	return fn(cstr)
}
