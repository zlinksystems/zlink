// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "zlink.h"

// Core writes the count and a borrowed routing ID during this call.
#cgo noescape zlink_recv
#cgo nocallback zlink_recv
*/
import "C"

type directSocket struct {
	*connectionSocket
}

func (s *directSocket) Recv(out *Received, flags RecvFlags) (bool, error) {
	if out == nil {
		return false, newRecvError(RecvInvalidHandle, int(C.EFAULT))
	}
	handle := s.raw()
	if handle == nil {
		return false, newRecvError(RecvInvalidHandle, int(C.EFAULT))
	}
	reuse := out.beginReceive()
	var sourceRID *C.zlink_routing_id_t
	parts, err := recvMultipart(&out.nativeParts, reuse, flags, func(native *C.zlink_msg_t, capacity C.size_t, recvFlags C.zlink_recv_flags_t) (C.size_t, C.zlink_recv_result_t, error) {
		var count C.size_t
		result, cerr := C.zlink_recv(handle, &sourceRID, native, capacity, &count, recvFlags)
		return count, result, cerr
	})
	if err != nil {
		if isNoData(err) {
			return false, nil
		}
		return false, err
	}
	out.replace(routingIDFromCPtr(sourceRID), parts, ReplyToken{}, nil, 0)
	return true, nil
}
