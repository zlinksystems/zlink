// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "zlink.h"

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
	reuse := out.parts
	out.clearRecord()
	record, parts, err := out.receive.recv(handle, false, nil, reuse, flags)
	if err != nil {
		if isNoData(err) {
			return false, nil
		}
		return false, err
	}
	out.replace(routingIDFromC(record.source), parts, ReplyToken{}, nil, 0)
	return true, nil
}
