// SPDX-License-Identifier: MPL-2.0

package native

/*
#include <stdint.h>
#include "received_slot.h"

#cgo noescape go_release_completion
#cgo nocallback go_release_completion
static inline zlink_config_result_t go_release_completion(
    zlink_completion_t *completion, go_received_slot_t *slots, size_t count) {
    zlink_config_result_t result = go_adopt_received_slots(completion->reply_parts, slots, count);
    const int saved_errno = errno;
    zlink_completion_close(completion);
    errno = saved_errno;
    return result;
}
*/
import "C"

import (
	"context"
	"sync/atomic"
	"unsafe"
)

type completionOperationKind uint8

var contextTerminatedErrno = int(C.ETERM)

const (
	completionSendRetry completionOperationKind = iota + 1
	completionRequest
)

// A slot reserves a unique opaque context before entering Core. Only a
// pending operation needs an entry. Reuse the slot on immediate SEND success.
type completionSlot struct {
	key    atomic.Uintptr
	entry  atomic.Pointer[completionEntry]
	waiter atomic.Pointer[earlyJoin]
	next   atomic.Pointer[completionSlot]
}

type earlyJoin struct {
	key   uintptr
	ready chan struct{}
}

type completionOwner struct {
	socket      unsafe.Pointer
	slots       [64]completionSlot
	shutdown    atomic.Bool
	publicOwner atomic.Pointer[pollerEntry]
	draining    atomic.Bool
}

func newCompletionOwner(socket unsafe.Pointer) *completionOwner {
	return &completionOwner{socket: socket}
}

func (o *completionOwner) reserve(key uintptr) *completionSlot {
	s := &o.slots[key%uintptr(len(o.slots))]
	for !s.key.CompareAndSwap(0, key) {
		if s.next.Load() == nil {
			s.next.CompareAndSwap(nil, new(completionSlot))
		}
		s = s.next.Load()
	}
	return s
}

func (s *completionSlot) signal(key uintptr) {
	if join := s.waiter.Load(); join != nil && join.key == key && s.waiter.CompareAndSwap(join, nil) {
		close(join.ready)
	}
}

func (s *completionSlot) discard(key uintptr) {
	s.key.Store(0)
	s.signal(key)
}

// The drain is the sole installer. Recheck both the key and publication
// after installing the waiter to cover publication and slot reuse.
func (o *completionOwner) lookup(key uintptr) *completionEntry {
	if key == 0 {
		return nil
	}
	for s := &o.slots[key%uintptr(len(o.slots))]; s != nil; s = s.next.Load() {
		if s.key.Load() != key {
			continue
		}
		e := s.entry.Load()
		if e == nil {
			join := &earlyJoin{key, make(chan struct{})}
			s.waiter.Store(join)
			if s.key.Load() == key && s.entry.Load() == nil {
				<-join.ready
			}
			s.waiter.CompareAndSwap(join, nil)
			e = s.entry.Load()
		}
		if e != nil && e.handleKey == key {
			return e
		}
		return nil
	}
	return nil
}

const (
	unpublished uint32 = iota
	waitingWritable
	queuedRetry
	submittingRetry
	cancelingRetry
	terminatingRetry
	waitingReply
	finished
)

type completionEntry struct {
	kind               completionOperationKind
	send               *sendRetryState
	request            *requestRetryState
	owner              *completionOwner
	slot               *completionSlot
	handleKey          uintptr
	state              atomic.Uint32
	token              atomic.Uint64
	stopCause          atomic.Pointer[error]
	done, admittedDone chan struct{}
	err, admittedErr   error
	parts              []*Message
	taken              atomic.Bool
}

var completionContextSequence atomic.Uintptr

func nextCompletionContext() uintptr {
	key := completionContextSequence.Add(1)
	if key == 0 {
		panic("zlink: completion context space exhausted")
	}
	return key
}

func newCompletionEntry(kind completionOperationKind) *completionEntry {
	return &completionEntry{kind: kind, handleKey: nextCompletionContext(), done: make(chan struct{}), admittedDone: make(chan struct{})}
}

func (o *completionOwner) register(e *completionEntry) error {
	if o.shutdown.Load() {
		return newSubmitError(SubmitInvalidState, int(C.ESHUTDOWN))
	}
	if o.publicOwner.Load() == nil {
		return newSubmitError(SubmitInvalidState, int(C.EBUSY))
	}
	e.owner = o
	e.slot = o.reserve(e.handleKey)
	return nil
}

func (e *completionEntry) publishState(phase uint32, id uint64) {
	e.token.Store(id)
	e.state.Store(phase)
	e.slot.entry.Store(e)
	if e.owner.shutdown.Load() {
		e.shutdown()
	}
	e.slot.signal(e.handleKey)
}

func (e *completionEntry) publish(id uint64) {
	close(e.admittedDone)
	e.publishState(waitingReply, id)
}
func (e *completionEntry) publishSendWait(id uint64) { e.publishState(waitingWritable, id) }

func (e *completionEntry) abandon(id uint64, err error) {
	e.payload().close()
	e.err, e.admittedErr = err, err
	close(e.admittedDone)
	close(e.done)
	e.publishState(finished, id)
}

func (e *completionEntry) retire() {
	if e.slot.entry.CompareAndSwap(e, nil) {
		e.slot.discard(e.handleKey)
	}
}

func (e *completionEntry) payload() *sendRetryPayload {
	if e.request != nil {
		return e.request.payload
	}
	if e.send != nil {
		return e.send.payload
	}
	return nil
}

// The winning transition owns the staging and the public results. A detached
// token retains only its identity until its matching record or shutdown.
func (e *completionEntry) finish(old uint32, parts []*Message, err error, retain bool) bool {
	if !e.state.CompareAndSwap(old, finished) {
		return false
	}
	e.payload().close()
	if !retain {
		e.token.Store(0)
	}
	if old != waitingReply {
		e.admittedErr = err
		close(e.admittedDone)
	}
	e.parts, e.err = parts, err
	close(e.done)
	if !retain || e.owner.shutdown.Load() {
		e.retire()
	}
	return true
}

func (e *completionEntry) shutdown() {
	var err error = newSubmitError(SubmitTerminated, int(C.ESHUTDOWN))
	if e.kind == completionRequest {
		err = newRequestError(RequestTerminated, int(C.ESHUTDOWN))
	}
	e.stop(err, true)
}

func (e *completionEntry) stop(err error, shutdown bool) {
	for {
		old := e.state.Load()
		switch old {
		case finished:
			if shutdown {
				e.retire()
			}
			return
		case submittingRetry, cancelingRetry, terminatingRetry:
			// The drain still owns the payload. Publish the first cause
			// before it observes cancellation or shutdown.
			e.stopCause.CompareAndSwap(nil, &err)
			next := cancelingRetry
			if shutdown || old == terminatingRetry {
				next = terminatingRetry
			}
			if e.state.CompareAndSwap(old, next) {
				return
			}
		default:
			// A queued retry has consumed its token. For a writable wait
			// retain the current token even if a retry replaced it.
			if e.finish(old, nil, err, !shutdown && old != queuedRetry) {
				return
			}
		}
	}
}

func (e *completionEntry) waitAdmitted(ctx context.Context) error {
	select {
	case <-e.admittedDone:
		return e.admittedErr
	default:
	}
	if ctx == nil {
		<-e.admittedDone
	} else {
		select {
		case <-e.admittedDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return e.admittedErr
}

func (e *completionEntry) waitRequest(ctx context.Context) ([]*Message, error) {
	select {
	case <-e.done:
	default:
		if ctx == nil {
			<-e.done
		} else {
			select {
			case <-e.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if !e.taken.CompareAndSwap(false, true) {
		return nil, e.err
	}
	parts := e.parts
	e.parts = nil
	if e.err != nil {
		MultipartClose(parts)
		return nil, e.err
	}
	return parts, nil
}

type completionDrainResult struct{ processed int }

func (o *completionOwner) drain() (completionDrainResult, error) {
	var drained completionDrainResult
	if !o.draining.CompareAndSwap(false, true) {
		return drained, nil
	}
	defer o.draining.Store(false)
	var retries []*completionEntry
	for !o.shutdown.Load() {
		var c C.zlink_completion_t
		c.struct_size = C.uint32_t(C.sizeof_zlink_completion_t)
		result, cerr := C.zlink_completion_recv(o.socket, &c, C.zlink_recv_flags_t(C.ZLINK_RECV_FLAGS_DONTWAIT))
		if result == C.ZLINK_RECV_NO_DATA {
			for _, e := range retries {
				e.retry()
			}
			return drained, nil
		}
		if err := recvErrorFromCall(result, cerr); err != nil {
			for _, e := range retries {
				e.stop(err, true)
			}
			if o.shutdown.Load() {
				return drained, nil
			}
			return drained, err
		}
		key := uintptr(c.user_context)
		c.user_context = nil
		if e := o.consume(&c, key); e != nil {
			retries = append(retries, e)
		}
		drained.processed++
	}
	return drained, nil
}

// Copy the facts needed for settlement before releasing the native record.
// Adopted messages then belong to the winner of finish, or its losing caller.
func (o *completionOwner) consume(c *C.zlink_completion_t, key uintptr) *completionEntry {
	e := o.lookup(key)
	var kind C.zlink_completion_kind_t = c.kind
	var result C.zlink_send_complete_result_t = c.send_result
	id, errno := uint64(c.completion_id), int(c.send_terminal_errno)
	request := e != nil && kind == C.ZLINK_COMPLETION_REQUEST
	resultCode := RequestResult(c.request_result)
	parts, err := releaseCompletion(c, request && resultCode == RequestOK)
	if request && resultCode != RequestOK {
		err = requestCompletionError(resultCode)
	}
	if e == nil {
		return nil
	}
	old := e.state.Load()
	token := e.token.Load()
	if old == finished {
		MultipartClose(parts)
		if token == id {
			e.retire()
		}
		return nil
	}
	var retain bool
	switch {
	case token == id && old == waitingReply && kind == C.ZLINK_COMPLETION_REQUEST:
	case token == id && old == waitingWritable && kind == C.ZLINK_COMPLETION_WRITABLE:
		if result == C.ZLINK_SEND_ADMITTED && errno == 0 {
			if e.state.CompareAndSwap(old, queuedRetry) {
				return e
			}
			e.retire()
			return nil
		}
		err = sendCompletionError(SendCompleteResult(result), errno)
	default:
		MultipartClose(parts)
		parts = nil
		retain = token != id
		if e.kind == completionRequest {
			err = newRequestError(RequestInternalError, int(C.EPROTO))
		} else {
			err = newSubmitError(SubmitInternalError, int(C.EPROTO))
		}
	}
	if !e.finish(old, parts, err, retain) {
		MultipartClose(parts)
		if !retain {
			e.retire()
		}
	}
	return nil
}

func (e *completionEntry) retry() {
	if !e.state.CompareAndSwap(queuedRetry, submittingRetry) {
		return
	}
	var id uint64
	var err error
	var waiting bool
	if e.kind == completionRequest {
		id, err = e.request.attempt(e.handleKey)
		waiting, err = classifyWritableWait(id, err)
		if err == nil && id == 0 {
			err = newRequestError(RequestInternalError, int(C.EPROTO))
		}
	} else {
		id, err = e.send.attempt(e.handleKey)
		waiting = id != 0
	}
	if waiting && e.owner.publicOwner.Load() == nil {
		err = newSubmitError(SubmitInvalidState, int(C.EBUSY))
	}
	// Only the drain replaces a consumed token. Publish the new id
	// before exposing the next wait to a concurrent stop.
	e.token.Store(id)
	for {
		active := e.state.Load()
		terminating := active == terminatingRetry
		failure := err
		if failure == nil && (active == cancelingRetry || terminating && waiting) {
			failure = *e.stopCause.Load()
		}
		if failure != nil || (!waiting && e.kind == completionSendRetry) {
			retain := !terminating && (waiting || err == nil && e.kind == completionRequest)
			if e.finish(active, nil, failure, retain) {
				return
			}
			continue
		}
		if waiting {
			if e.state.CompareAndSwap(active, waitingWritable) {
				return
			}
			continue
		}
		// Publish admission before shutdown can finish the reply.
		e.payload().close()
		close(e.admittedDone)
		if prior := e.state.Swap(waitingReply); prior != submittingRetry {
			e.stop(*e.stopCause.Load(), prior == terminatingRetry)
		}
		return
	}
}

func (o *completionOwner) shutdownOwner() {
	if o == nil || o.shutdown.Swap(true) {
		return
	}
	for i := range o.slots {
		for s := &o.slots[i]; s != nil; s = s.next.Load() {
			if e := s.entry.Load(); e != nil {
				e.shutdown()
			}
		}
	}
}
func sendCompletionError(sendResult SendCompleteResult, terminalErrno int) error {
	var result SubmitResult
	var nativeErrno int
	switch sendResult {
	case SendNotFound:
		result = SubmitNotFound
		nativeErrno = terminalErrno
	case SendNotConnected:
		result = SubmitNotConnected
		nativeErrno = terminalErrno
	default:
		result = SubmitInternalError
		nativeErrno = int(C.EPROTO)
	}
	return newSubmitError(result, nativeErrno)
}

func releaseCompletion(completion *C.zlink_completion_t, takeReply bool) ([]*Message, error) {
	var inline [nativeRecvInitialCapacity]C.go_received_slot_t
	var slots []C.go_received_slot_t
	if takeReply && completion.reply_parts != nil {
		count := int(completion.reply_part_count)
		if count <= len(inline) {
			slots = inline[:count]
		} else {
			slots = make([]C.go_received_slot_t, count)
		}
	}

	result, cerr := C.go_release_completion(completion, unsafe.SliceData(slots), C.size_t(len(slots)))
	if err := configErrorFromCall(result, cerr); err != nil {
		return nil, err
	}
	if len(slots) == 0 {
		return nil, nil
	}
	parts := make([]*Message, len(slots))
	for i := range slots {
		msg := &Message{}
		msg.setReceivedSlot(&slots[i])
		parts[i] = msg
	}
	return parts, nil
}
